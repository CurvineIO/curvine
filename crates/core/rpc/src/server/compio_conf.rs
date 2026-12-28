// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::message::MAX_FRAME_SIZE;
use curvine_io::IOResult;
use curvine_runtime::common::ByteUnit;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Largest submission queue the kernel accepts (`IORING_MAX_ENTRIES`).
const MAX_RING_CAPACITY: u32 = 32768;
/// Each shard preallocates its task queue at `command_capacity`, so an
/// unbounded value can exhaust memory and abort the process.
const MAX_COMMAND_CAPACITY: usize = 1 << 16;
/// A shard's queue of wakes from other threads is preallocated with a slot for
/// every connection and a spare one, 65536 in all.
const MAX_CONNECTIONS: usize = (1 << 16) - 1;
/// Room for the error response that replaces a response over the frame limit.
const MIN_FRAME_SIZE: usize = 1024;
/// The byte budget has to hold the largest block read a client may ask for,
/// 16MB, also when verifying it needs the whole checksum chunks around it.
const MIN_READ_BYTES: u64 = 32 * ByteUnit::MB;
/// Budget units are taken with a `u32`.
const MAX_READ_BYTES: u64 = u32::MAX as u64;
const MAX_READ_OPS: usize = 1 << 16;

/// Settings of the Compio (io_uring) transport.
///
/// It needs io_uring on Linux 5.19 or newer.
///
/// They are read only when the network backend is `compio`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct CompioConf {
    /// CPUs that own one shard each. When empty, the shards take the first
    /// `shards` CPUs of the process affinity mask, so servers on one host that
    /// share a mask must list different CPUs here.
    pub cpus: Vec<usize>,
    /// Number of shards when `cpus` is empty.
    pub shards: usize,
    /// Capacity of each shard's command queue, at most 65536.
    pub command_capacity: usize,
    /// Submission queue entries of each shard's ring, at least 2.
    pub ring_capacity: u32,
    /// Tasks a shard runs between two ring polls, at most `u32::MAX`.
    pub event_interval: usize,
    /// Open connections one shard accepts, at most 65535. The server closes a
    /// connection when every shard is full, so `shards` times this is a limit on
    /// the connections served by shards, 1024 with the defaults. Connections that
    /// have not sent a request yet, and those served on Tokio, are not counted.
    /// The Tokio backend has no such limit.
    pub max_connections_per_shard: usize,
    /// Largest RPC frame a shard accepts or sends, in bytes, at least 1024.
    pub max_frame_size: usize,
    /// File reads a shard has in flight at once. Further reads wait.
    pub max_read_ops_per_shard: usize,
    /// Memory a shard's read buffers may hold, from the read until the response
    /// is sent, such as "256MB". Further reads wait. While they do, a client that
    /// takes nothing of its response for 30 seconds is disconnected, and so is
    /// one that needs longer than the server's timeout for a whole response.
    ///
    /// Not counted: with `block_checksum_verify`, each open read session can also
    /// keep the rest of its last checksum chunk, under 64KB by default.
    pub max_read_bytes_per_shard: String,
    /// Send a block read from the page cache to the socket with splice, without
    /// a copy through the Worker. Off by default, and independent of
    /// `worker.enable_splice`. Verified reads, reads reaching into a sparse tail,
    /// reads too large for a pipe of 1MB and files that cannot be spliced are
    /// read into a buffer as before.
    ///
    /// Each response holds one of the shard's `max_read_ops_per_shard` pipes
    /// until it is sent. A Worker without `CAP_SYS_RESOURCE` may get fewer large
    /// pipes than that, see `/proc/sys/fs/pipe-user-pages-soft`; reads without
    /// one are read into a buffer. Pipes not in use are kept up to a capacity of
    /// 32MB for all shards, and 8MB for each.
    pub splice_read: bool,
    /// Submit the two splices of a spliced read as one linked pair, instead of
    /// one after the other. Off by default, and needs `splice_read`.
    /// The pair sends what the socket has room for, and the rest follows.
    ///
    /// Known limitation: a block file that cannot be spliced fails the read and
    /// closes the connection, where `splice_read` alone reads it into a buffer.
    pub linked_splice_read: bool,
}

impl Default for CompioConf {
    fn default() -> Self {
        Self {
            cpus: Vec::new(),
            shards: 1,
            command_capacity: 1024,
            ring_capacity: 4096,
            event_interval: 128,
            max_connections_per_shard: 1024,
            max_frame_size: MAX_FRAME_SIZE as usize,
            max_read_ops_per_shard: 256,
            max_read_bytes_per_shard: "256MB".to_string(),
            splice_read: false,
            linked_splice_read: false,
        }
    }
}

impl CompioConf {
    /// Number of shards these settings ask for.
    pub fn shard_count(&self) -> usize {
        if self.cpus.is_empty() {
            self.shards
        } else {
            self.cpus.len()
        }
    }

    /// `max_read_bytes_per_shard` in bytes.
    pub fn read_bytes(&self) -> IOResult<usize> {
        let size = &self.max_read_bytes_per_shard;
        match ByteUnit::from_str(size) {
            Ok(bytes) if (MIN_READ_BYTES..=MAX_READ_BYTES).contains(&bytes.as_byte()) => {
                Ok(bytes.as_byte() as usize)
            }
            _ => err_box!(
                "compio.max_read_bytes_per_shard must be a size between 32MB and 4095MB, not {:?}",
                size
            ),
        }
    }

    pub fn validate(&self) -> IOResult<()> {
        if self.shard_count() == 0 {
            return err_box!("compio.shards must be greater than zero when compio.cpus is empty");
        }
        let mut seen = HashSet::new();
        if let Some(cpu) = self.cpus.iter().find(|cpu| !seen.insert(**cpu)) {
            return err_box!("compio.cpus lists CPU {} more than once", cpu);
        }
        for (name, value) in [
            ("compio.command_capacity", self.command_capacity),
            ("compio.ring_capacity", self.ring_capacity as usize),
            ("compio.event_interval", self.event_interval),
            (
                "compio.max_connections_per_shard",
                self.max_connections_per_shard,
            ),
        ] {
            if value == 0 {
                return err_box!("{} must be greater than zero", name);
            }
        }
        if self.command_capacity > MAX_COMMAND_CAPACITY {
            return err_box!(
                "compio.command_capacity must be at most {}",
                MAX_COMMAND_CAPACITY
            );
        }
        if self.max_connections_per_shard > MAX_CONNECTIONS {
            return err_box!(
                "compio.max_connections_per_shard must be at most {}",
                MAX_CONNECTIONS
            );
        }
        // Compio cuts it to 32 bits. That can give 0, and a shard that never
        // runs its connections.
        if u32::try_from(self.event_interval).is_err() {
            return err_box!("compio.event_interval must be at most {}", u32::MAX);
        }
        // A linked pair is queued only once both of its entries fit. In a ring
        // with one entry it would wait forever.
        if self.ring_capacity < 2 {
            return err_box!("compio.ring_capacity must be at least 2");
        }
        // The ring is not clamped, so a larger value would fail at shard start.
        if self.ring_capacity > MAX_RING_CAPACITY {
            return err_box!("compio.ring_capacity must be at most {}", MAX_RING_CAPACITY);
        }
        if !(1..=MAX_READ_OPS).contains(&self.max_read_ops_per_shard) {
            return err_box!(
                "compio.max_read_ops_per_shard must be between 1 and {}",
                MAX_READ_OPS
            );
        }
        self.read_bytes()?;
        if self.linked_splice_read && !self.splice_read {
            return err_box!("compio.linked_splice_read needs compio.splice_read");
        }
        if !(MIN_FRAME_SIZE..=MAX_FRAME_SIZE as usize).contains(&self.max_frame_size) {
            return err_box!(
                "compio.max_frame_size must be between {} and {}",
                MIN_FRAME_SIZE,
                MAX_FRAME_SIZE
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CompioConf, MAX_COMMAND_CAPACITY, MAX_CONNECTIONS, MAX_RING_CAPACITY, MIN_FRAME_SIZE,
    };
    use crate::message::MAX_FRAME_SIZE;

    fn error(conf: &CompioConf) -> String {
        conf.validate().unwrap_err().to_string()
    }

    #[test]
    fn read_limits_have_bounded_defaults() {
        let conf = CompioConf::default();
        assert_eq!(conf.max_read_ops_per_shard, 256);
        assert_eq!(conf.read_bytes().unwrap(), 256 * 1024 * 1024);
    }

    #[test]
    fn read_limits_are_validated() {
        for ops in [0, (1 << 16) + 1] {
            let conf = CompioConf {
                max_read_ops_per_shard: ops,
                ..Default::default()
            };
            assert!(error(&conf).contains("compio.max_read_ops_per_shard"));
        }
        for bytes in ["", "lots", "0", "31MB", "4GB"] {
            let conf = CompioConf {
                max_read_bytes_per_shard: bytes.to_string(),
                ..Default::default()
            };
            assert!(
                error(&conf).contains("compio.max_read_bytes_per_shard"),
                "{bytes}"
            );
        }
        let conf = CompioConf {
            max_read_bytes_per_shard: "32MB".to_string(),
            ..Default::default()
        };
        conf.validate().unwrap();
    }

    #[test]
    fn defaults_are_valid() {
        CompioConf::default().validate().unwrap();
    }

    #[test]
    fn explicit_cpus_determine_the_shard_count() {
        let mut conf = CompioConf {
            shards: 0,
            ..Default::default()
        };
        assert_eq!(conf.shard_count(), 0);
        assert!(error(&conf).contains("compio.shards"));

        conf.cpus = vec![2, 4];
        assert_eq!(conf.shard_count(), 2);
        conf.validate().unwrap();
    }

    #[test]
    fn a_cpu_owns_at_most_one_shard() {
        let conf = CompioConf {
            cpus: vec![2, 4, 2],
            ..Default::default()
        };
        assert!(error(&conf).contains("CPU 2 more than once"));
    }

    #[test]
    fn command_capacity_is_bounded() {
        let mut conf = CompioConf {
            command_capacity: MAX_COMMAND_CAPACITY,
            ..Default::default()
        };
        conf.validate().unwrap();

        conf.command_capacity = MAX_COMMAND_CAPACITY + 1;
        assert!(error(&conf).contains("compio.command_capacity"));
    }

    #[test]
    fn connections_fit_the_wake_queue() {
        let mut conf = CompioConf {
            max_connections_per_shard: MAX_CONNECTIONS,
            ..Default::default()
        };
        conf.validate().unwrap();

        conf.max_connections_per_shard = MAX_CONNECTIONS + 1;
        assert!(error(&conf).contains("compio.max_connections_per_shard"));
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn event_interval_fits_32_bits() {
        let mut conf = CompioConf {
            event_interval: u32::MAX as usize,
            ..Default::default()
        };
        conf.validate().unwrap();

        conf.event_interval = u32::MAX as usize + 1;
        assert!(error(&conf).contains("compio.event_interval"));
    }

    #[test]
    fn ring_capacity_holds_a_linked_pair_and_stays_within_the_kernel_limit() {
        let mut conf = CompioConf {
            ring_capacity: MAX_RING_CAPACITY,
            ..Default::default()
        };
        conf.validate().unwrap();

        conf.ring_capacity = MAX_RING_CAPACITY + 1;
        assert!(error(&conf).contains("compio.ring_capacity"));

        conf.ring_capacity = 2;
        conf.validate().unwrap();
        conf.ring_capacity = 1;
        assert!(error(&conf).contains("compio.ring_capacity must be at least 2"));
    }

    #[test]
    fn limits_must_be_positive() {
        type SetZero = fn(&mut CompioConf);
        let cases: [(&str, SetZero); 4] = [
            ("compio.command_capacity", |c| c.command_capacity = 0),
            ("compio.ring_capacity", |c| c.ring_capacity = 0),
            ("compio.event_interval", |c| c.event_interval = 0),
            ("compio.max_connections_per_shard", |c| {
                c.max_connections_per_shard = 0
            }),
        ];
        for (name, zero) in cases {
            let mut conf = CompioConf::default();
            zero(&mut conf);
            assert!(error(&conf).contains(name), "{name}");
        }
    }

    #[test]
    fn frame_size_is_bounded() {
        let mut conf = CompioConf::default();
        for valid in [MIN_FRAME_SIZE, MAX_FRAME_SIZE as usize] {
            conf.max_frame_size = valid;
            conf.validate().unwrap();
        }
        for invalid in [MIN_FRAME_SIZE - 1, MAX_FRAME_SIZE as usize + 1] {
            conf.max_frame_size = invalid;
            assert!(error(&conf).contains("compio.max_frame_size"));
        }
    }

    #[test]
    fn linked_splice_read_requires_the_splice_route() {
        let mut conf = CompioConf {
            linked_splice_read: true,
            ..Default::default()
        };
        assert!(error(&conf).contains("needs compio.splice_read"));

        conf.splice_read = true;
        conf.validate().unwrap();
    }
}
