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
    /// Submission queue entries of each shard's ring.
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
        // The ring is not clamped, so a larger value would fail at shard start.
        if self.ring_capacity > MAX_RING_CAPACITY {
            return err_box!("compio.ring_capacity must be at most {}", MAX_RING_CAPACITY);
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
    fn ring_capacity_stays_within_the_kernel_limit() {
        let mut conf = CompioConf {
            ring_capacity: MAX_RING_CAPACITY,
            ..Default::default()
        };
        conf.validate().unwrap();

        conf.ring_capacity = MAX_RING_CAPACITY + 1;
        assert!(error(&conf).contains("compio.ring_capacity"));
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
}
