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

use bitflags::bitflags;
use serde::{Deserialize, Serialize};

bitflags! {
    /// Open file flags (equivalent to Go's syscall.O_* flags)
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
    pub struct OpenFlags: u32 {
        // Access mode flags (must specify one)
        /// Read-only mode
        const RDONLY = 0x0000;

        /// Write-only mode
        const WRONLY = 0x0001;

        /// Read-write mode
        const RDWR = 0x0002;

        /// Access mode mask (O_ACCMODE)
        const ACCMODE = 0x0003;

        // File creation and status flags
        /// Create file if it doesn't exist
        const CREAT = 0x0040;

        /// Exclusive creation (fail if file exists)
        const EXCL = 0x0080;

        /// Truncate file to zero length
        const TRUNC = 0x0200;

        /// Append mode (write at end of file)
        const APPEND = 0x0400;

    }
}

impl OpenFlags {
    pub fn new(value: u32) -> Self {
        Self::from_bits_truncate(value)
    }
    pub fn access_mode(&self) -> OpenFlags {
        *self & OpenFlags::ACCMODE
    }

    pub fn read_only(&self) -> bool {
        self.access_mode() == OpenFlags::RDONLY
    }

    pub fn write_only(&self) -> bool {
        self.access_mode() == OpenFlags::WRONLY
    }

    pub fn read_write(&self) -> bool {
        self.access_mode() == OpenFlags::RDWR
    }

    pub fn write(&self) -> bool {
        let mode = self.access_mode();
        mode == OpenFlags::WRONLY || mode == OpenFlags::RDWR
    }

    pub fn read(&self) -> bool {
        let mode = self.access_mode();
        mode == OpenFlags::RDONLY || mode == OpenFlags::RDWR
    }

    pub fn append(&self) -> bool {
        self.contains(OpenFlags::APPEND)
    }

    pub fn create(&self) -> bool {
        self.contains(OpenFlags::CREAT)
    }

    pub fn truncate(&self) -> bool {
        self.contains(OpenFlags::TRUNC)
    }

    pub fn overwrite(&self) -> bool {
        self.truncate()
    }

    pub fn exclusive(&self) -> bool {
        self.contains(OpenFlags::EXCL)
    }

    pub fn set_read_only(self) -> Self {
        let other_flags = self.bits() & !OpenFlags::ACCMODE.bits();
        Self::from_bits_truncate(other_flags | OpenFlags::RDONLY.bits())
    }

    pub fn set_write_only(self) -> Self {
        let other_flags = self.bits() & !OpenFlags::ACCMODE.bits();
        Self::from_bits_truncate(other_flags | OpenFlags::WRONLY.bits())
    }

    pub fn set_read_write(self) -> Self {
        let other_flags = self.bits() & !OpenFlags::ACCMODE.bits();
        Self::from_bits_truncate(other_flags | OpenFlags::RDWR.bits())
    }

    pub fn set_append(mut self, enable: bool) -> Self {
        self.set(OpenFlags::APPEND, enable);
        self
    }

    pub fn set_create(mut self, enable: bool) -> Self {
        self.set(OpenFlags::CREAT, enable);
        self
    }

    pub fn set_truncate(mut self, enable: bool) -> Self {
        self.set(OpenFlags::TRUNC, enable);
        self
    }

    pub fn set_overwrite(mut self, enable: bool) -> Self {
        self.set(OpenFlags::TRUNC, enable);
        self
    }

    pub fn set_exclusive(mut self, enable: bool) -> Self {
        self.set(OpenFlags::EXCL, enable);
        self
    }

    pub fn new_read_only() -> Self {
        OpenFlags::RDONLY
    }

    pub fn new_write_only() -> Self {
        OpenFlags::WRONLY
    }

    pub fn new_read_write() -> Self {
        OpenFlags::RDWR
    }

    pub fn new_append() -> Self {
        Self::new_write_only().set_append(true)
    }

    pub fn new_create() -> Self {
        Self::new_write_only().set_create(true)
    }

    pub fn value(self) -> u32 {
        self.bits()
    }

    pub fn access_mark(&self) -> String {
        let mut mark = String::with_capacity(5);

        match self.access_mode() {
            OpenFlags::RDONLY => mark.push('R'),
            OpenFlags::WRONLY => mark.push('W'),
            OpenFlags::RDWR => mark.push_str("RW"),
            _ => mark.push('N'),
        }

        if self.create() {
            mark.push('C');
        }

        if self.append() {
            mark.push('A');
        } else if self.truncate() {
            mark.push('T');
        }

        mark
    }
}

#[cfg(test)]
mod tests {
    use super::OpenFlags;

    #[test]
    fn bit_values_are_pinned() {
        assert_eq!(OpenFlags::RDONLY.bits(), 0x0000);
        assert_eq!(OpenFlags::WRONLY.bits(), 0x0001);
        assert_eq!(OpenFlags::RDWR.bits(), 0x0002);
        assert_eq!(OpenFlags::ACCMODE.bits(), 0x0003);
        assert_eq!(OpenFlags::CREAT.bits(), 0x0040);
        assert_eq!(OpenFlags::EXCL.bits(), 0x0080);
        assert_eq!(OpenFlags::TRUNC.bits(), 0x0200);
        assert_eq!(OpenFlags::APPEND.bits(), 0x0400);

        assert_eq!(OpenFlags::RDONLY.value(), 0x0000);
        assert_eq!(OpenFlags::WRONLY.value(), 0x0001);
        assert_eq!(OpenFlags::RDWR.value(), 0x0002);
        assert_eq!(OpenFlags::ACCMODE.value(), 0x0003);
        assert_eq!(OpenFlags::CREAT.value(), 0x0040);
        assert_eq!(OpenFlags::EXCL.value(), 0x0080);
        assert_eq!(OpenFlags::TRUNC.value(), 0x0200);
        assert_eq!(OpenFlags::APPEND.value(), 0x0400);
    }

    #[test]
    fn access_mode_and_read_write_predicates() {
        let cases = [
            (
                OpenFlags::RDONLY,
                OpenFlags::RDONLY,
                true,
                false,
                false,
                true,
                false,
            ),
            (
                OpenFlags::WRONLY,
                OpenFlags::WRONLY,
                false,
                true,
                false,
                false,
                true,
            ),
            (
                OpenFlags::RDWR,
                OpenFlags::RDWR,
                false,
                false,
                true,
                true,
                true,
            ),
            (
                OpenFlags::ACCMODE,
                OpenFlags::ACCMODE,
                false,
                false,
                false,
                false,
                false,
            ),
            (
                OpenFlags::WRONLY | OpenFlags::CREAT | OpenFlags::APPEND,
                OpenFlags::WRONLY,
                false,
                true,
                false,
                false,
                true,
            ),
            (
                OpenFlags::RDONLY | OpenFlags::EXCL | OpenFlags::TRUNC,
                OpenFlags::RDONLY,
                true,
                false,
                false,
                true,
                false,
            ),
            (
                OpenFlags::RDWR | OpenFlags::CREAT | OpenFlags::TRUNC,
                OpenFlags::RDWR,
                false,
                false,
                true,
                true,
                true,
            ),
        ];

        for (flags, expected_mode, is_ro, is_wo, is_rw, can_read, can_write) in cases {
            assert_eq!(flags.access_mode(), expected_mode, "flags={flags:?}");
            assert_eq!(flags.read_only(), is_ro, "read_only for {flags:?}");
            assert_eq!(flags.write_only(), is_wo, "write_only for {flags:?}");
            assert_eq!(flags.read_write(), is_rw, "read_write for {flags:?}");
            assert_eq!(flags.read(), can_read, "read for {flags:?}");
            assert_eq!(flags.write(), can_write, "write for {flags:?}");
        }
    }

    #[test]
    fn set_status_flags_toggle_single_bit_without_disturbing_others() {
        let all_status = OpenFlags::RDWR
            | OpenFlags::CREAT
            | OpenFlags::EXCL
            | OpenFlags::TRUNC
            | OpenFlags::APPEND;

        let f = OpenFlags::RDWR.set_create(true);
        assert_eq!(f, OpenFlags::RDWR | OpenFlags::CREAT);
        assert!(f.create());
        assert!(!f.exclusive() && !f.truncate() && !f.append());
        assert_eq!(f.set_create(false), OpenFlags::RDWR);
        assert_eq!(all_status.set_create(false), all_status & !OpenFlags::CREAT);
        assert_eq!(all_status.set_create(false).set_create(true), all_status);

        let f = OpenFlags::RDWR.set_exclusive(true);
        assert_eq!(f, OpenFlags::RDWR | OpenFlags::EXCL);
        assert!(f.exclusive());
        assert!(!f.create() && !f.truncate() && !f.append());
        assert_eq!(f.set_exclusive(false), OpenFlags::RDWR);
        assert_eq!(
            all_status.set_exclusive(false),
            all_status & !OpenFlags::EXCL
        );
        assert_eq!(
            all_status.set_exclusive(false).set_exclusive(true),
            all_status
        );

        let f = OpenFlags::RDWR.set_truncate(true);
        assert_eq!(f, OpenFlags::RDWR | OpenFlags::TRUNC);
        assert!(f.truncate());
        assert!(!f.create() && !f.exclusive() && !f.append());
        assert_eq!(f.set_truncate(false), OpenFlags::RDWR);
        assert_eq!(
            all_status.set_truncate(false),
            all_status & !OpenFlags::TRUNC
        );
        assert_eq!(
            all_status.set_truncate(false).set_truncate(true),
            all_status
        );

        let f = OpenFlags::RDWR.set_overwrite(true);
        assert_eq!(f, OpenFlags::RDWR | OpenFlags::TRUNC);
        assert!(f.overwrite() && f.truncate());
        assert!(!f.create() && !f.exclusive() && !f.append());
        assert_eq!(f.set_overwrite(false), OpenFlags::RDWR);
        assert_eq!(
            all_status.set_overwrite(false),
            all_status & !OpenFlags::TRUNC
        );
        assert_eq!(
            all_status.set_overwrite(false).set_overwrite(true),
            all_status
        );

        let f = OpenFlags::RDWR.set_append(true);
        assert_eq!(f, OpenFlags::RDWR | OpenFlags::APPEND);
        assert!(f.append());
        assert!(!f.create() && !f.exclusive() && !f.truncate());
        assert_eq!(f.set_append(false), OpenFlags::RDWR);
        assert_eq!(
            all_status.set_append(false),
            all_status & !OpenFlags::APPEND
        );
        assert_eq!(all_status.set_append(false).set_append(true), all_status);
    }

    #[test]
    fn overwrite_matches_truncate() {
        for flags in [
            OpenFlags::RDONLY,
            OpenFlags::WRONLY | OpenFlags::CREAT,
            OpenFlags::WRONLY | OpenFlags::TRUNC,
            OpenFlags::RDWR | OpenFlags::TRUNC | OpenFlags::APPEND,
        ] {
            assert_eq!(flags.overwrite(), flags.truncate(), "flags={flags:?}");
        }

        let enabled = OpenFlags::WRONLY.set_overwrite(true);
        assert!(enabled.overwrite());
        assert!(enabled.truncate());
        assert_eq!(enabled, OpenFlags::WRONLY.set_truncate(true));

        let disabled = enabled.set_overwrite(false);
        assert!(!disabled.overwrite());
        assert!(!disabled.truncate());
        assert_eq!(disabled, OpenFlags::WRONLY);
    }

    #[test]
    fn set_access_mode_replaces_only_access_mode() {
        let extras = OpenFlags::CREAT | OpenFlags::EXCL | OpenFlags::TRUNC | OpenFlags::APPEND;

        for base_mode in [
            OpenFlags::RDONLY,
            OpenFlags::WRONLY,
            OpenFlags::RDWR,
            OpenFlags::ACCMODE,
        ] {
            let flags = base_mode | extras;
            assert_eq!(flags.set_read_only(), OpenFlags::RDONLY | extras);
            assert_eq!(flags.set_write_only(), OpenFlags::WRONLY | extras);
            assert_eq!(flags.set_read_write(), OpenFlags::RDWR | extras);
        }
    }

    #[test]
    fn mode_and_flag_constructors() {
        assert_eq!(OpenFlags::new_read_only(), OpenFlags::RDONLY);
        assert_eq!(OpenFlags::new_write_only(), OpenFlags::WRONLY);
        assert_eq!(OpenFlags::new_read_write(), OpenFlags::RDWR);

        let append = OpenFlags::new_append();
        assert_eq!(append, OpenFlags::WRONLY | OpenFlags::APPEND);
        assert!(append.write_only());
        assert!(append.append());
        assert!(!append.create() && !append.truncate());

        let create = OpenFlags::new_create();
        assert_eq!(create, OpenFlags::WRONLY | OpenFlags::CREAT);
        assert!(create.write_only());
        assert!(create.create());
        assert!(!create.append() && !create.truncate());
    }

    #[test]
    fn new_drops_unknown_bits() {
        for unknown in [0x0004, 0x0100, 0x8000_0000, !OpenFlags::all().bits()] {
            let parsed = OpenFlags::new(unknown);
            assert_eq!(parsed, OpenFlags::RDONLY, "unknown={unknown:#x}");
            assert_eq!(parsed.bits(), 0);
        }

        let known = OpenFlags::RDWR | OpenFlags::CREAT | OpenFlags::APPEND;
        assert_eq!(OpenFlags::new(known.bits() | 0xFFFF_F000 | 0x0004), known);
        assert_eq!(OpenFlags::new(u32::MAX), OpenFlags::all());
    }

    #[test]
    fn access_mark_formats_flags_and_prefers_append_over_truncate() {
        assert_eq!(OpenFlags::RDONLY.access_mark(), "R");
        assert_eq!(OpenFlags::WRONLY.access_mark(), "W");
        assert_eq!(OpenFlags::RDWR.access_mark(), "RW");
        assert_eq!(OpenFlags::ACCMODE.access_mark(), "N");

        assert_eq!((OpenFlags::WRONLY | OpenFlags::CREAT).access_mark(), "WC");
        assert_eq!((OpenFlags::WRONLY | OpenFlags::APPEND).access_mark(), "WA");
        assert_eq!((OpenFlags::WRONLY | OpenFlags::TRUNC).access_mark(), "WT");
        assert_eq!(
            (OpenFlags::WRONLY | OpenFlags::CREAT | OpenFlags::APPEND).access_mark(),
            "WCA"
        );
        assert_eq!(
            (OpenFlags::WRONLY | OpenFlags::CREAT | OpenFlags::TRUNC).access_mark(),
            "WCT"
        );
        assert_eq!(
            (OpenFlags::WRONLY | OpenFlags::CREAT | OpenFlags::APPEND | OpenFlags::TRUNC)
                .access_mark(),
            "WCA"
        );
        assert_eq!(
            (OpenFlags::WRONLY | OpenFlags::APPEND | OpenFlags::TRUNC).access_mark(),
            "WA"
        );
        assert_eq!(
            (OpenFlags::RDWR | OpenFlags::CREAT | OpenFlags::TRUNC).access_mark(),
            "RWCT"
        );
        assert_eq!((OpenFlags::WRONLY | OpenFlags::EXCL).access_mark(), "W");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn matches_linux_libc_constants() {
        assert_eq!(OpenFlags::RDONLY.bits(), libc::O_RDONLY as u32);
        assert_eq!(OpenFlags::WRONLY.bits(), libc::O_WRONLY as u32);
        assert_eq!(OpenFlags::RDWR.bits(), libc::O_RDWR as u32);
        #[cfg(target_env = "gnu")]
        assert_eq!(OpenFlags::ACCMODE.bits(), libc::O_ACCMODE as u32);
        assert_eq!(OpenFlags::CREAT.bits(), libc::O_CREAT as u32);
        assert_eq!(OpenFlags::EXCL.bits(), libc::O_EXCL as u32);
        assert_eq!(OpenFlags::TRUNC.bits(), libc::O_TRUNC as u32);
        assert_eq!(OpenFlags::APPEND.bits(), libc::O_APPEND as u32);
    }
}
