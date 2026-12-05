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

bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct RenameFlags: u32 {
        /// Do not replace target if it exists (RENAME_NOREPLACE)
        const NO_REPLACE = 1 << 0;

        /// Exchange source and destination (RENAME_EXCHANGE)
        const EXCHANGE = 1 << 1;

        /// Create whiteout (not supported)
        const WHITEOUT = 1 << 2;

        /// Reserved for future use
        const _RESERVED1 = 1 << 3;

        /// Reserved for future use
        const _RESERVED2 = 1 << 4;

        /// Restore from trash (internal use)
        const RESTORE = 1 << 5;

        /// Move into trash (internal use). The rename itself records the
        /// original path and the journaled timestamp on the moved inode.
        const TRASH = 1 << 6;

        /// Stage a permanent delete under the purge area (internal use). The
        /// source parent keeps an already-expired mtime, as a direct delete
        /// does, so staging cannot postpone the parent's TTL cleanup.
        const PURGE = 1 << 7;
    }
}

impl RenameFlags {
    pub fn new(value: u32) -> Self {
        RenameFlags::from_bits_truncate(value)
    }

    pub fn value(&self) -> u32 {
        self.bits()
    }

    pub fn no_replace(&self) -> bool {
        self.contains(RenameFlags::NO_REPLACE)
    }

    pub fn exchange(&self) -> bool {
        self.contains(RenameFlags::EXCHANGE)
    }

    pub fn whiteout(&self) -> bool {
        self.contains(RenameFlags::WHITEOUT)
    }

    pub fn restore(&self) -> bool {
        self.contains(RenameFlags::RESTORE)
    }

    pub fn trash(&self) -> bool {
        self.contains(RenameFlags::TRASH)
    }

    pub fn purge(&self) -> bool {
        self.contains(RenameFlags::PURGE)
    }

    /// Flags that only the master may set on a rename. Client RPCs carrying
    /// them are rejected so the internal move semantics cannot be forged.
    pub fn internal_mask() -> RenameFlags {
        RenameFlags::RESTORE | RenameFlags::TRASH | RenameFlags::PURGE
    }

    pub fn exchange_mode(&self) -> bool {
        *self == RenameFlags::EXCHANGE
    }
}

#[cfg(test)]
mod tests {
    use super::RenameFlags;

    #[test]
    fn bit_values_are_pinned() {
        assert_eq!(RenameFlags::NO_REPLACE.bits(), 1 << 0);
        assert_eq!(RenameFlags::EXCHANGE.bits(), 1 << 1);
        assert_eq!(RenameFlags::WHITEOUT.bits(), 1 << 2);
        assert_eq!(RenameFlags::_RESERVED1.bits(), 1 << 3);
        assert_eq!(RenameFlags::_RESERVED2.bits(), 1 << 4);
        assert_eq!(RenameFlags::RESTORE.bits(), 1 << 5);
        assert_eq!(RenameFlags::TRASH.bits(), 1 << 6);
        assert_eq!(RenameFlags::PURGE.bits(), 1 << 7);

        assert_eq!(RenameFlags::NO_REPLACE.value(), 1 << 0);
        assert_eq!(RenameFlags::EXCHANGE.value(), 1 << 1);
        assert_eq!(RenameFlags::WHITEOUT.value(), 1 << 2);
        assert_eq!(RenameFlags::_RESERVED1.value(), 1 << 3);
        assert_eq!(RenameFlags::_RESERVED2.value(), 1 << 4);
        assert_eq!(RenameFlags::RESTORE.value(), 1 << 5);
        assert_eq!(RenameFlags::TRASH.value(), 1 << 6);
        assert_eq!(RenameFlags::PURGE.value(), 1 << 7);
    }

    #[test]
    fn predicates_match_flags() {
        let empty = RenameFlags::empty();
        assert!(!empty.no_replace());
        assert!(!empty.exchange());
        assert!(!empty.whiteout());
        assert!(!empty.restore());
        assert!(!empty.trash());
        assert!(!empty.purge());

        let cases = [
            (
                RenameFlags::NO_REPLACE,
                true,
                false,
                false,
                false,
                false,
                false,
            ),
            (
                RenameFlags::EXCHANGE,
                false,
                true,
                false,
                false,
                false,
                false,
            ),
            (
                RenameFlags::WHITEOUT,
                false,
                false,
                true,
                false,
                false,
                false,
            ),
            (
                RenameFlags::RESTORE,
                false,
                false,
                false,
                true,
                false,
                false,
            ),
            (RenameFlags::TRASH, false, false, false, false, true, false),
            (RenameFlags::PURGE, false, false, false, false, false, true),
            (
                RenameFlags::NO_REPLACE | RenameFlags::TRASH,
                true,
                false,
                false,
                false,
                true,
                false,
            ),
            (
                RenameFlags::RESTORE | RenameFlags::PURGE,
                false,
                false,
                false,
                true,
                false,
                true,
            ),
            (RenameFlags::all(), true, true, true, true, true, true),
        ];

        for (flags, no_replace, exchange, whiteout, restore, trash, purge) in cases {
            assert_eq!(flags.no_replace(), no_replace, "no_replace for {flags:?}");
            assert_eq!(flags.exchange(), exchange, "exchange for {flags:?}");
            assert_eq!(flags.whiteout(), whiteout, "whiteout for {flags:?}");
            assert_eq!(flags.restore(), restore, "restore for {flags:?}");
            assert_eq!(flags.trash(), trash, "trash for {flags:?}");
            assert_eq!(flags.purge(), purge, "purge for {flags:?}");
        }
    }

    #[test]
    fn internal_mask_equals_restore_trash_purge() {
        let mask = RenameFlags::internal_mask();
        assert_eq!(
            mask,
            RenameFlags::RESTORE | RenameFlags::TRASH | RenameFlags::PURGE
        );
        assert_eq!(mask.value(), (1 << 5) | (1 << 6) | (1 << 7));
        assert!(!mask.intersects(
            RenameFlags::NO_REPLACE
                | RenameFlags::EXCHANGE
                | RenameFlags::WHITEOUT
                | RenameFlags::_RESERVED1
                | RenameFlags::_RESERVED2
        ));
    }

    #[test]
    fn exchange_mode_only_when_exchange_is_sole_bit() {
        assert!(RenameFlags::EXCHANGE.exchange_mode());
        assert!(!RenameFlags::empty().exchange_mode());
        assert!(!(RenameFlags::EXCHANGE | RenameFlags::NO_REPLACE).exchange_mode());
        assert!(!(RenameFlags::EXCHANGE | RenameFlags::WHITEOUT).exchange_mode());
        assert!(!(RenameFlags::EXCHANGE | RenameFlags::TRASH).exchange_mode());
        assert!(!(RenameFlags::EXCHANGE | RenameFlags::_RESERVED1).exchange_mode());
        assert!(!RenameFlags::NO_REPLACE.exchange_mode());
        assert!(!RenameFlags::all().exchange_mode());
    }

    #[test]
    fn new_drops_unknown_bits() {
        for unknown in [1 << 8, 0xFFFF_FF00, 0x8000_0000, !RenameFlags::all().bits()] {
            let parsed = RenameFlags::new(unknown);
            assert_eq!(parsed, RenameFlags::empty(), "unknown={unknown:#x}");
            assert_eq!(parsed.value(), 0);
        }

        let known = RenameFlags::NO_REPLACE | RenameFlags::PURGE;
        assert_eq!(RenameFlags::new(known.bits() | 0xFFFF_FF00), known);
        assert_eq!(RenameFlags::new(u32::MAX), RenameFlags::all());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn matches_linux_libc_constants() {
        assert_eq!(RenameFlags::NO_REPLACE.bits(), libc::RENAME_NOREPLACE);
        assert_eq!(RenameFlags::EXCHANGE.bits(), libc::RENAME_EXCHANGE);
        assert_eq!(RenameFlags::WHITEOUT.bits(), libc::RENAME_WHITEOUT);
    }
}
