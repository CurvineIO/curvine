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

use crate::{RdmaError, RdmaResult};

/// Memory access permissions requested when registering a region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Access(u32);

impl Access {
    pub const LOCAL_WRITE: u32 = 1 << 0;
    pub const REMOTE_WRITE: u32 = 1 << 1;
    pub const REMOTE_READ: u32 = 1 << 2;

    pub const fn none() -> Self {
        Self(0)
    }

    pub const fn data_plane() -> Self {
        Self(Self::LOCAL_WRITE | Self::REMOTE_WRITE | Self::REMOTE_READ)
    }

    pub fn from_bits(bits: u32) -> RdmaResult<Self> {
        const ALL: u32 = Access::LOCAL_WRITE | Access::REMOTE_WRITE | Access::REMOTE_READ;
        if bits & !ALL != 0 {
            return Err(RdmaError::InvalidConfig(format!(
                "unknown access bits: {bits:#x}"
            )));
        }
        Ok(Self(bits))
    }

    pub const fn contains(self, bit: u32) -> bool {
        (self.0 & bit) == bit
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contains_requires_all_requested_bits() {
        let combined = Access::data_plane();
        assert!(combined.contains(Access::LOCAL_WRITE));
        assert!(combined.contains(Access::REMOTE_WRITE | Access::REMOTE_READ));
        assert!(Access::none().contains(0));
        assert!(!Access::none().contains(Access::LOCAL_WRITE));
        assert!(!Access::none().contains(Access::LOCAL_WRITE | Access::REMOTE_READ));
    }

    #[test]
    fn from_bits_rejects_unknown_bits() {
        let access = Access::from_bits(Access::LOCAL_WRITE | Access::REMOTE_READ).unwrap();
        assert!(access.contains(Access::LOCAL_WRITE));
        assert!(!access.contains(Access::REMOTE_WRITE));
        assert!(matches!(
            Access::from_bits(1 << 7),
            Err(RdmaError::InvalidConfig(_))
        ));
    }
}
