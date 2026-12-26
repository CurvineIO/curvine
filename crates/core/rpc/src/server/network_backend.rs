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

use curvine_io::{IOError, IOResult};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// RPC network transport selected by server configuration.
///
/// Tokio is the default and the only transport this build can serve. Compio is
/// a Linux io_uring transport: the name is reserved here so configuration can
/// carry it, and [`NetworkBackend::validate`] rejects it until the server is
/// able to run it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NetworkBackend {
    #[default]
    Tokio,
    Compio,
}

impl NetworkBackend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tokio => "tokio",
            Self::Compio => "compio",
        }
    }

    /// Whether this build can serve connections on the transport.
    pub const fn compiled(self) -> bool {
        match self {
            Self::Tokio => true,
            Self::Compio => false,
        }
    }

    /// Fails before any socket is opened when the transport cannot be served.
    pub fn validate(self) -> IOResult<Self> {
        if self.compiled() {
            Ok(self)
        } else {
            Err(IOError::create(format!(
                "network backend {self} is not available in this build"
            )))
        }
    }
}

impl fmt::Display for NetworkBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for NetworkBackend {
    type Err = IOError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "tokio" => Ok(Self::Tokio),
            "compio" => Ok(Self::Compio),
            _ => Err(IOError::create(format!(
                "unknown network backend {value:?}; expected tokio or compio"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::NetworkBackend;

    #[test]
    fn names_round_trip_and_unknown_names_are_rejected() {
        for backend in [NetworkBackend::Tokio, NetworkBackend::Compio] {
            assert_eq!(backend.as_str().parse::<NetworkBackend>().unwrap(), backend);
            assert_eq!(backend.to_string(), backend.as_str());
        }
        assert!("reactor".parse::<NetworkBackend>().is_err());
        assert!("Tokio".parse::<NetworkBackend>().is_err());
    }

    #[test]
    fn tokio_is_the_default_and_always_available() {
        assert_eq!(NetworkBackend::default(), NetworkBackend::Tokio);
        assert_eq!(
            NetworkBackend::Tokio.validate().unwrap(),
            NetworkBackend::Tokio
        );
    }

    #[test]
    fn unavailable_compio_fails_before_io() {
        assert_eq!(
            NetworkBackend::Compio.validate().is_ok(),
            NetworkBackend::Compio.compiled()
        );
        assert!(!NetworkBackend::Compio.compiled());
    }
}
