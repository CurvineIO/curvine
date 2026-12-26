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

use curvine_error::FsError;
use curvine_io::IOError;
use std::io;

#[derive(Debug, thiserror::Error)]
pub enum RdmaError {
    #[error("rdma is not supported here: {0}")]
    Unsupported(String),

    #[error("invalid rdma configuration: {0}")]
    InvalidConfig(String),

    #[error("rdma memory error: {0}")]
    Memory(String),

    #[error("rdma permission denied: {0}")]
    PermissionDenied(String),

    #[error("rdma endpoint is not connected")]
    NotConnected,

    #[error("rdma operation queue is full")]
    QueueFull,

    #[error("rdma operation timed out")]
    Timeout,

    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl RdmaError {
    fn io_kind(&self) -> io::ErrorKind {
        match self {
            Self::Unsupported(_) => io::ErrorKind::Unsupported,
            Self::InvalidConfig(_) => io::ErrorKind::InvalidInput,
            Self::Memory(_) => io::ErrorKind::OutOfMemory,
            Self::PermissionDenied(_) => io::ErrorKind::PermissionDenied,
            Self::NotConnected => io::ErrorKind::NotConnected,
            Self::QueueFull => io::ErrorKind::WouldBlock,
            Self::Timeout => io::ErrorKind::TimedOut,
            Self::Io(_) => io::ErrorKind::Other,
        }
    }
}

impl From<RdmaError> for io::Error {
    fn from(value: RdmaError) -> Self {
        match value {
            RdmaError::Io(error) => error,
            other => io::Error::new(other.io_kind(), other.to_string()),
        }
    }
}

impl From<RdmaError> for IOError {
    fn from(value: RdmaError) -> Self {
        IOError::new(value.into())
    }
}

impl From<RdmaError> for FsError {
    fn from(value: RdmaError) -> Self {
        FsError::from(io::Error::from(value))
    }
}

pub type RdmaResult<T> = Result<T, RdmaError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_to_io_error() {
        let error: io::Error = RdmaError::Timeout.into();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);

        let error: io::Error = RdmaError::PermissionDenied("no write".to_string()).into();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);

        let source = io::Error::new(io::ErrorKind::ConnectionReset, "peer reset");
        let error: io::Error = RdmaError::Io(source).into();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    }

    #[test]
    fn converts_to_fs_error() {
        let error = FsError::from(RdmaError::Unsupported("no verbs".to_string()));
        assert!(matches!(
            error.kind(),
            curvine_error::ErrorKind::Unsupported
        ));

        let error = FsError::from(RdmaError::InvalidConfig("bad mtu".to_string()));
        assert!(matches!(
            error.kind(),
            curvine_error::ErrorKind::InvalidArgument
        ));

        let error = FsError::from(RdmaError::NotConnected);
        assert!(matches!(error.kind(), curvine_error::ErrorKind::IO));
        assert!(error.to_string().contains("not connected"));
    }

    #[test]
    fn converts_to_io_error_wrapper() {
        let error: IOError = RdmaError::QueueFull.into();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    }
}
