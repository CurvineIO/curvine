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

//! RDMA error taxonomy distinguishing startup fallback, protocol rejection,
//! cancellation, and fatal QP failures.

/// Result alias for operations in `curvine-rdma`.
pub type RdmaResult<T> = Result<T, RdmaError>;

/// Errors surfaced by RDMA backends, handshake codecs, memory pools, and endpoints.
#[derive(Debug, thiserror::Error)]
pub enum RdmaError {
    /// Missing `libibverbs` / `libfabric` library or no usable HCA during probe/startup.
    #[error("rdma library or device unavailable: {0}")]
    NoDevice(String),

    /// Insufficient `RLIMIT_MEMLOCK` preventing page pinning / MR registration.
    #[error("insufficient memlock rlimit: {0}")]
    MemlockInsufficient(String),

    /// Handshake version, CRC32C, or subnet mismatch.
    #[error("handshake rejected: {0}")]
    HandshakeRejected(String),

    /// Remote token failed alignment, bounds, or nonce validation before any DMA.
    #[error("invalid remote token: {0}")]
    InvalidToken(String),

    /// Fatal QP completion or transport error (`RetryExceeded`, `RnrExc`, `LocalProt`, etc.).
    #[error("qp fatal error: {0}")]
    QpFatal(String),

    /// In-flight operation cancelled or timed out.
    #[error("operation cancelled or timed out")]
    Cancelled,

    /// Memory region or completion slot pool temporarily exhausted.
    #[error("pool exhausted")]
    PoolExhausted,

    /// Underlying OS/socket I/O failure.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

impl RdmaError {
    /// Returns `true` only for startup, resource, or handshake errors that happen *before* any
    /// payload reaches remote memory or modifies remote state, making transparent pre-transfer
    /// TCP fallback safe without progress reconciliation.
    pub fn is_pre_transfer_fallback_eligible(&self) -> bool {
        matches!(
            self,
            Self::NoDevice(_) | Self::MemlockInsufficient(_) | Self::HandshakeRejected(_)
        )
    }

    /// Returns `true` when an in-flight failure leaves remote write progress uncertain and
    /// requires RPC progress reconciliation (`QueryWriteProgress` / tail resume) before any retry.
    pub fn requires_progress_reconciliation(&self) -> bool {
        matches!(self, Self::QpFatal(_) | Self::Cancelled | Self::Io(_))
    }

    /// Returns `true` when the error represents a definite pre-submission rejection with zero
    /// outstanding local or remote DMA activity touching MR buffers.
    ///
    /// Note that [`Self::InvalidToken`] is intentionally excluded because remote bounds/key
    /// rejection (for example `STATUS_INVALID_TOKEN` on `TcpRmaBackend`) can occur after local
    /// payload reads or wire transmission have started.
    pub fn is_pre_submission_quiescent(&self) -> bool {
        matches!(
            self,
            Self::PoolExhausted
                | Self::NoDevice(_)
                | Self::MemlockInsufficient(_)
                | Self::HandshakeRejected(_)
        )
    }

    /// Returns `true` if the error indicates the endpoint/QP must be quarantined and retired.
    pub fn is_qp_fatal(&self) -> bool {
        matches!(self, Self::QpFatal(_) | Self::Cancelled | Self::Io(_))
    }

    /// Clones error metadata without requiring `std::io::Error: Clone`.
    pub fn clone_summary(&self) -> Self {
        match self {
            Self::NoDevice(s) => Self::NoDevice(s.clone()),
            Self::MemlockInsufficient(s) => Self::MemlockInsufficient(s.clone()),
            Self::HandshakeRejected(s) => Self::HandshakeRejected(s.clone()),
            Self::InvalidToken(s) => Self::InvalidToken(s.clone()),
            Self::QpFatal(s) => Self::QpFatal(s.clone()),
            Self::Cancelled => Self::Cancelled,
            Self::PoolExhausted => Self::PoolExhausted,
            Self::Io(e) => Self::Io(std::io::Error::new(e.kind(), e.to_string())),
        }
    }
}
