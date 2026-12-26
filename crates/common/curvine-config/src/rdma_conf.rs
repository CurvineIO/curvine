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

use curvine_core_error::{err_box, CommonResult};
use curvine_runtime::common::ByteUnit;
use serde::{Deserialize, Serialize};

pub const RDMA_PAGE_ALIGN: usize = 4096;
pub const RDMA_MAX_CHUNK_BYTES: usize = 16 * 1024 * 1024;
pub const RDMA_SLAB_ALIGN: usize = 2 * 1024 * 1024;
pub const RDMA_MIN_INFLIGHT: usize = 1;
pub const RDMA_MAX_INFLIGHT: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RdmaBackendKind {
    Auto,
    Verbs,
    Libfabric,
    TcpRma,
}

impl RdmaBackendKind {
    pub fn parse(raw: &str) -> CommonResult<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "verbs" => Ok(Self::Verbs),
            "libfabric" => Ok(Self::Libfabric),
            "tcp-rma" => Ok(Self::TcpRma),
            other => err_box!(
                "invalid rdma.backend '{}', expected one of: auto, verbs, libfabric, tcp-rma",
                other
            ),
        }
    }

    pub fn wire_name(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Verbs => "verbs",
            Self::Libfabric => "libfabric",
            Self::TcpRma => "tcp-rma",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RdmaPollMode {
    Adaptive,
    Event,
    Busy,
}

impl RdmaPollMode {
    pub fn parse(raw: &str) -> CommonResult<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "adaptive" => Ok(Self::Adaptive),
            "event" => Ok(Self::Event),
            "busy" => Ok(Self::Busy),
            other => err_box!(
                "invalid rdma.poll_mode '{}', expected one of: adaptive, event, busy",
                other
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RdmaFallbackPolicy {
    Tcp,
    Fail,
}

impl RdmaFallbackPolicy {
    pub fn parse(raw: &str) -> CommonResult<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "tcp" => Ok(Self::Tcp),
            "fail" => Ok(Self::Fail),
            other => err_box!(
                "invalid rdma.fallback '{}', expected one of: tcp, fail",
                other
            ),
        }
    }
}

fn parse_byte_size(section: &str, key: &str, raw: &str) -> CommonResult<usize> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || !trimmed.as_bytes()[0].is_ascii_digit()
        || trimmed.contains(['-', '+', 'e', 'E'])
    {
        return err_box!("{}.{}: invalid unsigned byte size '{}'", section, key, raw);
    }
    let bytes = match ByteUnit::from_str(trimmed) {
        Ok(unit) => unit.as_byte(),
        Err(e) => return err_box!("{}.{}: {}", section, key, e),
    };
    if bytes > i64::MAX as u64 {
        return err_box!("{}.{} overflows byte limit: '{}'", section, key, raw);
    }
    match usize::try_from(bytes) {
        Ok(v) => Ok(v),
        Err(_) => err_box!("{}.{} overflows usize", section, key),
    }
}

struct CommonRdmaFields<'a> {
    section: &'static str,
    backend: &'a str,
    chunk_size: &'a str,
    mr_pool: &'a str,
    max_inflight: usize,
    poll_mode: &'a str,
    fallback: &'a str,
}

fn validate_common_fields(fields: CommonRdmaFields<'_>) -> CommonResult<()> {
    let section = fields.section;
    if let Err(e) = RdmaBackendKind::parse(fields.backend) {
        return err_box!("{}: {}", section, e);
    }
    if let Err(e) = RdmaPollMode::parse(fields.poll_mode) {
        return err_box!("{}: {}", section, e);
    }
    if let Err(e) = RdmaFallbackPolicy::parse(fields.fallback) {
        return err_box!("{}: {}", section, e);
    }

    if !(RDMA_MIN_INFLIGHT..=RDMA_MAX_INFLIGHT).contains(&fields.max_inflight) {
        return err_box!(
            "{}.max_inflight must be in {}..={}, got {}",
            section,
            RDMA_MIN_INFLIGHT,
            RDMA_MAX_INFLIGHT,
            fields.max_inflight
        );
    }

    let chunk_bytes = parse_byte_size(section, "chunk_size", fields.chunk_size)?;
    if chunk_bytes == 0 || chunk_bytes % RDMA_PAGE_ALIGN != 0 || chunk_bytes > RDMA_MAX_CHUNK_BYTES
    {
        return err_box!(
            "{}.chunk_size must be a non-zero multiple of {} bytes and <= {}, got {}",
            section,
            RDMA_PAGE_ALIGN,
            RDMA_MAX_CHUNK_BYTES,
            chunk_bytes
        );
    }

    let pool_bytes = parse_byte_size(section, "mr_pool", fields.mr_pool)?;
    if pool_bytes == 0 || pool_bytes % RDMA_SLAB_ALIGN != 0 {
        return err_box!(
            "{}.mr_pool must be a non-zero multiple of {} bytes (2 MiB), got {}",
            section,
            RDMA_SLAB_ALIGN,
            pool_bytes
        );
    }

    let Some(min_pool_bytes) = chunk_bytes
        .checked_mul(fields.max_inflight)
        .and_then(|v| v.checked_mul(2))
    else {
        return err_box!("{}.chunk_size * max_inflight * 2 overflows usize", section);
    };
    if pool_bytes < min_pool_bytes {
        return err_box!(
            "{}.mr_pool ({} bytes) must be >= chunk_size * max_inflight * 2 ({} bytes)",
            section,
            pool_bytes,
            min_pool_bytes
        );
    }

    Ok(())
}

/// Client-side RDMA data-plane settings (`[client.rdma]`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct RdmaClientConf {
    pub enabled: bool,
    pub backend: String,
    pub chunk_size: String,
    pub mr_pool: String,
    pub hugepage: bool,
    pub max_inflight: usize,
    pub small_io_read: String,
    pub small_io_write: String,
    pub poll_mode: String,
    pub spin_grace_us: u64,
    pub fallback: String,
    pub allow_foreign_subnet: bool,
}

impl Default for RdmaClientConf {
    fn default() -> Self {
        Self {
            enabled: false,
            backend: "auto".to_string(),
            chunk_size: "4MB".to_string(),
            mr_pool: "256MB".to_string(),
            hugepage: true,
            max_inflight: 8,
            small_io_read: "32KB".to_string(),
            small_io_write: "256KB".to_string(),
            poll_mode: "adaptive".to_string(),
            spin_grace_us: 50,
            fallback: "tcp".to_string(),
            allow_foreign_subnet: false,
        }
    }
}

impl RdmaClientConf {
    pub fn validate(&self) -> CommonResult<()> {
        validate_common_fields(CommonRdmaFields {
            section: "client.rdma",
            backend: &self.backend,
            chunk_size: &self.chunk_size,
            mr_pool: &self.mr_pool,
            max_inflight: self.max_inflight,
            poll_mode: &self.poll_mode,
            fallback: &self.fallback,
        })?;
        let _ = self.small_io_read_bytes()?;
        let _ = self.small_io_write_bytes()?;
        Ok(())
    }

    pub fn backend_kind(&self) -> CommonResult<RdmaBackendKind> {
        RdmaBackendKind::parse(&self.backend)
    }

    pub fn poll_mode_kind(&self) -> CommonResult<RdmaPollMode> {
        RdmaPollMode::parse(&self.poll_mode)
    }

    pub fn fallback_policy(&self) -> CommonResult<RdmaFallbackPolicy> {
        RdmaFallbackPolicy::parse(&self.fallback)
    }

    pub fn chunk_size_bytes(&self) -> CommonResult<usize> {
        parse_byte_size("client.rdma", "chunk_size", &self.chunk_size)
    }

    pub fn mr_pool_bytes(&self) -> CommonResult<usize> {
        parse_byte_size("client.rdma", "mr_pool", &self.mr_pool)
    }

    pub fn small_io_read_bytes(&self) -> CommonResult<usize> {
        parse_byte_size("client.rdma", "small_io_read", &self.small_io_read)
    }

    pub fn small_io_write_bytes(&self) -> CommonResult<usize> {
        parse_byte_size("client.rdma", "small_io_write", &self.small_io_write)
    }

    /// Reject silent TCP fallback when RDMA is enabled with `fallback = "fail"`.
    pub fn ensure_tcp_fallback_allowed(&self) -> CommonResult<()> {
        ensure_tcp_fallback_allowed("client.rdma", self.enabled, &self.fallback)
    }
}

fn ensure_tcp_fallback_allowed(section: &str, enabled: bool, fallback: &str) -> CommonResult<()> {
    if enabled && RdmaFallbackPolicy::parse(fallback)? == RdmaFallbackPolicy::Fail {
        return err_box!(
            "{} is enabled with fallback=\"fail\", but RDMA transport is not available",
            section
        );
    }
    Ok(())
}

/// Worker-side RDMA data-plane settings (`[worker.rdma]`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct RdmaWorkerConf {
    pub enabled: bool,
    pub backend: String,
    pub chunk_size: String,
    pub mr_pool: String,
    pub hugepage: bool,
    pub max_inflight: usize,
    pub poll_mode: String,
    pub spin_grace_us: u64,
    pub fallback: String,
    pub allow_foreign_subnet: bool,
}

impl Default for RdmaWorkerConf {
    fn default() -> Self {
        Self {
            enabled: false,
            backend: "auto".to_string(),
            chunk_size: "4MB".to_string(),
            mr_pool: "1GB".to_string(),
            hugepage: true,
            max_inflight: 8,
            poll_mode: "adaptive".to_string(),
            spin_grace_us: 50,
            fallback: "tcp".to_string(),
            allow_foreign_subnet: false,
        }
    }
}

impl RdmaWorkerConf {
    pub fn validate(&self) -> CommonResult<()> {
        validate_common_fields(CommonRdmaFields {
            section: "worker.rdma",
            backend: &self.backend,
            chunk_size: &self.chunk_size,
            mr_pool: &self.mr_pool,
            max_inflight: self.max_inflight,
            poll_mode: &self.poll_mode,
            fallback: &self.fallback,
        })
    }

    pub fn backend_kind(&self) -> CommonResult<RdmaBackendKind> {
        RdmaBackendKind::parse(&self.backend)
    }

    pub fn poll_mode_kind(&self) -> CommonResult<RdmaPollMode> {
        RdmaPollMode::parse(&self.poll_mode)
    }

    pub fn fallback_policy(&self) -> CommonResult<RdmaFallbackPolicy> {
        RdmaFallbackPolicy::parse(&self.fallback)
    }

    pub fn chunk_size_bytes(&self) -> CommonResult<usize> {
        parse_byte_size("worker.rdma", "chunk_size", &self.chunk_size)
    }

    pub fn mr_pool_bytes(&self) -> CommonResult<usize> {
        parse_byte_size("worker.rdma", "mr_pool", &self.mr_pool)
    }

    /// Reject silent TCP fallback when RDMA is enabled with `fallback = "fail"`.
    pub fn ensure_tcp_fallback_allowed(&self) -> CommonResult<()> {
        ensure_tcp_fallback_allowed("worker.rdma", self.enabled, &self.fallback)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_validate_and_match_spec_recommendations() {
        let client = RdmaClientConf::default();
        client.validate().unwrap();
        assert!(!client.enabled);
        assert_eq!(client.backend_kind().unwrap(), RdmaBackendKind::Auto);
        assert_eq!(client.poll_mode_kind().unwrap(), RdmaPollMode::Adaptive);
        assert_eq!(client.fallback_policy().unwrap(), RdmaFallbackPolicy::Tcp);
        assert_eq!(client.chunk_size_bytes().unwrap(), 4 * 1024 * 1024);
        assert_eq!(client.mr_pool_bytes().unwrap(), 256 * 1024 * 1024);
        assert_eq!(client.small_io_read_bytes().unwrap(), 32 * 1024);
        assert_eq!(client.small_io_write_bytes().unwrap(), 256 * 1024);
        assert_eq!(client.max_inflight, 8);
        assert_eq!(client.spin_grace_us, 50);
        assert!(client.hugepage);

        let worker = RdmaWorkerConf::default();
        worker.validate().unwrap();
        assert!(!worker.enabled);
        assert_eq!(worker.mr_pool_bytes().unwrap(), 1024 * 1024 * 1024);
        assert!(!worker.allow_foreign_subnet);
    }

    #[test]
    fn rejects_invalid_chunk_alignment_size_and_pool_capacity() {
        let mut client = RdmaClientConf {
            chunk_size: "4097".to_string(),
            ..Default::default()
        };
        assert!(client
            .validate()
            .unwrap_err()
            .to_string()
            .contains("chunk_size"));

        client.chunk_size = "32MB".to_string();
        assert!(client
            .validate()
            .unwrap_err()
            .to_string()
            .contains("chunk_size"));

        client.chunk_size = "4MB".to_string();
        client.mr_pool = "257MB".to_string();
        assert!(client
            .validate()
            .unwrap_err()
            .to_string()
            .contains("mr_pool"));

        // 4MB * 8 * 2 = 64MB; 32MB is 2 MiB-aligned but below double-buffered inflight floor.
        client.mr_pool = "32MB".to_string();
        assert!(client
            .validate()
            .unwrap_err()
            .to_string()
            .contains("mr_pool"));

        let mut worker = RdmaWorkerConf {
            max_inflight: 0,
            ..Default::default()
        };
        assert!(worker
            .validate()
            .unwrap_err()
            .to_string()
            .contains("max_inflight"));

        worker.max_inflight = 65;
        assert!(worker
            .validate()
            .unwrap_err()
            .to_string()
            .contains("max_inflight"));

        worker.max_inflight = 8;
        worker.backend = "ucx".to_string();
        assert!(worker
            .validate()
            .unwrap_err()
            .to_string()
            .contains("backend"));

        worker.backend = "verbs".to_string();
        worker.poll_mode = "hybrid".to_string();
        assert!(worker
            .validate()
            .unwrap_err()
            .to_string()
            .contains("poll_mode"));

        worker.poll_mode = "busy".to_string();
        worker.fallback = "panic".to_string();
        assert!(worker
            .validate()
            .unwrap_err()
            .to_string()
            .contains("fallback"));
    }

    #[test]
    fn rejects_negative_and_overflow_byte_thresholds() {
        for bad in ["", "-1KB", "-1", "+4MB", "1e100GB", "1000000000PB", "fast"] {
            let read_conf = RdmaClientConf {
                small_io_read: bad.to_string(),
                ..Default::default()
            };
            assert!(
                read_conf.validate().is_err(),
                "small_io_read={bad:?} must fail"
            );

            let write_conf = RdmaClientConf {
                small_io_write: bad.to_string(),
                ..Default::default()
            };
            assert!(
                write_conf.validate().is_err(),
                "small_io_write={bad:?} must fail"
            );
        }
    }
}
