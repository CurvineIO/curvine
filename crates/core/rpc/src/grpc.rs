// Copyright 2026 OPPO.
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

//! Common gRPC transport settings and logical request identity.

use serde::{Deserialize, Serialize};
use std::time::Duration;
#[cfg(feature = "transport")]
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig};
use tonic::{Request, Status};

/// Keep this ID unchanged when retrying a logical mutation.
pub const REQUEST_ID_METADATA: &str = "x-curvine-request-id";
/// Carries the explicit follower-read or worker-mirror opt-in across gRPC.
pub const REQUEST_MODE_METADATA: &str = "x-curvine-request-mode";
/// Includes framing overhead above the largest supported 16 MiB data chunk.
pub const MAX_MESSAGE_BYTES: usize = 20 * 1024 * 1024;
/// Master metadata RPCs retain the legacy ORPC frame limit for unpaginated replies.
pub const MAX_MASTER_MESSAGE_BYTES: usize = crate::message::MAX_FRAME_SIZE as usize;

#[cfg(feature = "transport")]
pub use tonic_health::server::health_reporter;
#[cfg(feature = "transport")]
pub use tonic_health::ServingStatus;
#[cfg(feature = "transport")]
pub use tonic_reflection as reflection;

/// File-based TLS identity and reflection settings for one component.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct GrpcConfig {
    /// During a rolling upgrade, keep ORPC on each original control
    /// port and serve gRPC at the original port plus this offset. Worker
    /// control already has a dedicated advertised port.
    pub dual_port_offset: Option<u16>,
    /// Explicitly send control requests over ORPC while upgrading or rolling back.
    pub use_legacy_orpc: bool,
    /// Backend for a separately authenticated network tunnel. This listener
    /// always binds IPv4 loopback, independent of ORPC_BIND_HOSTNAME.
    pub legacy_tunnel_port: Option<u16>,
    /// Logical ORPC peer addresses mapped to local authenticated tunnel ports.
    /// Once configured, every legacy control destination must be in the map.
    pub legacy_tunnels: std::collections::BTreeMap<String, u16>,
    pub tls_enabled: bool,
    pub ca_cert_path: String,
    /// Server-side client trust CA; defaults to `ca_cert_path`.
    pub client_ca_cert_path: String,
    pub server_cert_path: String,
    pub server_key_path: String,
    pub client_cert_path: String,
    pub client_key_path: String,
    pub domain_name: String,
    pub require_client_auth: bool,
    pub enable_reflection: bool,
}

impl GrpcConfig {
    /// Validate legacy use without loading certificate files on hot paths.
    pub fn validate_legacy(&self, server: bool) -> std::io::Result<()> {
        if self.dual_port_offset == Some(0) {
            return Err(std::io::Error::other("dual_port_offset must be positive"));
        }
        if self.legacy_tunnel_port == Some(0) || self.legacy_tunnels.values().any(|&p| p == 0) {
            return Err(std::io::Error::other(
                "legacy tunnel ports must be positive",
            ));
        }
        if server && self.legacy_tunnel_port.is_some() && self.dual_port_offset.is_none() {
            return Err(std::io::Error::other(
                "legacy_tunnel_port requires dual_port_offset",
            ));
        }
        if self.tls_enabled {
            if server && self.dual_port_offset.is_some() && self.legacy_tunnel_port.is_none() {
                return Err(std::io::Error::other(
                    "TLS dual mode requires a loopback legacy_tunnel_port",
                ));
            }
            if self.use_legacy_orpc && self.legacy_tunnels.is_empty() {
                return Err(std::io::Error::other(
                    "TLS fallback requires a legacy_tunnels entry for each control peer",
                ));
            }
        } else if self.use_legacy_orpc || (server && self.dual_port_offset.is_some()) {
            self.check_disabled()?;
        }
        Ok(())
    }

    pub fn legacy_endpoint<'a>(
        &self,
        peer: &'a curvine_net::net::InetAddr,
    ) -> std::io::Result<std::borrow::Cow<'a, curvine_net::net::InetAddr>> {
        use std::borrow::Cow;
        if self.legacy_tunnels.is_empty() {
            if self.use_legacy_orpc && self.tls_enabled {
                return Err(std::io::Error::other(
                    "legacy control requires a local tunnel",
                ));
            }
            return Ok(Cow::Borrowed(peer));
        }
        let port = self.legacy_tunnels.get(&peer.to_string()).ok_or_else(|| {
            std::io::Error::other(format!("no authenticated tunnel configured for {peer}"))
        })?;
        if *port == 0 {
            return Err(std::io::Error::other("invalid local tunnel port"));
        }
        Ok(Cow::Owned(curvine_net::net::InetAddr::new(
            "127.0.0.1",
            *port,
        )))
    }

    pub fn control_port(&self, port: u16) -> std::io::Result<u16> {
        match self.dual_port_offset {
            Some(0) => Err(std::io::Error::other("dual_port_offset must be positive")),
            Some(offset) => port.checked_add(offset).ok_or_else(|| {
                std::io::Error::other("gRPC control port exceeds 65535 with dual_port_offset")
            }),
            None => Ok(port),
        }
    }

    /// Construct an HTTP URI with the correct scheme and IPv6 authority.
    pub fn uri(&self, host: &str, port: u16) -> String {
        let host = if host.parse::<std::net::Ipv6Addr>().is_ok() {
            format!("[{host}]")
        } else {
            host.to_string()
        };
        let scheme = if self.tls_enabled { "https" } else { "http" };
        format!("{scheme}://{host}:{port}")
    }

    pub fn client_tls(&self, host: &str) -> std::io::Result<Option<ClientTls>> {
        self.validate_legacy(false)?;
        if !self.tls_enabled {
            self.check_disabled()?;
            return Ok(None);
        }
        let ca = read_required(&self.ca_cert_path, "gRPC CA certificate")?;
        let identity = match (
            self.client_cert_path.is_empty(),
            self.client_key_path.is_empty(),
        ) {
            (true, true) => None,
            (false, false) => Some((
                read_required(&self.client_cert_path, "gRPC client certificate")?,
                read_required(&self.client_key_path, "gRPC client key")?,
            )),
            _ => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "gRPC client certificate and key must be configured together",
                ))
            }
        };
        let domain = if self.domain_name.is_empty() {
            host
        } else {
            &self.domain_name
        };
        if domain.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "gRPC TLS server name is empty",
            ));
        }
        Ok(Some(ClientTls {
            ca_certificate_pem: ca,
            domain_name: domain.to_string(),
            identity_pem: identity,
        }))
    }

    pub fn server_tls(&self) -> std::io::Result<Option<ServerTls>> {
        self.validate_legacy(true)?;
        if !self.tls_enabled {
            self.check_disabled()?;
            return Ok(None);
        }
        if !self.require_client_auth && !self.client_ca_cert_path.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "gRPC client_ca_cert_path requires require_client_auth=true",
            ));
        }
        let certificate_pem = read_required(&self.server_cert_path, "gRPC server certificate")?;
        let private_key_pem = read_required(&self.server_key_path, "gRPC server key")?;
        let client_ca_pem = if self.require_client_auth {
            let path = if self.client_ca_cert_path.is_empty() {
                &self.ca_cert_path
            } else {
                &self.client_ca_cert_path
            };
            Some(read_required(path, "gRPC client CA certificate")?)
        } else {
            None
        };
        Ok(Some(ServerTls {
            certificate_pem,
            private_key_pem,
            client_ca_pem,
        }))
    }

    fn check_disabled(&self) -> std::io::Result<()> {
        if self.require_client_auth
            || !self.ca_cert_path.is_empty()
            || !self.client_ca_cert_path.is_empty()
            || !self.server_cert_path.is_empty()
            || !self.server_key_path.is_empty()
            || !self.client_cert_path.is_empty()
            || !self.client_key_path.is_empty()
            || !self.domain_name.is_empty()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "gRPC TLS options require tls_enabled=true",
            ));
        }
        Ok(())
    }
}

fn read_required(path: &str, label: &str) -> std::io::Result<Vec<u8>> {
    if path.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{label} path is required"),
        ));
    }
    std::fs::read(path).map_err(|e| {
        std::io::Error::new(e.kind(), format!("failed to read {label} at {path}: {e}"))
    })
}

pub fn set_request_id<T>(request: &mut Request<T>, id: i64) {
    // An ASCII decimal representation of an i64 is always valid metadata.
    request
        .metadata_mut()
        .insert(REQUEST_ID_METADATA, id.to_string().parse().unwrap());
}

/// Preserve control-plane routing markers when converting from an internal RPC
/// message to a typed gRPC request. Ordinary requests omit this metadata.
pub fn set_request_mode<T>(request: &mut Request<T>, seq_id: i32) {
    let value = match seq_id {
        crate::message::FOLLOWER_READ_SEQ_ID => Some("follower-read"),
        crate::message::WORKER_MIRROR_SEQ_ID => Some("worker-mirror"),
        _ => None,
    };
    if let Some(value) = value {
        request.metadata_mut().insert(
            REQUEST_MODE_METADATA,
            tonic::metadata::MetadataValue::from_static(value),
        );
    } else {
        request.metadata_mut().remove(REQUEST_MODE_METADATA);
    }
}

/// Reject malformed routing markers rather than treating them as ordinary RPCs.
#[allow(clippy::result_large_err)]
pub fn request_mode<T>(request: &Request<T>) -> Result<i32, Status> {
    match request.metadata().get(REQUEST_MODE_METADATA) {
        None => Ok(crate::message::INIT_SEQ_ID),
        Some(value) if value == "follower-read" => Ok(crate::message::FOLLOWER_READ_SEQ_ID),
        Some(value) if value == "worker-mirror" => Ok(crate::message::WORKER_MIRROR_SEQ_ID),
        Some(_) => Err(Status::invalid_argument("invalid x-curvine-request-mode")),
    }
}

/// Missing or invalid IDs must fail closed: silently generating a new one on
/// the server would break deduplication after retries.
// Match tonic's Status-returning API.
#[allow(clippy::result_large_err)]
pub fn request_id<T>(request: &Request<T>) -> Result<i64, Status> {
    request
        .metadata()
        .get(REQUEST_ID_METADATA)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| Status::invalid_argument("missing or invalid x-curvine-request-id"))
}

#[derive(Clone)]
pub struct ClientTls {
    pub ca_certificate_pem: Vec<u8>,
    pub domain_name: String,
    /// Optional client identity for mutual TLS: certificate chain and key.
    pub identity_pem: Option<(Vec<u8>, Vec<u8>)>,
}

impl std::fmt::Debug for ClientTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientTls")
            .field("domain_name", &self.domain_name)
            .field("client_identity_configured", &self.identity_pem.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct ServerTls {
    pub certificate_pem: Vec<u8>,
    pub private_key_pem: Vec<u8>,
    /// Require and verify client certificates when set.
    pub client_ca_pem: Option<Vec<u8>>,
}

impl std::fmt::Debug for ServerTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerTls")
            .field("client_auth_configured", &self.client_ca_pem.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub struct TransportConfig {
    pub connect_timeout: Duration,
    /// Disable for long-lived streams; enforce per-operation limits instead.
    pub request_timeout: Option<Duration>,
    pub tcp_keepalive: Option<Duration>,
    pub max_message_bytes: usize,
    /// Receive credit per HTTP/2 stream; buffers are allocated as data arrives.
    pub stream_window_bytes: u32,
    /// Aggregate receive credit per HTTP/2 connection.
    pub connection_window_bytes: u32,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            request_timeout: Some(Duration::from_secs(30)),
            tcp_keepalive: Some(Duration::from_secs(60)),
            max_message_bytes: MAX_MESSAGE_BYTES,
            stream_window_bytes: 4 * 1024 * 1024,
            connection_window_bytes: 16 * 1024 * 1024,
        }
    }
}

#[cfg(feature = "transport")]
impl TransportConfig {
    /// Apply socket options before handing a custom incoming stream to tonic.
    /// Server builder options only configure tonic's own TCP listener.
    pub fn configure_socket(&self, stream: &tokio::net::TcpStream) -> std::io::Result<()> {
        stream.set_nodelay(true)?;
        let socket = socket2::SockRef::from(stream);
        match self.tcp_keepalive {
            Some(time) => socket.set_tcp_keepalive(&socket2::TcpKeepalive::new().with_time(time)),
            None => socket.set_keepalive(false),
        }
    }

    /// Service clients and servers must also apply `max_message_bytes` to
    /// their generated encode/decode limit setters.
    pub fn endpoint(
        &self,
        address: String,
        tls: Option<&ClientTls>,
    ) -> Result<Endpoint, tonic::transport::Error> {
        let mut endpoint = Endpoint::from_shared(address)?
            .connect_timeout(self.connect_timeout)
            .tcp_keepalive(self.tcp_keepalive)
            .initial_stream_window_size(self.stream_window_bytes)
            .initial_connection_window_size(self.connection_window_bytes);
        if let Some(timeout) = self.request_timeout {
            endpoint = endpoint.timeout(timeout);
        }
        if let Some(tls) = tls {
            let mut config = ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(&tls.ca_certificate_pem))
                .domain_name(&tls.domain_name);
            if let Some((cert, key)) = &tls.identity_pem {
                config = config.identity(Identity::from_pem(cert, key));
            }
            endpoint = endpoint.tls_config(config)?;
        }
        Ok(endpoint)
    }

    pub fn server(&self, tls: Option<&ServerTls>) -> Result<Server, tonic::transport::Error> {
        let mut server = Server::builder()
            .tcp_keepalive(self.tcp_keepalive)
            .initial_stream_window_size(self.stream_window_bytes)
            .initial_connection_window_size(self.connection_window_bytes);
        if let Some(tls) = tls {
            // Tonic's server uses rustls's process-wide provider. If multiple
            // providers are compiled in, rustls cannot choose one by itself.
            // Preserve a provider already installed by the application (or a
            // racing initializer); otherwise select ring, as tonic 0.9 did.
            if rustls::crypto::CryptoProvider::get_default().is_none() {
                let _ = rustls::crypto::ring::default_provider().install_default();
            }
            let mut config = ServerTlsConfig::new().identity(Identity::from_pem(
                &tls.certificate_pem,
                &tls.private_key_pem,
            ));
            if let Some(ca) = &tls.client_ca_pem {
                config = config.client_ca_root(Certificate::from_pem(ca));
            }
            server = server.tls_config(config)?;
        }
        Ok(server)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_id_round_trip_and_missing_rejected() {
        let mut request = Request::new(());
        assert_eq!(
            request_id(&request).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        set_request_id(&mut request, 42);
        assert_eq!(request_id(&request).unwrap(), 42);
    }

    #[test]
    fn request_mode_round_trip_and_invalid_rejected() {
        let mut request = Request::new(());
        assert_eq!(request_mode(&request).unwrap(), crate::message::INIT_SEQ_ID);
        set_request_mode(&mut request, crate::message::FOLLOWER_READ_SEQ_ID);
        assert_eq!(
            request_mode(&request).unwrap(),
            crate::message::FOLLOWER_READ_SEQ_ID
        );
        set_request_mode(&mut request, crate::message::WORKER_MIRROR_SEQ_ID);
        assert_eq!(
            request_mode(&request).unwrap(),
            crate::message::WORKER_MIRROR_SEQ_ID
        );
        set_request_mode(&mut request, crate::message::INIT_SEQ_ID);
        assert_eq!(request_mode(&request).unwrap(), crate::message::INIT_SEQ_ID);
        request
            .metadata_mut()
            .insert(REQUEST_MODE_METADATA, "invalid".parse().unwrap());
        assert_eq!(
            request_mode(&request).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[cfg(test)]
mod rollout_tests {
    use super::GrpcConfig;

    #[test]
    fn legacy_control_requires_valid_ports_and_preserves_tls_policy() {
        let mut config = GrpcConfig::default();
        assert_eq!(config.control_port(8995).unwrap(), 8995);
        config.dual_port_offset = Some(100);
        assert_eq!(config.control_port(8995).unwrap(), 9095);
        assert!(config.control_port(u16::MAX).is_err());
        config.tls_enabled = true;
        assert!(config.validate_legacy(true).is_err());
        config.use_legacy_orpc = true;
        assert!(config.validate_legacy(false).is_err());
        config.tls_enabled = false;
        config.require_client_auth = true;
        assert!(config.validate_legacy(true).is_err());
        assert!(config.validate_legacy(false).is_err());
        config.require_client_auth = false;
        config.dual_port_offset = Some(0);
        assert!(config.validate_legacy(true).is_err());
    }

    #[test]
    fn tls_rollout_only_allows_configured_loopback_tunnels() {
        use curvine_net::net::InetAddr;
        let peer = InetAddr::new("master.example", 8995);
        let mut config = GrpcConfig {
            tls_enabled: true,
            dual_port_offset: Some(100),
            legacy_tunnel_port: Some(17195),
            ..Default::default()
        };
        config.validate_legacy(true).unwrap();
        config.use_legacy_orpc = true;
        assert!(config.validate_legacy(false).is_err());
        assert!(config.legacy_endpoint(&peer).is_err());
        config.legacy_tunnels.insert(peer.to_string(), 18195);
        config.validate_legacy(false).unwrap();
        assert_eq!(
            config.legacy_endpoint(&peer).unwrap().as_ref(),
            &InetAddr::new("127.0.0.1", 18195)
        );
        assert!(config
            .legacy_endpoint(&InetAddr::new("second.example", 8995))
            .is_err());
    }
}
