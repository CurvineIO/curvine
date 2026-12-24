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

use super::cq_entry::CqEntry;
use super::mock_ep::MockEp;
use super::mock_shared::{lock, MockShared};
use super::pending_recv::PendingRecv;
use super::region_backing::RegionBacking;
use crate::Access;
use crate::BoxFuture;
use crate::Completion;
use crate::EndpointAddr;
use crate::RdmaEndpoint;
use crate::RegisteredSlice;
use crate::RemoteRegion;
use crate::{RdmaError, RdmaResult};
use std::sync::Arc;

const MAX_INJECT: usize = 8;

pub(super) fn encode_ep(id: u32) -> EndpointAddr {
    EndpointAddr::from_bytes(id.to_be_bytes().to_vec())
}

fn decode_ep(addr: &EndpointAddr) -> RdmaResult<u32> {
    let bytes = addr.as_bytes();
    if bytes.len() != 4 {
        return Err(RdmaError::InvalidConfig(
            "mock endpoint address must be 4 bytes".to_string(),
        ));
    }
    let mut raw = [0u8; 4];
    raw.copy_from_slice(bytes);
    Ok(u32::from_be_bytes(raw))
}

fn overflow_error() -> RdmaError {
    RdmaError::InvalidConfig("message exceeds receive buffer".to_string())
}

fn mirror_error(err: &RdmaError) -> RdmaError {
    match err {
        RdmaError::Unsupported(msg) => RdmaError::Unsupported(msg.clone()),
        RdmaError::InvalidConfig(msg) => RdmaError::InvalidConfig(msg.clone()),
        RdmaError::Memory(msg) => RdmaError::Memory(msg.clone()),
        RdmaError::PermissionDenied(msg) => RdmaError::PermissionDenied(msg.clone()),
        RdmaError::NotConnected => RdmaError::NotConnected,
        RdmaError::QueueFull => RdmaError::QueueFull,
        RdmaError::Timeout => RdmaError::Timeout,
        RdmaError::Io(error) => RdmaError::Io(std::io::Error::new(error.kind(), error.to_string())),
    }
}

pub(super) struct MockEndpoint {
    pub(super) shared: Arc<MockShared>,
    pub(super) ep: Arc<MockEp>,
    pub(super) tx_depth: usize,
    pub(super) rx_depth: usize,
    pub(super) tx_inflight: usize,
}

impl MockEndpoint {
    fn remote_ep(&self) -> RdmaResult<Arc<MockEp>> {
        let id = lock(&self.ep.remote).ok_or(RdmaError::NotConnected)?;
        self.shared.ep(id)
    }

    fn backing(&self, id: u64) -> RdmaResult<Arc<RegionBacking>> {
        self.shared.region(id)
    }

    fn reserve_tx(&self) -> RdmaResult<()> {
        if self.tx_inflight >= self.tx_depth {
            Err(RdmaError::QueueFull)
        } else {
            Ok(())
        }
    }

    fn push_tx(&mut self, completion: Completion) {
        lock(&self.ep.cq).push_back(CqEntry {
            completion,
            frees_tx: true,
        });
        self.tx_inflight += 1;
    }

    fn push_remote(ep: &MockEp, completion: Completion) {
        lock(&ep.cq).push_back(CqEntry {
            completion,
            frees_tx: false,
        });
    }

    fn deliver(&self, slot: &PendingRecv, payload: &[u8]) -> RdmaResult<()> {
        if payload.len() > slot.len {
            return Err(overflow_error());
        }
        let backing = self.backing(slot.region)?;
        backing.check_access(Access::LOCAL_WRITE)?;
        backing.write(slot.offset, payload)
    }

    fn detach(&mut self) {
        if let Some(remote_id) = lock(&self.ep.remote).take() {
            if let Ok(peer) = self.shared.ep(remote_id) {
                lock(&peer.pending_conn).retain(|id| *id != self.ep.id);
            }
        }
        lock(&self.shared.eps).remove(&self.ep.id);
    }
}

impl Drop for MockEndpoint {
    fn drop(&mut self) {
        self.detach();
    }
}

impl RdmaEndpoint for MockEndpoint {
    fn local_addr(&self) -> RdmaResult<EndpointAddr> {
        Ok(encode_ep(self.ep.id))
    }

    fn remote_addr(&self) -> Option<EndpointAddr> {
        lock(&self.ep.remote).map(encode_ep)
    }

    fn connect(
        &mut self,
        remote: &EndpointAddr,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, RdmaResult<()>> {
        let target = decode_ep(remote).and_then(|id| self.shared.ep(id));
        Box::pin(async move {
            if lock(&self.ep.remote).is_some() {
                return Err(RdmaError::InvalidConfig(
                    "endpoint is already connected".to_string(),
                ));
            }
            let target = target?;
            *lock(&self.ep.remote) = Some(target.id);
            lock(&target.pending_conn).push_back(self.ep.id);
            Ok(())
        })
    }

    fn accept(&mut self, _timeout_ms: u64) -> BoxFuture<'_, RdmaResult<EndpointAddr>> {
        Box::pin(async move {
            let client = lock(&self.ep.pending_conn)
                .pop_front()
                .ok_or(RdmaError::Timeout)?;
            *lock(&self.ep.remote) = Some(client);
            Ok(encode_ep(client))
        })
    }

    fn poll_completions(&mut self, out: &mut Vec<Completion>) -> RdmaResult<usize> {
        let mut cq = lock(&self.ep.cq);
        let n = cq.len();
        for entry in cq.drain(..) {
            if entry.frees_tx {
                self.tx_inflight = self.tx_inflight.saturating_sub(1);
            }
            out.push(entry.completion);
        }
        Ok(n)
    }

    fn post_send(&mut self, local: RegisteredSlice<'_>, ctx: u64) -> RdmaResult<()> {
        self.reserve_tx()?;
        let backing = self.backing(local.region.id)?;
        let mut payload = vec![0u8; local.len];
        backing.read(local.offset, &mut payload)?;

        let remote = self.remote_ep()?;
        let len = payload.len();
        if let Some(slot) = lock(&remote.pending_recv).pop_front() {
            match self.deliver(&slot, &payload) {
                Ok(()) => {
                    Self::push_remote(&remote, Completion::ok(slot.ctx, len));
                    self.push_tx(Completion::ok(ctx, len));
                }
                Err(err) => {
                    let local_err = mirror_error(&err);
                    Self::push_remote(&remote, Completion::err(slot.ctx, err));
                    self.push_tx(Completion::err(ctx, local_err));
                }
            }
        } else {
            self.push_tx(Completion::err(ctx, RdmaError::QueueFull));
        }
        Ok(())
    }

    fn post_recv(&mut self, local: RegisteredSlice<'_>, ctx: u64) -> RdmaResult<()> {
        if lock(&self.ep.pending_recv).len() >= self.rx_depth {
            return Err(RdmaError::QueueFull);
        }
        let backing = self.backing(local.region.id)?;
        backing.check_access(Access::LOCAL_WRITE)?;
        lock(&self.ep.pending_recv).push_back(PendingRecv {
            ctx,
            region: local.region.id,
            offset: local.offset,
            len: local.len,
        });
        Ok(())
    }

    fn post_write(
        &mut self,
        local: RegisteredSlice<'_>,
        remote: RemoteRegion,
        ctx: u64,
    ) -> RdmaResult<()> {
        self.reserve_tx()?;
        if local.len != remote.len {
            return Err(RdmaError::InvalidConfig(format!(
                "write length mismatch: local {} remote {}",
                local.len, remote.len
            )));
        }
        let mut staging = vec![0u8; local.len];
        self.backing(local.region.id)?
            .read(local.offset, &mut staging)?;
        let backing = self.backing(remote.key)?;
        backing.check_access(Access::REMOTE_WRITE)?;
        let offset = backing.offset_of(remote.addr)?;
        backing.write(offset, &staging)?;
        self.push_tx(Completion::ok(ctx, staging.len()));
        Ok(())
    }

    fn post_read(
        &mut self,
        local: RegisteredSlice<'_>,
        remote: RemoteRegion,
        ctx: u64,
    ) -> RdmaResult<()> {
        self.reserve_tx()?;
        if local.len != remote.len {
            return Err(RdmaError::InvalidConfig(format!(
                "read length mismatch: local {} remote {}",
                local.len, remote.len
            )));
        }
        let mut staging = vec![0u8; remote.len];
        let remote_backing = self.backing(remote.key)?;
        remote_backing.check_access(Access::REMOTE_READ)?;
        let remote_offset = remote_backing.offset_of(remote.addr)?;
        remote_backing.read(remote_offset, &mut staging)?;
        let local_backing = self.backing(local.region.id)?;
        local_backing.check_access(Access::LOCAL_WRITE)?;
        local_backing.write(local.offset, &staging)?;
        self.push_tx(Completion::ok(ctx, staging.len()));
        Ok(())
    }

    fn post_inject_write(&mut self, buf: &[u8], remote: RemoteRegion) -> RdmaResult<()> {
        self.reserve_tx()?;
        if buf.len() > MAX_INJECT {
            return Err(RdmaError::InvalidConfig(format!(
                "inject write payload {} exceeds {MAX_INJECT} bytes",
                buf.len()
            )));
        }
        if buf.len() > remote.len {
            return Err(RdmaError::InvalidConfig(
                "inject write payload exceeds remote region".to_string(),
            ));
        }
        let backing = self.backing(remote.key)?;
        backing.check_access(Access::REMOTE_WRITE)?;
        let offset = backing.offset_of(remote.addr)?;
        backing.write(offset, buf)?;
        Ok(())
    }

    fn tx_size_left(&self) -> usize {
        self.tx_depth.saturating_sub(self.tx_inflight)
    }

    fn rx_size_left(&self) -> usize {
        self.rx_depth
            .saturating_sub(lock(&self.ep.pending_recv).len())
    }

    fn shutdown(&mut self) -> RdmaResult<()> {
        self.detach();
        Ok(())
    }
}
