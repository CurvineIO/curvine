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

use super::connect_guard::ConnectGuard;
use super::cq_entry::CqEntry;
use super::ep_state::EpState;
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
use std::time::Duration;

const MAX_INJECT: usize = 8;
const MAX_TIMEOUT_MS: u64 = u32::MAX as u64;

fn deadline_from_now(timeout_ms: u64) -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_millis(timeout_ms.min(MAX_TIMEOUT_MS))
}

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

pub(super) fn flush_pending_recvs(state: &mut EpState) {
    while let Some(slot) = state.pending_recv.pop_front() {
        state.cq.push_back(CqEntry {
            completion: Completion::err(slot.ctx, RdmaError::NotConnected),
            frees_tx: false,
            frees_rx: true,
        });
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
        let state = lock(&self.ep.state);
        if state.closed {
            return Err(RdmaError::NotConnected);
        }
        let id = state.remote.ok_or(RdmaError::NotConnected)?;
        drop(state);
        self.shared.ep(id)
    }

    fn live_peer(&self) -> RdmaResult<Arc<MockEp>> {
        let peer = self.remote_ep()?;
        let state = lock(&peer.state);
        let live = !state.closed && state.remote == Some(self.ep.id);
        drop(state);
        if live {
            Ok(peer)
        } else {
            Err(RdmaError::NotConnected)
        }
    }

    fn backing(&self, id: u64) -> RdmaResult<Arc<RegionBacking>> {
        self.shared.region(id)
    }

    fn local_backing(
        &self,
        local: &RegisteredSlice<'_>,
        op: &str,
    ) -> RdmaResult<Arc<RegionBacking>> {
        let region = local.region();
        let backing = self.backing(region.id())?;
        if region.addr() != backing.base() || region.len() != backing.len() {
            return Err(RdmaError::InvalidConfig(format!(
                "rma {op} local descriptor does not match registered region {}",
                region.id()
            )));
        }
        backing.check_range(local.offset(), local.len(), op)?;
        Ok(backing)
    }

    fn reserve_tx(&self) -> RdmaResult<()> {
        if self.tx_inflight >= self.tx_depth {
            Err(RdmaError::QueueFull)
        } else {
            Ok(())
        }
    }

    fn push_tx(&mut self, completion: Completion) {
        lock(&self.ep.state).cq.push_back(CqEntry {
            completion,
            frees_tx: true,
            frees_rx: false,
        });
        self.tx_inflight += 1;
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
        let _conn = lock(&self.shared.conn);
        let (remote_id, connecting_target, pending_clients) = {
            let mut state = lock(&self.ep.state);
            if state.closed {
                return;
            }
            state.closed = true;
            let remote_id = state.remote.take();
            let connecting_target = state.connecting.take();
            let pending_clients: Vec<u32> = state.pending_conn.drain(..).collect();
            flush_pending_recvs(&mut state);
            (remote_id, connecting_target, pending_clients)
        };
        lock(&self.shared.eps).remove(&self.ep.id);
        if let Some(remote_id) = remote_id {
            if let Ok(peer) = self.shared.ep(remote_id) {
                let mut state = lock(&peer.state);
                state.pending_conn.retain(|id| *id != self.ep.id);
                let cleared = state.remote == Some(self.ep.id);
                if cleared {
                    state.remote = None;
                    if !state.closed {
                        flush_pending_recvs(&mut state);
                    }
                }
                drop(state);
                if cleared {
                    peer.connect_notify.notify_one();
                }
            }
        }
        if let Some(connecting_target) = connecting_target {
            if let Ok(target) = self.shared.ep(connecting_target) {
                let mut state = lock(&target.state);
                state.pending_conn.retain(|id| *id != self.ep.id);
            }
        }
        for client_id in pending_clients {
            if let Ok(client) = self.shared.ep(client_id) {
                let mut state = lock(&client.state);
                let mut wake = false;
                if state.connecting == Some(self.ep.id) {
                    state.connecting = None;
                    wake = true;
                }
                if state.remote == Some(self.ep.id) {
                    state.remote = None;
                    if !state.closed {
                        flush_pending_recvs(&mut state);
                    }
                    wake = true;
                }
                drop(state);
                if wake {
                    client.connect_notify.notify_one();
                }
            }
        }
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
        let state = lock(&self.ep.state);
        state.remote.map(encode_ep)
    }

    fn connect(&mut self, remote: &EndpointAddr, timeout_ms: u64) -> BoxFuture<'_, RdmaResult<()>> {
        let target_id = decode_ep(remote);
        let shared = self.shared.clone();
        let ep = self.ep.clone();
        Box::pin(async move {
            let target_id = target_id?;
            let deadline = deadline_from_now(timeout_ms);
            let target = {
                let _conn = lock(&shared.conn);
                let mut state = lock(&ep.state);
                if state.closed {
                    return Err(RdmaError::NotConnected);
                }
                if state.remote.is_some()
                    || state.connecting.is_some()
                    || !state.pending_conn.is_empty()
                {
                    return Err(RdmaError::InvalidConfig(
                        "endpoint is already connected".to_string(),
                    ));
                }
                if target_id == ep.id {
                    return Err(RdmaError::InvalidConfig(
                        "endpoint cannot connect to itself".to_string(),
                    ));
                }
                let target = shared.ep(target_id)?;
                let mut target_state = lock(&target.state);
                if target_state.closed {
                    return Err(RdmaError::NotConnected);
                }
                if target_state.remote.is_some()
                    || target_state.connecting.is_some()
                    || !target_state.pending_conn.is_empty()
                {
                    return Err(RdmaError::InvalidConfig(
                        "endpoint already has a peer".to_string(),
                    ));
                }
                state.connecting = Some(target_id);
                target_state.pending_conn.push_back(ep.id);
                drop(target_state);
                target
            };
            target.accept_notify.notify_one();
            let mut guard = ConnectGuard::new(shared.clone(), ep.clone(), target_id);
            loop {
                {
                    let _conn = lock(&shared.conn);
                    let state = lock(&ep.state);
                    if state.closed {
                        return Err(RdmaError::NotConnected);
                    }
                    if state.remote == Some(target_id) {
                        guard.disarm();
                        return Ok(());
                    }
                    let target = shared.ep(target_id)?;
                    let target_state = lock(&target.state);
                    if target_state.closed
                        || state.connecting != Some(target_id)
                        || !target_state.pending_conn.contains(&ep.id)
                    {
                        return Err(RdmaError::NotConnected);
                    }
                }
                if timeout_ms == 0 || tokio::time::Instant::now() >= deadline {
                    return Err(RdmaError::Timeout);
                }
                let notified = ep.connect_notify.notified();
                tokio::select! {
                    _ = notified => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
        })
    }

    fn accept(&mut self, timeout_ms: u64) -> BoxFuture<'_, RdmaResult<EndpointAddr>> {
        Box::pin(async move {
            let deadline = deadline_from_now(timeout_ms);
            loop {
                let accepted = {
                    let _conn = lock(&self.shared.conn);
                    let mut state = lock(&self.ep.state);
                    if state.closed {
                        return Err(RdmaError::NotConnected);
                    }
                    if state.remote.is_some() || state.connecting.is_some() {
                        return Err(RdmaError::InvalidConfig(
                            "endpoint is already connected".to_string(),
                        ));
                    }
                    let mut accepted = None;
                    while let Some(client_id) = state.pending_conn.pop_front() {
                        let Ok(client) = self.shared.ep(client_id) else {
                            continue;
                        };
                        let mut client_state = lock(&client.state);
                        if client_state.closed
                            || client_state.connecting != Some(self.ep.id)
                            || client_state.remote.is_some()
                        {
                            continue;
                        }
                        state.remote = Some(client_id);
                        client_state.connecting = None;
                        client_state.remote = Some(self.ep.id);
                        drop(client_state);
                        accepted = Some((client_id, client));
                        break;
                    }
                    accepted
                };
                if let Some((client_id, client)) = accepted {
                    client.connect_notify.notify_one();
                    return Ok(encode_ep(client_id));
                }
                if timeout_ms == 0 || tokio::time::Instant::now() >= deadline {
                    return Err(RdmaError::Timeout);
                }
                let notified = self.ep.accept_notify.notified();
                tokio::select! {
                    _ = notified => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
        })
    }

    fn poll_completions(&mut self, out: &mut Vec<Completion>) -> RdmaResult<usize> {
        let mut state = lock(&self.ep.state);
        let n = state.cq.len();
        let entries: Vec<CqEntry> = state.cq.drain(..).collect();
        for entry in entries {
            if entry.frees_tx {
                self.tx_inflight = self.tx_inflight.saturating_sub(1);
            }
            if entry.frees_rx {
                state.rx_outstanding = state.rx_outstanding.saturating_sub(1);
            }
            out.push(entry.completion);
        }
        Ok(n)
    }

    fn post_send(&mut self, local: RegisteredSlice<'_>, ctx: u64) -> RdmaResult<()> {
        self.reserve_tx()?;
        let backing = self.local_backing(&local, "send")?;
        let mut payload = vec![0u8; local.len()];
        backing.read(local.offset(), &mut payload)?;

        let remote = self.remote_ep()?;
        let mut remote_state = lock(&remote.state);
        if remote_state.closed || remote_state.remote != Some(self.ep.id) {
            return Err(RdmaError::NotConnected);
        }
        let len = payload.len();
        let local_completion = if let Some(slot) = remote_state.pending_recv.pop_front() {
            match self.deliver(&slot, &payload) {
                Ok(()) => {
                    remote_state.cq.push_back(CqEntry {
                        completion: Completion::ok(slot.ctx, len),
                        frees_tx: false,
                        frees_rx: true,
                    });
                    Completion::ok(ctx, len)
                }
                Err(err) => {
                    let local_err = mirror_error(&err);
                    remote_state.cq.push_back(CqEntry {
                        completion: Completion::err(slot.ctx, err),
                        frees_tx: false,
                        frees_rx: true,
                    });
                    Completion::err(ctx, local_err)
                }
            }
        } else {
            Completion::err(ctx, RdmaError::QueueFull)
        };
        drop(remote_state);
        self.push_tx(local_completion);
        Ok(())
    }

    fn post_recv(&mut self, local: RegisteredSlice<'_>, ctx: u64) -> RdmaResult<()> {
        let backing = self.local_backing(&local, "recv")?;
        backing.check_access(Access::LOCAL_WRITE)?;
        let mut state = lock(&self.ep.state);
        if state.closed {
            return Err(RdmaError::NotConnected);
        }
        if state.rx_outstanding >= self.rx_depth {
            return Err(RdmaError::QueueFull);
        }
        state.rx_outstanding += 1;
        state.pending_recv.push_back(PendingRecv {
            ctx,
            region: local.region().id(),
            offset: local.offset(),
            len: local.len(),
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
        self.live_peer()?;
        if local.len() != remote.len() {
            return Err(RdmaError::InvalidConfig(format!(
                "write length mismatch: local {} remote {}",
                local.len(),
                remote.len()
            )));
        }
        let local_backing = self.local_backing(&local, "write local")?;
        let remote_backing = self.backing(remote.key())?;
        remote_backing.check_access(Access::REMOTE_WRITE)?;
        let offset = remote_backing.offset_of(remote.addr())?;
        remote_backing.check_range(offset, remote.len(), "write remote")?;
        let mut staging = vec![0u8; local.len()];
        local_backing.read(local.offset(), &mut staging)?;
        remote_backing.write(offset, &staging)?;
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
        self.live_peer()?;
        if local.len() != remote.len() {
            return Err(RdmaError::InvalidConfig(format!(
                "read length mismatch: local {} remote {}",
                local.len(),
                remote.len()
            )));
        }
        let remote_backing = self.backing(remote.key())?;
        remote_backing.check_access(Access::REMOTE_READ)?;
        let remote_offset = remote_backing.offset_of(remote.addr())?;
        remote_backing.check_range(remote_offset, remote.len(), "read remote")?;
        let local_backing = self.local_backing(&local, "read local")?;
        local_backing.check_access(Access::LOCAL_WRITE)?;
        let mut staging = vec![0u8; remote.len()];
        remote_backing.read(remote_offset, &mut staging)?;
        local_backing.write(local.offset(), &staging)?;
        self.push_tx(Completion::ok(ctx, staging.len()));
        Ok(())
    }

    fn post_inject_write(&mut self, buf: &[u8], remote: RemoteRegion) -> RdmaResult<()> {
        self.reserve_tx()?;
        self.live_peer()?;
        if buf.len() > MAX_INJECT {
            return Err(RdmaError::InvalidConfig(format!(
                "inject write payload {} exceeds {MAX_INJECT} bytes",
                buf.len()
            )));
        }
        if buf.len() > remote.len() {
            return Err(RdmaError::InvalidConfig(
                "inject write payload exceeds remote region".to_string(),
            ));
        }
        let backing = self.backing(remote.key())?;
        backing.check_access(Access::REMOTE_WRITE)?;
        let offset = backing.offset_of(remote.addr())?;
        backing.check_range(offset, remote.len(), "inject write")?;
        backing.write(offset, buf)?;
        Ok(())
    }

    fn tx_size_left(&self) -> usize {
        self.tx_depth.saturating_sub(self.tx_inflight)
    }

    fn rx_size_left(&self) -> usize {
        let state = lock(&self.ep.state);
        self.rx_depth.saturating_sub(state.rx_outstanding)
    }

    fn shutdown(&mut self) -> RdmaResult<()> {
        self.detach();
        Ok(())
    }
}
