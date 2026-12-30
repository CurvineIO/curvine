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

use super::mock_domain::MockDomain;
use crate::Access;
use crate::AlignedBuffer;
use crate::BufferPool;
use crate::Completion;
use crate::EndpointAddr;
use crate::HeapBufferPool;
use crate::MemoryRegion;
use crate::RdmaEndpoint;
use crate::RdmaError;
use crate::RegisteredSlice;
use crate::RemoteRegion;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

fn register(domain: &MockDomain, buffer: &mut [u8], access: Access) -> MemoryRegion {
    // SAFETY: tests keep the buffer alive and unaliased until they deregister the region.
    unsafe { domain.register(buffer, access) }.unwrap()
}

fn connect_pair(domain: &MockDomain) -> (Box<dyn RdmaEndpoint>, Box<dyn RdmaEndpoint>) {
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        let (connected, accepted) = tokio::join!(client.connect(&addr, 1000), server.accept(1000));
        connected.unwrap();
        accepted.unwrap();
        (server, client)
    })
}

#[test]
fn endpoints_connect_and_exchange_messages() {
    let domain = MockDomain::new();
    let pool = HeapBufferPool::new(64);
    let mut server_buf = pool.acquire().unwrap();
    let mut client_buf = pool.acquire().unwrap();
    client_buf.as_mut_slice()[..10].copy_from_slice(b"hello rdma");
    let server_region = register(&domain, server_buf.as_mut_slice(), Access::data_plane());
    let client_region = register(&domain, client_buf.as_mut_slice(), Access::data_plane());

    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();

        let server_addr = server.local_addr().unwrap();
        let (connected, peer) =
            tokio::join!(client.connect(&server_addr, 1000), server.accept(1000));
        connected.unwrap();
        assert_eq!(peer.unwrap(), client.local_addr().unwrap());

        let recv_slice = RegisteredSlice::new(&server_region, 0, 64).unwrap();
        server.post_recv(recv_slice, 7).unwrap();
        let send_slice = RegisteredSlice::new(&client_region, 0, 10).unwrap();
        client.post_send(send_slice, 9).unwrap();

        let mut completions = Vec::new();
        assert_eq!(server.poll_completions(&mut completions).unwrap(), 1);
        assert_eq!(completions[0].ctx, 7);
        assert_eq!(completions[0].transferred(), Some(10));

        let mut completions = Vec::new();
        assert_eq!(client.poll_completions(&mut completions).unwrap(), 1);
        assert_eq!(completions[0].ctx, 9);
        assert_eq!(server.rx_size_left(), 8);
        assert_eq!(client.tx_size_left(), 8);
    });

    domain.deregister(&server_region).unwrap();
    domain.deregister(&client_region).unwrap();
    assert_eq!(&server_buf.as_slice()[..10], b"hello rdma");
}

#[test]
fn one_sided_write_and_read_round_trip() {
    let domain = MockDomain::new();
    let pool = HeapBufferPool::new(64);
    let mut src = pool.acquire().unwrap();
    let mut write_dst = pool.acquire().unwrap();
    let mut read_src = pool.acquire().unwrap();
    let mut read_dst = pool.acquire().unwrap();
    src.as_mut_slice()[..5].copy_from_slice(b"curv!");
    read_src.as_mut_slice()[..5].copy_from_slice(b"fare!");
    let src_region = register(&domain, src.as_mut_slice(), Access::data_plane());
    let write_dst_region = register(&domain, write_dst.as_mut_slice(), Access::data_plane());
    let read_src_region = register(&domain, read_src.as_mut_slice(), Access::data_plane());
    let read_dst_region = register(&domain, read_dst.as_mut_slice(), Access::data_plane());
    let (mut server, mut ep) = connect_pair(&domain);

    let src_slice = RegisteredSlice::new(&src_region, 0, 5).unwrap();
    let dst_remote = RemoteRegion::from_local(&write_dst_region, 0, 5).unwrap();
    ep.post_write(src_slice, dst_remote, 1).unwrap();

    let src_remote = RemoteRegion::from_local(&read_src_region, 0, 5).unwrap();
    let dst_slice = RegisteredSlice::new(&read_dst_region, 0, 5).unwrap();
    ep.post_read(dst_slice, src_remote, 2).unwrap();

    let mut completions = Vec::new();
    ep.poll_completions(&mut completions).unwrap();
    assert_eq!(completions.len(), 2);
    assert!(completions.iter().all(Completion::is_ok));

    server.shutdown().unwrap();
    ep.shutdown().unwrap();
    domain.deregister(&src_region).unwrap();
    domain.deregister(&write_dst_region).unwrap();
    domain.deregister(&read_src_region).unwrap();
    domain.deregister(&read_dst_region).unwrap();
    assert_eq!(&write_dst.as_slice()[..5], b"curv!");
    assert_eq!(&read_dst.as_slice()[..5], b"fare!");
}

#[test]
fn inject_write_is_bounded() {
    let domain = MockDomain::new();
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    let (mut server, mut ep) = connect_pair(&domain);
    let remote = RemoteRegion::from_local(&region, 0, 16).unwrap();

    ep.post_inject_write(b"1234567", remote).unwrap();
    assert!(matches!(
        ep.post_inject_write(b"0123456789", remote),
        Err(RdmaError::InvalidConfig(_))
    ));
    server.shutdown().unwrap();
    ep.shutdown().unwrap();
    domain.deregister(&region).unwrap();
    assert_eq!(&buf.as_slice()[..7], b"1234567");
}

#[test]
fn queue_depths_must_be_positive() {
    let domain = MockDomain::new();
    assert!(matches!(
        domain.create_endpoint(0, 8),
        Err(RdmaError::InvalidConfig(_))
    ));
    assert!(matches!(
        domain.create_endpoint(8, 0),
        Err(RdmaError::InvalidConfig(_))
    ));
}

#[test]
fn rx_queue_is_bounded() {
    let domain = MockDomain::new();
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    let mut ep = domain.create_endpoint(8, 1).unwrap();
    let slice = RegisteredSlice::new(&region, 0, 16).unwrap();
    ep.post_recv(slice, 1).unwrap();
    assert_eq!(ep.rx_size_left(), 0);
    assert!(matches!(ep.post_recv(slice, 2), Err(RdmaError::QueueFull)));
    ep.shutdown().unwrap();
    domain.deregister(&region).unwrap();
}

#[test]
fn tx_queue_is_bounded() {
    let domain = MockDomain::new();
    let mut a = AlignedBuffer::new(16).unwrap();
    let mut b = AlignedBuffer::new(16).unwrap();
    let ra = register(&domain, a.as_mut_slice(), Access::data_plane());
    let rb = register(&domain, b.as_mut_slice(), Access::data_plane());
    let (mut server, mut ep) = runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut ep = domain.create_endpoint(1, 8).unwrap();
        let addr = server.local_addr().unwrap();
        let (connected, accepted) = tokio::join!(ep.connect(&addr, 1000), server.accept(1000));
        connected.unwrap();
        accepted.unwrap();
        (server, ep)
    });
    let local = RegisteredSlice::new(&ra, 0, 5).unwrap();
    let remote = RemoteRegion::from_local(&rb, 0, 5).unwrap();

    ep.post_write(local, remote, 1).unwrap();
    assert_eq!(ep.tx_size_left(), 0);
    assert!(matches!(
        ep.post_write(local, remote, 2),
        Err(RdmaError::QueueFull)
    ));

    let mut completions = Vec::new();
    ep.poll_completions(&mut completions).unwrap();
    assert_eq!(completions.len(), 1);
    assert_eq!(ep.tx_size_left(), 1);

    server.shutdown().unwrap();
    ep.shutdown().unwrap();
    domain.deregister(&ra).unwrap();
    domain.deregister(&rb).unwrap();
}

#[test]
fn send_without_posted_recv_reports_queue_full() {
    let domain = MockDomain::new();
    let (mut server, mut client) = connect_pair(&domain);
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    let slice = RegisteredSlice::new(&region, 0, 8).unwrap();
    client.post_send(slice, 1).unwrap();

    let mut send_cq = Vec::new();
    client.poll_completions(&mut send_cq).unwrap();
    assert_eq!(send_cq[0].ctx, 1);
    assert!(matches!(&send_cq[0].result, Err(RdmaError::QueueFull)));

    let mut recv_cq = Vec::new();
    assert_eq!(server.poll_completions(&mut recv_cq).unwrap(), 0);

    server.shutdown().unwrap();
    client.shutdown().unwrap();
    domain.deregister(&region).unwrap();
}

#[test]
fn operations_require_connection() {
    let domain = MockDomain::new();
    let mut buf = AlignedBuffer::new(16).unwrap();
    let mut other_buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    let other_region = register(&domain, other_buf.as_mut_slice(), Access::data_plane());
    let mut ep = domain.create_endpoint(8, 8).unwrap();
    let slice = RegisteredSlice::new(&region, 0, 8).unwrap();
    let remote = RemoteRegion::from_local(&other_region, 0, 8).unwrap();
    assert!(matches!(
        ep.post_send(slice, 1),
        Err(RdmaError::NotConnected)
    ));
    assert!(matches!(
        ep.post_write(slice, remote, 2),
        Err(RdmaError::NotConnected)
    ));
    assert!(matches!(
        ep.post_read(slice, remote, 3),
        Err(RdmaError::NotConnected)
    ));
    assert!(matches!(
        ep.post_inject_write(b"x", remote),
        Err(RdmaError::NotConnected)
    ));

    let mut client = domain.create_endpoint(8, 8).unwrap();
    let unknown = EndpointAddr::from_bytes(vec![0, 0, 0, 99]);
    assert!(matches!(
        runtime().block_on(client.connect(&unknown, 100)),
        Err(RdmaError::NotConnected)
    ));
    ep.shutdown().unwrap();
    client.shutdown().unwrap();
    domain.deregister(&region).unwrap();
    domain.deregister(&other_region).unwrap();
}

#[test]
fn reconnect_is_rejected() {
    let domain = MockDomain::new();
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let other = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let server_addr = server.local_addr().unwrap();
        let (connected, accepted) =
            tokio::join!(client.connect(&server_addr, 1000), server.accept(1000));
        connected.unwrap();
        accepted.unwrap();
        assert!(matches!(
            client.connect(&other.local_addr().unwrap(), 10).await,
            Err(RdmaError::InvalidConfig(_))
        ));
    });
}

#[test]
fn accept_times_out() {
    let domain = MockDomain::new();
    let mut server = domain.create_endpoint(8, 8).unwrap();
    assert!(matches!(
        runtime().block_on(server.accept(0)),
        Err(RdmaError::Timeout)
    ));
}

#[test]
fn accept_waits_for_connection_until_deadline() {
    let domain = MockDomain::new();
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        let (accepted, connected) = tokio::join!(server.accept(1000), client.connect(&addr, 1000));
        assert_eq!(accepted.unwrap(), client.local_addr().unwrap());
        connected.unwrap();
        server.shutdown().unwrap();
        client.shutdown().unwrap();
    });
}

#[test]
fn multiple_peers_are_rejected() {
    let domain = MockDomain::new();
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let mut other = domain.create_endpoint(8, 8).unwrap();
        let server_addr = server.local_addr().unwrap();
        let client_addr = client.local_addr().unwrap();
        let (connected, accepted) =
            tokio::join!(client.connect(&server_addr, 1000), server.accept(1000));
        connected.unwrap();
        assert_eq!(accepted.unwrap(), client_addr);
        assert!(matches!(
            other.connect(&server_addr, 1000).await,
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(
            other.connect(&client_addr, 1000).await,
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(
            server.accept(0).await,
            Err(RdmaError::InvalidConfig(_))
        ));
        server.shutdown().unwrap();
        client.shutdown().unwrap();
        other.shutdown().unwrap();
    });
}

#[test]
fn pending_connection_reserves_peer() {
    let domain = MockDomain::new();
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let mut other = domain.create_endpoint(8, 8).unwrap();
        let server_addr = server.local_addr().unwrap();
        let client_addr = client.local_addr().unwrap();
        let mut connecting = client.connect(&server_addr, 1000);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut connecting)
                .await
                .is_err()
        );
        assert!(matches!(
            other.connect(&server_addr, 1000).await,
            Err(RdmaError::InvalidConfig(_))
        ));
        assert_eq!(server.accept(1000).await.unwrap(), client_addr);
        connecting.await.unwrap();
        server.shutdown().unwrap();
        client.shutdown().unwrap();
        other.shutdown().unwrap();
    });
}

#[test]
fn connect_waits_for_accept_and_client_io_works_immediately() {
    let domain = MockDomain::new();
    let mut dst = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, dst.as_mut_slice(), Access::data_plane());
    let remote = RemoteRegion::from_local(&region, 0, 8).unwrap();
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        let client_addr = client.local_addr().unwrap();
        let mut connecting = client.connect(&addr, 1000);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut connecting)
                .await
                .is_err()
        );
        assert_eq!(server.accept(1000).await.unwrap(), client_addr);
        connecting.await.unwrap();
        assert_eq!(client.remote_addr().unwrap(), addr);
        client.post_inject_write(b"ok", remote).unwrap();
        server.shutdown().unwrap();
        client.shutdown().unwrap();
    });
    domain.deregister(&region).unwrap();
    assert_eq!(&dst.as_slice()[..2], b"ok");
}

#[test]
fn connect_timeout_cleans_pending_state() {
    let domain = MockDomain::new();
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        assert!(matches!(
            client.connect(&addr, 10).await,
            Err(RdmaError::Timeout)
        ));
        assert!(client.remote_addr().is_none());
        assert!(matches!(server.accept(0).await, Err(RdmaError::Timeout)));
        let (connected, accepted) = tokio::join!(client.connect(&addr, 1000), server.accept(1000));
        connected.unwrap();
        accepted.unwrap();
        server.shutdown().unwrap();
        client.shutdown().unwrap();
    });
}

#[test]
fn cancelled_connect_cleans_pending_state() {
    let domain = MockDomain::new();
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        let cancelled =
            tokio::time::timeout(Duration::from_millis(20), client.connect(&addr, 1000)).await;
        assert!(cancelled.is_err());
        assert!(client.remote_addr().is_none());
        assert!(matches!(server.accept(0).await, Err(RdmaError::Timeout)));
        let (connected, accepted) = tokio::join!(client.connect(&addr, 1000), server.accept(1000));
        connected.unwrap();
        accepted.unwrap();
        server.shutdown().unwrap();
        client.shutdown().unwrap();
    });
}

#[test]
fn cancelled_connect_after_accept_rolls_back_both_endpoints() {
    let domain = MockDomain::new();
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        let client_addr = client.local_addr().unwrap();
        let recv = RegisteredSlice::new(&region, 0, 8).unwrap();
        client.post_recv(recv, 41).unwrap();
        server.post_recv(recv, 42).unwrap();

        let mut connecting = client.connect(&addr, 1000);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(connecting.as_mut().poll(&mut cx), Poll::Pending));
        assert_eq!(server.accept(1000).await.unwrap(), client_addr);
        drop(connecting);

        assert!(server.remote_addr().is_none());
        assert!(client.remote_addr().is_none());
        let mut server_cq = Vec::new();
        assert_eq!(server.poll_completions(&mut server_cq).unwrap(), 1);
        assert_eq!(server_cq[0].ctx, 42);
        assert!(matches!(&server_cq[0].result, Err(RdmaError::NotConnected)));
        let mut cq = Vec::new();
        assert_eq!(client.poll_completions(&mut cq).unwrap(), 1);
        assert_eq!(cq[0].ctx, 41);
        assert!(matches!(&cq[0].result, Err(RdmaError::NotConnected)));
        assert_eq!(server.rx_size_left(), 8);
        assert_eq!(client.rx_size_left(), 8);

        let (connected, accepted) = tokio::join!(client.connect(&addr, 1000), server.accept(1000));
        connected.unwrap();
        accepted.unwrap();
        server.shutdown().unwrap();
        client.shutdown().unwrap();
    });
    domain.deregister(&region).unwrap();
}

#[test]
fn large_timeouts_do_not_panic() {
    let domain = MockDomain::new();
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), client.connect(&addr, u64::MAX))
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), server.accept(u64::MAX))
                .await
                .is_err()
        );
        server.shutdown().unwrap();
        client.shutdown().unwrap();
    });
}

#[test]
fn connect_validates_target_when_polled() {
    let domain = MockDomain::new();
    runtime().block_on(async {
        let server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        let fut = client.connect(&addr, 100);
        drop(server);
        assert!(matches!(fut.await, Err(RdmaError::NotConnected)));
    });
}

#[test]
fn write_length_mismatch_is_rejected() {
    let domain = MockDomain::new();
    let mut a = AlignedBuffer::new(16).unwrap();
    let mut b = AlignedBuffer::new(16).unwrap();
    let ra = register(&domain, a.as_mut_slice(), Access::data_plane());
    let rb = register(&domain, b.as_mut_slice(), Access::data_plane());
    let (mut server, mut ep) = connect_pair(&domain);

    let local = RegisteredSlice::new(&ra, 0, 5).unwrap();
    let remote = RemoteRegion::from_local(&rb, 0, 4).unwrap();
    assert!(matches!(
        ep.post_write(local, remote, 1),
        Err(RdmaError::InvalidConfig(_))
    ));
    assert!(matches!(
        ep.post_read(local, remote, 2),
        Err(RdmaError::InvalidConfig(_))
    ));

    server.shutdown().unwrap();
    ep.shutdown().unwrap();
    domain.deregister(&ra).unwrap();
    domain.deregister(&rb).unwrap();
}

#[test]
fn access_permissions_are_enforced() {
    let domain = MockDomain::new();
    let mut a = AlignedBuffer::new(16).unwrap();
    let mut b = AlignedBuffer::new(16).unwrap();
    let src = register(&domain, a.as_mut_slice(), Access::data_plane());
    let dst = register(&domain, b.as_mut_slice(), Access::none());
    let (mut server, mut ep) = connect_pair(&domain);

    let local = RegisteredSlice::new(&src, 0, 5).unwrap();
    let remote = RemoteRegion::from_local(&dst, 0, 5).unwrap();
    assert!(matches!(
        ep.post_write(local, remote, 1),
        Err(RdmaError::PermissionDenied(_))
    ));

    let recv = RegisteredSlice::new(&dst, 0, 5).unwrap();
    assert!(matches!(
        ep.post_recv(recv, 2),
        Err(RdmaError::PermissionDenied(_))
    ));

    server.shutdown().unwrap();
    ep.shutdown().unwrap();
    domain.deregister(&src).unwrap();
    domain.deregister(&dst).unwrap();
}

#[test]
fn descriptors_are_validated_before_allocation() {
    let domain = MockDomain::new();
    let mut src = AlignedBuffer::new(16).unwrap();
    let mut dst = AlignedBuffer::new(16).unwrap();
    let src_region = register(&domain, src.as_mut_slice(), Access::data_plane());
    let dst_region = register(&domain, dst.as_mut_slice(), Access::data_plane());
    let (mut server, mut ep) = connect_pair(&domain);

    assert!(matches!(
        RegisteredSlice::new(&src_region, 0, usize::MAX),
        Err(RdmaError::InvalidConfig(_))
    ));
    assert!(matches!(
        RegisteredSlice::new(&src_region, usize::MAX, 1),
        Err(RdmaError::InvalidConfig(_))
    ));
    assert!(matches!(
        MemoryRegion::new(1, u64::MAX, 2, 1),
        Err(RdmaError::InvalidConfig(_))
    ));
    assert!(matches!(
        RemoteRegion::new(u64::MAX, 2, 1),
        Err(RdmaError::InvalidConfig(_))
    ));

    let real_len = src_region.len();
    let inflated = MemoryRegion::new(
        src_region.id(),
        src_region.addr(),
        real_len + 8,
        src_region.key(),
    )
    .unwrap();
    let forged_len = RegisteredSlice::new(&inflated, 0, real_len + 8).unwrap();
    assert!(matches!(
        ep.post_send(forged_len, 9),
        Err(RdmaError::InvalidConfig(_))
    ));
    assert!(matches!(
        ep.post_recv(forged_len, 10),
        Err(RdmaError::InvalidConfig(_))
    ));
    let relocated = MemoryRegion::new(
        src_region.id(),
        src_region.addr() + 8,
        real_len - 8,
        src_region.key(),
    )
    .unwrap();
    let forged_base = RegisteredSlice::new(&relocated, 0, 8).unwrap();
    assert!(matches!(
        ep.post_send(forged_base, 11),
        Err(RdmaError::InvalidConfig(_))
    ));
    assert!(matches!(
        ep.post_recv(forged_base, 12),
        Err(RdmaError::InvalidConfig(_))
    ));

    let local = RegisteredSlice::new(&src_region, 0, 8).unwrap();
    let out_of_range = RemoteRegion::new(dst_region.addr() + 12, 8, dst_region.key()).unwrap();
    assert!(matches!(
        ep.post_write(local, out_of_range, 5),
        Err(RdmaError::InvalidConfig(_))
    ));
    assert!(matches!(
        ep.post_read(local, out_of_range, 6),
        Err(RdmaError::InvalidConfig(_))
    ));
    assert!(matches!(
        ep.post_inject_write(b"x", out_of_range),
        Err(RdmaError::InvalidConfig(_))
    ));
    let bad_addr =
        RemoteRegion::new(dst_region.addr().saturating_sub(1), 8, dst_region.key()).unwrap();
    assert!(matches!(
        ep.post_write(local, bad_addr, 7),
        Err(RdmaError::InvalidConfig(_))
    ));
    let unknown_region = RemoteRegion::new(dst_region.addr(), 8, u64::MAX).unwrap();
    assert!(matches!(
        ep.post_write(local, unknown_region, 8),
        Err(RdmaError::InvalidConfig(_))
    ));

    server.shutdown().unwrap();
    ep.shutdown().unwrap();
    domain.deregister(&src_region).unwrap();
    domain.deregister(&dst_region).unwrap();
}

#[test]
fn oversized_message_reports_completion_error() {
    let domain = MockDomain::new();
    let (mut server, mut client) = connect_pair(&domain);
    let mut recv_buf = AlignedBuffer::new(16).unwrap();
    let mut send_buf = AlignedBuffer::new(16).unwrap();
    send_buf.as_mut_slice()[..10].copy_from_slice(b"hello rdma");
    let recv_region = register(&domain, recv_buf.as_mut_slice(), Access::data_plane());
    let send_region = register(&domain, send_buf.as_mut_slice(), Access::data_plane());

    let recv = RegisteredSlice::new(&recv_region, 0, 4).unwrap();
    server.post_recv(recv, 1).unwrap();
    let send = RegisteredSlice::new(&send_region, 0, 10).unwrap();
    client.post_send(send, 2).unwrap();

    let mut recv_cq = Vec::new();
    server.poll_completions(&mut recv_cq).unwrap();
    assert_eq!(recv_cq[0].ctx, 1);
    assert!(recv_cq[0].result.is_err());

    let mut send_cq = Vec::new();
    client.poll_completions(&mut send_cq).unwrap();
    assert_eq!(send_cq[0].ctx, 2);
    assert!(send_cq[0].result.is_err());

    server.shutdown().unwrap();
    client.shutdown().unwrap();
    domain.deregister(&recv_region).unwrap();
    domain.deregister(&send_region).unwrap();
}

#[test]
fn deregister_unknown_region_is_rejected() {
    let domain = MockDomain::new();
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    domain.deregister(&region).unwrap();
    assert!(matches!(
        domain.deregister(&region),
        Err(RdmaError::InvalidConfig(_))
    ));

    let mut empty: [u8; 0] = [];
    // SAFETY: the empty slice is rejected before any pointer is stored.
    let result = unsafe { domain.register(&mut empty, Access::data_plane()) };
    assert!(matches!(result, Err(RdmaError::InvalidConfig(_))));
}

#[test]
fn shutdown_is_terminal() {
    let domain = MockDomain::new();
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    let (mut server, mut client) = connect_pair(&domain);
    let mut other = domain.create_endpoint(8, 8).unwrap();
    let other_addr = other.local_addr().unwrap();
    let slice = RegisteredSlice::new(&region, 0, 8).unwrap();
    client.shutdown().unwrap();

    assert!(matches!(
        client.post_recv(slice, 1),
        Err(RdmaError::NotConnected)
    ));
    assert!(matches!(
        client.post_send(slice, 2),
        Err(RdmaError::NotConnected)
    ));
    assert!(matches!(
        runtime().block_on(client.accept(0)),
        Err(RdmaError::NotConnected)
    ));
    assert!(matches!(
        runtime().block_on(client.connect(&other_addr, 100)),
        Err(RdmaError::NotConnected)
    ));

    server.shutdown().unwrap();
    other.shutdown().unwrap();
    domain.deregister(&region).unwrap();
}

#[test]
fn shutdown_flushes_pending_receives() {
    let domain = MockDomain::new();
    let (mut server, mut client) = connect_pair(&domain);
    let mut server_buf = AlignedBuffer::new(16).unwrap();
    let mut client_buf = AlignedBuffer::new(16).unwrap();
    let server_region = register(&domain, server_buf.as_mut_slice(), Access::data_plane());
    let client_region = register(&domain, client_buf.as_mut_slice(), Access::data_plane());
    let server_recv = RegisteredSlice::new(&server_region, 0, 8).unwrap();
    server.post_recv(server_recv, 1).unwrap();
    let client_recv = RegisteredSlice::new(&client_region, 0, 8).unwrap();
    client.post_recv(client_recv, 2).unwrap();

    server.shutdown().unwrap();

    let mut server_cq = Vec::new();
    server.poll_completions(&mut server_cq).unwrap();
    assert_eq!(server_cq.len(), 1);
    assert_eq!(server_cq[0].ctx, 1);
    assert!(matches!(&server_cq[0].result, Err(RdmaError::NotConnected)));
    let mut client_cq = Vec::new();
    client.poll_completions(&mut client_cq).unwrap();
    assert_eq!(client_cq.len(), 1);
    assert_eq!(client_cq[0].ctx, 2);
    assert!(matches!(&client_cq[0].result, Err(RdmaError::NotConnected)));
    assert!(client.remote_addr().is_none());

    client.shutdown().unwrap();
    domain.deregister(&server_region).unwrap();
    domain.deregister(&client_region).unwrap();
}

#[test]
fn unpolled_receive_completions_count_toward_capacity() {
    let domain = MockDomain::new();
    let pool = HeapBufferPool::new(64);
    let mut server_buf = pool.acquire().unwrap();
    let mut client_buf = pool.acquire().unwrap();
    client_buf.as_mut_slice()[..5].copy_from_slice(b"hello");
    let server_region = register(&domain, server_buf.as_mut_slice(), Access::data_plane());
    let client_region = register(&domain, client_buf.as_mut_slice(), Access::data_plane());
    let (mut server, mut client) = runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 1).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        let (connected, accepted) = tokio::join!(client.connect(&addr, 1000), server.accept(1000));
        connected.unwrap();
        accepted.unwrap();
        (server, client)
    });

    let recv = RegisteredSlice::new(&server_region, 0, 5).unwrap();
    server.post_recv(recv, 1).unwrap();
    let send = RegisteredSlice::new(&client_region, 0, 5).unwrap();
    client.post_send(send, 2).unwrap();
    let mut client_cq = Vec::new();
    client.poll_completions(&mut client_cq).unwrap();
    assert_eq!(client_cq.len(), 1);

    assert_eq!(server.rx_size_left(), 0);
    assert!(matches!(
        server.post_recv(recv, 3),
        Err(RdmaError::QueueFull)
    ));
    let mut server_cq = Vec::new();
    assert_eq!(server.poll_completions(&mut server_cq).unwrap(), 1);
    assert_eq!(server_cq[0].ctx, 1);
    assert_eq!(server_cq[0].transferred(), Some(5));
    assert_eq!(server.rx_size_left(), 1);

    server.post_recv(recv, 4).unwrap();
    server.shutdown().unwrap();
    let mut drained = Vec::new();
    server.poll_completions(&mut drained).unwrap();
    client.shutdown().unwrap();
    domain.deregister(&server_region).unwrap();
    domain.deregister(&client_region).unwrap();
    assert_eq!(&server_buf.as_slice()[..5], b"hello");
}

#[test]
fn domains_do_not_share_ids() {
    let domain_a = MockDomain::new();
    let domain_b = MockDomain::new();
    let ep_a = domain_a.create_endpoint(8, 8).unwrap();
    let mut ep_b = domain_b.create_endpoint(8, 8).unwrap();
    let addr_a = ep_a.local_addr().unwrap();
    assert!(matches!(
        runtime().block_on(ep_b.connect(&addr_a, 100)),
        Err(RdmaError::NotConnected)
    ));
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain_a, buf.as_mut_slice(), Access::data_plane());
    assert!(matches!(
        domain_b.deregister(&region),
        Err(RdmaError::InvalidConfig(_))
    ));
    domain_a.deregister(&region).unwrap();
}

#[test]
fn shutdown_releases_endpoint() {
    let domain = MockDomain::new();
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    let (mut server, mut client) = connect_pair(&domain);
    let client_addr = client.local_addr().unwrap();
    client.shutdown().unwrap();
    assert!(client.remote_addr().is_none());
    assert!(server.remote_addr().is_none());

    let slice = RegisteredSlice::new(&region, 0, 8).unwrap();
    assert!(matches!(
        client.post_send(slice, 1),
        Err(RdmaError::NotConnected)
    ));

    let mut other = domain.create_endpoint(8, 8).unwrap();
    assert!(matches!(
        runtime().block_on(other.connect(&client_addr, 100)),
        Err(RdmaError::NotConnected)
    ));
    server.shutdown().unwrap();
    other.shutdown().unwrap();
    domain.deregister(&region).unwrap();
}

#[test]
fn dropped_endpoint_releases_address() {
    let domain = MockDomain::new();
    let (mut server, client_addr) = runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        let (connected, accepted) = tokio::join!(client.connect(&addr, 1000), server.accept(1000));
        connected.unwrap();
        accepted.unwrap();
        (server, client.local_addr().unwrap())
    });

    assert!(matches!(
        runtime().block_on(server.accept(0)),
        Err(RdmaError::Timeout)
    ));

    let mut other = domain.create_endpoint(8, 8).unwrap();
    assert!(matches!(
        runtime().block_on(other.connect(&client_addr, 100)),
        Err(RdmaError::NotConnected)
    ));
}
