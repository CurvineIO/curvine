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

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

fn register(domain: &MockDomain, buffer: &mut [u8], access: Access) -> MemoryRegion {
    // SAFETY: the buffer outlives its registration within each test.
    unsafe { domain.register(buffer, access) }.unwrap()
}

fn connect_pair(domain: &MockDomain) -> (Box<dyn RdmaEndpoint>, Box<dyn RdmaEndpoint>) {
    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        client.connect(&addr, 1000).await.unwrap();
        server.accept(1000).await.unwrap();
        (server, client)
    })
}

#[test]
fn endpoints_connect_and_exchange_messages() {
    let domain = MockDomain::new();
    let pool = HeapBufferPool::new(64);
    let mut server_buf = pool.acquire().unwrap();
    let mut client_buf = pool.acquire().unwrap();
    let server_region = register(&domain, server_buf.as_mut_slice(), Access::data_plane());
    let client_region = register(&domain, client_buf.as_mut_slice(), Access::data_plane());
    client_buf.as_mut_slice()[..10].copy_from_slice(b"hello rdma");

    runtime().block_on(async {
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();

        let server_addr = server.local_addr().unwrap();
        client.connect(&server_addr, 1000).await.unwrap();
        let peer = server.accept(1000).await.unwrap();
        assert_eq!(peer, client.local_addr().unwrap());

        let recv_slice = RegisteredSlice::new(&server_region, 0, 64).unwrap();
        server.post_recv(recv_slice, 7).unwrap();
        let send_slice = RegisteredSlice::new(&client_region, 0, 10).unwrap();
        client.post_send(send_slice, 9).unwrap();

        let mut completions = Vec::new();
        assert_eq!(server.poll_completions(&mut completions).unwrap(), 1);
        assert_eq!(completions[0].ctx, 7);
        assert_eq!(completions[0].transferred(), Some(10));
        assert_eq!(&server_buf.as_slice()[..10], b"hello rdma");

        let mut completions = Vec::new();
        assert_eq!(client.poll_completions(&mut completions).unwrap(), 1);
        assert_eq!(completions[0].ctx, 9);
        assert_eq!(server.rx_size_left(), 8);
        assert_eq!(client.tx_size_left(), 8);
    });

    domain.deregister(&server_region).unwrap();
    domain.deregister(&client_region).unwrap();
}

#[test]
fn one_sided_write_and_read_round_trip() {
    let domain = MockDomain::new();
    let pool = HeapBufferPool::new(64);
    let mut src = pool.acquire().unwrap();
    let mut dst = pool.acquire().unwrap();
    src.as_mut_slice()[..5].copy_from_slice(b"curv!");
    let src_region = register(&domain, src.as_mut_slice(), Access::data_plane());
    let dst_region = register(&domain, dst.as_mut_slice(), Access::data_plane());
    let mut ep = domain.create_endpoint(8, 8).unwrap();

    let src_slice = RegisteredSlice::new(&src_region, 0, 5).unwrap();
    let dst_remote = RemoteRegion::from_local(&dst_region, 0, 5).unwrap();
    ep.post_write(src_slice, dst_remote, 1).unwrap();
    assert_eq!(&dst.as_slice()[..5], b"curv!");

    src.as_mut_slice()[..5].copy_from_slice(b"fare!");
    let src_remote = RemoteRegion::from_local(&src_region, 0, 5).unwrap();
    let dst_slice = RegisteredSlice::new(&dst_region, 0, 5).unwrap();
    ep.post_read(dst_slice, src_remote, 2).unwrap();
    assert_eq!(&dst.as_slice()[..5], b"fare!");

    let mut completions = Vec::new();
    ep.poll_completions(&mut completions).unwrap();
    assert_eq!(completions.len(), 2);
    assert!(completions.iter().all(Completion::is_ok));

    domain.deregister(&src_region).unwrap();
    domain.deregister(&dst_region).unwrap();
}

#[test]
fn inject_write_is_bounded() {
    let domain = MockDomain::new();
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    let mut ep = domain.create_endpoint(8, 8).unwrap();
    let remote = RemoteRegion::from_local(&region, 0, 16).unwrap();

    ep.post_inject_write(b"1234567", remote).unwrap();
    assert_eq!(&buf.as_slice()[..7], b"1234567");
    assert!(ep.post_inject_write(b"0123456789", remote).is_err());
    domain.deregister(&region).unwrap();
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
    domain.deregister(&region).unwrap();
}

#[test]
fn tx_queue_is_bounded() {
    let domain = MockDomain::new();
    let mut a = AlignedBuffer::new(16).unwrap();
    let mut b = AlignedBuffer::new(16).unwrap();
    let ra = register(&domain, a.as_mut_slice(), Access::data_plane());
    let rb = register(&domain, b.as_mut_slice(), Access::data_plane());
    let mut ep = domain.create_endpoint(1, 8).unwrap();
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
    domain.deregister(&region).unwrap();
}

#[test]
fn operations_require_connection() {
    let domain = MockDomain::new();
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    let mut ep = domain.create_endpoint(8, 8).unwrap();
    let slice = RegisteredSlice::new(&region, 0, 8).unwrap();
    assert!(matches!(
        ep.post_send(slice, 1),
        Err(RdmaError::NotConnected)
    ));

    let mut client = domain.create_endpoint(8, 8).unwrap();
    let unknown = EndpointAddr::from_bytes(vec![0, 0, 0, 99]);
    assert!(matches!(
        runtime().block_on(client.connect(&unknown, 100)),
        Err(RdmaError::NotConnected)
    ));
    domain.deregister(&region).unwrap();
}

#[test]
fn reconnect_is_rejected() {
    let domain = MockDomain::new();
    runtime().block_on(async {
        let server = domain.create_endpoint(8, 8).unwrap();
        let other = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        client
            .connect(&server.local_addr().unwrap(), 10)
            .await
            .unwrap();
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
fn write_length_mismatch_is_rejected() {
    let domain = MockDomain::new();
    let mut a = AlignedBuffer::new(16).unwrap();
    let mut b = AlignedBuffer::new(16).unwrap();
    let ra = register(&domain, a.as_mut_slice(), Access::data_plane());
    let rb = register(&domain, b.as_mut_slice(), Access::data_plane());
    let mut ep = domain.create_endpoint(8, 8).unwrap();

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
    let mut ep = domain.create_endpoint(8, 8).unwrap();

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

    domain.deregister(&src).unwrap();
    domain.deregister(&dst).unwrap();
}

#[test]
fn oversized_message_reports_completion_error() {
    let domain = MockDomain::new();
    let (mut server, mut client) = connect_pair(&domain);
    let mut recv_buf = AlignedBuffer::new(16).unwrap();
    let mut send_buf = AlignedBuffer::new(16).unwrap();
    let recv_region = register(&domain, recv_buf.as_mut_slice(), Access::data_plane());
    let send_region = register(&domain, send_buf.as_mut_slice(), Access::data_plane());
    send_buf.as_mut_slice()[..10].copy_from_slice(b"hello rdma");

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
fn shutdown_releases_endpoint() {
    let domain = MockDomain::new();
    let mut buf = AlignedBuffer::new(16).unwrap();
    let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
    let (mut server, mut client) = connect_pair(&domain);
    let client_addr = client.local_addr().unwrap();
    client.shutdown().unwrap();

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
    domain.deregister(&region).unwrap();
}

#[test]
fn dropped_endpoint_releases_address() {
    let domain = MockDomain::new();
    let (mut server, client_addr) = runtime().block_on(async {
        let server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let addr = server.local_addr().unwrap();
        client.connect(&addr, 1000).await.unwrap();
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
