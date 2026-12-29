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

#[cfg(not(feature = "libfabric"))]
mod stub_tests {
    use curvine_libfabric::{LibfabricDomain, LibfabricEndpoint};
    use curvine_rdma::{RdmaEndpoint, RdmaError};

    #[test]
    fn feature_off_reports_unsupported() {
        let err = LibfabricDomain::open_with_node("127.0.0.1").err().unwrap();
        assert!(matches!(err, RdmaError::Unsupported(_)));
        let err = LibfabricDomain::open().err().unwrap();
        assert!(matches!(err, RdmaError::Unsupported(_)));
    }

    #[test]
    fn types_are_send() {
        fn assert_send<T: Send>() {}
        assert_send::<LibfabricDomain>();
        assert_send::<LibfabricEndpoint>();
        fn _accepts_trait<T: RdmaEndpoint>() {}
        _accepts_trait::<LibfabricEndpoint>();
    }
}

#[cfg(feature = "libfabric")]
mod libfabric_tests {
    use curvine_libfabric::{LibfabricDomain, LibfabricEndpoint};
    use curvine_rdma::{
        Access, AlignedBuffer, Completion, EndpointAddr, MemoryRegion, RdmaEndpoint, RdmaError,
        RegisteredSlice, RemoteRegion,
    };
    use std::time::{Duration, Instant};

    fn register(domain: &LibfabricDomain, buf: &mut [u8], access: Access) -> MemoryRegion {
        // SAFETY: the buffer outlives the region in each test.
        unsafe { domain.register(buf, access).unwrap() }
    }

    async fn connect_pair(server: &mut LibfabricEndpoint, client: &mut LibfabricEndpoint) {
        let server_addr = server.local_addr().unwrap();
        let client_addr = client.local_addr().unwrap();
        let (connect_res, accept_res) =
            tokio::join!(client.connect(&server_addr, 5000), server.accept(5000));
        connect_res.unwrap();
        let accepted = accept_res.unwrap();
        assert_eq!(accepted, client_addr);
        assert_eq!(server.remote_addr(), Some(client_addr));
        assert_eq!(client.remote_addr(), Some(server_addr));
    }

    fn wait_for(
        server: &mut LibfabricEndpoint,
        client: &mut LibfabricEndpoint,
        server_out: &mut Vec<Completion>,
        client_out: &mut Vec<Completion>,
        want_server: usize,
        want_client: usize,
        mut done: impl FnMut() -> bool,
    ) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            server.poll_completions(server_out).unwrap();
            client.poll_completions(client_out).unwrap();
            if server_out.len() >= want_server && client_out.len() >= want_client && done() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out: server={server_out:?} client={client_out:?}"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn types_are_send_and_domain_is_sync() {
        fn assert_send<T: Send>() {}
        fn assert_sync<T: Sync>() {}
        assert_send::<LibfabricDomain>();
        assert_send::<LibfabricEndpoint>();
        assert_sync::<LibfabricDomain>();
    }

    #[test]
    fn open_and_create_endpoint() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        assert!(domain.max_inject_write() > 0);
        assert!(matches!(
            domain.create_endpoint(0, 4),
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(
            domain.create_endpoint(4, 0),
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(
            domain.create_endpoint(u32::MAX as usize, 1),
            Err(RdmaError::InvalidConfig(_))
        ));
        let ep = domain.create_endpoint(4, 4).unwrap();
        assert!(!ep.local_addr().unwrap().as_bytes().is_empty());
        assert_eq!(ep.tx_size_left(), 4);
        assert_eq!(ep.rx_size_left(), 4);
        assert!(ep.remote_addr().is_none());
    }

    #[tokio::test]
    async fn connect_rejects_bad_targets_and_times_out() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let server_addr = server.local_addr().unwrap();
        let mut dummy = domain.create_endpoint(8, 8).unwrap();

        let self_addr = dummy.local_addr().unwrap();
        assert!(matches!(
            dummy.connect(&self_addr, 10).await,
            Err(RdmaError::InvalidConfig(_))
        ));
        let mut bad = vec![9u8];
        bad.extend_from_slice(server_addr.as_bytes());
        assert!(matches!(
            dummy.connect(&EndpointAddr::from_bytes(bad), 10).await,
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(server.accept(0).await, Err(RdmaError::Timeout)));
        assert!(matches!(server.accept(5).await, Err(RdmaError::Timeout)));
        assert!(server.remote_addr().is_none());

        connect_pair(&mut server, &mut client).await;

        assert!(matches!(
            client.connect(&server_addr, 100).await,
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(
            server.accept(100).await,
            Err(RdmaError::InvalidConfig(_))
        ));
        server.shutdown().unwrap();
        client.shutdown().unwrap();
        assert!(matches!(
            server.accept(10).await,
            Err(RdmaError::NotConnected)
        ));
        assert!(matches!(
            client.connect(&server_addr, 10).await,
            Err(RdmaError::NotConnected)
        ));
    }

    #[tokio::test]
    async fn sequential_connect_then_accept_reserves_target() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let mut other = domain.create_endpoint(8, 8).unwrap();
        let server_addr = server.local_addr().unwrap();
        let client_addr = client.local_addr().unwrap();

        let mut connecting = client.connect(&server_addr, 5000);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut connecting)
                .await
                .is_err()
        );
        assert_eq!(server.remote_addr(), None);
        assert!(matches!(
            other.connect(&client_addr, 100).await,
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(
            other.connect(&server_addr, 100).await,
            Err(RdmaError::InvalidConfig(_))
        ));

        let accepted = server.accept(5000).await.unwrap();
        connecting.await.unwrap();
        assert_eq!(client.remote_addr(), Some(server_addr.clone()));
        assert_eq!(accepted, client_addr);
        assert_eq!(server.remote_addr(), Some(client_addr));

        let mut server_buf = AlignedBuffer::new(64).unwrap();
        let mut client_buf = AlignedBuffer::new(64).unwrap();
        let server_region = register(&domain, server_buf.as_mut_slice(), Access::data_plane());
        let client_region = register(&domain, client_buf.as_mut_slice(), Access::data_plane());

        server
            .post_recv(RegisteredSlice::new(&server_region, 0, 5).unwrap(), 11)
            .unwrap();
        client_buf.as_mut_slice()[..5].copy_from_slice(b"hello");
        client
            .post_send(RegisteredSlice::new(&client_region, 0, 5).unwrap(), 12)
            .unwrap();

        let mut server_out = Vec::new();
        let mut client_out = Vec::new();
        wait_for(
            &mut server,
            &mut client,
            &mut server_out,
            &mut client_out,
            1,
            1,
            || true,
        );
        assert_eq!(server_out[0].ctx, 11);
        assert_eq!(server_out[0].transferred(), Some(5));
        assert_eq!(client_out[0].ctx, 12);
        assert_eq!(client_out[0].transferred(), Some(5));
        assert_eq!(&server_buf.as_slice()[..5], b"hello");

        server.shutdown().unwrap();
        client.shutdown().unwrap();
        other.shutdown().unwrap();
        domain.deregister(&server_region).unwrap();
        domain.deregister(&client_region).unwrap();
    }

    #[tokio::test]
    async fn cancelled_connect_releases_target_reservation() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let mut other = domain.create_endpoint(8, 8).unwrap();
        let server_addr = server.local_addr().unwrap();

        let cancelled = tokio::time::timeout(
            Duration::from_millis(50),
            client.connect(&server_addr, 5000),
        )
        .await;
        assert!(cancelled.is_err());
        assert_eq!(client.remote_addr(), None);

        let mut retry = other.connect(&server_addr, 1000);
        assert!(tokio::time::timeout(Duration::from_millis(50), &mut retry)
            .await
            .is_err());
        drop(retry);
        assert_eq!(other.remote_addr(), None);

        server.shutdown().unwrap();
        other.shutdown().unwrap();
        let _ = client.shutdown();
    }

    #[tokio::test]
    async fn cancelled_accept_restores_listener() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let server_addr = server.local_addr().unwrap();

        let connect_addr = server_addr.clone();
        let connecting = tokio::spawn(async move { client.connect(&connect_addr, 5000).await });
        tokio::task::yield_now().await;

        let mut accept = Box::pin(server.accept(5000));
        let cancelled = tokio::select! {
            biased;
            result = &mut accept => panic!("accept unexpectedly completed: {result:?}"),
            _ = tokio::task::yield_now() => true,
        };
        assert!(cancelled);
        drop(accept);

        connecting.abort();
        let _ = connecting.await;

        assert_eq!(server.local_addr().unwrap(), server_addr);
        let mut next = domain.create_endpoint(8, 8).unwrap();
        connect_pair(&mut server, &mut next).await;
        server.shutdown().unwrap();
        next.shutdown().unwrap();
    }

    #[tokio::test]
    async fn post_recv_after_shutdown_reports_not_connected() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        connect_pair(&mut server, &mut client).await;

        let mut buf = AlignedBuffer::new(64).unwrap();
        let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
        server.shutdown().unwrap();
        let slice = RegisteredSlice::new(&region, 0, 4).unwrap();
        assert!(matches!(
            server.post_recv(slice, 1),
            Err(RdmaError::NotConnected)
        ));
        assert_eq!(server.rx_size_left(), 8);
        domain.deregister(&region).unwrap();
        client.shutdown().unwrap();
    }

    #[tokio::test]
    async fn connect_retries_after_timeout_and_cancellation() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let server_addr = server.local_addr().unwrap();

        assert!(matches!(
            client.connect(&server_addr, 10).await,
            Err(RdmaError::Timeout)
        ));
        assert_eq!(client.remote_addr(), None);
        assert!(matches!(server.accept(0).await, Err(RdmaError::Timeout)));
        let client_addr = client.local_addr().unwrap();
        let (connected, accepted) =
            tokio::join!(client.connect(&server_addr, 1000), server.accept(1000));
        connected.unwrap();
        assert_eq!(accepted.unwrap(), client_addr);
        server.shutdown().unwrap();
        client.shutdown().unwrap();

        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        let server_addr = server.local_addr().unwrap();
        let cancelled = tokio::time::timeout(
            Duration::from_millis(20),
            client.connect(&server_addr, 5000),
        )
        .await;
        assert!(cancelled.is_err());
        assert_eq!(client.remote_addr(), None);
        assert!(matches!(server.accept(0).await, Err(RdmaError::Timeout)));
        let client_addr = client.local_addr().unwrap();
        let (connected, accepted) =
            tokio::join!(client.connect(&server_addr, 1000), server.accept(1000));
        connected.unwrap();
        assert_eq!(accepted.unwrap(), client_addr);
        server.shutdown().unwrap();
        client.shutdown().unwrap();
    }

    #[tokio::test]
    async fn message_send_and_recv() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        connect_pair(&mut server, &mut client).await;

        let mut recv_buf = AlignedBuffer::new(64).unwrap();
        let mut send_buf = AlignedBuffer::new(64).unwrap();
        send_buf.as_mut_slice()[..11].copy_from_slice(b"hello libfb");
        let recv_region = register(&domain, recv_buf.as_mut_slice(), Access::data_plane());
        let send_region = register(&domain, send_buf.as_mut_slice(), Access::data_plane());

        server
            .post_recv(RegisteredSlice::new(&recv_region, 4, 11).unwrap(), 1)
            .unwrap();
        client
            .post_send(RegisteredSlice::new(&send_region, 0, 11).unwrap(), 2)
            .unwrap();
        assert_eq!(client.tx_size_left(), 7);
        assert_eq!(server.rx_size_left(), 7);

        let mut server_out = Vec::new();
        let mut client_out = Vec::new();
        wait_for(
            &mut server,
            &mut client,
            &mut server_out,
            &mut client_out,
            1,
            1,
            || true,
        );
        assert_eq!(server_out[0].ctx, 1);
        assert_eq!(server_out[0].transferred(), Some(11));
        assert_eq!(client_out[0].ctx, 2);
        assert_eq!(client_out[0].transferred(), Some(11));
        assert_eq!(&recv_buf.as_slice()[4..15], b"hello libfb");
        assert_eq!(client.tx_size_left(), 8);
        assert_eq!(server.rx_size_left(), 8);

        server.shutdown().unwrap();
        client.shutdown().unwrap();
        domain.deregister(&recv_region).unwrap();
        domain.deregister(&send_region).unwrap();
    }

    #[tokio::test]
    async fn rma_write_read_and_inject() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        connect_pair(&mut server, &mut client).await;

        let mut src_buf = AlignedBuffer::new(64).unwrap();
        let mut dst_buf = AlignedBuffer::new(64).unwrap();
        let mut peer_src_buf = AlignedBuffer::new(64).unwrap();
        let src_region = register(&domain, src_buf.as_mut_slice(), Access::data_plane());
        let dst_region = register(&domain, dst_buf.as_mut_slice(), Access::data_plane());
        let peer_src_region = register(&domain, peer_src_buf.as_mut_slice(), Access::data_plane());

        src_buf.as_mut_slice()[..8].copy_from_slice(b"write-me");
        let remote = RemoteRegion::from_local(&dst_region, 0, 8).unwrap();
        client
            .post_write(RegisteredSlice::new(&src_region, 0, 8).unwrap(), remote, 10)
            .unwrap();

        let mut server_out = Vec::new();
        let mut client_out = Vec::new();
        wait_for(
            &mut server,
            &mut client,
            &mut server_out,
            &mut client_out,
            0,
            1,
            || &dst_buf.as_slice()[..8] == b"write-me",
        );
        assert_eq!(client_out[0].ctx, 10);
        assert_eq!(client_out[0].transferred(), Some(8));
        assert_eq!(&dst_buf.as_slice()[..8], b"write-me");

        client_out.clear();
        peer_src_buf.as_mut_slice()[8..16].copy_from_slice(b"read-me!");
        let remote_read = RemoteRegion::from_local(&peer_src_region, 8, 8).unwrap();
        let mut read_dst = AlignedBuffer::new(64).unwrap();
        let read_region = register(&domain, read_dst.as_mut_slice(), Access::data_plane());
        client
            .post_read(
                RegisteredSlice::new(&read_region, 0, 8).unwrap(),
                remote_read,
                20,
            )
            .unwrap();
        wait_for(
            &mut server,
            &mut client,
            &mut server_out,
            &mut client_out,
            0,
            1,
            || &read_dst.as_slice()[..8] == b"read-me!",
        );
        assert_eq!(client_out[0].ctx, 20);
        assert_eq!(&read_dst.as_slice()[..8], b"read-me!");

        let t_before = client.tx_size_left();
        let inject_remote = RemoteRegion::from_local(&dst_region, 16, 4).unwrap();
        client.post_inject_write(b"tiny", inject_remote).unwrap();
        assert_eq!(client.tx_size_left(), t_before - 1);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            server.poll_completions(&mut Vec::new()).unwrap();
            client.poll_completions(&mut Vec::new()).unwrap();
            if client.tx_size_left() == t_before {
                break;
            }
            assert!(Instant::now() < deadline, "inject completion not reaped");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(&dst_buf.as_slice()[16..20], b"tiny");

        let too_big = vec![0x5a; domain.max_inject_write() + 1];
        assert!(matches!(
            client.post_inject_write(
                &too_big,
                RemoteRegion::from_local(&dst_region, 0, 8).unwrap()
            ),
            Err(RdmaError::InvalidConfig(_))
        ));

        server.shutdown().unwrap();
        client.shutdown().unwrap();
        domain.deregister(&src_region).unwrap();
        domain.deregister(&dst_region).unwrap();
        domain.deregister(&peer_src_region).unwrap();
        domain.deregister(&read_region).unwrap();
    }

    #[tokio::test]
    async fn permissions_and_descriptors_are_validated() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(8, 8).unwrap();
        let mut client = domain.create_endpoint(8, 8).unwrap();
        connect_pair(&mut server, &mut client).await;

        let mut src_buf = AlignedBuffer::new(32).unwrap();
        let mut none_buf = AlignedBuffer::new(32).unwrap();
        let mut local_only_buf = AlignedBuffer::new(32).unwrap();
        let src_region = register(&domain, src_buf.as_mut_slice(), Access::data_plane());
        let none_region = register(&domain, none_buf.as_mut_slice(), Access::none());
        let local_region = register(
            &domain,
            local_only_buf.as_mut_slice(),
            Access::from_bits(Access::LOCAL_WRITE).unwrap(),
        );

        let local = RegisteredSlice::new(&src_region, 0, 8).unwrap();
        let remote_none = RemoteRegion::from_local(&none_region, 0, 8).unwrap();
        assert!(matches!(
            client.post_write(local, remote_none, 1),
            Err(RdmaError::PermissionDenied(_))
        ));
        assert!(matches!(
            client.post_read(local, remote_none, 2),
            Err(RdmaError::PermissionDenied(_))
        ));
        let recv_none = RegisteredSlice::new(&none_region, 0, 8).unwrap();
        assert!(matches!(
            server.post_recv(recv_none, 3),
            Err(RdmaError::PermissionDenied(_))
        ));
        let remote_local_only = RemoteRegion::from_local(&local_region, 0, 8).unwrap();
        assert!(matches!(
            client.post_write(local, remote_local_only, 4),
            Err(RdmaError::PermissionDenied(_))
        ));

        let forged_local = RegisteredSlice {
            region: &src_region,
            offset: 0,
            len: usize::MAX,
        };
        assert!(matches!(
            client.post_send(forged_local, 5),
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(
            server.post_recv(forged_local, 6),
            Err(RdmaError::InvalidConfig(_))
        ));
        let overflow_local = RegisteredSlice {
            region: &src_region,
            offset: usize::MAX,
            len: 1,
        };
        assert!(matches!(
            client.post_send(overflow_local, 7),
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(
            server.post_recv(overflow_local, 8),
            Err(RdmaError::InvalidConfig(_))
        ));

        let forged_remote = RemoteRegion {
            addr: local_region.addr,
            len: usize::MAX,
            key: local_region.key,
        };
        assert!(matches!(
            client.post_write(local, forged_remote, 9),
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(
            client.post_read(local, forged_remote, 10),
            Err(RdmaError::InvalidConfig(_))
        ));
        assert!(matches!(
            client.post_inject_write(b"x", forged_remote),
            Err(RdmaError::InvalidConfig(_))
        ));

        let short = RegisteredSlice::new(&src_region, 0, 4).unwrap();
        assert!(matches!(
            client.post_write(
                short,
                RemoteRegion::from_local(&none_region, 0, 8).unwrap(),
                11
            ),
            Err(RdmaError::InvalidConfig(_))
        ));
        let range_remote = RemoteRegion {
            addr: src_region.addr + 28,
            len: 8,
            key: src_region.key,
        };
        assert!(matches!(
            client.post_write(local, range_remote, 12),
            Err(RdmaError::InvalidConfig(_))
        ));
        let bad_addr = RemoteRegion {
            addr: src_region.addr.wrapping_sub(1),
            len: 8,
            key: src_region.key,
        };
        assert!(matches!(
            client.post_write(local, bad_addr, 13),
            Err(RdmaError::InvalidConfig(_))
        ));
        let mut unknown_key = src_region.key.wrapping_add(1);
        while unknown_key == u64::MAX
            || [src_region.key, none_region.key, local_region.key].contains(&unknown_key)
        {
            unknown_key = unknown_key.wrapping_add(1);
        }
        let unknown_region = RemoteRegion {
            addr: local_region.addr,
            len: 8,
            key: unknown_key,
        };
        assert!(matches!(
            client.post_write(local, unknown_region, 14),
            Err(RdmaError::InvalidConfig(_))
        ));

        assert_eq!(client.tx_size_left(), 8);
        assert_eq!(server.rx_size_left(), 8);
        server.shutdown().unwrap();
        client.shutdown().unwrap();
        domain.deregister(&src_region).unwrap();
        domain.deregister(&none_region).unwrap();
        domain.deregister(&local_region).unwrap();
    }

    #[tokio::test]
    async fn queue_depths_and_shutdown_flush() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = domain.create_endpoint(2, 2).unwrap();
        let mut buf = AlignedBuffer::new(64).unwrap();
        let region = register(&domain, buf.as_mut_slice(), Access::data_plane());

        let slice = RegisteredSlice::new(&region, 0, 4).unwrap();
        server.post_recv(slice, 1).unwrap();
        server.post_recv(slice, 2).unwrap();
        assert_eq!(server.rx_size_left(), 0);
        assert!(matches!(
            server.post_recv(slice, 3),
            Err(RdmaError::QueueFull)
        ));
        server.shutdown().unwrap();
        let mut out = Vec::new();
        server.poll_completions(&mut out).unwrap();
        assert_eq!(out.len(), 2);
        assert!(out
            .iter()
            .all(|c| matches!(c.result, Err(RdmaError::NotConnected))));
        assert_eq!(server.rx_size_left(), 2);

        let mut server = domain.create_endpoint(2, 2).unwrap();
        let mut client = domain.create_endpoint(2, 2).unwrap();
        connect_pair(&mut server, &mut client).await;
        let mut sbuf = AlignedBuffer::new(64).unwrap();
        let mut cbuf = AlignedBuffer::new(64).unwrap();
        let sregion = register(&domain, sbuf.as_mut_slice(), Access::data_plane());
        let cregion = register(&domain, cbuf.as_mut_slice(), Access::data_plane());
        for i in 0..2 {
            server
                .post_recv(
                    RegisteredSlice::new(&sregion, i * 4, 4).unwrap(),
                    100 + i as u64,
                )
                .unwrap();
            client
                .post_send(
                    RegisteredSlice::new(&cregion, i * 4, 4).unwrap(),
                    200 + i as u64,
                )
                .unwrap();
        }
        assert_eq!(client.tx_size_left(), 0);
        assert!(matches!(
            client.post_send(RegisteredSlice::new(&cregion, 8, 4).unwrap(), 203),
            Err(RdmaError::QueueFull)
        ));
        let mut sout = Vec::new();
        let mut cout = Vec::new();
        wait_for(&mut server, &mut client, &mut sout, &mut cout, 2, 2, || {
            true
        });
        assert_eq!(client.tx_size_left(), 2);
        assert_eq!(server.rx_size_left(), 2);

        server
            .post_recv(RegisteredSlice::new(&sregion, 0, 4).unwrap(), 300)
            .unwrap();
        client.shutdown().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            server.poll_completions(&mut sout).unwrap();
            if sout.iter().any(|c| c.ctx == 300) {
                break;
            }
            assert!(Instant::now() < deadline, "shutdown flush missing");
            std::thread::sleep(Duration::from_millis(1));
        }
        let completion = sout.iter().find(|c| c.ctx == 300).unwrap();
        assert!(matches!(completion.result, Err(RdmaError::NotConnected)));
        server.shutdown().unwrap();
        assert!(server.remote_addr().is_none());

        domain.deregister(&region).unwrap();
        domain.deregister(&sregion).unwrap();
        domain.deregister(&cregion).unwrap();
    }

    #[test]
    fn region_registration_and_deregistration() {
        let domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut empty: [u8; 0] = [];
        // SAFETY: rejected before any pointer is stored.
        assert!(matches!(
            unsafe { domain.register(&mut empty, Access::data_plane()) },
            Err(RdmaError::InvalidConfig(_))
        ));
        let mut buf = AlignedBuffer::new(32).unwrap();
        let region = register(&domain, buf.as_mut_slice(), Access::data_plane());
        assert_ne!(region.key, 0);

        let mut ep = domain.create_endpoint(4, 4).unwrap();
        let slice = RegisteredSlice::new(&region, 0, 4).unwrap();
        ep.post_recv(slice, 1).unwrap();
        assert!(matches!(
            domain.deregister(&region),
            Err(RdmaError::InvalidConfig(_))
        ));
        ep.shutdown().unwrap();
        let mut out = Vec::new();
        ep.poll_completions(&mut out).unwrap();
        assert_eq!(out.len(), 1);
        domain.deregister(&region).unwrap();
        assert!(matches!(
            domain.deregister(&region),
            Err(RdmaError::InvalidConfig(_))
        ));
    }

    #[tokio::test]
    async fn cross_domain_shutdown_notifies_peer() {
        let server_domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let client_domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = server_domain.create_endpoint(8, 8).unwrap();
        let mut client = client_domain.create_endpoint(8, 8).unwrap();
        connect_pair(&mut server, &mut client).await;

        let mut recv_buf = AlignedBuffer::new(64).unwrap();
        let mut send_buf = AlignedBuffer::new(64).unwrap();
        let recv_region = register(
            &server_domain,
            recv_buf.as_mut_slice(),
            Access::data_plane(),
        );
        let send_region = register(
            &client_domain,
            send_buf.as_mut_slice(),
            Access::data_plane(),
        );
        let recv_slice = RegisteredSlice::new(&recv_region, 0, 4).unwrap();
        let send_slice = RegisteredSlice::new(&send_region, 0, 4).unwrap();
        server.post_recv(recv_slice, 1).unwrap();

        client.shutdown().unwrap();
        let mut server_out = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            server.poll_completions(&mut server_out).unwrap();
            if !server_out.is_empty() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "cross-domain shutdown not detected"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(server_out.len(), 1);
        assert_eq!(server_out[0].ctx, 1);
        assert!(matches!(server_out[0].result, Err(RdmaError::NotConnected)));
        assert!(matches!(
            server.post_recv(recv_slice, 2),
            Err(RdmaError::NotConnected)
        ));
        assert!(matches!(
            server.post_send(send_slice, 3),
            Err(RdmaError::NotConnected)
        ));
        server.shutdown().unwrap();
        server_domain.deregister(&recv_region).unwrap();
        client_domain.deregister(&send_region).unwrap();
    }

    #[tokio::test]
    async fn cross_domain_message_and_rma() {
        let server_domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let client_domain = LibfabricDomain::open_with_node("127.0.0.1").unwrap();
        let mut server = server_domain.create_endpoint(8, 8).unwrap();
        let mut client = client_domain.create_endpoint(8, 8).unwrap();
        connect_pair(&mut server, &mut client).await;

        let mut recv_buf = AlignedBuffer::new(64).unwrap();
        let mut send_buf = AlignedBuffer::new(64).unwrap();
        send_buf.as_mut_slice()[..4].copy_from_slice(b"ping");
        let recv_region = register(
            &server_domain,
            recv_buf.as_mut_slice(),
            Access::data_plane(),
        );
        let send_region = register(
            &client_domain,
            send_buf.as_mut_slice(),
            Access::data_plane(),
        );

        server
            .post_recv(RegisteredSlice::new(&recv_region, 0, 4).unwrap(), 1)
            .unwrap();
        client
            .post_send(RegisteredSlice::new(&send_region, 0, 4).unwrap(), 2)
            .unwrap();
        let mut server_out = Vec::new();
        let mut client_out = Vec::new();
        wait_for(
            &mut server,
            &mut client,
            &mut server_out,
            &mut client_out,
            1,
            1,
            || true,
        );
        assert_eq!(&recv_buf.as_slice()[..4], b"ping");

        let mut src_buf = AlignedBuffer::new(64).unwrap();
        let mut dst_buf = AlignedBuffer::new(64).unwrap();
        let src_region = register(&client_domain, src_buf.as_mut_slice(), Access::data_plane());
        let dst_region = register(&server_domain, dst_buf.as_mut_slice(), Access::data_plane());
        src_buf.as_mut_slice()[..6].copy_from_slice(b"remote");
        let remote = RemoteRegion::from_local(&dst_region, 8, 6).unwrap();
        client
            .post_write(RegisteredSlice::new(&src_region, 0, 6).unwrap(), remote, 3)
            .unwrap();
        server_out.clear();
        client_out.clear();
        wait_for(
            &mut server,
            &mut client,
            &mut server_out,
            &mut client_out,
            0,
            1,
            || &dst_buf.as_slice()[8..14] == b"remote",
        );

        server.shutdown().unwrap();
        client.shutdown().unwrap();
        server_domain.deregister(&recv_region).unwrap();
        server_domain.deregister(&dst_region).unwrap();
        client_domain.deregister(&send_region).unwrap();
        client_domain.deregister(&src_region).unwrap();
    }
}
