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

//! Reads what a new connection asks for first, so the server can choose the
//! runtime that serves it. Nothing is consumed: the request is still on the
//! socket for that runtime.

use crate::message::{Protocol, PROTOCOL_USIZE};
use curvine_io::{IOError, IOResult};
use std::time::Duration;
use tokio::io::Interest;
use tokio::net::TcpStream;
use tokio::time::{sleep_until, timeout_at, Instant};

/// Bytes of a frame before its protocol: the frame length and the header length.
const PROTOCOL_OFFSET: usize = 8;

const FIRST_RETRY_PAUSE: Duration = Duration::from_millis(1);
const MAX_RETRY_PAUSE: Duration = Duration::from_millis(10);

/// The protocol of the first frame on `stream`.
///
/// `None` when there will be no request: the peer closed, or it sent nothing
/// for `timeout` and `close_idle` is set. A frame that has started but does not
/// deliver its prefix, because the peer closed or `timeout` passed, is an error.
/// These are the rules a connection follows once it is being served.
///
/// The runtime that then serves the connection starts its own deadlines. So the
/// first frame can take almost two timeouts from its first byte, and the idle
/// time of a connection that sent a heartbeat first starts again.
pub(super) async fn first_protocol(
    stream: &TcpStream,
    timeout: Duration,
    close_idle: bool,
) -> IOResult<Option<Protocol>> {
    let mut prefix = [0u8; PROTOCOL_USIZE];
    let mut deadline = close_idle.then(|| Instant::now() + timeout);
    let mut started = false;
    let mut pause = FIRST_RETRY_PAUSE;
    loop {
        // A peek returns the bytes of a partial prefix even after the peer has
        // closed, so the close has to be asked for. Asked before the peek, so
        // that bytes sent ahead of the close are still seen.
        let closed = started && stream.ready(Interest::READABLE).await?.is_read_closed();
        let peeked = match deadline {
            Some(deadline) => match timeout_at(deadline, stream.peek(&mut prefix)).await {
                Ok(peeked) => peeked?,
                Err(_) if started => return Err(prefix_timeout(timeout)),
                Err(_) => return Ok(None),
            },
            None => stream.peek(&mut prefix).await?,
        };
        if peeked == 0 {
            return Ok(None);
        }
        if peeked == PROTOCOL_USIZE {
            return Ok(Some(Protocol::create(&mut &prefix[PROTOCOL_OFFSET..])));
        }
        if closed {
            return Err(IOError::create(
                "the peer closed in the middle of the first frame prefix",
            ));
        }

        let partial_deadline = match deadline {
            Some(deadline) if started => deadline,
            _ => {
                started = true;
                *deadline.insert(Instant::now() + timeout)
            }
        };
        // The bytes stay on the socket, so another peek returns at once with the
        // same ones. Wait for the rest instead of spinning.
        let now = Instant::now();
        if now >= partial_deadline {
            return Err(prefix_timeout(timeout));
        }
        // Not past the deadline, so there is a last look when it is reached.
        sleep_until((now + pause).min(partial_deadline)).await;
        pause = (pause * 2).min(MAX_RETRY_PAUSE);
    }
}

fn prefix_timeout(timeout: Duration) -> IOError {
    IOError::create(format!(
        "the first frame did not deliver its prefix within {timeout:?}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{Builder, Message};
    use bytes::BytesMut;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const SHORT: Duration = Duration::from_millis(100);
    const LONG: Duration = Duration::from_secs(30);

    async fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap());
        let (client, accepted) = tokio::join!(client, listener.accept());
        let client = client.unwrap();
        client.set_nodelay(true).unwrap();
        (client, accepted.unwrap().0)
    }

    fn encoded(message: &Message) -> BytesMut {
        let mut bytes = BytesMut::new();
        message.encode(&mut bytes).unwrap();
        bytes
    }

    fn request(code: i8) -> BytesMut {
        encoded(&Builder::new_rpc(code).req_id(7).build())
    }

    #[tokio::test]
    async fn the_first_request_is_seen_and_left_on_the_socket() {
        let (mut client, mut server) = pair().await;
        let frame = request(42);
        client.write_all(&frame).await.unwrap();

        let first = first_protocol(&server, LONG, true).await.unwrap().unwrap();
        assert_eq!(first.code, 42);
        assert_eq!(first.req_id, 7);

        let mut unread = vec![0; frame.len()];
        server.read_exact(&mut unread).await.unwrap();
        assert_eq!(unread, frame);
    }

    #[tokio::test]
    async fn a_heartbeat_is_a_first_request_too() {
        let (mut client, server) = pair().await;
        client
            .write_all(&encoded(&Message::heartbeat()))
            .await
            .unwrap();

        let first = first_protocol(&server, LONG, true).await.unwrap().unwrap();
        assert!(first.is_heartbeat());
    }

    #[tokio::test]
    async fn a_prefix_that_arrives_in_pieces_is_waited_for() {
        let (mut client, server) = pair().await;
        let frame = request(9);
        let sender = tokio::spawn(async move {
            for piece in frame.chunks(5) {
                client.write_all(piece).await.unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            client
        });

        let first = first_protocol(&server, LONG, false).await.unwrap().unwrap();
        assert_eq!(first.code, 9);
        sender.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_prefix_completed_after_the_last_retry_is_still_seen() {
        // The retries come after 1, 3, 7, 15, 25 and 35 ms. The next one would
        // fall past this deadline.
        let timeout = Duration::from_millis(42);
        let (mut client, server) = pair().await;
        let frame = request(5);
        client.write_all(&frame[..10]).await.unwrap();
        let sender = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(38)).await;
            client.write_all(&frame[10..]).await.unwrap();
            client
        });

        let first = first_protocol(&server, timeout, true)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(first.code, 5);
        sender.await.unwrap();
    }

    #[tokio::test]
    async fn a_peer_that_closes_first_has_no_request() {
        let (client, server) = pair().await;
        drop(client);

        assert!(first_protocol(&server, LONG, false)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn a_peer_that_closes_inside_the_prefix_is_an_error_at_once() {
        // Closed before the first look, and while the rest was being waited for.
        for delay in [Duration::ZERO, SHORT] {
            let (mut client, server) = pair().await;
            let closer = tokio::spawn(async move {
                client.write_all(&request(1)[..10]).await.unwrap();
                tokio::time::sleep(delay).await;
            });
            if delay.is_zero() {
                closer.await.unwrap();
            }
            let started = Instant::now();

            let error = first_protocol(&server, LONG, false).await.unwrap_err();

            assert!(error.to_string().contains("closed"), "{error}");
            assert!(started.elapsed() < LONG / 2);
        }
    }

    #[tokio::test]
    async fn a_request_followed_by_a_close_is_still_seen() {
        let (mut client, server) = pair().await;
        client.write_all(&request(3)).await.unwrap();
        drop(client);

        let first = first_protocol(&server, LONG, false).await.unwrap().unwrap();
        assert_eq!(first.code, 3);
    }

    #[tokio::test]
    async fn an_idle_connection_ends_only_when_idle_close_is_set() {
        let (_client, server) = pair().await;
        let started = Instant::now();
        assert!(first_protocol(&server, SHORT, true)
            .await
            .unwrap()
            .is_none());
        assert!(started.elapsed() >= SHORT);

        let (_client, server) = pair().await;
        let waiting = first_protocol(&server, SHORT, false);
        assert!(tokio::time::timeout(SHORT * 3, waiting).await.is_err());
    }

    #[tokio::test]
    async fn a_prefix_that_stalls_is_an_error_whatever_the_idle_rule() {
        for close_idle in [true, false] {
            let (mut client, server) = pair().await;
            client.write_all(&request(1)[..10]).await.unwrap();
            let started = Instant::now();

            let error = first_protocol(&server, SHORT, close_idle)
                .await
                .unwrap_err();

            assert!(error.to_string().contains("prefix"), "{error}");
            assert!(started.elapsed() >= SHORT);
            assert!(started.elapsed() < LONG / 2);
        }
    }
}
