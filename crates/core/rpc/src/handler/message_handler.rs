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

use crate::message::Message;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use crate::server::{CompioConnectionIo, CompioDispatch};
use bytes::BytesMut;
use curvine_core_error::{CommonErrorExt, ErrorExt};
use curvine_io::DataSlice;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
use curvine_io::{IOError, IOResult};
use curvine_runtime::runtime::Runtime;
use log::info;
use std::future::Future;
use std::sync::Arc;

/// Message Processors.
pub trait MessageHandler: Send + Sync + 'static {
    type Error: ErrorExt + From<curvine_io::IOError> + Send + Sync;

    /// What a Compio shard keeps for one connection between requests. `()` for
    /// a handler that leaves `compio_handle` at its default.
    type CompioState: Default + 'static;

    // Whether to process requests synchronously, default to true
    #[allow(unused)]
    fn is_sync(&self, msg: &Message) -> bool {
        true
    }

    // Process synchronous messages on the runtime blocking pool. Implementations
    // keep request state local or protect connection-local mutable state explicitly.
    fn handle(&self, msg: &Message) -> Result<Message, Self::Error>;

    // 1.7.5 starts to support async trait.
    // In some scenarios, messages will not be processed directly, and messages need to be sent through the channel, and asynchronous functions are required.
    #[allow(unused)]
    fn async_handle(
        &self,
        msg: Message,
    ) -> impl Future<Output = Result<Message, Self::Error>> + Send {
        async { panic!("Please implement the async_handle method") }
    }

    #[allow(unused)]
    fn async_handle_with_guard<G: Send + 'static>(
        self: &Arc<Self>,
        msg: Message,
        guard: G,
    ) -> impl Future<Output = Result<Message, Self::Error>> + Send
    where
        Self: Sized,
    {
        async move {
            let _guard = guard;
            self.async_handle(msg).await
        }
    }

    /// Serve a request on the connection's Compio shard thread.
    ///
    /// Every request of a connection that a shard serves comes here first, except
    /// heartbeats, which the shard consumes itself; see
    /// `HandlerService::compio_accepts`. One thread serves all connections of a
    /// shard, so this must not block, and it has no Tokio runtime. The future
    /// stays on that thread and need not be `Send`. It can be dropped, together
    /// with `state`, when the server stops.
    ///
    /// The default gives every request back.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    #[allow(unused)]
    fn compio_handle(
        &self,
        msg: Message,
        io: &CompioConnectionIo,
        state: &mut Self::CompioState,
    ) -> impl Future<Output = Result<CompioDispatch, Self::Error>> {
        async { Ok(CompioDispatch::Forward(msg)) }
    }

    /// Called for a `CompioDispatch::Handled` or `CompioDispatch::Splice` response
    /// after it has been written or has failed to write. An error closes the
    /// connection.
    ///
    /// An empty response is not sent, but still completes with `Ok`. One over the
    /// frame limit gets `compio_abort_pending` instead. A forced stop can drop
    /// the request before either is called, so release resources when `state` is
    /// dropped, not only here.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    #[allow(unused)]
    fn compio_complete(
        &self,
        result: &IOResult<()>,
        state: &mut Self::CompioState,
    ) -> IOResult<()> {
        Ok(())
    }

    /// Called instead of `compio_complete` when a request the shard took gets no
    /// response of its own: `compio_handle` failed, its response was over the
    /// frame limit, or the file of a linked response could not be read, which is
    /// found out while the response is sent. The client gets an error response. An error from here closes
    /// the connection.
    #[cfg(all(feature = "compio-net", target_os = "linux"))]
    #[allow(unused)]
    fn compio_abort_pending(&self, error: &IOError, state: &mut Self::CompioState) -> IOResult<()> {
        Ok(())
    }

    fn get_rt(&self, _msg: &Message) -> Option<&Runtime> {
        None
    }
}

// A message processor for testing, converting strings into capitalization.
pub struct TestMessageHandler;

impl MessageHandler for TestMessageHandler {
    type Error = CommonErrorExt;
    type CompioState = ();

    fn handle(&self, msg: &Message) -> Result<Message, Self::Error> {
        info!("request = {:?}", msg);

        let res = match msg.header_bytes() {
            None => None,

            Some(v) => {
                let str = String::from_utf8_lossy(v).to_uppercase();
                Some(BytesMut::from(str.as_bytes()))
            }
        };

        let response = msg.success_with_data(res, DataSlice::Empty);
        Ok(response)
    }
}
