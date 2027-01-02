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

use crate::handler::{Frame, MessageHandler};
use crate::message::{Builder, Message, HEAD_SIZE, MAX_FRAME_SIZE};
use crate::server::io_metrics::{RequestMetrics, StageTimer};
use crate::{NetworkBackend, ServerConf};
use curvine_core_error::CommonErrorExt;
use curvine_io::IOResult;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use log::debug;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

// Network channel message processor. It associates network connection and message processing logic.
pub struct StreamHandler<F, M> {
    rt: Arc<Runtime>,
    frame: F,
    handler: Arc<M>,
    close_idle: bool,
    timeout: Duration,
    metrics: Option<RequestMetrics>,
}

impl<F: Frame, M: MessageHandler> StreamHandler<F, M> {
    pub fn new(rt: Arc<Runtime>, frame: F, handler: M, conf: &ServerConf) -> Self {
        StreamHandler {
            rt,
            frame,
            handler: Arc::new(handler),
            close_idle: conf.close_idle,
            timeout: Duration::from_millis(conf.timeout_ms),
            metrics: RequestMetrics::new(conf.io_stage_metrics_enabled, NetworkBackend::Tokio),
        }
    }

    pub async fn run(&mut self) -> IOResult<()> {
        loop {
            let res = timeout(self.timeout, self.frame.receive()).await;
            let res = match res {
                Ok(v) => v,

                Err(_) => {
                    if !self.frame.is_receive_idle() {
                        return Err(io::Error::new(
                            io::ErrorKind::ConnectionAborted,
                            format!(
                                "frame receive timed out after {:?} in the middle of a frame; \
                                 the connection must be dropped",
                                self.timeout,
                            ),
                        )
                        .into());
                    }
                    if self.close_idle {
                        return Ok(());
                    }
                    continue;
                }
            };

            match res {
                Ok(request) => {
                    if request.is_empty() {
                        return Ok(());
                    }

                    self.call(request).await?;
                }

                Err(e) => return Err(e),
            };
        }
    }

    pub async fn call(&mut self, request: Message) -> IOResult<()> {
        let metrics = self.metrics.as_ref();
        let timer = StageTimer::start(metrics.map(|metrics| &metrics.handler));
        let response = dispatch(&self.rt, &self.handler, request).await?;
        drop(timer);

        if response.not_empty() {
            let _timer = StageTimer::start(metrics.map(|metrics| &metrics.write));
            self.frame.send(response).await
        } else {
            Ok(())
        }
    }

    pub fn frame_mut(&mut self) -> &mut F {
        &mut self.frame
    }
}

/// Runs one request through `handler` and returns the response message.
///
/// Sync requests run on the blocking pool of `handler.get_rt()` (or `rt`);
/// async requests run inline on the caller's task. Handler errors become
/// error responses; only a failed blocking task (panic/cancel) is an `Err`.
pub(crate) async fn dispatch<M: MessageHandler>(
    rt: &Arc<Runtime>,
    handler: &Arc<M>,
    request: Message,
) -> IOResult<Message> {
    dispatch_with_guard(rt, handler, request, ()).await
}

/// [`dispatch`] that keeps `guard` alive until the request has really finished.
///
/// Sync requests move the guard into the blocking closure, and async handlers
/// receive it through [`MessageHandler::async_handle_with_guard`], so
/// cancelling the caller's future cannot release it while the handler is still
/// running.
pub(crate) async fn dispatch_with_guard<M: MessageHandler, G: Send + 'static>(
    rt: &Arc<Runtime>,
    handler: &Arc<M>,
    request: Message,
    guard: G,
) -> IOResult<Message> {
    let response = if handler.is_sync(&request) {
        let rt = handler.get_rt(&request).unwrap_or(rt);

        let handler = handler.clone();
        rt.spawn_blocking(move || {
            let _guard = guard;
            match handler.handle(&request) {
                Err(e) => {
                    debug!("handler request {} error: {}", request.req_id(), e);
                    request.error_ext(&e)
                }

                Ok(v) => v,
            }
        })
        .await?
    } else {
        let protocol = request.protocol;
        match handler.async_handle_with_guard(request, guard).await {
            Ok(v) => v,
            Err(e) => {
                debug!("handler request {} error: {}", protocol.req_id, e);
                Builder::protocol(protocol).build().error_ext(&e)
            }
        }
    };

    Ok(limit_response(response, MAX_FRAME_SIZE as usize))
}

/// The size of a message's frame that a frame limit applies to. As in the codecs,
/// it is the length the frame declares, which does not count the length field.
pub(crate) fn frame_size(message: &Message) -> usize {
    HEAD_SIZE as usize + message.header_len() + message.data_len()
}

/// Replaces a response whose frame is over `limit` bytes with an error response.
pub(crate) fn limit_response(response: Message, limit: usize) -> Message {
    let frame_size = frame_size(&response);
    if frame_size <= limit {
        return response;
    }
    let err = CommonErrorExt::from(format!(
        "request({}) response frame is {} bytes, over the {} byte limit",
        response.req_id(),
        frame_size,
        limit
    ));
    response.error_ext(&err)
}
