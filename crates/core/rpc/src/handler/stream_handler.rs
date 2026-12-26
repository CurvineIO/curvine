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
use crate::message::{Builder, Message, MAX_FRAME_SIZE};
use crate::ServerConf;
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
}

impl<F: Frame, M: MessageHandler> StreamHandler<F, M> {
    pub fn new(rt: Arc<Runtime>, frame: F, handler: M, conf: &ServerConf) -> Self {
        StreamHandler {
            rt,
            frame,
            handler: Arc::new(handler),
            close_idle: conf.close_idle,
            timeout: Duration::from_millis(conf.timeout_ms),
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
        let limit = self.handler.buffered_batch_limit(&request);
        if limit > 1 {
            if let Some(next) = self.frame.take_buffered_match(&request) {
                let mut requests = vec![request, next];
                while requests.len() < limit {
                    let Some(next) = self.frame.take_buffered_match(&requests[0]) else {
                        break;
                    };
                    requests.push(next);
                }
                for response in self.handler.handle_buffered_batch(requests).await {
                    let response = check_response_size(response);
                    if response.not_empty() {
                        self.frame.send(response).await?;
                    }
                }
                return Ok(());
            }
        }
        let response = dispatch(&self.rt, &self.handler, request).await?;

        if response.not_empty() {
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
    mut request: Message,
    guard: G,
) -> IOResult<Message> {
    let response = if handler.is_sync(&request) {
        let rt = handler.get_rt(&request).unwrap_or(rt);

        let handler = handler.clone();
        rt.spawn_blocking(move || {
            let _guard = guard;
            match handler.handle_mut(&mut request) {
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

    Ok(check_response_size(response))
}

fn check_response_size(response: Message) -> Message {
    if response.total_len() > MAX_FRAME_SIZE as usize {
        let err = CommonErrorExt::from(format!(
            "request({}) response frame is {} bytes, over the {} byte limit",
            response.req_id(),
            response.total_len(),
            MAX_FRAME_SIZE
        ));
        response.error_ext(&err)
    } else {
        response
    }
}
