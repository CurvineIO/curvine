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

use crate::handler::{ReadFrame, WriteFrame};
use std::future::Future;
use std::time::Duration;

use crate::message::{Message, RefMessage};
use crate::IOUtils;
use curvine_io::IOResult;
use curvine_net::net::ConnState;

pub trait Frame {
    fn send(&mut self, message: impl RefMessage) -> impl Future<Output = IOResult<()>>;

    fn send_timeout(
        &mut self,
        message: impl RefMessage,
        dur: Duration,
    ) -> impl Future<Output = IOResult<()>> {
        IOUtils::timeout_io("frame send", dur, self.send(message))
    }

    fn receive(&mut self) -> impl Future<Output = IOResult<Message>>;

    /// Consume the next frame only if it is fully buffered, has no payload or
    /// header, and matches the first frame's operation, status and request ID.
    fn take_buffered_match(&mut self, _first: &Message) -> Option<Message> {
        None
    }

    /// True only when a cancelled receive consumed no bytes of an unfinished
    /// frame. Stream handlers may retry an idle timeout, but must terminate on
    /// a partial-frame timeout. Unknown implementations default to not idle.
    fn is_receive_idle(&self) -> bool {
        false
    }

    fn new_conn_state(&self) -> ConnState;

    fn split(self) -> (ReadFrame, WriteFrame);
}
