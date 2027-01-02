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

//! Types of the `MessageHandler` hooks that run on a Compio shard.

use crate::message::Message;
use std::marker::PhantomData;
use std::rc::Rc;

/// What `MessageHandler::compio_handle` did with a request.
pub enum CompioDispatch {
    /// Served on the shard. The shard writes this response, unless it is empty.
    Handled(Message),
    /// Not taken. The request, unchanged, goes to `handle` or `async_handle` on
    /// the Tokio runtime, and its response comes back to the shard to be written.
    /// A service avoids this hand-off by leaving connections that send such
    /// requests on Tokio, with `HandlerService::compio_accepts`.
    Forward(Message),
}

/// A handler's access to the shard's I/O for one connection.
///
/// It is created on the connection's shard and cannot leave that thread. It has
/// no operations yet.
pub struct CompioConnectionIo {
    _shard_bound: PhantomData<Rc<()>>,
}

impl CompioConnectionIo {
    pub(super) fn new() -> Self {
        Self {
            _shard_bound: PhantomData,
        }
    }
}
