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

use super::compio_file::CompioLocalFile;
use crate::message::Message;
use bytes::BytesMut;
use curvine_io::{IOError, IOResult};
use std::cell::RefCell;
use std::fs::File;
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
/// It is created on the connection's shard and cannot leave that thread. It
/// holds at most one local file, the one the connection is reading.
pub struct CompioConnectionIo {
    file: RefCell<Option<CompioLocalFile>>,
    _shard_bound: PhantomData<Rc<()>>,
}

impl CompioConnectionIo {
    pub(super) fn new() -> Self {
        Self {
            file: RefCell::new(None),
            _shard_bound: PhantomData,
        }
    }

    /// Make `file` the one [`Self::read_local_file`] reads, replacing any other.
    pub fn attach_file(&self, file: File) {
        self.file.replace(Some(CompioLocalFile::new(file)));
    }

    /// Release the attached file. A read in flight keeps it open until it ends.
    pub fn clear_file(&self) {
        self.file.take();
    }

    /// Read exactly `len` bytes of the attached file, starting at `offset`, on
    /// this shard's ring. The file's cursor is neither used nor moved.
    ///
    /// Fails without an attached file, or if the file ends first. `len` is
    /// allocated up front, so the caller has to bound it.
    pub async fn read_local_file(&self, offset: u64, len: usize) -> IOResult<BytesMut> {
        let file = self.file.borrow().clone();
        let file = file.ok_or_else(|| IOError::create("no file is attached to the connection"))?;
        file.read_exact(offset, len).await
    }
}

#[cfg(test)]
mod tests {
    use super::CompioConnectionIo;
    use crate::server::compio_test_util::{ring_runtime, temp_file};
    use std::fs::File;

    #[test]
    fn attaching_replaces_the_file_and_clearing_releases_it() {
        let Some(runtime) = ring_runtime() else {
            return;
        };
        let first = temp_file(b"first");
        let second = temp_file(b"other");
        let io = CompioConnectionIo::new();

        runtime.block_on(async {
            for path in [&first, &second] {
                io.attach_file(File::open(path).unwrap());
                let data = io.read_local_file(0, 5).await.unwrap();
                assert_eq!(&data[..], &std::fs::read(path).unwrap()[..]);
            }
            io.clear_file();
            let error = io.read_local_file(0, 5).await.unwrap_err();
            assert!(error.to_string().contains("no file is attached"), "{error}");
        });

        std::fs::remove_file(first).unwrap();
        std::fs::remove_file(second).unwrap();
    }
}
