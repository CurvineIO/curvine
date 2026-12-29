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

use curvine_fs_api::UfsReadSource;
use opendal::raw::{
    oio, Access, Accessor, LayeredAccess, OpList, OpRead, OpWrite, RpDelete, RpList, RpRead,
    RpWrite,
};
use opendal::{Buffer, Operator, Result};
use std::fmt;
use std::sync::Arc;

/// Wrap only this sequential stream, outside the operator's existing retry
/// layers. Concurrent readers of the same operator can have different sources.
pub(super) fn for_stream(operator: &Operator, source: UfsReadSource) -> Operator {
    if matches!(source, UfsReadSource::Untracked) {
        return operator.clone();
    }
    Operator::from_inner(Arc::new(MeteredAccess {
        inner: operator.inner().clone(),
        source,
    }))
}

struct MeteredAccess {
    inner: Accessor,
    source: UfsReadSource,
}

impl fmt::Debug for MeteredAccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl LayeredAccess for MeteredAccess {
    type Inner = Accessor;
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;

    fn inner(&self) -> &Self::Inner {
        &self.inner
    }

    async fn read(&self, path: &str, args: OpRead) -> Result<(RpRead, Self::Reader)> {
        let (response, inner) = self.inner.read(path, args).await?;
        Ok((
            response,
            Box::new(MeteredReader {
                inner,
                source: self.source,
            }),
        ))
    }

    async fn write(&self, path: &str, args: OpWrite) -> Result<(RpWrite, Self::Writer)> {
        self.inner.write(path, args).await
    }

    async fn list(&self, path: &str, args: OpList) -> Result<(RpList, Self::Lister)> {
        self.inner.list(path, args).await
    }

    async fn delete(&self) -> Result<(RpDelete, Self::Deleter)> {
        self.inner.delete().await
    }
}

struct MeteredReader {
    inner: oio::Reader,
    source: UfsReadSource,
}

impl oio::Read for MeteredReader {
    async fn read(&mut self) -> Result<Buffer> {
        self.inner.read().await
    }

    // OpenDAL 0.55's ChunkedReader calls read_all once per range, before
    // queueing the buffer. A seek or close can discard it or any of its
    // fragments before FuturesBytesStream delivers them.
    async fn read_all(&mut self) -> Result<Buffer> {
        let buffer = self.inner.read_all().await?;
        self.source.record(buffer.len());
        Ok(buffer)
    }
}
