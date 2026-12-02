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

//! Synchronous façade over `tokio-postgres`.
//!
//! The transfer store has a synchronous trait used by the scheduler and the
//! RPC/web handlers. `AsyncPostgresWorker` serializes store calls onto one
//! dedicated thread; this module runs the asynchronous PostgreSQL operations on
//! a dedicated Tokio runtime owned by that thread.

use postgres_native_tls::MakeTlsConnector;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio_postgres::types::ToSql;

pub use tokio_postgres::error::SqlState;
pub use tokio_postgres::Row;
pub type Config = tokio_postgres::Config;
pub type Error = tokio_postgres::Error;

pub mod types {
    pub use tokio_postgres::types::*;
}

pub mod error {
    pub use tokio_postgres::error::*;
}

pub mod config {
    pub use tokio_postgres::config::*;
}

#[derive(Clone)]
pub struct CancelHandle {
    token: tokio_postgres::CancelToken,
    tls: MakeTlsConnector,
}

impl CancelHandle {
    pub fn cancel(&self) {
        let token = self.token.clone();
        let tls = self.tls.clone();
        let _ = std::thread::Builder::new()
            .name("curvine-pg-cancel".to_string())
            .spawn(move || {
                let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                rt.block_on(async {
                    let _ =
                        tokio::time::timeout(Duration::from_secs(2), token.cancel_query(tls)).await;
                });
            });
    }
}

pub struct Client {
    inner: Arc<Mutex<tokio_postgres::Client>>,
    cancel: CancelHandle,
    rt: Arc<Runtime>,
}

impl Client {
    pub fn connect(config: Config, tls: MakeTlsConnector) -> Result<Self, String> {
        let rt = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .map_err(|err| format!("Unable to create PostgreSQL runtime: {err}"))?,
        );
        let cancel_tls = tls.clone();
        let connect = rt
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(10), config.connect(tls)).await
            })
            .map_err(|_| "Timed out connecting to PostgreSQL".to_string())?
            .map_err(|err| format!("Unable to connect to PostgreSQL: {err}"))?;
        let (inner, connection) = connect;
        let cancel = CancelHandle {
            token: inner.cancel_token(),
            tls: cancel_tls,
        };
        rt.spawn(async move {
            if let Err(err) = connection.await {
                log::warn!("PostgreSQL connection driver stopped: {err}");
            }
        });
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            cancel,
            rt,
        })
    }

    pub fn is_closed(&self) -> bool {
        self.rt
            .block_on(async { self.inner.lock().await.is_closed() })
    }

    pub fn cancel_handle(&self) -> CancelHandle {
        self.cancel.clone()
    }

    pub fn transaction(&self) -> Result<Transaction<'_>, Error> {
        let guard = self.rt.block_on(self.inner.clone().lock_owned());
        self.rt.block_on(guard.batch_execute("BEGIN"))?;
        Ok(Transaction {
            guard,
            rt: self.rt.clone(),
            finished: false,
            marker: PhantomData,
        })
    }
}

impl Clone for Client {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            cancel: self.cancel.clone(),
            rt: self.rt.clone(),
        }
    }
}

pub struct Transaction<'a> {
    guard: OwnedMutexGuard<tokio_postgres::Client>,
    rt: Arc<Runtime>,
    finished: bool,
    marker: PhantomData<&'a ()>,
}

impl<'a> Transaction<'a> {
    fn block<T>(&self, future: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
        self.rt.block_on(future)
    }

    pub fn commit(mut self) -> Result<(), Error> {
        let result = self.block(self.guard.batch_execute("COMMIT"));
        if result.is_ok() {
            self.finished = true;
        }
        result
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.finished = true;
            let _ = self.block(self.guard.batch_execute("ROLLBACK"));
        }
    }
}

pub trait GenericClient {
    fn query(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Error>;
    fn query_one(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error>;
    fn query_opt(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Option<Row>, Error>;
    fn execute(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error>;
    fn batch_execute(&self, query: &str) -> Result<(), Error>;
}

impl GenericClient for Client {
    fn query(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Error> {
        let inner = self.inner.clone();
        self.rt.block_on(async move {
            let guard = inner.lock().await;
            guard.query(query, params).await
        })
    }

    fn query_one(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error> {
        let inner = self.inner.clone();
        self.rt.block_on(async move {
            let guard = inner.lock().await;
            guard.query_one(query, params).await
        })
    }

    fn query_opt(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Option<Row>, Error> {
        let inner = self.inner.clone();
        self.rt.block_on(async move {
            let guard = inner.lock().await;
            guard.query_opt(query, params).await
        })
    }

    fn execute(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error> {
        let inner = self.inner.clone();
        self.rt.block_on(async move {
            let guard = inner.lock().await;
            guard.execute(query, params).await
        })
    }

    fn batch_execute(&self, query: &str) -> Result<(), Error> {
        let inner = self.inner.clone();
        self.rt.block_on(async move {
            let guard = inner.lock().await;
            guard.batch_execute(query).await
        })
    }
}

impl<'a> GenericClient for Transaction<'a> {
    fn query(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Error> {
        self.block(self.guard.query(query, params))
    }

    fn query_one(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error> {
        self.block(self.guard.query_one(query, params))
    }

    fn query_opt(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Option<Row>, Error> {
        self.block(self.guard.query_opt(query, params))
    }

    fn execute(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error> {
        self.block(self.guard.execute(query, params))
    }

    fn batch_execute(&self, query: &str) -> Result<(), Error> {
        self.block(self.guard.batch_execute(query))
    }
}
