// Copyright 2026 OPPO.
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

//! Connection-affine executors for gRPC transport tasks.
//!
//! Keep the HTTP/2 driver and its stream tasks on the same thread to
//! avoid cross-thread wakes and contention on h2 connection state. Spread
//! connections across shards. Blocking handlers stay on their own runtime.

use std::future::Future;
use std::io;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

struct Shard {
    handle: Handle,
    // Dropping the owner stops the thread without blocking an async caller.
    _stop: oneshot::Sender<()>,
}

/// Owns the reactors. Executors must not own this pool: tasks on the reactor
/// themselves hold executors, and an ownership cycle would prevent shutdown.
pub struct ReactorPool {
    shards: Vec<Shard>,
}

impl ReactorPool {
    pub async fn new(name: &str, size: usize) -> io::Result<Self> {
        let mut shards = Vec::new();
        for index in 0..size.max(1) {
            let (stop, stopped) = oneshot::channel::<()>();
            let (started, ready) = oneshot::channel();
            // Build and drop the runtime on its own thread, even if startup
            // fails or the caller cancels partway through initialization.
            std::thread::Builder::new()
                .name(format!("{name}-{index}"))
                .spawn(move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build();
                    match runtime {
                        Ok(rt) => {
                            if started.send(Ok(rt.handle().clone())).is_ok() {
                                let _ = rt.block_on(stopped);
                            }
                            rt.shutdown_background();
                        }
                        Err(error) => {
                            let _ = started.send(Err(error));
                        }
                    }
                })?;
            let handle = ready
                .await
                .map_err(|_| io::Error::other("gRPC reactor failed to start"))??;
            shards.push(Shard {
                handle,
                _stop: stop,
            });
        }
        Ok(Self { shards })
    }

    pub fn handles(&self) -> impl Iterator<Item = &Handle> {
        self.shards.iter().map(|shard| &shard.handle)
    }

    pub fn executor(&self, index: usize) -> ShardExecutor {
        ShardExecutor(self.shards[index % self.shards.len()].handle.clone())
    }
}

#[derive(Clone)]
pub struct ShardExecutor(Handle);

impl<F> hyper::rt::Executor<F> for ShardExecutor
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, future: F) {
        self.0.spawn(future);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::rt::Executor;

    #[tokio::test]
    async fn tasks_of_one_executor_share_a_thread() {
        let pool = ReactorPool::new("reactor-test", 2).await.unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let executor = pool.executor(1);
        for _ in 0..8 {
            let tx = tx.clone();
            executor.execute(async move {
                tokio::task::yield_now().await;
                tx.send(std::thread::current().id()).unwrap();
            });
        }
        let ids: Vec<_> = (0..8)
            .map(|_| rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap())
            .collect();
        assert!(ids.iter().all(|id| *id == ids[0]));
        let other = pool.executor(0);
        let tx2 = tx.clone();
        other.execute(async move {
            tx2.send(std::thread::current().id()).unwrap();
        });
        assert_ne!(
            rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap(),
            ids[0]
        );
    }

    #[tokio::test]
    async fn dropping_the_pool_stops_its_threads() {
        let pool = ReactorPool::new("reactor-stop-test", 1).await.unwrap();
        let executor = pool.executor(0);
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        executor.execute(async move {
            // Held until the runtime drops the task.
            let _tx = tx;
            futures::future::pending::<()>().await;
        });
        drop(pool);
        assert_eq!(
            rx.recv_timeout(std::time::Duration::from_secs(5)),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
        );
    }
}
