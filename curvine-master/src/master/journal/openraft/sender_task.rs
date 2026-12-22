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

use std::sync::mpsc::{RecvTimeoutError, TryRecvError};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::journal::openraft::JournalStateMachine;
use crate::master::journal::{JournalBatch, JournalConfirm, JournalEntry, JournalRecord};
use crate::master::{Master, MasterMetrics};
use curvine_config::JournalConf;
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_openraft::openraft_core::impls::ProgressResponder;
use curvine_openraft::openraft_core::raft::ClientWriteResult;
use curvine_openraft::openraft_core::type_config::alias::{LogIdOf, OneshotReceiverOf};
use curvine_openraft::{Config, JournalConfExt, LabCommand, LabError, LabRaft, LabResponse};
use curvine_runtime::common::TimeSpent;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::channel::BlockingReceiver;
use curvine_runtime::sync::AtomicBool;
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

const IDLE_POLL_INTERVAL: Duration = Duration::from_millis(100);
const MAX_INFLIGHT_BATCHES: usize = 8;

pub struct SenderTask {
    raft: LabRaft<JournalStateMachine>,
    rt: Arc<Runtime>,
    batch: JournalBatch,
    flush_batch_bytes: u64,
    batch_bytes: u64,
    max_op_id: u64,
    session: u64,
    node_id: u64,
    confirm: Option<JournalConfirm>,
    metrics: &'static MasterMetrics,
    inflight: Arc<Semaphore>,
    pending_result: Option<oneshot::Receiver<bool>>,
    stopped: Arc<AtomicBool>,
}

impl SenderTask {
    pub fn new(
        raft: LabRaft<JournalStateMachine>,
        rt: Arc<Runtime>,
        conf: &JournalConf,
        confirm: Option<JournalConfirm>,
        session: u64,
    ) -> FsResult<Self> {
        if conf.openraft_writer_flush_batch_bytes == 0 {
            return err_box!("journal.openraft_writer_flush_batch_bytes must be greater than zero");
        }
        if session == 0 {
            return err_box!("journal writer session must be greater than zero");
        }

        Ok(Self {
            raft,
            rt,
            batch: JournalBatch::new(0),
            flush_batch_bytes: conf.openraft_writer_flush_batch_bytes,
            batch_bytes: 0,
            max_op_id: 0,
            session,
            node_id: conf.node_id()?,
            confirm,
            metrics: Master::get_metrics()?,
            inflight: Arc::new(Semaphore::new(MAX_INFLIGHT_BATCHES)),
            pending_result: None,
            stopped: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn stop(&self) {
        self.stopped.set(true);
    }

    pub fn stop_flag(&self) -> Arc<AtomicBool> {
        self.stopped.clone()
    }

    pub fn spawn(self, receiver: BlockingReceiver<JournalRecord>) -> FsResult<()> {
        let name = "openraft-journal-writer".to_string();
        thread::Builder::new().name(name.clone()).spawn(move || {
            if let Err(e) = Self::loop0(receiver, self) {
                log::error!("thread {} stop: {:?}; aborting master", name, e);
                std::process::abort();
            }
        })?;
        Ok(())
    }

    fn loop0(receiver: BlockingReceiver<JournalRecord>, mut task: Self) -> FsResult<()> {
        loop {
            if task.stopped.get() {
                return task.process(None);
            }

            match receiver.try_recv() {
                Ok(record) => task.process(Some(record))?,

                Err(TryRecvError::Empty) => {
                    task.process(None)?;

                    match receiver.recv_timeout(IDLE_POLL_INTERVAL) {
                        Ok(record) => task.process(Some(record))?,
                        Err(RecvTimeoutError::Timeout) => continue,
                        Err(RecvTimeoutError::Disconnected) => return task.process(None),
                    }
                }

                Err(TryRecvError::Disconnected) => return task.process(None),
            }
        }
    }

    fn process(&mut self, record: Option<JournalRecord>) -> FsResult<()> {
        let Some(JournalRecord { entry, .. }) = record else {
            return self.flush();
        };

        let force = matches!(entry, JournalEntry::Snapshot(_));
        if !self.batch.is_empty() && force {
            self.flush()?;
        }

        let size = entry.encode_size()? as u64;
        if !force && self.batch_bytes.saturating_add(size) > self.flush_batch_bytes {
            self.flush()?;
        }

        self.max_op_id = self.max_op_id.max(entry.op_id());
        self.batch.session_id = self.session;
        self.batch.push(entry);
        self.batch_bytes = self.batch_bytes.saturating_add(size);
        self.metrics.journal_queue_len.dec();

        if force {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> FsResult<()> {
        if self.batch.is_empty() {
            return Ok(());
        }

        let entries = self.batch.len();
        crate::fault_point! {
            sync,
            name: "master.journal.before_flush",
            description: "Before a queued journal batch is proposed to openraft",
            context: {"node" => self.node_id as i64, "entries" => entries as i64},
        }

        let max_op_id = self.max_op_id;
        let command = LabCommand::new(self.batch.encode()?);

        let (responder, commit_rx, complete_rx) =
            ProgressResponder::<Config, ClientWriteResult<Config>>::new();
        let (permit, spend) = self.submit(command, responder)?;

        self.spawn_settle(max_op_id, entries, spend, permit, commit_rx, complete_rx);

        self.batch_bytes = 0;
        self.batch.next();

        Ok(())
    }

    fn submit(
        &self,
        command: LabCommand,
        responder: ProgressResponder<Config, ClientWriteResult<Config>>,
    ) -> FsResult<(OwnedSemaphorePermit, TimeSpent)> {
        self.rt
            .block_on(async {
                let permit = self
                    .inflight
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| LabError::other("openraft journal inflight limiter closed"))?;
                let spend = TimeSpent::new();
                self.raft.write(command).responder(responder).await?;
                Ok::<_, LabError>((permit, spend))
            })
            .map_err(FsError::from)
    }

    fn spawn_settle(
        &mut self,
        max_op_id: u64,
        entries: usize,
        spend: TimeSpent,
        permit: OwnedSemaphorePermit,
        commit_rx: OneshotReceiverOf<Config, LogIdOf<Config>>,
        complete_rx: OneshotReceiverOf<Config, ClientWriteResult<Config>>,
    ) {
        let confirm = self.confirm.clone();
        let metrics = self.metrics;
        let node_id = self.node_id;
        let (result_tx, result_rx) = oneshot::channel();
        let prev_result = self.pending_result.replace(result_rx);

        self.rt.spawn(async move {
            let _permit = permit;
            let _ = entries; // read only by fault-injection contexts

            let committed = commit_rx.await.is_ok();
            if committed {
                crate::fault_point! {
                    async,
                    name: "master.journal.after_flush",
                    description: "After a queued journal batch was committed by openraft",
                    context: {"node" => node_id as i64, "entries" => entries as i64},
                }
            }

            let prev_committed = match prev_result {
                Some(rx) => rx.await.unwrap_or(false),
                None => true,
            };

            // Confirm at quorum commit, not local apply: leader-first writes
            // are pre-applied before enqueue and the state machine skips this
            // node's own batches. The previous-result chain keeps commit order.
            let chain_ok = committed && prev_committed;
            let _ = result_tx.send(chain_ok);
            if chain_ok {
                if let Some(confirm) = &confirm {
                    confirm.confirm(max_op_id);
                }
            }

            let error = match complete_rx.await {
                Ok(Ok(response)) if response.data == LabResponse::Applied => {
                    metrics.journal_flush_count.inc();
                    metrics.journal_flush_time.inc_by(spend.used_us() as i64);
                    None
                }

                Ok(Ok(response)) => Some(format!(
                    "openraft journal write rejected: {:?}",
                    response.data
                )),

                Ok(Err(e)) => Some(format!("openraft journal write failed: {:?}", e)),
                Err(e) => Some(format!(
                    "openraft journal write completion channel closed: {e}"
                )),
            };

            if let Some(error) = error {
                log::error!(
                    "openraft journal write failed: node {}, op_id {}, {}; aborting master",
                    node_id,
                    max_op_id,
                    error
                );
                std::process::abort();
            }
        });
    }
}
