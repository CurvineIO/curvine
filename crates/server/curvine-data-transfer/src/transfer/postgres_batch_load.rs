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

#[path = "postgres_batch_queries.rs"]
mod sql;

use super::*;
use crate::transfer::{BatchFile, BatchProbe, LoadBatchStore, BATCH_FILE_PREFIX, BATCH_RUN_PREFIX};
use curvine_model::{TransferCommand, TransferProgress, TransferTaskCounts};

const CANCEL_CHUNK: i64 = 256;

// Ordinary schedulers, including older binaries, cannot acquire a pending or
// expired job while a batch run owns it. Public job rows still enforce legacy
// target conflicts and participate in status, listing and capacity accounting.
const BATCH_OWNER: &str = "curvine:batch-load";
pub(super) const MANIFEST_VERSION: u32 = 1;
const SCHEMA: &str = include_str!("postgres_batch_load.sql");

fn scope(job: &TransferJobRecord, command: &TransferCommand) -> FsResult<String> {
    let mut mount: serde_json::Value =
        serde_json::from_str(&job.mount_snapshot_json).map_err(json_err)?;
    mount.sort_all_objects();
    // submitter is the caller's application label (CLI or SDK). The mount
    // snapshot, credential reference, tenant and copy options determine whether
    // the transfer service would issue the same authenticated copy.
    let mut options = command.options.clone();
    // CLI manifests serialize the default overwrite=true; auto-cache omits it.
    options.insert(
        TransferCommand::OVERWRITE_OPTION.to_owned(),
        command.overwrite().to_string(),
    );
    serde_json::to_string(&(&job.tenant, mount, &job.secret_ref_json, &options)).map_err(json_err)
}

fn contains_path(root: &str, path: &str) -> bool {
    path == root
        || path
            .strip_prefix(root.trim_end_matches('/'))
            .is_some_and(|s| s.starts_with('/'))
}

fn compatible_mapping(job: &TransferJobRecord, other_source: &str, other_target: &str) -> bool {
    let (parent_src, parent_dst, child_src, child_dst) =
        if contains_path(&job.target_path, other_target) {
            (
                job.source_path.as_str(),
                job.target_path.as_str(),
                other_source,
                other_target,
            )
        } else {
            (
                other_source,
                other_target,
                job.source_path.as_str(),
                job.target_path.as_str(),
            )
        };
    child_dst
        .trim_end_matches('/')
        .strip_prefix(parent_dst.trim_end_matches('/'))
        .is_some_and(|suffix| {
            format!("{}{suffix}", parent_src.trim_end_matches('/'))
                == child_src.trim_end_matches('/')
        })
}

// manifest_files deduplicates destinations so ATTACH_PAGE never upserts the same row twice.
fn encode_pages(files: &[(String, String)], size: usize) -> FsResult<Vec<String>> {
    let mut pages = Vec::new();
    let mut page = String::from("[");
    let mut count = 0;
    for file in files {
        let report_key = format!("{BATCH_FILE_PREFIX}{}", uuid::Uuid::new_v4());
        let entry = serde_json::to_string(&(&file.0, &file.1, report_key)).map_err(json_err)?;
        if entry.len() + 2 > curvine_proto::LOAD_HINT_BYTES {
            return Err(FsError::invalid_argument(
                "one Load file reference exceeds the page byte limit",
            ));
        }
        if count == size || page.len() + entry.len() + 2 > curvine_proto::LOAD_HINT_BYTES {
            page.push(']');
            pages.push(page);
            page = String::from("[");
            count = 0;
        }
        if count > 0 {
            page.push(',');
        }
        page.push_str(&entry);
        count += 1;
    }
    if count != 0 {
        page.push(']');
        pages.push(page);
    }
    Ok(pages)
}

fn batch_schema_installed(tx: &mut Transaction<'_>) -> FsResult<bool> {
    Ok(tx
        .query_one("select to_regclass('transfer_load_runs') is not null", &[])
        .map_err(postgres_err)?
        .get(0))
}

impl LoadBatchStore for PostgresTransferStore {
    fn configure(&self, enable: bool) -> FsResult<bool> {
        self.transaction(|tx| {
            if !enable && !batch_schema_installed(tx)? {
                return Ok(false);
            }
            tx.query_one("select pg_advisory_xact_lock($1)", &[&TRANSFER_SCHEMA_LOCK])
                .map_err(postgres_err)?;
            if !batch_schema_installed(tx)? {
                tx.batch_execute(SCHEMA).map_err(postgres_err)?;
            }
            let upgraded: bool = tx
                .query_one(sql::HAS_CANCEL_RETRY, &[])
                .map_err(postgres_err)?
                .get(0);
            if !upgraded {
                tx.batch_execute(include_str!("postgres_batch_activity.sql"))
                    .map_err(postgres_err)?;
            }
            Ok(enable
                || tx
                    .query_opt(sql::HAS_RETAINED_RUNS, &[])
                    .map_err(postgres_err)?
                    .is_some())
        })
    }

    fn admit(
        &self,
        mut job: TransferJobRecord,
        files: Vec<(String, String)>,
        size: usize,
        cold: bool,
    ) -> FsResult<TransferJobRecord> {
        if size == 0 || files.is_empty() || job.kind != curvine_model::TransferKind::Load {
            return Err(FsError::common("invalid batch Load request"));
        }
        let mut command: TransferCommand =
            serde_json::from_str(&job.command_json).map_err(json_err)?;
        let domain = scope(&job, &command)?;
        job.job_id = format!("{BATCH_RUN_PREFIX}{}", uuid::Uuid::new_v4());
        job.owner = BATCH_OWNER.to_owned();
        job.lease_expire_at = i64::MAX;
        command.files.clear();
        let mut stored = job.clone();
        let original = std::mem::replace(
            &mut stored.command_json,
            serde_json::to_string(&command).map_err(json_err)?,
        );
        let template = serde_json::to_string(&stored).map_err(json_err)?;
        // Keep exact replay bytes outside the mutable public metadata. Jobs
        // supplied with their own opaque spec retain the original encoding.
        if stored.spec_version == 0 && stored.spec_blob.is_empty() {
            stored.command_json.clear();
            stored.spec_version = MANIFEST_VERSION;
            stored.spec_blob = original.into_bytes();
        } else {
            stored.command_json = original;
        }
        // Store bounded input pages atomically with admission. Planning can
        // then advance any page independently without rescanning the manifest.
        let pages = encode_pages(&files, size)?;
        self.transaction(|tx| {
            lock_submission_gate(tx)?;
            if let Some(existing) =
                select_job_by_request(tx, &job.submitter, &job.client_request_id)?
            {
                if existing.command_json == job.command_json {
                    return Ok(existing);
                }
                return Err(FsError::common(
                    "request ID already bound to a different Load",
                ));
            }
            let (lo, hi) = child_path_bounds(&job.target_path);
            let ancestors: Vec<String> = ancestor_paths(&job.target_path);
            for row in tx
                .query(sql::CONFLICTS, &[&job.target_path, &lo, &hi, &ancestors])
                .map_err(postgres_err)?
            {
                let same_domain = row.get::<_, Option<&str>>(3) == Some(domain.as_str());
                let compatible = row
                    .get::<_, Option<&str>>(2)
                    .is_some_and(|source| compatible_mapping(&job, source, row.get(1)));
                if !same_domain || !compatible {
                    return Err(FsError::transfer_target_conflict(format!(
                        "target conflicts with active transfer {}",
                        row.get::<_, &str>(0)
                    )));
                }
            }
            insert_job(tx, &stored)?;
            tx.execute(sql::INSERT_RUN, &[&job.job_id, &domain, &template])
                .map_err(postgres_err)?;
            tx.execute(sql::INSERT_PAGES, &[&job.job_id, &pages, &cold])
                .map_err(postgres_err)?;
            Ok(job)
        })
    }

    fn advance(&self, max_jobs: u64) -> FsResult<bool> {
        // Observe before taking the admission gate. Claim, dispatch and result
        // reporting never require that global row.
        let pending = self
            .conn()?
            .query_opt(sql::HAS_PENDING, &[])
            .map_err(postgres_err)?
            .is_some();
        let mut progressed = false;
        if pending {
            progressed = self.transaction(|tx| {
                lock_submission_gate(tx)?;
                let selected = tx
                    .query_opt(sql::ADMIT_PENDING, &[&db_u64(max_jobs)?])
                    .map_err(postgres_err)?;
                if let Some(row) = selected {
                    let mut job = job_metadata(&row)?;
                    job.state = TransferState::Running;
                    job.updated_at = curvine_runtime::common::LocalTime::mills() as i64;
                    update_job(tx, &job)?;
                    return Ok(true);
                }
                Ok(false)
            })?;
        }
        progressed |= self.transaction(|tx| {
            let Some(row) = tx.query_opt(sql::NEXT_PAGE, &[]).map_err(postgres_err)? else {
                return Ok(false);
            };
            let page: i64 = row.get(0);
            let job: String = row.get(1);
            let template: String = row.get(2);
            let files: String = row.get(3);
            let domain: String = row.get(4);
            tx.batch_execute("savepoint attach_page")
                .map_err(postgres_err)?;
            let group: i64 = tx
                .query_one(sql::INSERT_BATCH, &[&template, &row.get::<_, String>(5)])
                .map_err(postgres_err)?
                .get(0);
            // Preserve active work identity across pages and submitters. A new
            // miss after terminal completion gets a new file id.
            let attached = tx
                .execute(sql::ATTACH_PAGE, &[&job, &files, &group, &domain])
                .map_err(postgres_err)?;
            let expected: i32 = row.get(6);
            if attached != expected as u64 {
                // A retiring compatible copy cannot accept a new consumer. Retry
                // the whole page after its target becomes available.
                tx.batch_execute("rollback to savepoint attach_page")
                    .map_err(postgres_err)?;
                tx.execute(sql::DEFER_PAGE, &[&page])
                    .map_err(postgres_err)?;
                return Ok(false);
            }
            tx.execute(sql::DROP_EMPTY_BATCH, &[&group])
                .map_err(postgres_err)?;
            // Serialize the final-page check across planners. The next statement
            // sees earlier committed deletions even when two pages finish together.
            tx.execute(
                "delete from transfer_load_pages where id=$1 and exists
                (select 1 from transfer_load_runs where job_id=$2 for no key update)",
                &[&page, &job],
            )
            .map_err(postgres_err)?;
            tx.execute(
                "update transfer_load_runs set next_check=now() where job_id=$1
                and not exists(select 1 from transfer_load_pages where job_id=$1)",
                &[&job],
            )
            .map_err(postgres_err)?;
            Ok(true)
        })?;
        progressed |= self.refresh_batch_summary()?;
        // A busy scheduler can dispatch many batches per second. Pay the cost
        // of scanning retained terminal rows once a minute across all replicas.
        let gc_due = self
            .conn()?
            .execute(sql::CLAIM_GC, &[])
            .map_err(postgres_err)?;
        if gc_due == 0 {
            return Ok(progressed);
        }
        self.transaction(|tx| {
            // Membership publication also locks its file. Recheck demand in a
            // fresh READ COMMITTED snapshot *after* acquiring those locks.
            let rows = tx.query(sql::LOCK_ORPHANS, &[]).map_err(postgres_err)?;
            let ids: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();
            if !ids.is_empty() {
                tx.execute(sql::CANCEL_ORPHANS, &[&ids])
                    .map_err(postgres_err)?;
            }
            Ok(())
        })?;
        // Retention cascades remove memberships with their public job.
        self.conn()?
            .execute(sql::DELETE_ORPHANS, &[])
            .map_err(postgres_err)?;
        self.conn()?
            .execute(sql::DELETE_EMPTY_BATCHES, &[])
            .map_err(postgres_err)?;
        Ok(progressed)
    }

    fn batch_metadata(&self, job_id: &str) -> FsResult<TransferJobRecord> {
        let sql = format!("select {DISPLAY_METADATA} from transfer_jobs where job_id=$1");
        let row = self
            .conn()?
            .query_opt(&sql, &[&job_id])
            .map_err(postgres_err)?
            .ok_or_else(|| FsError::job_not_found(job_id))?;
        job_metadata(&row)
    }

    fn batch_status(&self, job_id: &str) -> FsResult<(TransferJobRecord, TransferTaskCounts)> {
        let conn = self.conn()?;
        let sql = format!(
            "select {DISPLAY_METADATA}, counts.* from transfer_jobs j
             cross join lateral ({}) counts where j.job_id=$1",
            sql::TASK_COUNTS
        );
        let row = match conn.query_opt(&sql, &[&job_id, &(TransferState::Canceled as i32)]) {
            // An installation with batch disabled may never have created the
            // batch tables. A lookup of an unknown ID still means job not found.
            Err(err) if err.code() == Some(&SqlState::UNDEFINED_TABLE) => {
                if conn
                    .query_opt("select 1 from transfer_jobs where job_id=$1", &[&job_id])
                    .map_err(postgres_err)?
                    .is_some()
                {
                    return Err(postgres_err(err));
                }
                None
            }
            result => result.map_err(postgres_err)?,
        }
        .ok_or_else(|| FsError::job_not_found(job_id))?;
        Ok((
            job_metadata(&row)?,
            TransferTaskCounts {
                pending: read_u64(&row, 1)?,
                running: read_u64(&row, 2)?,
                completed: read_u64(&row, 3)?,
                failed: read_u64(&row, 4)?,
                canceled: read_u64(&row, 5)?,
                completed_size: row.get(6),
                stale: 0,
            },
        ))
    }

    fn claim_cancellations(&self, limit: usize) -> FsResult<Vec<(String, u32, String)>> {
        self.conn()?
            .query(sql::CLAIM_CANCELS, &[&db_limit(limit)?])
            .map_err(postgres_err)?
            .iter()
            .map(|row| {
                Ok((
                    row.get(0),
                    u32::try_from(read_u64(row, 1)?)
                        .map_err(|_| FsError::common("invalid Worker ID"))?,
                    row.get(2),
                ))
            })
            .collect()
    }

    fn claim(&self, lease_ms: i64, max_attempts: usize, limit: usize) -> FsResult<Vec<BatchFile>> {
        self.transaction(|tx| {
            let Some(row) = tx.query_opt(sql::CLAIM_BATCH, &[]).map_err(postgres_err)? else {
                return Ok(Vec::new());
            };
            tx.batch_execute("savepoint attach_page")
                .map_err(postgres_err)?;
            let group: i64 = row.get(0);
            let template: TransferJobRecord = serde_json::from_str(row.get(1)).map_err(json_err)?;
            let rows = tx
                .query(
                    sql::CLAIM_FILES,
                    &[
                        &group,
                        &lease_ms,
                        &db_limit(max_attempts.max(1))?,
                        &db_limit(limit)?,
                    ],
                )
                .map_err(postgres_err)?;
            // A partial claim can leave both unclaimed siblings and older leases.
            // Keep due unchanged for the CAS after the RPC. Pace another scheduler
            // probing the same expired assignment while the first query is in flight.
            let idle = rows.is_empty() || rows.iter().any(|row| !row.get::<_, &str>(7).is_empty());
            tx.execute(sql::RESCHEDULE_BATCH, &[&group, &idle])
                .map_err(postgres_err)?;
            let mut result = Vec::new();
            for row in rows {
                if row.get::<_, i32>(4) != 2 {
                    continue;
                }
                let id: i64 = row.get(0);
                let mut job = template.clone();
                job.job_id = row.get(5);
                job.source_path = row.get(1);
                job.target_path = row.get(2);
                job.run_id = 1;
                let mut cmd: TransferCommand =
                    serde_json::from_str(&job.command_json).map_err(json_err)?;
                cmd.source_path = job.source_path.clone();
                cmd.target_path = job.target_path.clone();
                job.command_json = serde_json::to_string(&cmd).map_err(json_err)?;
                result.push(BatchFile {
                    id,
                    probe: if row.get::<_, &str>(7).is_empty() {
                        None
                    } else {
                        Some(BatchProbe {
                            worker_id: row.get::<_, i64>(6) as u32,
                            session: row.get(7),
                            due: row.get(8),
                            overdue_ms: row.get(9),
                        })
                    },
                    attempt: read_u64(&row, 3)?,
                    job,
                });
            }
            Ok(result)
        })
    }

    fn finish_probe(
        &self,
        id: i64,
        attempt: u64,
        probe: BatchProbe,
        renewal_ms: Option<i64>,
    ) -> FsResult<()> {
        self.conn()?
            .execute(
                sql::FINISH_PROBE,
                &[
                    &id,
                    &db_u64(attempt)?,
                    &probe.session,
                    &probe.due,
                    &renewal_ms,
                ],
            )
            .map_err(postgres_err)?;
        Ok(())
    }

    fn renew_preparation(&self, id: i64, attempt: u64, lease_ms: i64) -> FsResult<bool> {
        self.conn()?
            .execute(sql::RENEW_PREPARATION, &[&id, &db_u64(attempt)?, &lease_ms])
            .map(|count| count == 1)
            .map_err(postgres_err)
    }

    fn start_file(
        &self,
        id: i64,
        attempt: u64,
        total_bytes: i64,
        worker: u32,
        session: String,
        lease_ms: i64,
    ) -> FsResult<bool> {
        let started = self
            .conn()?
            .execute(
                sql::START_FILE,
                &[
                    &id,
                    &db_u64(attempt)?,
                    &total_bytes,
                    &i64::from(worker),
                    &session,
                    &lease_ms,
                ],
            )
            .map_err(postgres_err)?;
        Ok(started != 0)
    }

    fn complete_files(
        &self,
        successes: Vec<(String, i64)>,
    ) -> FsResult<std::collections::HashSet<String>> {
        let mut first = std::collections::BTreeMap::new();
        for (id, bytes) in successes {
            first.entry(id).or_insert(bytes.max(0));
        }
        let (ids, bytes): (Vec<_>, Vec<_>) = first.into_iter().unzip();
        self.transaction(|tx| {
            tx.query(sql::LOCK_COMPLETIONS, &[&ids])
                .map_err(postgres_err)?;
            tx.execute(sql::COMPLETE_FILES, &[&ids, &bytes])
                .map_err(postgres_err)?;
            let rows = tx
                .query(sql::ACK_COMPLETIONS, &[&ids])
                .map_err(postgres_err)?;
            Ok(rows.iter().map(|row| row.get(0)).collect())
        })
    }

    fn report(&self, report: TransferTaskReport) -> FsResult<bool> {
        let Some(id) = super::super::batch_load::report_file_id(
            &report.job_id,
            report.run_id,
            &report.task_id,
        ) else {
            return Ok(false);
        };
        if report.state == TransferTaskState::Completed {
            return Ok(self
                .complete_files(vec![(id.clone(), report.progress.loaded_size)])?
                .contains(&id));
        }
        let conn = self.conn()?;
        let Some(row) = conn
            .query_opt(
                "select id from transfer_load_files where report_key=$1",
                &[&id],
            )
            .map_err(postgres_err)?
        else {
            return Ok(false);
        };
        let id: i64 = row.get(0);
        if report.state.is_terminal() {
            self.defer(id, report.attempt_id, report.progress.message, false)?;
        } else {
            let ttl = report
                .stale_deadline_at
                .saturating_sub(report.now_ms)
                .max(1);
            conn.execute(
                sql::RENEW_FILE,
                &[
                    &id,
                    &ttl,
                    &report.progress.loaded_size,
                    &db_u64(report.attempt_id)?,
                ],
            )
            .map_err(postgres_err)?;
        }
        Ok(true)
    }

    fn skipped(&self, id: i64, attempt: u64, bytes: i64) -> FsResult<()> {
        self.conn()?
            .execute(sql::SKIP_FILE, &[&id, &bytes, &db_u64(attempt)?])
            .map_err(postgres_err)?;
        Ok(())
    }

    fn defer(&self, id: i64, attempt: u64, message: String, backpressure: bool) -> FsResult<()> {
        // A rejection can only release its own dispatch slot. Success reports
        // never depend on this token. Backpressure consumes no retry budget.
        self.transaction(|tx| {
            // Match claim's batch-before-file lock order.
            tx.query_opt(sql::LOCK_BATCH, &[&id])
                .map_err(postgres_err)?;
            let updated = tx
                .query_opt(
                    sql::REQUEUE_FILE,
                    &[&id, &db_u64(attempt)?, &message, &i64::from(backpressure)],
                )
                .map_err(postgres_err)?;
            if let Some(row) = updated.filter(|row| row.get::<_, i32>(1) == 1) {
                tx.execute(sql::WAKE_BATCH, &[&row.get::<_, i64>(0)])
                    .map_err(postgres_err)?;
            }
            Ok(())
        })
    }
}

impl PostgresTransferStore {
    fn refresh_batch_summary(&self) -> FsResult<bool> {
        self.transaction(|tx| {
            let Some(row) = tx.query_opt(sql::NEXT_SUMMARY, &[]).map_err(postgres_err)? else {
                return Ok(false);
            };
            let mut job = job_metadata(&row)?;
            let previous_summary = job.summary.clone();
            if job.cancel_requested {
                let ids: Vec<i64> = tx
                    .query(sql::LOCK_CANCEL_FILES, &[&job.job_id, &CANCEL_CHUNK])
                    .map_err(postgres_err)?
                    .iter()
                    .map(|row| row.get(0))
                    .collect();
                if !ids.is_empty() {
                    tx.execute(sql::RETIRE_FILES, &[&ids])
                        .map_err(postgres_err)?;
                }
                if tx
                    .query_opt(sql::EXCLUSIVE_WORK, &[&job.job_id])
                    .map_err(postgres_err)?
                    .is_some()
                {
                    tx.execute(
                        sql::RECHECK_CANCEL,
                        &[&job.job_id, &(ids.len() == CANCEL_CHUNK as usize)],
                    )
                    .map_err(postgres_err)?;
                    return Ok(!ids.is_empty());
                }
                tx.execute(sql::FREEZE_CANCELED_TASKS, &[&job.job_id])
                    .map_err(postgres_err)?;
                job.state = TransferState::Canceled;
            }
            // Park before taking the totals snapshot. A concurrent change either
            // appears in that snapshot or wakes the run after this transaction.
            tx.execute(sql::PARK_SUMMARY, &[&job.job_id])
                .map_err(postgres_err)?;
            let r = tx
                .query_one(sql::RUN_TOTALS, &[&job.job_id])
                .map_err(postgres_err)?;
            job.summary.total_files = read_u64(&r, 0)?;
            job.summary.loaded_files = read_u64(&r, 1)?;
            job.summary.skipped_files = read_u64(&r, 2)?;
            job.summary.loaded_size = r.get(3);
            // Pending files can still have unknown sizes after the last page is attached.
            job.summary.total_size = 0;
            job.summary.skipped_size = r.get(4);
            let failed = read_u64(&r, 5)?;
            let pending = read_u64(&r, 6)?;
            let has_pages: bool = r.get(7);
            if !job.cancel_requested && !has_pages && pending == 0 {
                job.summary.total_size = r.get(8);
                job.state = if failed == 0 {
                    TransferState::Completed
                } else if job.summary.loaded_files + job.summary.skipped_files > 0 {
                    TransferState::PartialSuccess
                } else {
                    TransferState::Failed
                };
            }
            if job.state.is_terminal() {
                job.lease_expire_at = 0;
                job.owner.clear();
                job.summary.message = format!("batch Load {:?}; {failed} failed", job.state);
            }
            let changed = job.state.is_terminal() || job.summary != previous_summary;
            if changed {
                job.updated_at = curvine_runtime::common::LocalTime::mills() as i64;
                job.summary.update_time = job.updated_at;
                update_job(tx, &job)?;
            }
            Ok(changed)
        })
    }

    pub(super) fn batch_tasks(
        &self,
        job: &str,
        run: u64,
        offset: usize,
        limit: i64,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        if run != 1 {
            return Ok(Vec::new());
        }
        let rows = self
            .conn()?
            .query(sql::TASK_PAGE, &[&job, &db_limit(offset)?, &limit])
            .map_err(postgres_err)?;
        rows.iter()
            .map(|row| {
                let attempt = read_u64(row, 4)?;
                let state = match row.get::<_, i32>(3) {
                    1 | 2 if row.get::<_, i32>(8) == TransferState::Canceled as i32 => {
                        TransferTaskState::Canceled
                    }
                    1 => TransferTaskState::Pending,
                    2 => TransferTaskState::Running,
                    3 => TransferTaskState::Completed,
                    4 => TransferTaskState::Failed,
                    _ => TransferTaskState::Canceled,
                };
                let bytes = row.get(5);
                Ok(TransferTaskRecord {
                    job_id: job.to_owned(),
                    run_id: run,
                    task_id: format!("{}_task_0", row.get::<_, &str>(0)),
                    source_path: row.get(1),
                    target_path: row.get(2),
                    state,
                    attempt_id: attempt,
                    progress: TransferProgress {
                        loaded_size: bytes,
                        total_size: row.get(9),
                        message: row.get(6),
                        ..Default::default()
                    },
                    updated_at: row.get(7),
                    retry_count: attempt.saturating_sub(1).min(u64::from(u32::MAX)) as u32,
                    worker_id: u32::try_from(read_u64(row, 10)?)
                        .map_err(|_| FsError::common("invalid Worker ID"))?,
                    worker_session_id: row.get(11),
                    source_read_plan_json: String::new(),
                    report_target_json: String::new(),
                    attempt_started_at: 0,
                    last_report_at: 0,
                    stale_deadline_at: 0,
                    spec_blob: Vec::new(),
                    result_json: String::new(),
                })
            })
            .collect()
    }
}
