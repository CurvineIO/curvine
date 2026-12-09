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

use super::sql_record::{job_record_json, task_record_json, SCHEMA_LOCK_WAIT_SECS};
use super::SchedulingPriority;
use crate::transfer::pg_compat as pg;
use crate::transfer::pg_compat::types::ToSql;
use crate::transfer::pg_compat::SqlState;
use crate::transfer::pg_compat::{GenericClient, Row, Transaction};
use curvine_error::{FsError, FsResult};
use curvine_model::{
    normalize_summary_message, StaleTaskAttempt, TaskAttemptStart, TransferJobRecord,
    TransferLease, TransferListFilter, TransferPlanningProgress, TransferProgress, TransferState,
    TransferStateUpdate, TransferTaskCounts, TransferTaskRecord, TransferTaskReport,
    TransferTaskState, TransferTaskSummary, TransferTenantSummary,
};
use native_tls::{Certificate, TlsConnector};
use percent_encoding::percent_decode_str;
use postgres_native_tls::MakeTlsConnector;
use std::error::Error as _;
use std::fs;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Instant;
use url::Url;

use super::task_result::{task_report_write, TaskReportWrite};
use crate::transfer::{
    apply_task_report_progress, TransferPlanBatch, TransferPlannedTasks, TransferRequeueUpdate,
    TransferStore, TransferTaskOutcome, TransferTaskStateUpdate,
};

const SPEC_SCHEMA_VERSION: u64 = 3;
const TRANSFER_SCHEMA_VERSION: i64 = SPEC_SCHEMA_VERSION as i64;
const TRANSFER_SCHEMA_LOCK: i64 = 8_195_260_721_118_841;
/// Task rows one bulk cancel/requeue statement touches. Large enough that a
/// million-task cancel is a few hundred statements, small enough that one
/// statement stays a short transaction.
const BULK_TASK_PAGE: usize = 50_000;

type PgConnection = pg::Client;

pub struct PostgresTransferStore {
    client: PgConnection,
}

impl PostgresTransferStore {
    pub fn open(url: &str) -> FsResult<Self> {
        let (config, root_cert_path) = postgres_config(url)?;
        let tls = postgres_tls_connector(root_cert_path)?;
        let mut client =
            pg::Client::connect(config, MakeTlsConnector::new(tls)).map_err(FsError::common)?;
        init_schema(&mut client)?;
        Ok(Self { client })
    }

    fn conn(&self) -> FsResult<PgConnection> {
        Ok(self.client.clone())
    }

    pub fn is_closed(&self) -> bool {
        self.client.is_closed()
    }

    pub(crate) fn cancel_handle(&self) -> pg::CancelHandle {
        self.client.cancel_handle()
    }

    /// Read the actual schema and the first version with spec/result columns.
    #[cfg(feature = "transfer-server")]
    pub(super) fn spec_schema_versions(&self) -> FsResult<(u64, u64)> {
        let row = self
            .conn()?
            .query_one(
                "select version from transfer_schema_version where id = 1",
                &[],
            )
            .map_err(postgres_err)?;
        Ok((read_u64(&row, 0)?, SPEC_SCHEMA_VERSION))
    }

    fn transaction<T>(&self, f: impl FnOnce(&mut Transaction<'_>) -> FsResult<T>) -> FsResult<T> {
        let conn = self.conn()?;
        let mut tx = conn.transaction().map_err(postgres_err)?;
        let result = f(&mut tx)?;
        tx.commit().map_err(postgres_err)?;
        Ok(result)
    }

    fn gated_transaction<T>(
        &self,
        operation: &'static str,
        f: impl FnOnce(&mut Transaction<'_>) -> FsResult<T>,
    ) -> FsResult<T> {
        let mut elapsed = None;
        let result = self.transaction(|tx| {
            let start = Instant::now();
            lock_submission_gate(tx)?;
            elapsed = Some(start.elapsed());
            f(tx)
        });
        if let Some(elapsed) = elapsed {
            if let Ok(metrics) = super::TransferMetrics::get() {
                metrics.observe_postgres_gate_acquire(operation, elapsed.as_micros());
            }
        }
        result
    }
}

fn postgres_config(url: &str) -> FsResult<(pg::Config, Option<PathBuf>)> {
    let parsed_url =
        Url::parse(url).map_err(|_| FsError::common("Invalid PostgreSQL transfer store URL"))?;
    if parsed_url.fragment().is_some() {
        return Err(FsError::common(
            "PostgreSQL transfer store URL must not contain a fragment",
        ));
    }
    let Some(query) = parsed_url.query() else {
        let config = pg::Config::from_str(url)
            .map_err(|_| FsError::common("Invalid PostgreSQL transfer store URL"))?;
        return Ok((config, None));
    };
    let mut root_cert_path = None;
    let mut query_pairs = Vec::new();
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = percent_decode_str(key)
            .decode_utf8()
            .map_err(|_| FsError::common("Invalid PostgreSQL transfer store URL"))?;
        if key == "sslrootcert" {
            let value = percent_decode_str(value)
                .decode_utf8()
                .map_err(|_| FsError::common("Invalid PostgreSQL sslrootcert path"))?;
            if root_cert_path.replace(value.into_owned()).is_some() {
                return Err(FsError::common(
                    "PostgreSQL transfer store URL contains multiple sslrootcert values",
                ));
            }
        } else {
            query_pairs.push(pair);
        }
    }
    let Some(root_cert_path) = root_cert_path else {
        let config = pg::Config::from_str(url)
            .map_err(|_| FsError::common("Invalid PostgreSQL transfer store URL"))?;
        return Ok((config, None));
    };
    // tokio-postgres percent-decodes query values but treats `+` literally.
    // Preserve unrelated parameters instead of form-encoding them through Url.
    let (base_url, _) = url
        .split_once('?')
        .expect("a parsed PostgreSQL URL with a query contains '?'");
    let store_url = if query_pairs.is_empty() {
        base_url.to_string()
    } else {
        format!("{}?{}", base_url, query_pairs.join("&"))
    };
    let config = pg::Config::from_str(&store_url)
        .map_err(|_| FsError::common("Invalid PostgreSQL transfer store URL"))?;
    if config.get_ssl_mode() == pg::config::SslMode::Disable {
        // No TLS handshake occurs, so a root CA is irrelevant on this path.
        return Ok((config, None));
    }
    if root_cert_path.is_empty() {
        return Err(FsError::common(
            "PostgreSQL sslrootcert must name a PEM certificate file",
        ));
    }
    Ok((config, Some(PathBuf::from(root_cert_path))))
}

fn postgres_tls_connector(root_cert_path: Option<PathBuf>) -> FsResult<TlsConnector> {
    let mut builder = TlsConnector::builder();
    if let Some(path) = root_cert_path {
        let pem = fs::read(&path).map_err(|_| {
            FsError::common(format!(
                "Unable to read PostgreSQL root certificate at '{}'",
                path.display()
            ))
        })?;
        let certificate = Certificate::from_pem(&pem).map_err(|_| {
            FsError::common(format!(
                "PostgreSQL root certificate at '{}' is not valid PEM",
                path.display()
            ))
        })?;
        builder.add_root_certificate(certificate);
    }
    builder
        .build()
        .map_err(|_| FsError::common("Unable to initialize PostgreSQL TLS support"))
}

fn init_schema(conn: &mut PgConnection) -> FsResult<()> {
    let tx = conn.transaction().map_err(postgres_err)?;
    // Keep the database-local key for mixed-version migrations.
    tx.query_one(
        "select set_config('lock_timeout', $1, true)",
        &[&format!("{SCHEMA_LOCK_WAIT_SECS}s")],
    )
    .map_err(postgres_err)?;
    tx.query_one("select pg_advisory_xact_lock($1)", &[&TRANSFER_SCHEMA_LOCK]).map_err(|err| {
        if err.code() == Some(&pg::error::SqlState::LOCK_NOT_AVAILABLE) {
            FsError::common(format!("Unable to acquire PostgreSQL transfer schema lock within {SCHEMA_LOCK_WAIT_SECS}s"))
        } else { postgres_err(err) }
    })?;
    tx.batch_execute(
        "create table if not exists transfer_schema_version (
            id smallint primary key,
            version bigint not null,
            updated_at bigint not null
        );
        create table if not exists transfer_jobs (
            job_id text primary key,
            submitter text not null,
            tenant text not null,
            client_request_id text not null,
            job_key text not null,
            target_path text collate \"C\" not null,
            run_id bigint not null,
            kind integer not null,
            state integer not null,
            owner text not null,
            lease_epoch bigint not null,
            lease_expire_at bigint not null,
            cancel_requested boolean not null,
            record_json text not null,
            created_at bigint not null,
            updated_at bigint not null,
            spec_version bigint not null default 0,
            spec_blob bytea not null default '',
            unique(submitter, client_request_id)
        );
        create table if not exists transfer_tasks (
            job_id text not null,
            run_id bigint not null,
            task_id text not null,
            state integer not null,
            attempt_id bigint not null,
            worker_id bigint not null,
            worker_session_id text not null,
            stale_deadline_at bigint not null,
            record_json text not null,
            updated_at bigint not null,
            spec_blob bytea not null default '',
            result_json text not null default '',
            primary key(job_id, run_id, task_id)
        );
        create index if not exists transfer_jobs_job_key_state_idx
            on transfer_jobs(left(job_key, 255), state);
        create index if not exists transfer_jobs_target_state_idx
            on transfer_jobs(target_path, state);
        create index if not exists transfer_jobs_state_lease_idx
            on transfer_jobs(state, lease_expire_at);
        create index if not exists transfer_jobs_pending_tenant_order_idx
            on transfer_jobs(tenant, updated_at, job_id) where state = 1;
        create index if not exists transfer_jobs_owner_state_updated_idx
            on transfer_jobs(owner, state, updated_at);
        create index if not exists transfer_jobs_tenant_state_updated_idx
            on transfer_jobs(tenant, state, updated_at);
        create index if not exists transfer_jobs_submitter_state_updated_idx
            on transfer_jobs(submitter, state, updated_at);
        create index if not exists transfer_tasks_job_state_idx
            on transfer_tasks(job_id, run_id, state);
        create index if not exists transfer_tasks_job_state_updated_idx
            on transfer_tasks(job_id, run_id, state, updated_at);
        create index if not exists transfer_tasks_worker_idx
            on transfer_tasks(worker_id, worker_session_id, state);
        create index if not exists transfer_tasks_stale_idx
            on transfer_tasks(state, stale_deadline_at);",
    )
    .map_err(postgres_err)?;
    let now_ms = db_u64(curvine_runtime::common::LocalTime::mills())?;
    tx.execute(
        "insert into transfer_schema_version(id, version, updated_at)
         values (1, $1, $2)
         on conflict (id) do nothing",
        &[&TRANSFER_SCHEMA_VERSION, &now_ms],
    )
    .map_err(postgres_err)?;
    let version: i64 = tx
        .query_opt(
            "select version from transfer_schema_version where id = 1",
            &[],
        )
        .map_err(postgres_err)?
        .map(|row| row.get(0))
        .ok_or_else(|| FsError::common("Missing PostgreSQL transfer schema version"))?;
    match version {
        TRANSFER_SCHEMA_VERSION => (),
        1 => {
            // The legacy PostgreSQL store has no v2. Install the spec columns and
            // publish v3 atomically under the existing advisory lock.
            tx.batch_execute(
                "alter table transfer_jobs
                     add column if not exists spec_version bigint not null default 0,
                     add column if not exists spec_blob bytea not null default '';
                 alter table transfer_tasks
                     add column if not exists spec_blob bytea not null default '',
                     add column if not exists result_json text not null default '';",
            )
            .map_err(postgres_err)?;
            tx.execute(
                "update transfer_schema_version set version = $1, updated_at = $2 where id = 1",
                &[&TRANSFER_SCHEMA_VERSION, &now_ms],
            )
            .map_err(postgres_err)?;
        }
        _ => {
            return Err(FsError::common(format!(
                "Unsupported PostgreSQL transfer schema version {}, expected {}",
                version, TRANSFER_SCHEMA_VERSION
            )));
        }
    }
    tx.commit().map_err(postgres_err)?;
    Ok(())
}

fn lock_submission_gate(conn: &mut impl GenericClient) -> FsResult<()> {
    conn.query_opt(
        "select version from transfer_schema_version where id = 1 for update",
        &[],
    )
    .map_err(postgres_err)?
    .ok_or_else(|| FsError::common("Missing PostgreSQL transfer schema version"))?;
    Ok(())
}

fn select_runnable_owned(
    conn: &mut impl GenericClient,
    owner: &str,
    now_ms: i64,
    check_deadline: Option<i64>,
) -> FsResult<Option<(String, u64, u64, i32)>> {
    let Some(check_deadline) = check_deadline else {
        return select_lease_candidate(
            conn,
            "select job_id, run_id, lease_epoch, state
             from transfer_jobs
             where owner = $1 and state in (4, 5) and lease_expire_at > $2
               and updated_at < $2
             order by updated_at asc
             limit 1
             for update",
            &[&owner, &now_ms],
        );
    };
    select_lease_candidate(
        conn,
        "select job_id, run_id, lease_epoch, state
         from transfer_jobs
         where owner = $1 and state in (4, 5) and lease_expire_at > $2
           and updated_at < $2 and (state = 5 or lease_expire_at <= $3)
         order by updated_at asc
         limit 1
         for update",
        &[&owner, &now_ms, &check_deadline],
    )
}

fn select_expired_runnable(
    conn: &mut impl GenericClient,
    now_ms: i64,
) -> FsResult<Option<(String, u64, u64, i32)>> {
    select_lease_candidate(
        conn,
        "select job_id, run_id, lease_epoch, state
         from transfer_jobs
         where state in (2, 3, 4, 5) and lease_expire_at <= $1
         order by updated_at asc
         limit 1
         for update",
        &[&now_ms],
    )
}

fn select_pending_runnable(
    conn: &mut impl GenericClient,
    now_ms: i64,
) -> FsResult<Option<(String, u64, u64, i32)>> {
    // The ends of the partial index identify a single Pending tenant. Its
    // first job then wins the fair ordering if eligible. Probe and lock in one
    // snapshot since requeue can add a Pending job without the admission gate.
    // No row means the queue is empty. A NULL candidate triggers the fair
    // query. A non-NULL job_id identifies the head we locked.
    let Some(row) = conn
        .query_opt(
            "select candidate.job_id, candidate.run_id, candidate.lease_epoch, candidate.state
             from (select job_id, tenant from transfer_jobs where state = 1
                   order by tenant, updated_at, job_id limit 1) head
             left join lateral (
                 select job_id, run_id, lease_epoch, state from transfer_jobs
                 where job_id = head.job_id and state = 1 and lease_expire_at <= $1
                   and head.tenant = (select tenant from transfer_jobs where state = 1
                                      order by tenant desc, updated_at desc, job_id desc limit 1)
                 for update
             ) candidate on true",
            &[&now_ms],
        )
        .map_err(postgres_err)?
    else {
        return Ok(None);
    };
    if let Some(job_id) = row.get::<_, Option<String>>(0) {
        return Ok(Some((
            job_id,
            read_u64(&row, 1)?,
            read_u64(&row, 2)?,
            row.get(3),
        )));
    }
    // Mixed tenants or a delayed/withdrawn head use the existing fair query.
    // Keep its Pending-state and lease-expiry checks in sync with the probe.
    select_lease_candidate(
        conn,
        "select pending.job_id, pending.run_id, pending.lease_epoch, pending.state
         from transfer_jobs pending
         where pending.state = 1 and pending.lease_expire_at <= $1
         order by case when exists (
             select 1 from transfer_jobs executing
             where executing.tenant = pending.tenant and executing.state in (2, 3, 4, 5)
             limit 1
         ) then 1 else 0 end asc,
         pending.updated_at asc, pending.job_id asc
         limit 1
         for update",
        &[&now_ms],
    )
}

fn select_lease_candidate(
    conn: &mut impl GenericClient,
    sql: &str,
    params: &[&(dyn pg::types::ToSql + Sync)],
) -> FsResult<Option<(String, u64, u64, i32)>> {
    conn.query_opt(sql, params)
        .map_err(postgres_err)?
        .map(|row| {
            Ok((
                row.get(0),
                read_u64(&row, 1)?,
                read_u64(&row, 2)?,
                row.get(3),
            ))
        })
        .transpose()
}

fn insert_job(conn: &mut impl GenericClient, job: &TransferJobRecord) -> FsResult<()> {
    let run_id = db_u64(job.run_id)?;
    let lease_epoch = db_u64(job.lease_epoch)?;
    let record_json = job_record_json(job)?;
    conn.execute(
        "insert into transfer_jobs (
            job_id, submitter, tenant, client_request_id, job_key, target_path, run_id, kind, state, owner,
            lease_epoch, lease_expire_at, cancel_requested, record_json, created_at, updated_at,
            spec_version, spec_blob
        ) values (
            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18
        )",
        &[
            &job.job_id,
            &job.submitter,
            &job.tenant,
            &job.client_request_id,
            &job.job_key,
            &job.target_path,
            &run_id,
            &(job.kind as i32),
            &(job.state as i32),
            &job.owner,
            &lease_epoch,
            &job.lease_expire_at,
            &job.cancel_requested,
            &record_json,
            &job.created_at,
            &job.updated_at,
            &i64::from(job.spec_version),
            &job.spec_blob,
        ],
    )
    .map_err(postgres_err)?;
    Ok(())
}

const TASK_INSERT_BATCH: usize = 500;

fn insert_tasks_batch(conn: &mut impl GenericClient, tasks: &[TransferTaskRecord]) -> FsResult<()> {
    for chunk in tasks.chunks(TASK_INSERT_BATCH) {
        let mut sql = String::from(
            "insert into transfer_tasks (
                job_id, run_id, task_id, state, attempt_id, worker_id, worker_session_id,
                stale_deadline_at, record_json, updated_at, spec_blob, result_json
            ) values ",
        );
        let mut params: Vec<Box<dyn ToSql + Sync>> = Vec::with_capacity(chunk.len() * 12);
        for (index, task) in chunk.iter().enumerate() {
            if index > 0 {
                sql.push(',');
            }
            let base = index * 12;
            sql.push_str(&format!(
                "(${},${},${},${},${},${},${},${},${},${},${},${})",
                base + 1,
                base + 2,
                base + 3,
                base + 4,
                base + 5,
                base + 6,
                base + 7,
                base + 8,
                base + 9,
                base + 10,
                base + 11,
                base + 12
            ));
            params.push(Box::new(task.job_id.clone()));
            params.push(Box::new(db_u64(task.run_id)?));
            params.push(Box::new(task.task_id.clone()));
            params.push(Box::new(task.state as i32));
            params.push(Box::new(db_u64(task.attempt_id)?));
            params.push(Box::new(i64::from(task.worker_id)));
            params.push(Box::new(task.worker_session_id.clone()));
            params.push(Box::new(task.stale_deadline_at));
            params.push(Box::new(task_record_json(task)?));
            params.push(Box::new(task.updated_at));
            params.push(Box::new(task.spec_blob.clone()));
            params.push(Box::new(task.result_json.clone()));
        }
        sql.push_str(" on conflict (job_id, run_id, task_id) do nothing");
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|param| param.as_ref()).collect();
        conn.execute(&sql, &refs).map_err(postgres_err)?;
    }
    Ok(())
}

fn update_job(conn: &mut impl GenericClient, job: &TransferJobRecord) -> FsResult<bool> {
    let run_id = db_u64(job.run_id)?;
    let lease_epoch = db_u64(job.lease_epoch)?;
    let record_json = job_record_json(job)?;
    conn.execute(
        "update transfer_jobs
         set tenant = $1, target_path = $2, kind = $3, state = $4, owner = $5, lease_epoch = $6,
             lease_expire_at = $7, cancel_requested = $8, record_json = $9,
             created_at = $10, updated_at = $11
         where job_id = $12 and run_id = $13",
        &[
            &job.tenant,
            &job.target_path,
            &(job.kind as i32),
            &(job.state as i32),
            &job.owner,
            &lease_epoch,
            &job.lease_expire_at,
            &job.cancel_requested,
            &record_json,
            &job.created_at,
            &job.updated_at,
            &job.job_id,
            &run_id,
        ],
    )
    .map(|affected| affected > 0)
    .map_err(postgres_err)
}

fn update_task(
    conn: &mut impl GenericClient,
    task: &TransferTaskRecord,
    write_result: bool,
) -> FsResult<bool> {
    let run_id = db_u64(task.run_id)?;
    let attempt_id = db_u64(task.attempt_id)?;
    let worker_id = i64::from(task.worker_id);
    let record_json = task_record_json(task)?;
    conn.execute(
        "update transfer_tasks
         set state = $1, attempt_id = $2, worker_id = $3, worker_session_id = $4,
             stale_deadline_at = $5, record_json = $6, updated_at = $7, result_json = coalesce($11, result_json)
         where job_id = $8 and run_id = $9 and task_id = $10",
        &[
            &(task.state as i32),
            &attempt_id,
            &worker_id,
            &task.worker_session_id,
            &task.stale_deadline_at,
            &record_json,
            &task.updated_at,
            &task.job_id,
            &run_id,
            &task.task_id,
            &write_result.then_some(&task.result_json),
        ],
    )
    .map(|affected| affected > 0)
    .map_err(postgres_err)
}

fn select_job_by_id(
    conn: &mut impl GenericClient,
    job_id: &str,
) -> FsResult<Option<TransferJobRecord>> {
    select_job(
        conn,
        "select record_json, spec_version, spec_blob from transfer_jobs where job_id = $1",
        &[&job_id],
    )
}

fn select_job_by_id_for_update(
    conn: &mut impl GenericClient,
    job_id: &str,
) -> FsResult<Option<TransferJobRecord>> {
    select_job(
        conn,
        "select record_json, spec_version, spec_blob from transfer_jobs where job_id = $1 for update",
        &[&job_id],
    )
}

fn select_job_by_request(
    conn: &mut impl GenericClient,
    submitter: &str,
    client_request_id: &str,
) -> FsResult<Option<TransferJobRecord>> {
    select_job(
        conn,
        "select record_json, spec_version, spec_blob from transfer_jobs
         where submitter = $1 and client_request_id = $2",
        &[&submitter, &client_request_id],
    )
}

fn select_non_terminal_job_by_key(
    conn: &mut impl GenericClient,
    job_key: &str,
) -> FsResult<Option<TransferJobRecord>> {
    select_job(
        conn,
        "select record_json, spec_version, spec_blob from transfer_jobs
         where left(job_key, 255) = left($1, 255)
           and job_key = $1 and state not in (6, 7, 8, 9)
         limit 1",
        &[&job_key],
    )
}

fn select_conflicting_active_transfer(
    conn: &mut impl GenericClient,
    target_path: &str,
    submitter: &str,
    client_request_id: &str,
) -> FsResult<Option<TransferJobRecord>> {
    let (child_lower, child_upper) = child_path_bounds(target_path);
    let exact_or_child = select_job(
        conn,
        "select record_json, spec_version, spec_blob from transfer_jobs
         where state not in (6, 7, 8, 9)
           and not (submitter = $1 and client_request_id = $2)
           and (target_path = $3 or (target_path >= $4 and target_path < $5))
         limit 1
         for update",
        &[
            &submitter,
            &client_request_id,
            &target_path,
            &child_lower,
            &child_upper,
        ],
    )?;
    if exact_or_child.is_some() {
        return Ok(exact_or_child);
    }

    let ancestors = ancestor_paths(target_path);
    if ancestors.is_empty() {
        return Ok(None);
    }
    // Preserve the shallowest-first conflict returned by ancestor_paths.
    select_job(
        conn,
        "select record_json, spec_version, spec_blob from transfer_jobs
         where state not in (6, 7, 8, 9)
           and not (submitter = $1 and client_request_id = $2)
           and target_path = any($3::text[])
         order by array_position($3::text[], target_path)
         limit 1
         for update",
        &[&submitter, &client_request_id, &ancestors],
    )
}

fn select_job(
    conn: &mut impl GenericClient,
    sql: &str,
    params: &[&(dyn pg::types::ToSql + Sync)],
) -> FsResult<Option<TransferJobRecord>> {
    conn.query_opt(sql, params)
        .map_err(postgres_err)?
        .map(|row| job_from_row(&row))
        .transpose()
}

fn select_jobs(
    conn: &mut impl GenericClient,
    sql: &str,
    params: &[&(dyn pg::types::ToSql + Sync)],
) -> FsResult<Vec<TransferJobRecord>> {
    conn.query(sql, params)
        .map_err(postgres_err)?
        .iter()
        .map(job_from_row)
        .collect()
}

fn select_task_for_update(
    conn: &mut impl GenericClient,
    job_id: &str,
    run_id: u64,
    task_id: &str,
    include_result: bool,
) -> FsResult<Option<TransferTaskRecord>> {
    let run_id = db_u64(run_id)?;
    let columns = task_columns(include_result);
    conn.query_opt(
        &format!(
            "select {columns} from transfer_tasks
         where job_id = $1 and run_id = $2 and task_id = $3
         for update"
        ),
        &[&job_id, &run_id, &task_id],
    )
    .map_err(postgres_err)?
    .map(|row| task_from_row(&row))
    .transpose()
}

fn task_columns(include_result: bool) -> &'static str {
    if include_result {
        "record_json, spec_blob, result_json"
    } else {
        "record_json, spec_blob"
    }
}

fn select_tasks(
    conn: &mut impl GenericClient,
    job_id: &str,
    run_id: u64,
    state: Option<TransferTaskState>,
    limit: Option<usize>,
    include_result: bool,
) -> FsResult<Vec<TransferTaskRecord>> {
    let run_id = db_u64(run_id)?;
    let state = state.map(|value| value as i32);
    let limit = limit.map(db_limit).transpose()?;
    let columns = task_columns(include_result);
    let rows = match (state.as_ref(), limit.as_ref()) {
        (Some(state), Some(limit)) => conn.query(
            &format!(
                "select {columns} from transfer_tasks
             where job_id = $1 and run_id = $2 and state = $3
             order by updated_at asc
             limit $4"
            ),
            &[&job_id, &run_id, state, limit],
        ),
        (Some(state), None) => conn.query(
            &format!(
                "select {columns} from transfer_tasks
             where job_id = $1 and run_id = $2 and state = $3
             order by updated_at asc"
            ),
            &[&job_id, &run_id, state],
        ),
        (None, Some(limit)) => conn.query(
            &format!(
                "select {columns} from transfer_tasks
             where job_id = $1 and run_id = $2
             order by updated_at asc
             limit $3"
            ),
            &[&job_id, &run_id, limit],
        ),
        (None, None) => conn.query(
            &format!(
                "select {columns} from transfer_tasks
             where job_id = $1 and run_id = $2
             order by updated_at asc"
            ),
            &[&job_id, &run_id],
        ),
    }
    .map_err(postgres_err)?;
    rows.iter().map(task_from_row).collect()
}

fn count_rows(
    conn: &mut impl GenericClient,
    sql: &str,
    params: &[&(dyn pg::types::ToSql + Sync)],
) -> FsResult<u64> {
    let count: i64 = conn.query_one(sql, params).map_err(postgres_err)?.get(0);
    u64::try_from(count)
        .map_err(|_| FsError::common("Transfer store returned a negative row count"))
}

// The dedicated columns are authoritative, even after a legacy writer updates JSON.
fn job_from_row(row: &Row) -> FsResult<TransferJobRecord> {
    let value: &str = row.try_get(0).map_err(postgres_err)?;
    let mut job: TransferJobRecord = serde_json::from_str(value).map_err(json_err)?;
    let version: i64 = row.try_get(1).map_err(postgres_err)?;
    job.spec_version = u32::try_from(version)
        .map_err(|_| FsError::common("Invalid PostgreSQL transfer job spec version"))?;
    job.spec_blob = row.try_get(2).map_err(postgres_err)?;
    Ok(job)
}

fn task_from_row(row: &Row) -> FsResult<TransferTaskRecord> {
    let value: &str = row.try_get(0).map_err(postgres_err)?;
    let mut task: TransferTaskRecord = serde_json::from_str(value).map_err(json_err)?;
    task.spec_blob = row.try_get(1).map_err(postgres_err)?;
    task.result_json = if row.len() > 2 {
        row.try_get(2).map_err(postgres_err)?
    } else {
        String::new()
    };
    Ok(task)
}

fn tenant_summary_from_row(row: &Row) -> FsResult<TransferTenantSummary> {
    Ok(TransferTenantSummary {
        tenant: row.get(0),
        pending: read_u64(row, 1)?,
        executing: read_u64(row, 2)?,
        completed: read_u64(row, 3)?,
        failed: read_u64(row, 4)?,
        canceled: read_u64(row, 5)?,
        partial_success: read_u64(row, 6)?,
        total: read_u64(row, 7)?,
    })
}

fn read_u64(row: &Row, index: usize) -> FsResult<u64> {
    let value: i64 = row.get(index);
    u64::try_from(value).map_err(|_| {
        FsError::common("PostgreSQL transfer store contains an invalid unsigned value")
    })
}

/// Summary message of a run with `failed` failed tasks: the count and the
/// first non-empty error by task id.
fn failed_tasks_message(
    conn: &PgConnection,
    job_id: &str,
    run_id: i64,
    failed: u64,
) -> FsResult<String> {
    let first_error = conn
        .query_opt(
            "select coalesce(record_json::jsonb->'progress'->>'message', '')
               from transfer_tasks
              where job_id = $1 and run_id = $2 and state = 4
                and coalesce(record_json::jsonb->'progress'->>'message', '') <> ''
              order by task_id asc
              limit 1",
            &[&job_id, &run_id],
        )
        .map_err(postgres_err)?
        .map(|row| {
            let message: String = row.get(0);
            message
        });
    let first_error = first_error.unwrap_or_else(|| "transfer task failed".to_string());
    Ok(format!(
        "{} transfer task(s) failed: {}",
        failed,
        normalize_summary_message(&first_error)
    ))
}

fn db_u64(value: u64) -> FsResult<i64> {
    i64::try_from(value)
        .map_err(|_| FsError::common("Transfer metadata value exceeds PostgreSQL BIGINT range"))
}

fn db_limit(value: usize) -> FsResult<i64> {
    i64::try_from(value)
        .map_err(|_| FsError::common("Transfer query limit exceeds PostgreSQL BIGINT range"))
}

fn ancestor_paths(target_path: &str) -> Vec<String> {
    if target_path == "/" {
        return Vec::new();
    }
    let mut ancestors = vec!["/".to_string()];
    let trimmed = target_path.trim_matches('/');
    let mut current = String::new();
    let mut parts = trimmed.split('/').peekable();
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            break;
        }
        current.push('/');
        current.push_str(part);
        ancestors.push(current.clone());
    }
    ancestors
}

fn child_path_bounds(target_path: &str) -> (String, String) {
    let lower = if target_path == "/" {
        "/".to_string()
    } else {
        format!("{}/", target_path.trim_end_matches('/'))
    };
    let upper = lexicographic_successor(&lower).unwrap_or_else(|| "\u{10ffff}".to_string());
    (lower, upper)
}

fn lexicographic_successor(value: &str) -> Option<String> {
    let mut bytes = value.as_bytes().to_vec();
    for index in (0..bytes.len()).rev() {
        if bytes[index] < u8::MAX {
            bytes[index] += 1;
            bytes.truncate(index + 1);
            return String::from_utf8(bytes).ok();
        }
    }
    None
}

fn json_err(_: serde_json::Error) -> FsError {
    FsError::common("Transfer metadata store contains invalid data")
}

fn postgres_err(err: pg::Error) -> FsError {
    log::warn!("transfer PostgreSQL store operation failed: {}", err);
    if let Some(tls_error) = err
        .source()
        .and_then(|source| source.downcast_ref::<native_tls::Error>())
    {
        return FsError::transfer_store_unavailable(format!(
            "PostgreSQL TLS handshake failed: {tls_error}; verify the server certificate, hostname, and transfer.store_url sslrootcert"
        ));
    }
    if postgres_error_is_unavailable(&err) {
        FsError::transfer_store_unavailable(
            "Transfer metadata store is unavailable; verify transfer.store_url and PostgreSQL connectivity",
        )
    } else {
        let message = err.as_db_error().map_or_else(
            || err.to_string(),
            |db_error| db_error.message().to_string(),
        );
        FsError::common(format!(
            "PostgreSQL transfer store operation failed: {message}"
        ))
    }
}

fn postgres_error_is_unavailable(err: &pg::Error) -> bool {
    err.is_closed()
        || err.code().is_some_and(is_postgres_connectivity_error)
        || err
            .source()
            .is_some_and(|source| source.is::<std::io::Error>())
}

fn is_postgres_connectivity_error(code: &SqlState) -> bool {
    code == &SqlState::CONNECTION_EXCEPTION
        || code == &SqlState::CONNECTION_DOES_NOT_EXIST
        || code == &SqlState::CONNECTION_FAILURE
        || code == &SqlState::SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION
        || code == &SqlState::SQLSERVER_REJECTED_ESTABLISHMENT_OF_SQLCONNECTION
        || code == &SqlState::TOO_MANY_CONNECTIONS
        || code == &SqlState::ADMIN_SHUTDOWN
        || code == &SqlState::CRASH_SHUTDOWN
        || code == &SqlState::CANNOT_CONNECT_NOW
}

impl TransferStore for PostgresTransferStore {
    fn check_available(&self) -> FsResult<()> {
        self.conn()?
            .query_one("select 1", &[])
            .map(|_| ())
            .map_err(postgres_err)
    }

    fn create_or_get_by_request_id(&self, job: TransferJobRecord) -> FsResult<TransferJobRecord> {
        self.create_or_get_by_request_id_checked(job)
    }

    fn create_or_get_by_request_id_checked(
        &self,
        job: TransferJobRecord,
    ) -> FsResult<TransferJobRecord> {
        // PostgreSQL needs the shared gate to serialize checks on absent path ranges.
        self.gated_transaction("submit", |tx| {
            if let Some(existing) =
                select_job_by_request(tx, &job.submitter, &job.client_request_id)?
            {
                if existing.command_json != job.command_json {
                    return Err(FsError::common(format!(
                        "Transfer request ID {} submitted by {} is already bound to job {} with a different command",
                        job.client_request_id, job.submitter, existing.job_id
                    )));
                }
                return Ok(existing);
            }
            if let Some(existing) = select_non_terminal_job_by_key(tx, &job.job_key)? {
                if existing.command_json == job.command_json {
                    return Ok(existing);
                }
                return Err(FsError::transfer_already_running(format!(
                    "job_key {} has running job {} with different command",
                    existing.job_key, existing.job_id
                )));
            }
            if let Some(existing) = select_conflicting_active_transfer(
                tx,
                &job.target_path,
                &job.submitter,
                &job.client_request_id,
            )? {
                return Err(FsError::transfer_target_conflict(format!(
                    "target {} conflicts with active transfer {} target {}",
                    job.target_path, existing.job_id, existing.target_path
                )));
            }
            insert_job(tx, &job)?;
            Ok(job)
        })
    }

    fn get_transfer(&self, job_id: &str) -> FsResult<Option<TransferJobRecord>> {
        let mut conn = self.conn()?;
        select_job_by_id(&mut conn, job_id)
    }

    fn get_transfer_by_request(
        &self,
        submitter: &str,
        client_request_id: &str,
    ) -> FsResult<Option<TransferJobRecord>> {
        let mut conn = self.conn()?;
        select_job_by_request(&mut conn, submitter, client_request_id)
    }

    fn list_active_transfers(&self) -> FsResult<Vec<TransferJobRecord>> {
        let mut conn = self.conn()?;
        select_jobs(
            &mut conn,
            "select record_json, spec_version, spec_blob from transfer_jobs where state not in (6, 7, 8, 9)",
            &[],
        )
    }

    fn has_active_transfer_by_key(&self, job_key: &str) -> FsResult<bool> {
        let mut conn = self.conn()?;
        Ok(select_non_terminal_job_by_key(&mut conn, job_key)?.is_some())
    }

    fn find_conflicting_active_transfer(
        &self,
        target_path: &str,
        submitter: &str,
        client_request_id: &str,
    ) -> FsResult<Option<TransferJobRecord>> {
        self.transaction(|tx| {
            select_conflicting_active_transfer(tx, target_path, submitter, client_request_id)
        })
    }

    fn count_active_transfers(&self) -> FsResult<u64> {
        let mut conn = self.conn()?;
        count_rows(
            &mut conn,
            "select count(*) from transfer_jobs where state not in (6, 7, 8, 9)",
            &[],
        )
    }

    fn count_executing_transfers(&self) -> FsResult<u64> {
        let mut conn = self.conn()?;
        count_rows(
            &mut conn,
            "select count(*) from transfer_jobs where state in (2, 3, 4, 5)",
            &[],
        )
    }

    fn list_transfers(&self, filter: TransferListFilter) -> FsResult<Vec<TransferJobRecord>> {
        let kind = filter.kind.map(|value| value as i32);
        let state = filter.state.map(|value| value as i32);
        let has_submitter = filter.submitter.is_some();
        let submitter = filter.submitter.unwrap_or_default();
        let has_tenant = filter.tenant.is_some();
        let tenant = filter.tenant.unwrap_or_default();
        let has_path = filter.path.is_some();
        let path_pattern = filter
            .path
            .map(|path| {
                format!(
                    "%{}%",
                    path.replace('!', "!!")
                        .replace('%', "!%")
                        .replace('_', "!_")
                )
            })
            .unwrap_or_default();
        let limit = db_limit(filter.limit)?;
        let offset = db_limit(filter.offset)?;
        let mut clauses = Vec::new();
        let mut params: Vec<&(dyn pg::types::ToSql + Sync)> = Vec::new();
        if let Some(value) = kind.as_ref() {
            clauses.push(format!("kind = ${}", params.len() + 1));
            params.push(value);
        }
        if let Some(value) = state.as_ref() {
            clauses.push(format!("state = ${}", params.len() + 1));
            params.push(value);
        }
        if has_submitter {
            clauses.push(format!("submitter = ${}", params.len() + 1));
            params.push(&submitter);
        }
        if has_tenant {
            clauses.push(format!("tenant = ${}", params.len() + 1));
            params.push(&tenant);
        }
        if has_path {
            clauses.push(format!(
                "target_path ilike ${} escape '!'",
                params.len() + 1
            ));
            params.push(&path_pattern);
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!("where {}", clauses.join(" and "))
        };
        let sql = format!(
            "select record_json, spec_version, spec_blob from transfer_jobs {where_sql}
             order by updated_at desc, created_at desc, job_id desc
             limit ${} offset ${}",
            params.len() + 1,
            params.len() + 2
        );
        params.push(&limit);
        params.push(&offset);
        let mut conn = self.conn()?;
        select_jobs(&mut conn, &sql, &params)
    }

    fn list_tenant_summaries(
        &self,
        limit: usize,
        offset: usize,
    ) -> FsResult<Vec<TransferTenantSummary>> {
        let limit = db_limit(limit)?;
        let offset = db_limit(offset)?;
        let rows = self
            .conn()?
            .query(
                "select tenant,
                        sum(case when state = 1 then 1 else 0 end) as pending,
                        sum(case when state in (2, 3, 4, 5) then 1 else 0 end) as executing,
                        sum(case when state = 6 then 1 else 0 end) as completed,
                        sum(case when state = 7 then 1 else 0 end) as failed,
                        sum(case when state = 8 then 1 else 0 end) as canceled,
                        sum(case when state = 9 then 1 else 0 end) as partial_success,
                        count(*) as total
                 from transfer_jobs
                 group by tenant
                 order by (sum(case when state in (1, 2, 3, 4, 5) then 1 else 0 end)) desc,
                          count(*) desc,
                          tenant asc
                 limit $1 offset $2",
                &[&limit, &offset],
            )
            .map_err(postgres_err)?;
        rows.iter().map(tenant_summary_from_row).collect()
    }

    fn purge_terminal_transfers(&self, older_than_ms: i64, limit: usize) -> FsResult<usize> {
        if limit == 0 {
            return Ok(0);
        }
        let limit = db_limit(limit)?;
        self.transaction(|tx| {
            let job_ids = tx
                .query(
                    "select job_id from transfer_jobs
                     where state in (6, 7, 8, 9) and updated_at < $1
                     order by updated_at asc
                     limit $2
                     for update",
                    &[&older_than_ms, &limit],
                )
                .map_err(postgres_err)?;
            for row in &job_ids {
                let job_id: String = row.get(0);
                tx.execute("delete from transfer_tasks where job_id = $1", &[&job_id])
                    .map_err(postgres_err)?;
                tx.execute(
                    "delete from transfer_jobs
                     where job_id = $1 and state in (6, 7, 8, 9)",
                    &[&job_id],
                )
                .map_err(postgres_err)?;
            }
            Ok(job_ids.len())
        })
    }

    fn list_transfer_tasks(&self, job_id: &str, run_id: u64) -> FsResult<Vec<TransferTaskRecord>> {
        let mut conn = self.conn()?;
        select_tasks(&mut conn, job_id, run_id, None, None, true)
    }

    fn list_task_progress(&self, job_id: &str, run_id: u64) -> FsResult<Vec<TransferTaskRecord>> {
        let mut conn = self.conn()?;
        select_tasks(&mut conn, job_id, run_id, None, None, false)
    }

    fn list_task_page(
        &self,
        job_id: &str,
        run_id: u64,
        offset: usize,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let rows = self
            .conn()?
            .query(
                "select record_json, spec_blob, result_json from transfer_tasks
            where job_id = $1 and run_id = $2 order by task_id collate \"C\" limit $3 offset $4",
                &[
                    &job_id,
                    &db_u64(run_id)?,
                    &db_limit(limit)?,
                    &db_limit(offset)?,
                ],
            )
            .map_err(postgres_err)?;
        rows.iter().map(task_from_row).collect()
    }

    fn list_task_progress_page_after(
        &self,
        job_id: &str,
        run_id: u64,
        after_task_id: Option<&str>,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        // No result payload, and no `binary`/`collate` cast: the cursor
        // predicate and the order use the column collation, so both follow
        // the primary key and each page is an index range read. Keyset paging
        // only needs them to agree; unlike list_task_page, this order is never
        // compared with another store's.
        let conn = self.conn()?;
        let rows = match after_task_id {
            Some(after) => conn.query(
                "select record_json, spec_blob from transfer_tasks
                 where job_id = $1 and run_id = $2 and task_id > $3
                 order by task_id limit $4",
                &[&job_id, &db_u64(run_id)?, &after, &db_limit(limit)?],
            ),
            None => conn.query(
                "select record_json, spec_blob from transfer_tasks
                 where job_id = $1 and run_id = $2
                 order by task_id limit $3",
                &[&job_id, &db_u64(run_id)?, &db_limit(limit)?],
            ),
        }
        .map_err(postgres_err)?;
        rows.iter().map(task_from_row).collect()
    }

    fn request_cancel(&self, job_id: &str, run_id: u64, now_ms: i64) -> FsResult<bool> {
        self.transaction(|tx| {
            let mut job = match select_job_by_id_for_update(tx, job_id)? {
                Some(job) if job.run_id == run_id && !job.state.is_terminal() => job,
                _ => return Ok(false),
            };
            job.cancel_requested = true;
            job.state = TransferState::Canceling;
            job.summary.message = "cancel requested".to_string();
            job.summary.update_time = now_ms;
            job.updated_at = now_ms;
            update_job(tx, &job)
        })
    }

    fn acquire_runnable_transfer(
        &self,
        owner: &str,
        lease_ms: i64,
        now_ms: i64,
        max_executing_transfers: u64,
    ) -> FsResult<Option<TransferLease>> {
        self.acquire_runnable_transfer_with_priority(
            owner,
            lease_ms,
            now_ms,
            max_executing_transfers,
            SchedulingPriority::Legacy,
        )
    }

    fn acquire_runnable_transfer_with_priority(
        &self,
        owner: &str,
        lease_ms: i64,
        now_ms: i64,
        max_executing_transfers: u64,
        priority: SchedulingPriority,
    ) -> FsResult<Option<TransferLease>> {
        let max_executing_transfers = db_u64(max_executing_transfers)?;
        self.gated_transaction("acquire", |tx| {
            let executing = count_rows(
                tx,
                "select count(*) from transfer_jobs where state in (2, 3, 4, 5)",
                &[],
            )?;
            let executing = db_u64(executing)?;
            let mut candidate = if priority == SchedulingPriority::Admission
                && executing < max_executing_transfers
            {
                select_pending_runnable(tx, now_ms)?
            } else if priority == SchedulingPriority::Legacy {
                select_runnable_owned(tx, owner, now_ms, None)?
            } else {
                None
            };
            if candidate.is_none() {
                candidate = select_expired_runnable(tx, now_ms)?;
            }
            if candidate.is_none() && priority != SchedulingPriority::Legacy {
                candidate = select_runnable_owned(
                    tx,
                    owner,
                    now_ms,
                    Some(super::running_check_deadline(now_ms, lease_ms)),
                )?;
            }
            if candidate.is_none()
                && priority != SchedulingPriority::Admission
                && executing < max_executing_transfers
            {
                candidate = select_pending_runnable(tx, now_ms)?;
            }
            let Some((job_id, run_id, lease_epoch, state)) = candidate else {
                return Ok(None);
            };
            let mut record =
                select_job_by_id(tx, &job_id)?.ok_or_else(|| FsError::job_not_found(&job_id))?;
            if state == TransferState::Pending as i32 {
                record.state = TransferState::Planning;
                record.summary.message = "acquired for planning".to_string();
                record.summary.update_time = now_ms;
            }
            record.owner = owner.to_string();
            record.lease_epoch = lease_epoch.saturating_add(1);
            record.lease_expire_at = now_ms.saturating_add(lease_ms);
            record.updated_at = now_ms;
            let affected = tx
                .execute(
                    "update transfer_jobs
                     set state = $1, owner = $2, lease_epoch = $3, lease_expire_at = $4,
                         record_json = $5, updated_at = $6
                     where job_id = $7 and run_id = $8 and lease_epoch = $9",
                    &[
                        &(record.state as i32),
                        &owner,
                        &db_u64(record.lease_epoch)?,
                        &record.lease_expire_at,
                        &job_record_json(&record)?,
                        &now_ms,
                        &job_id,
                        &db_u64(run_id)?,
                        &db_u64(lease_epoch)?,
                    ],
                )
                .map_err(postgres_err)?;
            if affected == 0 {
                return Ok(None);
            }
            Ok(Some(TransferLease {
                job_id,
                run_id,
                owner: owner.to_string(),
                lease_epoch: record.lease_epoch,
            }))
        })
    }

    fn renew_lease(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        lease_ms: i64,
        now_ms: i64,
    ) -> FsResult<bool> {
        self.transaction(|tx| {
            let mut job = match select_job_by_id_for_update(tx, job_id)? {
                Some(job)
                    if job.run_id == run_id
                        && job.owner == owner
                        && job.lease_epoch == lease_epoch
                        && job.lease_expire_at > now_ms
                        && !job.state.is_terminal() =>
                {
                    job
                }
                _ => return Ok(false),
            };
            job.lease_expire_at = now_ms.saturating_add(lease_ms);
            job.updated_at = now_ms;
            update_job(tx, &job)
        })
    }

    fn update_transfer_state(&self, update: TransferStateUpdate) -> FsResult<bool> {
        self.transaction(|tx| {
            let mut job = match select_job_by_id_for_update(tx, &update.job_id)? {
                Some(job)
                    if job.run_id == update.run_id
                        && job.owner == update.owner
                        && job.lease_epoch == update.lease_epoch
                        && job.lease_expire_at > update.now_ms
                        && update.from_states.contains(&job.state) =>
                {
                    job
                }
                _ => return Ok(false),
            };
            job.state = update.to_state;
            job.summary.message = update.message;
            job.summary.update_time = update.now_ms;
            job.updated_at = update.now_ms;
            update_job(tx, &job)
        })
    }

    fn update_planning_progress(&self, update: TransferPlanningProgress) -> FsResult<bool> {
        self.transaction(|tx| {
            let mut job = match select_job_by_id_for_update(tx, &update.job_id)? {
                Some(job)
                    if job.run_id == update.run_id
                        && job.owner == update.owner
                        && job.lease_epoch == update.lease_epoch
                        && job.lease_expire_at > update.now_ms
                        && job.state == TransferState::Planning =>
                {
                    job
                }
                _ => return Ok(false),
            };
            job.summary.total_files = update.discovered_files;
            job.summary.total_size = update.discovered_size;
            job.summary.message = format!(
                "planning transfer: discovered {} files, {} bytes",
                update.discovered_files, update.discovered_size
            );
            job.summary.update_time = update.now_ms;
            job.updated_at = update.now_ms;
            update_job(tx, &job)
        })
    }

    fn requeue_transfer(&self, update: TransferRequeueUpdate) -> FsResult<bool> {
        self.transaction(|tx| {
            let mut job = match select_job_by_id_for_update(tx, &update.job_id)? {
                Some(job)
                    if job.run_id == update.run_id
                        && job.owner == update.owner
                        && job.lease_epoch == update.lease_epoch
                        && job.lease_expire_at > update.now_ms
                        && job.state == TransferState::Planning =>
                {
                    job
                }
                _ => return Ok(false),
            };
            job.state = TransferState::Pending;
            job.owner.clear();
            job.lease_expire_at = update.next_attempt_at_ms;
            job.summary.message = update.message;
            job.summary.update_time = update.now_ms;
            job.updated_at = update.now_ms;
            update_job(tx, &job)
        })
    }

    fn set_transfer_cv_metadata_epoch(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        cv_metadata_epoch: u64,
        now_ms: i64,
    ) -> FsResult<bool> {
        self.transaction(|tx| {
            let mut job = match select_job_by_id_for_update(tx, job_id)? {
                Some(job)
                    if job.run_id == run_id
                        && job.owner == owner
                        && job.lease_epoch == lease_epoch
                        && job.lease_expire_at > now_ms
                        && !job.state.is_terminal()
                        && job
                            .cv_metadata_epoch
                            .is_none_or(|existing| existing == cv_metadata_epoch) =>
                {
                    job
                }
                _ => return Ok(false),
            };
            job.cv_metadata_epoch = Some(cv_metadata_epoch);
            job.updated_at = now_ms;
            update_job(tx, &job)
        })
    }

    fn insert_tasks(&self, tasks: Vec<TransferTaskRecord>) -> FsResult<()> {
        self.transaction(|tx| insert_tasks_batch(tx, &tasks))
    }

    fn finish_planned_tasks(&self, update: TransferPlannedTasks) -> FsResult<bool> {
        self.transaction(|tx| {
            let mut job = match select_job_by_id_for_update(tx, &update.job_id)? {
                Some(job)
                    if job.run_id == update.run_id
                        && job.owner == update.owner
                        && job.lease_epoch == update.lease_epoch
                        && job.lease_expire_at > update.now_ms
                        && job.state == TransferState::Planning =>
                {
                    job
                }
                _ => return Ok(false),
            };
            job.state = TransferState::Dispatching;
            job.summary.total_files = update.total_files;
            job.summary.total_size = update.total_size;
            job.summary.loaded_files = 0;
            job.summary.skipped_files = update.skipped_files;
            job.summary.skipped_size = update.skipped_size;
            job.summary.message = update.message;
            job.summary.update_time = update.now_ms;
            job.updated_at = update.now_ms;
            update_job(tx, &job)
        })
    }

    fn clear_planned_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        now_ms: i64,
        limit: usize,
    ) -> FsResult<Option<usize>> {
        self.transaction(|tx| {
            let valid_owner = select_job_by_id_for_update(tx, job_id)?.is_some_and(|job| {
                job.run_id == run_id
                    && job.owner == owner
                    && job.lease_epoch == lease_epoch
                    && job.lease_expire_at > now_ms
                    && job.state == TransferState::Planning
            });
            if !valid_owner {
                return Ok(None);
            }
            let removed = tx
                .execute(
                    "delete from transfer_tasks
                     where ctid in (
                         select ctid from transfer_tasks
                         where job_id = $1 and run_id = $2
                         limit $3
                     )",
                    &[&job_id, &db_u64(run_id)?, &(limit as i64)],
                )
                .map_err(postgres_err)?;
            Ok(Some(removed as usize))
        })
    }

    fn append_planned_tasks(&self, batch: TransferPlanBatch) -> FsResult<bool> {
        self.transaction(|tx| {
            let valid_owner = select_job_by_id_for_update(tx, &batch.job_id)?.is_some_and(|job| {
                job.run_id == batch.run_id
                    && job.owner == batch.owner
                    && job.lease_epoch == batch.lease_epoch
                    && job.lease_expire_at > batch.now_ms
                    && job.state == TransferState::Planning
            });
            if !valid_owner {
                return Ok(false);
            }
            insert_tasks_batch(tx, &batch.tasks)?;
            Ok(true)
        })
    }

    fn update_task_state(&self, update: TransferTaskStateUpdate) -> FsResult<bool> {
        self.transaction(|tx| {
            match select_job_by_id_for_update(tx, &update.job_id)? {
                Some(job)
                    if job.run_id == update.run_id
                        && job.owner == update.owner
                        && job.lease_epoch == update.lease_epoch
                        && job.lease_expire_at > update.now_ms
                        && !job.state.is_terminal() => {}
                _ => return Ok(false),
            }
            let mut task = match select_task_for_update(
                tx,
                &update.job_id,
                update.run_id,
                &update.task_id,
                false,
            )? {
                Some(task) => task,
                None => return Ok(false),
            };
            if !update.from_states.is_empty() && !update.from_states.contains(&task.state) {
                return Ok(false);
            }
            if task.state == TransferTaskState::Failed && update.state == TransferTaskState::Pending
            {
                task.retry_count = task.retry_count.saturating_add(1);
            }
            if update.state == TransferTaskState::Pending {
                task.result_json.clear();
            }
            task.state = update.state;
            task.progress.message = update.message;
            task.progress.update_time = update.now_ms;
            task.updated_at = update.now_ms;
            update_task(tx, &task, update.state == TransferTaskState::Pending)
        })
    }

    fn claim_pending_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let mut conn = self.conn()?;
        select_tasks(
            &mut conn,
            job_id,
            run_id,
            Some(TransferTaskState::Pending),
            Some(limit),
            true,
        )
    }

    fn mark_stale_attempts(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        now_ms: i64,
        limit: usize,
    ) -> FsResult<Vec<StaleTaskAttempt>> {
        let run_id_value = db_u64(run_id)?;
        let lease_epoch_value = db_u64(lease_epoch)?;
        let limit = db_limit(limit)?;
        self.transaction(|tx| {
            let owner_valid = tx
                .query_opt(
                    "select 1 from transfer_jobs
                     where job_id = $1 and run_id = $2 and owner = $3
                       and lease_epoch = $4 and lease_expire_at > $5",
                    &[&job_id, &run_id_value, &owner, &lease_epoch_value, &now_ms],
                )
                .map_err(postgres_err)?
                .is_some();
            if !owner_valid {
                return Ok(Vec::new());
            }
            let rows = tx
                .query(
                    "select record_json, spec_blob from transfer_tasks
                     where job_id = $1 and run_id = $2 and state = 2
                       and stale_deadline_at < $3
                     order by stale_deadline_at asc
                     limit $4
                     for update",
                    &[&job_id, &run_id_value, &now_ms, &limit],
                )
                .map_err(postgres_err)?;
            let mut stale = Vec::with_capacity(rows.len());
            for row in rows {
                let mut task = task_from_row(&row)?;
                task.result_json.clear();
                task.state = TransferTaskState::Stale;
                task.retry_count = task.retry_count.saturating_add(1);
                task.progress.message = "task stale timeout".to_string();
                task.progress.update_time = now_ms;
                task.updated_at = now_ms;
                update_task(tx, &task, true)?;
                stale.push(StaleTaskAttempt { task });
            }
            Ok(stale)
        })
    }

    fn list_stale_running_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        stale_before_ms: i64,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let run_id = db_u64(run_id)?;
        let limit = db_limit(limit)?;
        let rows = self
            .conn()?
            .query(
                "select record_json, spec_blob, result_json from transfer_tasks
                 where job_id = $1 and run_id = $2 and state = 2
                   and stale_deadline_at < $3
                 order by stale_deadline_at asc
                 limit $4",
                &[&job_id, &run_id, &stale_before_ms, &limit],
            )
            .map_err(postgres_err)?;
        rows.iter().map(task_from_row).collect()
    }

    fn list_tasks_by_state(
        &self,
        job_id: &str,
        run_id: u64,
        state: TransferTaskState,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let mut conn = self.conn()?;
        select_tasks(&mut conn, job_id, run_id, Some(state), Some(limit), true)
    }

    fn list_failed_tasks_updated_after(
        &self,
        job_id: &str,
        run_id: u64,
        after_ms: i64,
        limit: usize,
    ) -> FsResult<Vec<TransferTaskRecord>> {
        let conn = self.conn()?;
        let run_id = db_u64(run_id)?;
        let limit = db_limit(limit)?;
        let columns = task_columns(true);
        let rows = conn
            .query(
                &format!(
                    "select {columns} from transfer_tasks
                     where job_id = $1 and run_id = $2 and state = $3
                       and updated_at > $4
                     order by updated_at asc
                     limit $5"
                ),
                &[
                    &job_id,
                    &run_id,
                    &(TransferTaskState::Failed as i32),
                    &after_ms,
                    &limit,
                ],
            )
            .map_err(postgres_err)?;
        rows.iter().map(task_from_row).collect()
    }

    fn has_failed_tasks(&self, job_id: &str, run_id: u64) -> FsResult<bool> {
        let run_id = db_u64(run_id)?;
        self.conn()?
            .query_opt(
                "select 1 from transfer_tasks
                 where job_id = $1 and run_id = $2 and state = $3
                 limit 1",
                &[&job_id, &run_id, &(TransferTaskState::Failed as i32)],
            )
            .map(|row| row.is_some())
            .map_err(postgres_err)
    }

    fn has_recoverable_tasks(&self, job_id: &str, run_id: u64) -> FsResult<bool> {
        let run_id = db_u64(run_id)?;
        self.conn()?
            .query_opt(
                "select 1 from transfer_tasks
                 where job_id = $1 and run_id = $2 and state in (1, 2, 6)
                 limit 1",
                &[&job_id, &run_id],
            )
            .map(|row| row.is_some())
            .map_err(postgres_err)
    }

    /// One aggregate query instead of walking millions of task rows. It still
    /// parses `record_json` of every row for the byte totals: 44-63 s measured
    /// for a 6.7M-task job, longer than one call through `AsyncPostgresWorker`
    /// may take. The scheduler's terminal transition therefore reads
    /// `task_outcome`.
    fn task_summary(&self, job_id: &str, run_id: u64) -> FsResult<TransferTaskSummary> {
        let run_id = db_u64(run_id)?;
        let now = curvine_runtime::common::LocalTime::mills() as i64;
        let conn = self.conn()?;
        let rows = conn
            .query(
                "select state, count(*),
                        coalesce(sum((record_json::jsonb->'progress'->>'loaded_size')::bigint), 0)::bigint,
                        coalesce(sum((record_json::jsonb->'progress'->>'total_size')::bigint), 0)::bigint
                   from transfer_tasks
                  where job_id = $1 and run_id = $2
                  group by state",
                &[&job_id, &run_id],
            )
            .map_err(postgres_err)?;
        let mut summary = TransferTaskSummary {
            progress: TransferProgress {
                update_time: now,
                ..Default::default()
            },
            counts: TransferTaskCounts::default(),
            has_task: false,
            has_failed: false,
            all_completed: true,
        };
        for row in &rows {
            let state: i32 = row.get(0);
            let state = TransferTaskState::from(state);
            let count: i64 = row.get(1);
            let loaded: i64 = row.get(2);
            let total: i64 = row.get(3);
            if count == 0 {
                continue;
            }
            summary.has_task = true;
            summary.progress.loaded_size += loaded;
            summary.progress.total_size += total;
            match state {
                TransferTaskState::Pending => summary.counts.pending = count as u64,
                TransferTaskState::Running => summary.counts.running = count as u64,
                TransferTaskState::Completed => {
                    summary.counts.completed = count as u64;
                    summary.counts.completed_size += loaded.max(0);
                }
                TransferTaskState::Failed => {
                    summary.counts.failed = count as u64;
                    summary.has_failed = true;
                }
                TransferTaskState::Canceled => summary.counts.canceled = count as u64,
                TransferTaskState::Stale => summary.counts.stale = count as u64,
            }
            if state != TransferTaskState::Completed {
                summary.all_completed = false;
            }
        }
        if summary.counts.failed > 0 {
            summary.progress.message =
                failed_tasks_message(&conn, job_id, run_id, summary.counts.failed)?;
        } else {
            let last_message = conn
                .query_opt(
                    "select coalesce(record_json::jsonb->'progress'->>'message', '')
                       from transfer_tasks
                      where job_id = $1 and run_id = $2
                        and coalesce(record_json::jsonb->'progress'->>'message', '') <> ''
                      order by task_id desc
                      limit 1",
                    &[&job_id, &run_id],
                )
                .map_err(postgres_err)?
                .map(|row| {
                    let message: String = row.get(0);
                    message
                });
            summary.progress.message = last_message.unwrap_or_default();
        }
        Ok(summary)
    }

    /// Counts come from the `(job_id, run_id, state)` index and only failed
    /// rows are parsed for the message, so no statement parses every task
    /// record.
    fn task_outcome(&self, job_id: &str, run_id: u64) -> FsResult<TransferTaskOutcome> {
        let run_id = db_u64(run_id)?;
        let conn = self.conn()?;
        let rows = conn
            .query(
                "select state, count(*)
                   from transfer_tasks
                  where job_id = $1 and run_id = $2 and state in (3, 4)
                  group by state",
                &[&job_id, &run_id],
            )
            .map_err(postgres_err)?;
        let mut outcome = TransferTaskOutcome {
            completed: 0,
            failed: 0,
            failure_message: String::new(),
        };
        for row in &rows {
            let state: i32 = row.get(0);
            let count: i64 = row.get(1);
            match TransferTaskState::from(state) {
                TransferTaskState::Completed => outcome.completed = count as u64,
                TransferTaskState::Failed => outcome.failed = count as u64,
                _ => {}
            }
        }
        if outcome.failed > 0 {
            outcome.failure_message = failed_tasks_message(&conn, job_id, run_id, outcome.failed)?;
        }
        Ok(outcome)
    }

    /// Move the failed tasks that hold partial data back to Pending in one
    /// update per chunk, instead of one transaction per task.
    fn requeue_failed_tasks_with_progress(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        max_retries: usize,
        now_ms: i64,
    ) -> FsResult<usize> {
        let run_id = db_u64(run_id)?;
        let lease_epoch = db_u64(lease_epoch)?;
        let max_retries = i64::try_from(max_retries).unwrap_or(i64::MAX);
        let limit = db_limit(BULK_TASK_PAGE)?;
        let updated = self
            .conn()?
            .execute(
                "update transfer_tasks t
                    set state = 1,
                        result_json = '',
                        updated_at = $5,
                        record_json = jsonb_set(
                            jsonb_set(
                                jsonb_set(
                                    jsonb_set(
                                        jsonb_set(t.record_json::jsonb,
                                            '{state}', to_jsonb('Pending'::text)),
                                        '{retry_count}',
                                        to_jsonb(coalesce(
                                            (t.record_json::jsonb->>'retry_count')::bigint, 0)
                                            + 1)),
                                    '{updated_at}', to_jsonb($5::bigint)),
                                '{progress,update_time}', to_jsonb($5::bigint)),
                            '{progress,message}',
                            to_jsonb('retrying failed task after receiving '
                                || coalesce(t.record_json::jsonb->'progress'->>'loaded_size', '0')
                                || ' bytes'))
                  from (
                      select task_id from transfer_tasks
                       where job_id = $1 and run_id = $2 and state = 4
                         and coalesce((record_json::jsonb->>'retry_count')::bigint, 0) < $4
                         and coalesce((record_json::jsonb->'progress'->>'loaded_size')::bigint, 0) > 0
                       limit $6
                  ) s
                 where t.job_id = $1 and t.run_id = $2 and t.task_id = s.task_id
                   and t.state = 4
                   and coalesce((t.record_json::jsonb->>'retry_count')::bigint, 0) < $4
                   and coalesce((t.record_json::jsonb->'progress'->>'loaded_size')::bigint, 0) > 0
                   and exists (
                       select 1 from transfer_jobs j
                        where j.job_id = $1 and j.run_id = $2 and j.owner = $3
                          and j.lease_epoch = $7 and j.lease_expire_at > $5
                          and j.state not in (6, 7, 8, 9)
                   )",
                &[
                    &job_id,
                    &run_id,
                    &owner,
                    &max_retries,
                    &now_ms,
                    &limit,
                    &lease_epoch,
                ],
            )
            .map_err(postgres_err)?;
        Ok(usize::try_from(updated).unwrap_or(usize::MAX))
    }

    fn cancel_recoverable_tasks(
        &self,
        job_id: &str,
        run_id: u64,
        owner: &str,
        lease_epoch: u64,
        message: &str,
        now_ms: i64,
    ) -> FsResult<Vec<(u32, String)>> {
        let run_id = db_u64(run_id)?;
        let lease_epoch = db_u64(lease_epoch)?;
        let limit = db_limit(BULK_TASK_PAGE)?;
        let conn = self.conn()?;
        conn.execute(
            "update transfer_tasks t
                set state = 5,
                    updated_at = $4,
                    record_json = jsonb_set(
                        jsonb_set(
                            jsonb_set(
                                jsonb_set(t.record_json::jsonb,
                                    '{state}', to_jsonb('Canceled'::text)),
                                '{updated_at}', to_jsonb($4::bigint)),
                            '{progress,update_time}', to_jsonb($4::bigint)),
                        '{progress,message}', to_jsonb($3::text))
              from (
                  select task_id from transfer_tasks
                   where job_id = $1 and run_id = $2
                     and (state in (1, 6) or (state = 2 and stale_deadline_at <= $4))
                   limit $5
              ) s
             where t.job_id = $1 and t.run_id = $2 and t.task_id = s.task_id
               and (t.state in (1, 6)
                    or (t.state = 2 and t.stale_deadline_at <= $4))
               and exists (
                   select 1 from transfer_jobs j
                    where j.job_id = $1 and j.run_id = $2 and j.owner = $6
                      and j.lease_epoch = $7 and j.lease_expire_at > $4
                      and j.state not in (6, 7, 8, 9)
               )",
            &[
                &job_id,
                &run_id,
                &message,
                &now_ms,
                &limit,
                &owner,
                &lease_epoch,
            ],
        )
        .map_err(postgres_err)?;
        let rows = conn
            .query(
                "select distinct worker_id, worker_session_id from transfer_tasks
                  where job_id = $1 and run_id = $2 and state = 2
                    and stale_deadline_at > $3 and worker_id <> 0",
                &[&job_id, &run_id, &now_ms],
            )
            .map_err(postgres_err)?;
        let mut workers = Vec::with_capacity(rows.len());
        for row in &rows {
            let worker_id: i64 = row.get(0);
            let worker_id = u32::try_from(worker_id)
                .map_err(|_| FsError::common("transfer worker id is out of range"))?;
            let session: String = row.get(1);
            workers.push((worker_id, session));
        }
        Ok(workers)
    }

    fn start_task_attempt(&self, start: TaskAttemptStart) -> FsResult<bool> {
        self.transaction(|tx| {
            let Some(job) = select_job_by_id_for_update(tx, &start.job_id)? else {
                return Ok(false);
            };
            if job.run_id != start.run_id
                || job.owner != start.owner
                || job.lease_epoch != start.lease_epoch
                || job.lease_expire_at <= start.now_ms
                || job.cancel_requested
                || job.state.is_terminal()
            {
                return Ok(false);
            }
            let mut task = match select_task_for_update(
                tx,
                &start.job_id,
                start.run_id,
                &start.task_id,
                false,
            )? {
                Some(task)
                    if matches!(
                        task.state,
                        TransferTaskState::Pending | TransferTaskState::Stale
                    ) =>
                {
                    task
                }
                _ => return Ok(false),
            };
            task.attempt_id = start.attempt_id;
            task.worker_id = start.worker_id;
            task.worker_session_id = start.worker_session_id;
            task.report_target_json = start.report_target_json;
            task.state = TransferTaskState::Running;
            task.attempt_started_at = start.now_ms;
            task.last_report_at = start.now_ms;
            task.stale_deadline_at = start.stale_deadline_at;
            task.updated_at = start.now_ms;
            update_task(tx, &task, true)
        })
    }

    fn update_task_report(&self, report: TransferTaskReport) -> FsResult<bool> {
        self.transaction(|tx| {
            let mut job = match select_job_by_id_for_update(tx, &report.job_id)? {
                Some(job) if job.run_id == report.run_id => job,
                _ => return Ok(false),
            };
            let Some(mut task) =
                select_task_for_update(tx, &report.job_id, report.run_id, &report.task_id, true)?
            else {
                return Ok(false);
            };
            let result_update = match task_report_write(&task, &report)? {
                TaskReportWrite::Rejected => return Ok(false),
                TaskReportWrite::Duplicate => return Ok(true),
                TaskReportWrite::ResultOnly(result) => {
                    let run_id = db_u64(task.run_id)?;
                    let affected = tx.execute("update transfer_tasks set result_json = $1 where job_id = $2 and run_id = $3 and task_id = $4", &[&result, &task.job_id, &run_id, &task.task_id]).map_err(postgres_err)?;
                    if affected > 0 {
                        job.updated_at = report.now_ms.max(job.updated_at.saturating_add(1));
                        update_job(tx, &job)?;
                    }
                    return Ok(affected > 0);
                }
                TaskReportWrite::Update(result) => result,
            };
            let write_result = result_update.is_some();
            if let Some(result) = result_update {
                task.result_json = result;
            }
            let previous_progress = task.progress.clone();
            task.state = report.state;
            task.progress = report.progress.clone();
            task.last_report_at = report.now_ms;
            task.stale_deadline_at = report.stale_deadline_at;
            task.updated_at = report.now_ms;
            update_task(tx, &task, write_result)?;
            apply_task_report_progress(
                &mut job.summary,
                &previous_progress,
                &report.progress,
                report.now_ms,
            );
            if report.state == TransferTaskState::Completed {
                job.summary.loaded_files = job.summary.loaded_files.saturating_add(1);
            }
            job.updated_at = report.now_ms;
            update_job(tx, &job)?;
            Ok(true)
        })
    }
}
