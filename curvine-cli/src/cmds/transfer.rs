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

use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use comfy_table::{presets::ASCII_MARKDOWN, Table};
use curvine_config::TransferConcurrencyConf;
use curvine_core_error::{err_box, CommonResult};
use curvine_model::{TransferKind, TransferState};
use curvine_proto::{
    CancelTransferResponse, GetTransferStatusResponse, ListTransferTenantsResponse,
    ListTransfersResponse, SetTransferConcurrencyTargetRequest,
    SetTransferConcurrencyTargetResponse, SubmitTransferResponse, TransferConcurrencyRequest,
    TransferConcurrencyResponse, TransferJobStatusProto, TransferTaskStatusProto,
    TransferTaskSummaryProto, TransferTenantSummaryProto,
};
use curvine_runtime::common::ByteUnit;
use curvine_transfer_client::TransferClient;

use crate::util::{bytes_to_string, handle_rpc_result, parse_duration};

#[derive(Parser, Debug)]
pub struct TransferCommand {
    #[command(subcommand)]
    command: TransferSubCommand,
}

#[derive(Subcommand, Debug)]
enum TransferSubCommand {
    /// List transfer jobs
    List(TransferListCommand),

    /// Show one transfer job; add --verbose for task details
    Status(TransferStatusCommand),

    /// Show task page for one transfer job
    Tasks(TransferTasksCommand),

    /// Cancel one transfer job
    Cancel(TransferCancelCommand),

    /// Rerun a completed, failed, canceled, or partially successful transfer as a new job
    Retry(TransferRetryCommand),

    /// Summarize transfer jobs by tenant
    Tenants(TransferTenantsCommand),

    /// Show the cluster-wide transfer budget; with options, change its limits
    /// until the transfer service restarts
    Concurrency(TransferConcurrencyCommand),
}

#[derive(Parser, Debug)]
pub struct TransferListCommand {
    #[arg(long)]
    kind: Option<TransferKindArg>,

    #[arg(long)]
    state: Option<TransferStateArg>,

    #[arg(long)]
    submitter: Option<String>,

    #[arg(long)]
    tenant: Option<String>,

    #[arg(long, default_value_t = 20)]
    limit: u32,

    #[arg(long)]
    page_token: Option<String>,

    #[arg(long)]
    all: bool,

    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,

    #[arg(long)]
    full_id: bool,

    #[arg(long, short = 'v')]
    verbose: bool,
}

#[derive(Parser, Debug)]
pub struct TransferStatusCommand {
    job_id: String,

    #[arg(long, short = 'v')]
    verbose: bool,

    #[arg(long, short = 'w')]
    watch: bool,

    #[arg(long, default_value = "1s")]
    interval: String,

    #[arg(long, default_value_t = 20)]
    limit: u32,

    #[arg(long)]
    page_token: Option<String>,

    #[arg(long)]
    all: bool,

    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,

    #[arg(long)]
    full_id: bool,
}

#[derive(Parser, Debug)]
pub struct TransferTasksCommand {
    job_id: String,

    #[arg(long, short = 'v')]
    verbose: bool,

    #[arg(long, default_value_t = 50)]
    limit: u32,

    #[arg(long)]
    page_token: Option<String>,

    #[arg(long)]
    all: bool,

    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,

    #[arg(long)]
    full_id: bool,
}

#[derive(Parser, Debug)]
pub struct TransferCancelCommand {
    job_id: String,

    #[arg(long)]
    run_id: Option<u64>,

    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,
}

#[derive(Parser, Debug)]
pub struct TransferRetryCommand {
    job_id: String,

    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,
}

#[derive(Parser, Debug)]
pub struct TransferTenantsCommand {
    #[arg(long, default_value_t = 20)]
    limit: u32,

    #[arg(long)]
    page_token: Option<String>,

    #[arg(long)]
    all: bool,

    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,
}

#[derive(Parser, Debug)]
#[command(args_conflicts_with_subcommands = true)]
pub struct TransferConcurrencyCommand {
    #[command(subcommand)]
    debug: Option<TransferConcurrencyDebugCommand>,

    /// Cap on in-flight UFS requests across the cluster; 0 removes the cap
    #[arg(long)]
    max_connections: Option<i64>,

    /// Cap on total goodput, such as 400MB/s; 0 removes the cap
    #[arg(long)]
    max_bandwidth: Option<String>,

    /// Lowest acceptable goodput per in-flight request, such as 1MB/s; 0 removes it
    #[arg(long)]
    min_stream_rate: Option<String>,

    /// Range the in-flight budget is probed in, written as in the
    /// configuration file, such as 64MB..64GB
    #[arg(long, conflicts_with = "max_inflight_bytes")]
    inflight_bytes_range: Option<String>,

    /// Upper end of that range alone, such as 8GB
    #[arg(long)]
    max_inflight_bytes: Option<String>,

    /// Stop dispatching tasks under the budget
    #[arg(long, conflicts_with = "resume")]
    pause: bool,

    /// Dispatch again after --pause
    #[arg(long)]
    resume: bool,

    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,
}

#[derive(Subcommand, Debug)]
enum TransferConcurrencyDebugCommand {
    /// Debug: set the budget the probe is at, once. Not configuration: the
    /// probe moves on from it, and a restart of the transfer service forgets it
    SetTarget(TransferConcurrencySetTargetCommand),
}

#[derive(Parser, Debug)]
pub struct TransferConcurrencySetTargetCommand {
    /// The budget, such as 512MB; must be inside the budget range
    #[arg(value_name = "BYTES")]
    bytes: String,

    /// Output format; goes after `set-target`, like the budget
    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum TransferKindArg {
    Load,
    Export,
    Resync,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum TransferStateArg {
    Pending,
    Planning,
    Dispatching,
    Running,
    Canceling,
    Completed,
    Failed,
    Canceled,
    PartialSuccess,
}

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
pub enum OutputFormat {
    Table,
    Json,
}

impl TransferCommand {
    pub async fn execute(&self, client: TransferClient) -> CommonResult<()> {
        match &self.command {
            TransferSubCommand::List(cmd) => cmd.execute(client).await,
            TransferSubCommand::Status(cmd) => cmd.execute(client).await,
            TransferSubCommand::Tasks(cmd) => cmd.execute(client).await,
            TransferSubCommand::Cancel(cmd) => cmd.execute(client).await,
            TransferSubCommand::Retry(cmd) => cmd.execute(client).await,
            TransferSubCommand::Tenants(cmd) => cmd.execute(client).await,
            TransferSubCommand::Concurrency(cmd) => cmd.execute(client).await,
        }
    }
}

impl TransferListCommand {
    async fn execute(&self, client: TransferClient) -> CommonResult<()> {
        let response = list_transfer_pages(
            &client,
            self.kind.map(TransferKind::from),
            self.state.map(TransferState::from),
            self.submitter.clone(),
            self.tenant.clone(),
            self.limit,
            self.page_token.clone(),
            self.all,
        )
        .await?;
        if self.format == OutputFormat::Json {
            println!("{}", serde_json::to_string_pretty(&response)?);
            return Ok(());
        }
        print_jobs_table(&response.jobs, self.full_id, self.verbose);
        print_next_page(response.next_page_token.as_deref());
        Ok(())
    }
}

impl TransferStatusCommand {
    async fn execute(&self, client: TransferClient) -> CommonResult<()> {
        if self.watch && self.format == OutputFormat::Json {
            return err_box!("--watch only supports --format table");
        }
        let interval = self
            .watch
            .then(|| parse_watch_interval(&self.interval))
            .transpose()?;
        let include_tasks = self.verbose || self.format == OutputFormat::Json;
        let mut first = true;
        loop {
            let response = status_transfer_pages(
                &client,
                &self.job_id,
                if include_tasks { self.limit } else { 0 },
                include_tasks.then(|| self.page_token.clone()).flatten(),
                include_tasks && self.all,
            )
            .await?;
            if self.format == OutputFormat::Json {
                println!("{}", serde_json::to_string_pretty(&response)?);
                return Ok(());
            }
            if !first {
                println!();
            }
            first = false;
            let job = status_to_job(&response);
            print_status_summary(&job, response.task_summary.as_ref(), self.verbose);
            if self.verbose {
                print_tasks_table(&response.tasks, self.full_id, true);
                print_next_page(response.next_page_token.as_deref());
            }
            if !self.watch || transfer_is_terminal(response.state) {
                return Ok(());
            }
            if let Some(interval) = interval {
                tokio::time::sleep(interval).await;
            }
        }
    }
}

impl TransferTasksCommand {
    async fn execute(&self, client: TransferClient) -> CommonResult<()> {
        let response = status_transfer_pages(
            &client,
            &self.job_id,
            self.limit,
            self.page_token.clone(),
            self.all,
        )
        .await?;
        if self.format == OutputFormat::Json {
            println!("{}", serde_json::to_string_pretty(&response.tasks)?);
            return Ok(());
        }
        print_tasks_table(&response.tasks, self.full_id, self.verbose);
        print_next_page(response.next_page_token.as_deref());
        Ok(())
    }
}

impl TransferCancelCommand {
    async fn execute(&self, client: TransferClient) -> CommonResult<()> {
        let response = handle_rpc_result(client.cancel(&self.job_id, self.run_id)).await;
        println!("{}", render_cancel_response(&response, self.format)?);
        Ok(())
    }
}

impl TransferRetryCommand {
    async fn execute(&self, client: TransferClient) -> CommonResult<()> {
        let response = handle_rpc_result(client.retry(&self.job_id)).await;
        println!(
            "{}",
            render_retry_response(&self.job_id, &response, self.format)?
        );
        Ok(())
    }
}

impl TransferTenantsCommand {
    async fn execute(&self, client: TransferClient) -> CommonResult<()> {
        let response =
            list_tenant_pages(&client, self.limit, self.page_token.clone(), self.all).await?;
        if self.format == OutputFormat::Json {
            println!("{}", serde_json::to_string_pretty(&response)?);
            return Ok(());
        }
        print_tenants_table(&response.tenants);
        print_next_page(response.next_page_token.as_deref());
        Ok(())
    }
}

/// "400MB/s", "400MB" or "0".
fn parse_rate(option: &str, value: &str) -> CommonResult<u64> {
    let value = value.trim();
    let size = value
        .strip_suffix("/s")
        .or_else(|| value.strip_suffix("/S"))
        .unwrap_or(value);
    match ByteUnit::from_str(size.trim()) {
        Ok(size) => Ok(size.as_byte()),
        Err(err) => err_box!("Invalid {} {}: {}", option, value, err),
    }
}

/// "512MB" or a number of bytes.
fn parse_bytes(what: &str, value: &str) -> CommonResult<i64> {
    let bytes = match ByteUnit::from_str(value.trim()) {
        Ok(size) => i64::try_from(size.as_byte()).ok(),
        Err(err) => return err_box!("Invalid {} {}: {}", what, value, err),
    };
    match bytes {
        Some(bytes) => Ok(bytes),
        None => err_box!("Invalid {} {}: too large", what, value),
    }
}

impl TransferConcurrencyCommand {
    /// The limits the options ask to change; none without options.
    fn request(&self) -> CommonResult<TransferConcurrencyRequest> {
        let range = match self.inflight_bytes_range.as_deref() {
            Some(value) => match TransferConcurrencyConf::parse_inflight_bytes_range(value) {
                Ok(range) => Some(range),
                Err(err) => return err_box!("Invalid --inflight-bytes-range {}: {}", value, err),
            },
            None => None,
        };
        let max_inflight_bytes = self
            .max_inflight_bytes
            .as_deref()
            .map(|value| parse_rate("--max-inflight-bytes", value).map(|bytes| bytes as i64))
            .transpose()?;
        Ok(TransferConcurrencyRequest {
            max_connections: self.max_connections,
            max_bandwidth: self
                .max_bandwidth
                .as_deref()
                .map(|value| parse_rate("--max-bandwidth", value))
                .transpose()?,
            min_stream_rate: self
                .min_stream_rate
                .as_deref()
                .map(|value| parse_rate("--min-stream-rate", value))
                .transpose()?,
            min_inflight_bytes: range.map(|(min_bytes, _)| min_bytes),
            max_inflight_bytes: range.map(|(_, max_bytes)| max_bytes).or(max_inflight_bytes),
            paused: match (self.pause, self.resume) {
                (true, _) => Some(true),
                (_, true) => Some(false),
                _ => None,
            },
        })
    }

    async fn execute(&self, client: TransferClient) -> CommonResult<()> {
        if let Some(TransferConcurrencyDebugCommand::SetTarget(cmd)) = &self.debug {
            return cmd.execute(client).await;
        }
        let request = self.request()?;
        let response = handle_rpc_result(client.concurrency(request.clone())).await;
        println!("{}", render_concurrency(self.format, &response)?);
        check_low_end_applied(&request, &response)
    }
}

/// A transfer service that does not know `min_inflight_bytes` yet skips the
/// field and changes the upper end alone. Its answer carries the range in
/// force, which tells.
fn check_low_end_applied(
    request: &TransferConcurrencyRequest,
    status: &TransferConcurrencyResponse,
) -> CommonResult<()> {
    let Some(asked) = request.min_inflight_bytes else {
        return Ok(());
    };
    if status.min_inflight_bytes == Some(asked) {
        return Ok(());
    }
    err_box!(
        "The low end of the budget range is {} bytes, not the {} asked for. A transfer service older than this cv changes the upper end alone",
        status.min_inflight_bytes.unwrap_or(0),
        asked
    )
}

impl TransferConcurrencySetTargetCommand {
    fn request(&self) -> CommonResult<SetTransferConcurrencyTargetRequest> {
        Ok(SetTransferConcurrencyTargetRequest {
            target_bytes: Some(parse_bytes("budget", &self.bytes)?),
        })
    }

    async fn execute(&self, client: TransferClient) -> CommonResult<()> {
        let request = self.request()?;
        let response = handle_rpc_result(client.set_concurrency_target(request)).await;
        let status = target_status(response)?;
        println!("{}", render_concurrency(self.format, &status)?);
        Ok(())
    }
}

/// The budget after `set-target`. `status` is `optional` on the wire and
/// mandatory here: an answer without it does not say what the budget is now.
fn target_status(
    response: SetTransferConcurrencyTargetResponse,
) -> CommonResult<TransferConcurrencyResponse> {
    match response.status {
        Some(status) => Ok(status),
        None => err_box!("SetTransferConcurrencyTargetResponse is missing status"),
    }
}

/// What `cv transfer concurrency` prints for the service's answer. `enabled`
/// is `optional` on the wire and mandatory here: an answer without it is an
/// error in either format, never a budget that is switched off.
fn render_concurrency(
    format: OutputFormat,
    status: &TransferConcurrencyResponse,
) -> CommonResult<String> {
    let Some(enabled) = status.enabled else {
        return err_box!("TransferConcurrencyResponse is missing enabled");
    };
    if format == OutputFormat::Json {
        return Ok(serde_json::to_string_pretty(status)?);
    }
    Ok(concurrency_table(enabled, status))
}

fn concurrency_table(enabled: bool, status: &TransferConcurrencyResponse) -> String {
    if !enabled {
        return "transfer.global_adaptive_concurrency is not enabled: workers admit tasks on their own.".to_string();
    }
    let bytes = |value: Option<i64>| bytes_to_string(value.unwrap_or(0));
    let rate = |value: Option<u64>| match value.unwrap_or(0) {
        0 => "-".to_string(),
        value => format!("{}/s", bytes_to_string(value as i64)),
    };
    let limit = |value: Option<i64>| match value.unwrap_or(0) {
        value if value <= 0 => "unlimited".to_string(),
        value => value.to_string(),
    };
    let mut table = md_table();
    table.set_header(["FIELD", "VALUE"]);
    let rows: Vec<(&str, String)> = vec![
        (
            "state",
            if status.conflict.unwrap_or(false) {
                "CONFLICT: another transfer service is running, dispatch is blocked".to_string()
            } else if status.paused.unwrap_or(false) {
                "paused".to_string()
            } else {
                status.phase.clone().unwrap_or_default()
            },
        ),
        ("workers", status.workers.unwrap_or(0).to_string()),
        ("budget", bytes(status.target_bytes)),
        (
            "budget range",
            format!(
                "{} .. {}",
                bytes(status.min_inflight_bytes),
                bytes(status.max_inflight_bytes)
            ),
        ),
        ("in flight", bytes(status.used_bytes)),
        (
            "in flight over quota",
            match status.overshoot_bytes {
                Some(value) => bytes_to_string(value),
                // A service that predates the field.
                None => "-".to_string(),
            },
        ),
        ("queued on workers", bytes(status.queued_bytes)),
        ("goodput", rate(status.goodput_bytes_per_sec)),
        ("max_bandwidth", rate(status.max_bandwidth)),
        ("min_stream_rate", rate(status.min_stream_rate)),
        (
            "requests in flight",
            status.used_streams.unwrap_or(0).to_string(),
        ),
        ("max_connections", limit(status.max_connections)),
        ("connection cap in force", limit(status.connection_cap)),
        (
            "windows evaluated / app-limited / idle",
            format!(
                "{} / {} / {}",
                status.windows_evaluated.unwrap_or(0),
                status.windows_dropped_app_limited.unwrap_or(0),
                status.windows_dropped_idle.unwrap_or(0)
            ),
        ),
        (
            "congestion cuts / retried requests",
            format!(
                "{} / {}",
                status.congestion_cuts.unwrap_or(0),
                status.congestion_errors.unwrap_or(0)
            ),
        ),
        (
            "dispatches held back by the budget",
            status.dispatch_blocked_budget.unwrap_or(0).to_string(),
        ),
        (
            "controller",
            status.controller_id.clone().unwrap_or_default(),
        ),
    ];
    for (field, value) in rows {
        table.add_row([field.to_string(), value]);
    }
    table.to_string()
}

#[allow(clippy::too_many_arguments)]
async fn list_transfer_pages(
    client: &TransferClient,
    kind: Option<TransferKind>,
    state: Option<TransferState>,
    submitter: Option<String>,
    tenant: Option<String>,
    limit: u32,
    page_token: Option<String>,
    all: bool,
) -> CommonResult<ListTransfersResponse> {
    validate_all_page_limit(limit, all)?;
    let mut response = handle_rpc_result(client.list(
        kind,
        state,
        submitter.clone(),
        tenant.clone(),
        None,
        Some(limit),
        page_token.clone(),
    ))
    .await;
    if !all {
        return Ok(response);
    }

    let mut previous_token = page_token;
    while let Some(next_token) = response.next_page_token.clone() {
        ensure_page_advanced(previous_token.as_deref(), &next_token)?;
        let mut next = handle_rpc_result(client.list(
            kind,
            state,
            submitter.clone(),
            tenant.clone(),
            None,
            Some(limit),
            Some(next_token.clone()),
        ))
        .await;
        response.jobs.append(&mut next.jobs);
        previous_token = Some(next_token);
        response.next_page_token = next.next_page_token;
    }
    Ok(response)
}

async fn status_transfer_pages(
    client: &TransferClient,
    job_id: &str,
    limit: u32,
    page_token: Option<String>,
    all: bool,
) -> CommonResult<GetTransferStatusResponse> {
    validate_all_page_limit(limit, all)?;
    let mut response =
        handle_rpc_result(client.status_page(job_id, Some(limit), page_token.clone())).await;
    if !all {
        return Ok(response);
    }

    let mut previous_token = page_token;
    while let Some(next_token) = response.next_page_token.clone() {
        ensure_page_advanced(previous_token.as_deref(), &next_token)?;
        let mut next =
            handle_rpc_result(client.status_page(job_id, Some(limit), Some(next_token.clone())))
                .await;
        response.tasks.append(&mut next.tasks);
        previous_token = Some(next_token);
        response.next_page_token = next.next_page_token;
    }
    Ok(response)
}

async fn list_tenant_pages(
    client: &TransferClient,
    limit: u32,
    page_token: Option<String>,
    all: bool,
) -> CommonResult<ListTransferTenantsResponse> {
    validate_all_page_limit(limit, all)?;
    let mut response =
        handle_rpc_result(client.list_tenants(Some(limit), page_token.clone())).await;
    if !all {
        return Ok(response);
    }

    let mut previous_token = page_token;
    while let Some(next_token) = response.next_page_token.clone() {
        ensure_page_advanced(previous_token.as_deref(), &next_token)?;
        let mut next =
            handle_rpc_result(client.list_tenants(Some(limit), Some(next_token.clone()))).await;
        response.tenants.append(&mut next.tenants);
        previous_token = Some(next_token);
        response.next_page_token = next.next_page_token;
    }
    Ok(response)
}

fn validate_all_page_limit(limit: u32, all: bool) -> CommonResult<()> {
    if all && limit == 0 {
        return err_box!("--all requires --limit to be greater than 0");
    }
    Ok(())
}

fn ensure_page_advanced(previous: Option<&str>, next: &str) -> CommonResult<()> {
    if previous == Some(next) {
        return err_box!("Transfer service returned the same next_page_token: {next}");
    }
    Ok(())
}

fn parse_watch_interval(value: &str) -> CommonResult<Duration> {
    let interval = match parse_duration(value) {
        Ok(interval) => interval,
        Err(err) => return err_box!("Invalid --interval {}: {}", value, err),
    };
    if interval.is_zero() {
        return err_box!("--interval must be greater than zero");
    }
    Ok(interval)
}

fn status_to_job(response: &GetTransferStatusResponse) -> TransferJobStatusProto {
    TransferJobStatusProto {
        job_id: response.job_id.clone(),
        run_id: response.run_id,
        kind: response.kind.unwrap_or_default(),
        state: response.state,
        source_path: response.source_path.clone().unwrap_or_default(),
        target_path: response.target_path.clone().unwrap_or_default(),
        progress: response.progress.clone(),
        submitter: response.submitter.clone().unwrap_or_default(),
        tenant: response.tenant.clone().unwrap_or_default(),
        created_at: response.created_at.unwrap_or_default(),
        updated_at: response.updated_at.unwrap_or_default(),
        owner: response.owner.clone(),
        lease_epoch: response.lease_epoch,
        lease_expire_at: response.lease_expire_at,
        cv_metadata_epoch: response.cv_metadata_epoch,
    }
}

pub fn render_cancel_response(
    response: &CancelTransferResponse,
    format: OutputFormat,
) -> CommonResult<String> {
    if format == OutputFormat::Json {
        return Ok(serde_json::to_string_pretty(response)?);
    }
    let mut table = md_table();
    table.set_header(["JOB ID", "STATE"]);
    table.add_row([
        response.job_id.clone(),
        state_name(response.state).to_string(),
    ]);
    Ok(table.to_string())
}

pub fn render_retry_response(
    original_job_id: &str,
    response: &SubmitTransferResponse,
    format: OutputFormat,
) -> CommonResult<String> {
    if format == OutputFormat::Json {
        return Ok(serde_json::to_string_pretty(response)?);
    }
    let mut table = md_table();
    table.set_header(["RETRY OF", "NEW JOB ID", "STATE"]);
    table.add_row([
        short_id(original_job_id),
        response.job_id.clone(),
        state_name(response.state).to_string(),
    ]);
    Ok(table.to_string())
}

impl From<TransferKindArg> for TransferKind {
    fn from(value: TransferKindArg) -> Self {
        match value {
            TransferKindArg::Load => TransferKind::Load,
            TransferKindArg::Export => TransferKind::Export,
            TransferKindArg::Resync => TransferKind::Resync,
        }
    }
}

impl From<TransferStateArg> for TransferState {
    fn from(value: TransferStateArg) -> Self {
        match value {
            TransferStateArg::Pending => TransferState::Pending,
            TransferStateArg::Planning => TransferState::Planning,
            TransferStateArg::Dispatching => TransferState::Dispatching,
            TransferStateArg::Running => TransferState::Running,
            TransferStateArg::Canceling => TransferState::Canceling,
            TransferStateArg::Completed => TransferState::Completed,
            TransferStateArg::Failed => TransferState::Failed,
            TransferStateArg::Canceled => TransferState::Canceled,
            TransferStateArg::PartialSuccess => TransferState::PartialSuccess,
        }
    }
}

fn print_jobs_table(jobs: &[TransferJobStatusProto], full_id: bool, verbose: bool) {
    let mut table = md_table();
    if verbose {
        table.set_header([
            "JOB ID", "KIND", "STATE", "PROGRESS", "OWNER", "CV EPOCH", "SOURCE", "TARGET",
            "UPDATED", "MESSAGE",
        ]);
    } else {
        table.set_header([
            "JOB ID", "KIND", "STATE", "PROGRESS", "SOURCE", "TARGET", "UPDATED",
        ]);
    }
    for job in jobs {
        let mut row = vec![
            display_id(&job.job_id, full_id),
            kind_name(job.kind).to_string(),
            state_name(job.state).to_string(),
            job_progress_text(job),
        ];
        if verbose {
            row.push(owner_text(job.owner.as_deref()));
            row.push(
                job.cv_metadata_epoch
                    .map(|epoch| epoch.to_string())
                    .unwrap_or_else(|| "-".to_string()),
            );
        }
        row.push(truncate_middle(
            &job.source_path,
            if verbose { 36 } else { 28 },
        ));
        row.push(truncate_middle(
            &job.target_path,
            if verbose { 36 } else { 28 },
        ));
        row.push(format_timestamp(job.updated_at));
        if verbose {
            row.push(truncate_middle(&job.progress.message, 32));
        }
        table.add_row(row);
    }
    println!("{table}");
}

fn print_status_summary(
    job: &TransferJobStatusProto,
    task_summary: Option<&TransferTaskSummaryProto>,
    verbose: bool,
) {
    let mut table = md_table();
    table.set_header(["FIELD", "VALUE"]);
    table.add_row(["Job ID".to_string(), job.job_id.clone()]);
    table.add_row(["Run".to_string(), job.run_id.to_string()]);
    if job.kind != 0 {
        table.add_row(["Kind".to_string(), kind_name(job.kind).to_string()]);
    }
    table.add_row(["State".to_string(), state_name(job.state).to_string()]);
    table.add_row(["Progress".to_string(), job_progress_text(job)]);
    if let Some(summary) = task_summary {
        table.add_row(["Files".to_string(), task_summary_text(summary)]);
    }
    if !job.progress.message.is_empty() {
        table.add_row(["Message".to_string(), job.progress.message.clone()]);
    }
    if !job.source_path.is_empty() {
        table.add_row(["Source".to_string(), job.source_path.clone()]);
    }
    if !job.target_path.is_empty() {
        table.add_row(["Target".to_string(), job.target_path.clone()]);
    }
    table.add_row(["Updated".to_string(), format_timestamp(job.updated_at)]);
    if verbose {
        if !job.submitter.is_empty() {
            table.add_row(["Submitter".to_string(), job.submitter.clone()]);
        }
        if !job.tenant.is_empty() {
            table.add_row(["Tenant".to_string(), job.tenant.clone()]);
        }
        if let Some(owner) = &job.owner {
            if !owner.is_empty() {
                table.add_row(["Owner".to_string(), owner.clone()]);
            }
        }
        if let Some(epoch) = job.lease_epoch {
            table.add_row(["Lease".to_string(), epoch.to_string()]);
        }
        if let Some(expire_at) = job.lease_expire_at {
            table.add_row(["Lease Expires".to_string(), format_timestamp(expire_at)]);
        }
        if let Some(epoch) = job.cv_metadata_epoch {
            table.add_row(["CV Metadata Epoch".to_string(), epoch.to_string()]);
        }
        table.add_row(["Created".to_string(), format_timestamp(job.created_at)]);
    }
    println!("{table}");
}

fn print_tasks_table(tasks: &[TransferTaskStatusProto], full_id: bool, verbose: bool) {
    let mut table = md_table();
    if verbose {
        table.set_header([
            "TASK ID", "ATTEMPT", "STATE", "PROGRESS", "WORKER", "SESSION", "RETRY", "MESSAGE",
            "SOURCE", "TARGET",
        ]);
    } else {
        table.set_header([
            "TASK ID", "STATE", "PROGRESS", "WORKER", "RETRY", "SOURCE", "TARGET",
        ]);
    }
    for task in tasks {
        let mut row = vec![
            display_id(&task.task_id, full_id),
            task_state_name(task.state).to_string(),
            progress_text(task.progress.loaded_size, task.progress.total_size),
            task.worker_id.to_string(),
            task.retry_count.to_string(),
        ];
        if verbose {
            row.insert(1, task.attempt_id.to_string());
            row.insert(5, display_id(&task.worker_session_id, full_id));
            row.push(truncate_middle(&task.progress.message, 28));
        }
        row.push(truncate_middle(
            &task.source_path,
            if verbose { 36 } else { 28 },
        ));
        row.push(truncate_middle(
            &task.target_path,
            if verbose { 36 } else { 28 },
        ));
        table.add_row(row);
    }
    println!("{table}");
}

fn print_tenants_table(tenants: &[TransferTenantSummaryProto]) {
    let mut table = md_table();
    table.set_header([
        "TENANT",
        "PENDING",
        "EXECUTING",
        "COMPLETED",
        "FAILED",
        "CANCELED",
        "PARTIAL",
        "TOTAL",
    ]);
    for tenant in tenants {
        table.add_row([
            if tenant.tenant.is_empty() {
                "<default>".to_string()
            } else {
                tenant.tenant.clone()
            },
            tenant.pending.to_string(),
            tenant.executing.to_string(),
            tenant.completed.to_string(),
            tenant.failed.to_string(),
            tenant.canceled.to_string(),
            tenant.partial_success.to_string(),
            tenant.total.to_string(),
        ]);
    }
    println!("{table}");
}

fn task_summary_text(summary: &TransferTaskSummaryProto) -> String {
    let mut parts = vec![
        format!("{} completed", summary.completed),
        format!("{} failed", summary.failed),
        format!("{} running", summary.running),
    ];
    if summary.pending > 0 {
        parts.push(format!("{} pending", summary.pending));
    }
    if summary.canceled > 0 {
        parts.push(format!("{} canceled", summary.canceled));
    }
    if summary.stale > 0 {
        parts.push(format!("{} stale", summary.stale));
    }
    parts.push(format!(
        "{} transferred",
        bytes_to_string(summary.completed_size.max(0))
    ));
    parts.join(", ")
}

fn print_next_page(next_page_token: Option<&str>) {
    if let Some(token) = next_page_token {
        println!("More results: use --page-token {token}");
    }
}

fn md_table() -> Table {
    let mut table = Table::new();
    table.load_preset(ASCII_MARKDOWN);
    table
}

fn short_id(value: &str) -> String {
    value.chars().take(12).collect()
}

fn display_id(value: &str, full_id: bool) -> String {
    if full_id {
        value.to_string()
    } else {
        short_id(value)
    }
}

fn owner_text(owner: Option<&str>) -> String {
    match owner {
        Some(value) if !value.is_empty() => short_id(value),
        _ => String::new(),
    }
}

fn truncate_middle(value: &str, max_len: usize) -> String {
    let char_len = value.chars().count();
    if char_len <= max_len {
        return value.to_string();
    }
    if max_len <= 3 {
        return value.chars().take(max_len).collect();
    }
    let keep = (max_len - 3) / 2;
    let tail = max_len - 3 - keep;
    let head: String = value.chars().take(keep).collect();
    let mut tail_chars: Vec<char> = value.chars().rev().take(tail).collect();
    tail_chars.reverse();
    let tail_text: String = tail_chars.into_iter().collect();
    format!("{head}...{tail_text}")
}

/// A resync moves no data, so its progress is counted in entries (one task
/// per entry to reconcile) rather than bytes.
fn job_progress_text(job: &TransferJobStatusProto) -> String {
    if job.kind == TransferKind::Resync as i32 {
        let loaded = job.progress.loaded_files.unwrap_or_default();
        let total = job.progress.total_files.unwrap_or_default();
        let skipped = job.progress.skipped_files.unwrap_or_default();
        return format!("{loaded} / {total} entries ({skipped} already in sync)");
    }
    progress_text(job.progress.loaded_size, job.progress.total_size)
}

fn progress_text(loaded: i64, total: i64) -> String {
    if total <= 0 {
        return bytes_to_string(loaded.max(0));
    }
    let loaded = loaded.max(0);
    let percentage = (loaded as f64 / total as f64 * 100.0).clamp(0.0, 100.0);
    format!(
        "{} / {} ({percentage:.0}%)",
        bytes_to_string(loaded),
        bytes_to_string(total)
    )
}

fn format_timestamp(timestamp_ms: i64) -> String {
    if timestamp_ms <= 0 {
        return "-".to_string();
    }
    let Some(timestamp) = chrono::DateTime::from_timestamp_millis(timestamp_ms) else {
        return "-".to_string();
    };
    timestamp
        .with_timezone(&chrono::Local)
        .format("%Y-%m-%d %H:%M:%S")
        .to_string()
}

fn transfer_is_terminal(state: i32) -> bool {
    matches!(state, 6..=9)
}

fn kind_name(kind: i32) -> &'static str {
    match kind {
        1 => "Load",
        2 => "Export",
        3 => "Resync",
        _ => "Unknown",
    }
}

fn state_name(state: i32) -> &'static str {
    match state {
        1 => "Pending",
        2 => "Planning",
        3 => "Dispatching",
        4 => "Running",
        5 => "Canceling",
        6 => "Completed",
        7 => "Failed",
        8 => "Canceled",
        9 => "PartialSuccess",
        _ => "Unknown",
    }
}

fn task_state_name(state: i32) -> &'static str {
    match state {
        1 => "Pending",
        2 => "Running",
        3 => "Completed",
        4 => "Failed",
        5 => "Canceled",
        6 => "Stale",
        _ => "Unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_budget_answer_without_enabled_is_an_error_not_a_disabled_budget() {
        let answer = |enabled| TransferConcurrencyResponse {
            enabled,
            ..Default::default()
        };
        for format in [OutputFormat::Table, OutputFormat::Json] {
            let err = render_concurrency(format, &answer(None)).unwrap_err();
            assert!(err.to_string().contains("missing enabled"), "{err}");
        }

        // A budget that is switched off is said to be, in both formats.
        let off = render_concurrency(OutputFormat::Table, &answer(Some(false))).unwrap();
        assert!(off.contains("is not enabled"), "{off}");
        let on = render_concurrency(OutputFormat::Table, &answer(Some(true))).unwrap();
        assert!(!on.contains("is not enabled"), "{on}");
        let json = render_concurrency(OutputFormat::Json, &answer(Some(false))).unwrap();
        let json: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(json["enabled"], serde_json::json!(false));
    }

    #[test]
    fn the_overshoot_of_a_service_that_does_not_report_it_is_unknown_not_zero() {
        let value = |overshoot_bytes| {
            let table = concurrency_table(
                true,
                &TransferConcurrencyResponse {
                    enabled: Some(true),
                    overshoot_bytes,
                    ..Default::default()
                },
            );
            let row = table
                .lines()
                .find(|line| line.contains("in flight over quota"))
                .unwrap_or_else(|| panic!("no overshoot row in\n{table}"));
            row.replace("in flight over quota", "")
                .replace('|', "")
                .trim()
                .to_string()
        };
        assert_eq!(value(Some(48 << 20)), "48.0MB");
        assert_eq!(value(Some(0)), "0.0B");
        assert_eq!(value(None), "-");
    }

    fn concurrency(args: &[&str]) -> Result<TransferConcurrencyCommand, clap::Error> {
        TransferConcurrencyCommand::try_parse_from(
            std::iter::once("concurrency").chain(args.iter().copied()),
        )
    }

    fn set_target(args: &[&str]) -> TransferConcurrencySetTargetCommand {
        match concurrency(args).unwrap().debug {
            Some(TransferConcurrencyDebugCommand::SetTarget(command)) => command,
            None => panic!("{args:?} did not parse as set-target"),
        }
    }

    #[test]
    fn the_budget_range_is_given_as_in_the_configuration_file() {
        let request = |args: &[&str]| concurrency(args).unwrap().request();
        let range = |request: TransferConcurrencyRequest| {
            (request.min_inflight_bytes, request.max_inflight_bytes)
        };

        let both = request(&["--inflight-bytes-range", "64MB..8GB"]).unwrap();
        assert_eq!(range(both), (Some(64 << 20), Some(8 << 30)));
        // The upper end alone keeps its option, and leaves the low end out.
        let upper = request(&["--max-inflight-bytes", "8GB"]).unwrap();
        assert_eq!(range(upper), (None, Some(8 << 30)));
        // Without options nothing is changed.
        assert_eq!(request(&[]).unwrap(), TransferConcurrencyRequest::default());

        // Two options for the upper end do not go together.
        let two = [
            "--inflight-bytes-range",
            "64MB..8GB",
            "--max-inflight-bytes",
            "8GB",
        ];
        assert!(concurrency(&two).is_err());
        for bad in ["8GB", "8GB..64MB", "0..8GB", "64MB..lots"] {
            let err = request(&["--inflight-bytes-range", bad]).unwrap_err();
            assert!(err.to_string().contains("--inflight-bytes-range"), "{err}");
        }
    }

    #[test]
    fn set_target_is_a_command_of_its_own_and_takes_no_limits() {
        let command = set_target(&["set-target", "512MB", "--format", "json"]);
        assert_eq!(command.request().unwrap().target_bytes, Some(512 << 20));
        assert_eq!(command.format, OutputFormat::Json);
        assert_eq!(
            set_target(&["set-target", "1048576"])
                .request()
                .unwrap()
                .target_bytes,
            Some(1 << 20)
        );
        let err = set_target(&["set-target", "lots"]).request().unwrap_err();
        assert!(err.to_string().contains("Invalid budget lots"), "{err}");

        // It is not one of the limits, and is not given with them.
        assert!(concurrency(&["set-target"]).is_err());
        assert!(concurrency(&["--set-target", "512MB"]).is_err());
        assert!(concurrency(&["--pause", "set-target", "512MB"]).is_err());
        let with_limit = ["--max-bandwidth", "1GB/s", "set-target", "512MB"];
        assert!(concurrency(&with_limit).is_err());
        // Nor is any other option of the limits command: its own `--format`
        // goes after it.
        let format_first = ["--format", "json", "set-target", "512MB"];
        assert!(concurrency(&format_first).is_err());
        // The limits command is what it was.
        let limits = concurrency(&["--max-bandwidth", "1GB/s", "--pause"]).unwrap();
        assert!(limits.debug.is_none());
        let request = limits.request().unwrap();
        assert_eq!(request.max_bandwidth, Some(1 << 30));
        assert_eq!(request.paused, Some(true));
    }

    #[test]
    fn a_service_that_skipped_the_low_end_is_reported() {
        let asked = TransferConcurrencyRequest {
            min_inflight_bytes: Some(128 << 20),
            max_inflight_bytes: Some(8 << 30),
            ..Default::default()
        };
        let answer = |min_inflight_bytes| TransferConcurrencyResponse {
            enabled: Some(true),
            min_inflight_bytes,
            max_inflight_bytes: Some(8 << 30),
            ..Default::default()
        };
        assert!(check_low_end_applied(&asked, &answer(Some(128 << 20))).is_ok());
        // An older service changed the upper end and left the low end.
        for unchanged in [Some(64 << 20), None] {
            let err = check_low_end_applied(&asked, &answer(unchanged)).unwrap_err();
            assert!(err.to_string().contains("older than this cv"), "{err}");
        }
        // Nothing was asked of the low end: any answer will do.
        let upper_only = TransferConcurrencyRequest {
            max_inflight_bytes: Some(8 << 30),
            ..Default::default()
        };
        assert!(check_low_end_applied(&upper_only, &answer(Some(64 << 20))).is_ok());
    }

    #[test]
    fn a_set_target_answer_without_the_status_is_an_error() {
        let err = target_status(SetTransferConcurrencyTargetResponse::default()).unwrap_err();
        assert!(err.to_string().contains("missing status"), "{err}");

        let status = TransferConcurrencyResponse {
            enabled: Some(true),
            target_bytes: Some(512 << 20),
            ..Default::default()
        };
        let answer = SetTransferConcurrencyTargetResponse {
            status: Some(status.clone()),
        };
        assert_eq!(target_status(answer).unwrap(), status);
    }
}
