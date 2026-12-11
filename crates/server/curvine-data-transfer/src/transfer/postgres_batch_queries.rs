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

pub(super) const CONFLICTS: &str = "
select j.job_id, j.target_path, r.template::jsonb->>'source_path', r.domain from transfer_jobs j
left join transfer_load_runs r using(job_id) where j.state in (1,2,3,4,5)
and (j.target_path=$1 or (j.target_path >= $2 and j.target_path < $3) or j.target_path=any($4))";

pub(super) const INSERT_PAGES: &str = "
insert into transfer_load_pages(job_id, files, priority_at)
select $1, p::jsonb, now()-case when $3 then interval '1 second' else interval '0' end from unnest($2::text[]) as p";

pub(super) const ADMIT_PENDING: &str = "
select j.record_json from transfer_load_runs r join transfer_jobs j using(job_id)
where j.state=1 and (select count(*) from transfer_jobs where state in (2,3,4,5)) < $1
order by j.created_at, j.job_id limit 1 for update of j";

pub(super) const NEXT_PAGE: &str = "
select p.id, p.job_id, r.template, p.files::text, r.domain, p.priority_at::text, jsonb_array_length(p.files) from transfer_load_pages p
join transfer_load_runs r using(job_id) join transfer_jobs j using(job_id)
where j.state=4 and p.priority_at<=now() order by p.priority_at, p.id limit 1 for share of j skip locked for update of p skip locked";

// Blocking file locks, including upsert conflicts, follow the target column's C collation.
// Historical rows with the same target are ordered by ID.
pub(super) const ATTACH_PAGE: &str = "
with input as (
  select distinct v->>0 as src, v->>1 as dst, v->>2 as report_key from jsonb_array_elements($2::text::jsonb) v
), work as (
  insert into transfer_load_files(batch_id, report_key, source, target, domain)
  select $3, report_key, src, dst, $4 from input order by dst collate \"C\"
  on conflict (target) where state in (1,2) do update set target=excluded.target
  where transfer_load_files.source=excluded.source and transfer_load_files.domain=excluded.domain
  returning id, target, cancel_retry),
rejected as (
  insert into transfer_load_files(batch_id, report_key, source, target, domain, state, message)
  select $3, report_key, src, dst, $4,4,'target still owned by a different Load'
  from input where not exists(select 1 from work where work.target=input.dst)
  returning id)
insert into transfer_load_members(job_id, file_id)
  select $1, id from work where cancel_retry is null union all select $1, id from rejected";

pub(super) const CLAIM_GC: &str = "
update transfer_load_maintenance set next_gc=now()+interval '1 minute' where singleton and next_gc<=now()";

pub(super) const LOCK_ORPHANS: &str = "
select f.id from transfer_load_files f
where f.state in (1,2) and f.due<=now() and not exists(
select 1 from transfer_load_members m join transfer_jobs j using(job_id)
where m.file_id=f.id and j.state in (1,2,3,4))
order by f.id limit 256 for update of f skip locked";

pub(super) const CANCEL_ORPHANS: &str = "
update transfer_load_files f set state=5 where id=any($1)
and not exists(select 1 from transfer_load_members m join transfer_jobs j using(job_id)
where m.file_id=f.id and j.state in (1,2,3,4))";

pub(super) const DELETE_ORPHANS: &str = "
delete from transfer_load_files f where f.id in (select x.id from transfer_load_files x
where not exists(select 1 from transfer_load_members m where m.file_id=x.id) limit 256)";

pub(super) const DELETE_EMPTY_BATCHES: &str = "
delete from transfer_load_batches b where b.id in (select x.id from transfer_load_batches x
where not exists(select 1 from transfer_load_files f where f.batch_id=x.id) limit 256)";

pub(super) const CLAIM_BATCH: &str = "
select b.id, b.template from transfer_load_batches b where b.ready_at<=now()
order by b.ready_at, b.id limit 1 for update of b skip locked";

pub(super) const CLAIM_FILES: &str = "
with claimed as (
    select x.id, x.source, x.target, x.dispatch_seq, x.state, x.report_key, x.worker_id, x.worker_session, x.due,
           (x.state=2 and x.worker_session<>'') as probe
    from transfer_load_files x where x.batch_id=$1 and x.state in (1,2) and x.cancel_retry is null and x.due<=now()
    and exists(select 1 from transfer_load_members m join transfer_jobs j using(job_id) where m.file_id=x.id and j.state=4 and not j.cancel_requested)
    order by x.target, x.id limit $4 for update of x),
dispatched as (
    update transfer_load_files f set
    state=case when tries >= $3 then 4 else 2 end, tries=least(tries+1, $3), dispatch_seq=f.dispatch_seq+case when tries >= $3 then 0 else 1 end,
    message=case when tries >= $3 and message='' then 'batch Load retry limit reached' else message end,
    worker_id=0, worker_session='', due=clock_timestamp()+$2::bigint*interval '1 millisecond'
    from claimed c where f.id=c.id and not c.probe
    returning f.id, f.source, f.target, f.dispatch_seq, f.state, f.report_key, f.worker_id, f.worker_session, f.due)
select id, source, target, dispatch_seq, state, report_key, worker_id, worker_session, due, 0::bigint from dispatched
union all
select f.id, f.source, f.target, f.dispatch_seq, f.state, f.report_key, f.worker_id, f.worker_session,
       f.due, (extract(epoch from (clock_timestamp()-f.due))*1000)::bigint
from claimed f where f.probe";

// The next claim will allocate a new attempt only after a fenced requeue.
pub(super) const FINISH_PROBE: &str = "
update transfer_load_files f set
    state=case when $5::bigint is null then 1 else 2 end,
    due=clock_timestamp()+coalesce($5,0)*interval '1 millisecond',
    worker_session=case when $5 is null then '' else worker_session end,
    worker_id=case when $5 is null then 0 else worker_id end
where id=$1 and dispatch_seq=$2 and worker_session=$3 and due=$4 and state=2 and cancel_retry is null
and exists(select 1 from transfer_load_members m join transfer_jobs j using(job_id)
           where m.file_id=f.id and j.state=4 and not j.cancel_requested)";

pub(super) const RENEW_PREPARATION: &str = "
update transfer_load_files set due=clock_timestamp()+$3::bigint*interval '1 millisecond'
where id=$1 and dispatch_seq=$2 and state=2 and due>clock_timestamp()
and exists(select 1 from transfer_load_members m join transfer_jobs j using(job_id)
           where m.file_id=$1 and j.state=4 and not j.cancel_requested)";

pub(super) const START_FILE: &str =
    "
update transfer_load_files f set total_bytes=$3, worker_id=$4, worker_session=$5, due=clock_timestamp()+$6::bigint*interval '1 millisecond'
where id=$1 and dispatch_seq=$2 and state=2 and due>clock_timestamp() and exists(
    select 1 from transfer_load_members m join transfer_jobs j using(job_id)
    where m.file_id=f.id and j.state=4 and not j.cancel_requested order by j.job_id limit 1 for share of j)";

pub(super) const COMPLETE_FILES: &str = "
update transfer_load_files f set state=3, bytes=input.bytes, total_bytes=greatest(f.total_bytes,input.bytes), message='completed'
from unnest($1::text[],$2::bigint[]) as input(key,bytes)
where f.report_key=input.key and f.state in (1,2) and (f.cancel_retry is null or f.due>clock_timestamp())";

pub(super) const RENEW_FILE: &str = "
update transfer_load_files set due=greatest(due, now()+$2::bigint*interval '1 millisecond'), bytes=greatest(bytes, $3) where id=$1 and state=2 and dispatch_seq=$4 and cancel_retry is null
and exists(select 1 from transfer_load_members m join transfer_jobs j using(job_id) where m.file_id=$1 and j.state=4)";

pub(super) const SKIP_FILE: &str = "
update transfer_load_files set state=3, skipped=(worker_session=''), bytes=$2, total_bytes=$2 where id=$1 and state=2 and dispatch_seq=$3 and due>clock_timestamp()";

pub(super) const LOCK_BATCH: &str = "
select b.id from transfer_load_batches b join transfer_load_files f on f.batch_id=b.id where f.id=$1 for update of b";

pub(super) const REQUEUE_FILE: &str = "
update transfer_load_files set state=case when cancel_retry is null then 1 else 5 end, tries=tries-$4::bigint, due=now()+interval '1 second', message=$3
where id=$1 and state=2 and dispatch_seq=$2 returning batch_id,state";

pub(super) const NEXT_SUMMARY: &str = "
select j.record_json from transfer_load_runs r join transfer_jobs j using(job_id)
where j.state in (4,5) and r.next_check <= now()
order by j.cancel_requested desc, r.next_check, j.job_id limit 1 for update of j skip locked";

pub(super) const RUN_TOTALS: &str = "
select count(*) filter(where not f.skipped), count(*) filter(where f.state=3 and not f.skipped),
count(*) filter(where f.skipped), coalesce(sum(f.bytes) filter(where f.state=3 and not f.skipped),0)::bigint,
coalesce(sum(f.bytes) filter(where f.skipped),0)::bigint, count(*) filter(where f.state=4),
count(*) filter(where f.state in (1,2)), exists(select 1 from transfer_load_pages where job_id=$1), case when count(*) filter(where f.state in (4,5) and not f.skipped and f.total_bytes=0)>0
     then 0 else coalesce(sum(f.total_bytes) filter(where not f.skipped),0)::bigint end
from (select case when m.canceled_bytes is null then f.state else 5 end as state,
             (m.canceled_bytes is null and f.skipped) as skipped, coalesce(m.canceled_bytes,f.bytes) as bytes,
             coalesce(m.canceled_total,f.total_bytes) as total_bytes
      from transfer_load_members m join transfer_load_files f on f.id=m.file_id where m.job_id=$1) f";

// Attachment locks the same file. Recheck its demand in a fresh snapshot after
// acquiring the lock so a concurrent compatible consumer wins safely.
pub(super) const LOCK_CANCEL_FILES: &str = "
select f.id from transfer_load_members m join transfer_load_files f on f.id=m.file_id
where m.job_id=$1 and f.state in (1,2) and (f.cancel_retry is null or f.due<=now())
and not exists(select 1 from transfer_load_members a join transfer_jobs j using(job_id)
               where a.file_id=f.id and j.state in (1,2,3,4))
order by f.id limit $2 for update of f skip locked";

pub(super) const RETIRE_FILES: &str = "
update transfer_load_files f set state=case when state=2 and worker_session<>'' and due>now() then 2 else 5 end,
    cancel_retry=coalesce(cancel_retry,now())
where id=any($1) and not exists(select 1 from transfer_load_members a join transfer_jobs j using(job_id)
                                where a.file_id=f.id and j.state in (1,2,3,4))";

pub(super) const EXCLUSIVE_WORK: &str = "
select 1 from transfer_load_members m join transfer_load_files f on f.id=m.file_id
where m.job_id=$1 and f.state in (1,2)
and not exists(select 1 from transfer_load_members a join transfer_jobs j using(job_id)
               where a.file_id=f.id and j.state in (1,2,3,4)) limit 1";

pub(super) const CLAIM_CANCELS: &str = "
with requests as (select id from transfer_load_files where state=2 and cancel_retry<=now() and due>now()
                  order by cancel_retry,id limit $1 for update skip locked)
update transfer_load_files set cancel_retry=now()+interval '1 second' where id in (select id from requests)
returning report_key,worker_id,worker_session";

pub(super) const FREEZE_CANCELED_TASKS: &str = "
update transfer_load_members m set canceled_bytes=f.bytes, canceled_total=f.total_bytes
from transfer_load_files f where m.job_id=$1 and f.id=m.file_id and f.state in (1,2)";

// Match TASK_PAGE visibility and its canceled-job state mapping.
pub(super) const TASK_COUNTS: &str = "
select count(*) filter(where state=1), count(*) filter(where state=2),
       count(*) filter(where state=3), count(*) filter(where state=4),
       count(*) filter(where state=5),
       coalesce(sum(greatest(bytes,0)) filter(where state=3),0)::bigint
from (select case when m.canceled_bytes is not null or (j.state=$2 and f.state in (1,2))
                  then 5 else f.state end as state, f.bytes
      from transfer_load_members m join transfer_load_files f on f.id=m.file_id
      where m.job_id=j.job_id and (m.canceled_bytes is not null or not f.skipped)) members";

pub(super) const TASK_PAGE: &str = "
select f.report_key, f.source, f.target, case when m.canceled_bytes is null then f.state else 5 end,
       f.dispatch_seq, coalesce(m.canceled_bytes,f.bytes), f.message, j.updated_at, j.state,
       coalesce(m.canceled_total,f.total_bytes), f.worker_id, f.worker_session
from transfer_load_members m join transfer_jobs j using(job_id) join transfer_load_files f on f.id=m.file_id
where m.job_id=$1 and (m.canceled_bytes is not null or not f.skipped) order by f.id offset $2 limit $3";

pub(super) const DROP_EMPTY_BATCH: &str = "
delete from transfer_load_batches b where b.id=$1
  and not exists(select 1 from transfer_load_files f where f.batch_id=b.id)";

pub(super) const HAS_RETAINED_RUNS: &str =
    "select 1 from transfer_load_runs union all select 1 from transfer_load_batches limit 1";

pub(super) const INSERT_RUN: &str =
    "insert into transfer_load_runs(job_id,domain,template) values($1,$2,$3)";

pub(super) const HAS_PENDING: &str =
    "select 1 from transfer_load_runs r join transfer_jobs j using(job_id) where j.state=1 limit 1";

pub(super) const INSERT_BATCH: &str = "insert into transfer_load_batches(template,ready_at) values($1,$2::text::timestamptz) returning id";

pub(super) const RESCHEDULE_BATCH: &str = "
update transfer_load_batches set ready_at=coalesce(
    (select case when $2 and min(due)<=now() then now()+interval '500 milliseconds' else min(due) end
     from transfer_load_files where batch_id=$1 and state in (1,2)),
    'infinity'::timestamptz) where id=$1";

pub(super) const LOCK_COMPLETIONS: &str =
    "select id from transfer_load_files where report_key=any($1) order by target,id for update";

pub(super) const ACK_COMPLETIONS: &str =
    "select report_key from transfer_load_files where report_key=any($1) and state=3";

pub(super) const WAKE_BATCH: &str = "update transfer_load_batches set ready_at=least(ready_at,now()+interval '1 second') where id=$1";

pub(super) const PARK_SUMMARY: &str =
    "update transfer_load_runs set next_check='infinity' where job_id=$1";

pub(super) const HAS_CANCEL_RETRY: &str = "
select exists(select 1 from pg_attribute where attrelid='transfer_load_files'::regclass
              and attname='cancel_retry' and not attisdropped)";

pub(super) const DEFER_PAGE: &str =
    "update transfer_load_pages set priority_at=now()+interval '500 milliseconds' where id=$1";

pub(super) const RECHECK_CANCEL: &str = "
update transfer_load_runs set next_check=case when $2 then now() else now()+interval '500 milliseconds' end
where job_id=$1";
