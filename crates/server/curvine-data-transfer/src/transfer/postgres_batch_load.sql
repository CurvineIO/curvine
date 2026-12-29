-- Optional, additive schema for immutable UFS Load work.
create table if not exists transfer_load_maintenance (
    singleton boolean primary key check(singleton),
    next_gc timestamptz not null default now()
);
insert into transfer_load_maintenance(singleton) values(true) on conflict do nothing;

create table if not exists transfer_load_runs (
    job_id text primary key references transfer_jobs on delete cascade,
    domain text not null,
    template text not null,
    next_check timestamptz not null default now()
);
create table if not exists transfer_load_pages (
    id bigserial primary key,
    job_id text not null references transfer_load_runs on delete cascade,
    priority_at timestamptz not null,
    files jsonb not null
);
create index if not exists transfer_load_pages_priority on transfer_load_pages(priority_at,id);
create index if not exists transfer_load_pages_job on transfer_load_pages(job_id);
create table if not exists transfer_load_batches (
    id bigserial primary key,
    template text not null,
    ready_at timestamptz not null default now()
);
create index if not exists transfer_load_batches_ready on transfer_load_batches(ready_at,id);
create table if not exists transfer_load_files (
    id bigserial primary key,
    batch_id bigint not null references transfer_load_batches,
    report_key text not null unique,
    source text not null,
    target text collate "C" not null,
    domain text not null,
    state integer not null default 1,
    due timestamptz not null default now(),
    tries bigint not null default 0,
    dispatch_seq bigint not null default 0,
    bytes bigint not null default 0,
    total_bytes bigint not null default 0,
    worker_id bigint not null default 0,
    worker_session text not null default '',
    skipped boolean not null default false,
    message text not null default ''
);
create unique index if not exists transfer_load_active_target on transfer_load_files(target) where state in (1,2);
create index if not exists transfer_load_files_batch on transfer_load_files(batch_id,state,due);
create table if not exists transfer_load_members (
    job_id text not null references transfer_load_runs on delete cascade,
    file_id bigint not null references transfer_load_files,
    canceled_bytes bigint,
    canceled_total bigint,
    primary key(job_id,file_id)
);
create index if not exists transfer_load_members_file on transfer_load_members(file_id);

-- The legacy retention path deletes the public job; cascaded memberships
-- drive cleanup even if the process doing the purge predates batch Load.
create or replace function transfer_load_purge_members() returns trigger language plpgsql as $$
declare
    affected_batches bigint[];
begin
    with removed as (
        delete from transfer_load_files f using removed_members m
        where f.id=m.file_id and not exists (
            select 1 from transfer_load_members live where live.file_id=f.id
        ) returning f.batch_id
    ) select array_agg(distinct batch_id) into affected_batches from removed;
    delete from transfer_load_batches b where b.id=any(affected_batches)
      and not exists(select 1 from transfer_load_files f where f.batch_id=b.id);
    return null;
end
$$;
create trigger transfer_load_member_gc after delete on transfer_load_members
referencing old table as removed_members for each statement execute function transfer_load_purge_members();
