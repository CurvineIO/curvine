-- Install under the schema lock, including when an existing store drains.
alter table transfer_load_files add column cancel_retry timestamptz;
create index transfer_load_cancel_retry on transfer_load_files(cancel_retry,id)
    where state=2 and cancel_retry is not null;
create index transfer_load_runs_check on transfer_load_runs(next_check,job_id);

-- One wake per affected run per statement. File lease renewals with identical
-- progress do not wake a summary. Lock shared runs in the same order.
create function transfer_load_wake_runs() returns trigger language plpgsql as $$
begin
    if not exists(select 1 from new_files) then
        return null;
    end if;
    with changed as (
        select n.id from new_files n join old_files o using(id)
        where (n.state>=3,n.skipped,n.bytes,n.total_bytes) is distinct from
              (o.state>=3,o.skipped,o.bytes,o.total_bytes)
    ), wake as (
        select r.job_id, r.next_check from transfer_load_runs r
        where r.job_id in (select m.job_id from transfer_load_members m join changed c on c.id=m.file_id)
        and exists(select 1 from transfer_jobs j where j.job_id=r.job_id and j.state=4)
        order by r.job_id for update of r
    )
    update transfer_load_runs r set next_check=now()+interval '500 milliseconds'
    from wake where r.job_id=wake.job_id and wake.next_check>now()+interval '500 milliseconds';
    -- Claim takes a batch lock before its files. Skip a busy batch here;
    -- its next due claim recomputes ready_at from the committed files.
    with exhausted as (
        select b.id from transfer_load_batches b where b.id in (
            select n.batch_id from new_files n join old_files o using(id)
            where n.state>=3 and o.state<3
        ) and not exists(select 1 from transfer_load_files f where f.batch_id=b.id and f.state in (1,2))
        order by b.id for update skip locked
    )
    update transfer_load_batches b set ready_at='infinity' from exhausted e where b.id=e.id;
    return null;
end
$$;
create trigger transfer_load_progress after update on transfer_load_files
referencing old table as old_files new table as new_files for each statement execute function transfer_load_wake_runs();

-- Park retained history from installations that predate the trigger.
update transfer_load_batches b set ready_at='infinity' where not exists(
    select 1 from transfer_load_files f where f.batch_id=b.id and f.state in (1,2)
);
