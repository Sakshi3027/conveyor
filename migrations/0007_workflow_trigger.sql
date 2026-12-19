-- moves a workflow forward whenever one of its steps changes state. doing it in
-- a trigger means every path that finishes a job (worker, reaper, api) gets it
-- for free, inside the same transaction as the state change.
create function workflow_step_changed() returns trigger language plpgsql as $$
declare
    open_steps int;
    bad_steps  int;
begin
    -- two parents of the same step can finish at the same moment. without this
    -- lock each transaction would see the other parent as still running, both
    -- would decide "not ready yet", and the child would stay blocked forever.
    -- locking the workflow row makes them take turns, and read committed gives
    -- the second one a fresh snapshot that includes the first one's commit.
    perform 1 from workflows where id = new.workflow_id for update;

    if new.state = 'succeeded' then
        update jobs c set state = 'queued', run_at = now(), updated_at = now()
        where c.state = 'blocked'
          and c.id in (select job_id from job_deps where depends_on = new.id)
          and not exists (
              select 1 from job_deps d join jobs p on p.id = d.depends_on
              where d.job_id = c.id and p.state <> 'succeeded'
          );

    elsif new.state in ('dead', 'cancelled') then
        -- children can never run now. cancelling them fires this trigger again
        -- for each child, so the whole subtree below goes too.
        update jobs c set state = 'cancelled', finished_at = now(), updated_at = now(),
                          last_error = 'upstream step ' || coalesce(new.step, new.id::text) || ' did not succeed'
        where c.state = 'blocked'
          and c.id in (select job_id from job_deps where depends_on = new.id);

    elsif new.state = 'queued' and old.state = 'dead' then
        -- a dead step was retried by hand: bring back what we cancelled because of it
        update jobs c set state = 'blocked', finished_at = null, last_error = null, updated_at = now()
        where c.state = 'cancelled'
          and c.id in (
              with recursive below as (
                  select job_id from job_deps where depends_on = new.id
                  union
                  select d.job_id from job_deps d join below b on d.depends_on = b.job_id
              )
              select job_id from below
          );
        update workflows set state = 'running', finished_at = null where id = new.workflow_id;
        return new;
    end if;

    select count(*) filter (where state in ('queued', 'running', 'blocked')),
           count(*) filter (where state in ('dead', 'cancelled'))
      into open_steps, bad_steps
      from jobs where workflow_id = new.workflow_id;

    if open_steps = 0 then
        update workflows
           set state = case when bad_steps = 0 then 'succeeded' else 'failed' end,
               finished_at = now()
         where id = new.workflow_id and state = 'running';
    end if;
    return new;
end $$;

create trigger workflow_progress
    after update of state on jobs
    for each row
    when (new.workflow_id is not null and old.state is distinct from new.state)
    execute function workflow_step_changed();
