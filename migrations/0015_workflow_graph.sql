-- the shape of the workflow as it was submitted: step -> steps it waits on.
-- job_deps goes away with the jobs when they're archived; this stays so the
-- ui can still draw old workflows.
alter table workflows add column graph jsonb not null default '{}';
