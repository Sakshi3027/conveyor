alter table jobs add column priority smallint not null default 0;
alter table jobs add column unique_key text;

-- higher priority first, then oldest due
drop index jobs_ready;
create index jobs_ready on jobs (queue, priority desc, run_at) where state = 'queued';

-- at most one live job per (queue, unique_key). finished jobs don't count, so
-- the same key can run again once the last one is done.
create unique index jobs_unique_live on jobs (queue, unique_key)
    where unique_key is not null and state in ('queued', 'running');
