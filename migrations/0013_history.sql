-- finished jobs move here after a while so the live table stays small (claims
-- and the partial indexes only ever see jobs that matter). it's partitioned by
-- month on finished_at, so retention is "drop the old partition": instant, no
-- giant delete, no vacuum debt.
--
-- same columns in the same order as jobs, so archiving can `insert ... select *`.
-- a migration that adds a column to jobs has to add it here too.
create table jobs_history (like jobs including defaults) partition by range (finished_at);
create table jobs_history_default partition of jobs_history default;
create index jobs_history_id on jobs_history (id);
create index jobs_history_workflow on jobs_history (workflow_id) where workflow_id is not null;
