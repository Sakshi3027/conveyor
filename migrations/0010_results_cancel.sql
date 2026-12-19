-- what a handler returned. workflow steps read their parents' results
alter table jobs add column result jsonb;
-- set when someone cancels a job that's already running. the worker sees it
-- through a notification (or its next heartbeat) and stops the handler
alter table jobs add column cancel_requested_at timestamptz;
