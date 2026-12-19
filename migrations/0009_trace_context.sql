-- w3c traceparent of whoever enqueued the job, so the worker's span can join
-- the same trace
alter table jobs add column trace_context text;
