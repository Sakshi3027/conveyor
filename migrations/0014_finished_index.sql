-- the archiver looks for old finished jobs. without this it scanned every
-- row in the table to find none (seen at 4s on a 50k backlog)
create index jobs_finished on jobs (finished_at) where state in ('succeeded', 'dead', 'cancelled');
