-- every claim gets a fresh lease id. a worker can only finish a job while it
-- still holds the lease it was given, so a worker that stalled and lost the job
-- can't come back later and overwrite what the new owner did.
alter table jobs add column lease_id uuid;
alter table jobs add column lease_expires_at timestamptz;

create index jobs_leases on jobs (lease_expires_at) where state = 'running';
