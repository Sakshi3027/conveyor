create type job_state as enum ('queued', 'running', 'succeeded', 'dead', 'cancelled');

create table jobs (
    id           uuid primary key,
    queue        text not null default 'default',
    kind         text not null,
    payload      jsonb not null default '{}',
    state        job_state not null default 'queued',
    attempts     int not null default 0,
    max_attempts int not null default 5 check (max_attempts > 0),
    run_at       timestamptz not null default now(),
    created_at   timestamptz not null default now(),
    updated_at   timestamptz not null default now(),
    finished_at  timestamptz,
    last_error   text
);

-- workers only ever look at queued rows that are due, so keep that index small
create index jobs_ready on jobs (queue, run_at) where state = 'queued';
