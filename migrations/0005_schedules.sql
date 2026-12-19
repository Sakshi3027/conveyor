create table schedules (
    name         text primary key,
    cron         text not null,
    kind         text not null,
    queue        text not null default 'default',
    payload      jsonb not null default '{}',
    next_run_at  timestamptz not null,
    last_run_at  timestamptz,
    created_at   timestamptz not null default now()
);

create index schedules_due on schedules (next_run_at);
