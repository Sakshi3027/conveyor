-- tables for the demo handlers that show exactly-once side effects. nothing in
-- the queue itself uses them.
create table demo_accounts (
    name  text primary key,
    cents bigint not null default 0
);

-- one row per applied effect. the safe handler writes it in the same
-- transaction that completes the job; the naive one doesn't
create table demo_effects (
    id      bigserial primary key,
    job_id  uuid not null,
    handler text not null,
    cents   bigint not null,
    at      timestamptz not null default now()
);
create index demo_effects_job on demo_effects (job_id);
