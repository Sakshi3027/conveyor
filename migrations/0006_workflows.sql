alter type job_state add value 'blocked';

create table workflows (
    id          uuid primary key,
    name        text not null,
    state       text not null default 'running' check (state in ('running', 'succeeded', 'failed')),
    created_at  timestamptz not null default now(),
    finished_at timestamptz
);

alter table jobs add column workflow_id uuid references workflows (id);
alter table jobs add column step text;
create unique index jobs_workflow_step on jobs (workflow_id, step) where workflow_id is not null;

create table job_deps (
    job_id     uuid not null references jobs (id) on delete cascade,
    depends_on uuid not null references jobs (id) on delete cascade,
    primary key (job_id, depends_on)
);
create index job_deps_parent on job_deps (depends_on);
