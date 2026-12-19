-- token buckets shared by every worker. a kind with no row is unlimited.
create table rate_limits (
    kind       text primary key,
    per_second double precision not null check (per_second > 0),
    burst      double precision not null check (burst >= 1),
    tokens     double precision not null,
    updated_at timestamptz not null default clock_timestamp()
);
