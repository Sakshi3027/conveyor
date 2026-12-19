alter table jobs add column locked_by text;
alter table jobs add column started_at timestamptz;
