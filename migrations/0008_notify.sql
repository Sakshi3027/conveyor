-- wake idle workers as soon as something becomes runnable instead of making
-- them wait for the next poll. the payload is the queue name.
create function notify_job_ready() returns trigger language plpgsql as $$
begin
    if new.state = 'queued' and new.run_at <= now() then
        perform pg_notify('conveyor_ready', new.queue);
    end if;
    return null;
end $$;

create trigger job_ready_notify
    after insert or update of state on jobs
    for each row execute function notify_job_ready();
