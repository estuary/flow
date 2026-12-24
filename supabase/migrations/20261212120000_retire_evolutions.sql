begin;

-- Keep evolution records until their drafts expire. The client can no
-- longer request a manual evolution or poll its status.
revoke all on public.evolutions from authenticated, anon;
drop policy "Users can access only their initiated evolution operations" on public.evolutions;
drop policy "Users can insert evolutions from permitted drafts" on public.evolutions;

drop trigger create_evolution_task on public.evolutions;
drop trigger evolutions_agent_notifications on public.evolutions;
drop function internal.create_evolution_task();
drop index public.evolutions_queued;

-- Type 5 has no executor. Tasks can outlive their originating drafts.
delete from internal.tasks where task_type = 5;

commit;
