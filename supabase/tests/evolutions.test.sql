create function tests.test_retired_evolutions()
returns setof text as $$
declare
  test_user_id uuid := '11111111-1111-1111-1111-111111111111';
  test_draft_id flowid;
  evolution_id flowid;
begin
  -- A table-level check alone would miss column-level INSERT grants.
  return query select ok(
    not has_any_column_privilege('authenticated', 'public.evolutions', 'SELECT, INSERT')
    and not has_any_column_privilege('anon', 'public.evolutions', 'SELECT, INSERT'),
    'clients cannot submit or poll manual evolutions'
  );

  insert into drafts (user_id) values (test_user_id) returning id into test_draft_id;
  insert into evolutions (draft_id, user_id, collections)
    values (test_draft_id, test_user_id, '[]') returning id into evolution_id;

  return query select ok(
    not exists (select 1 from internal.tasks where task_id = evolution_id),
    'even a privileged insert queues no evolution task'
  );
end;
$$ language plpgsql;
