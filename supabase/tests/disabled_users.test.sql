create function tests.test_reject_disabled_user_requests()
returns setof text as $$
declare
  alice_id uuid := '11111111-1111-1111-1111-111111111111';
  bob_id uuid := '22222222-2222-2222-2222-222222222222';
  carol_id uuid := '33333333-3333-3333-3333-333333333333';
  dave_id uuid := '44444444-4444-4444-4444-444444444444';
begin
  -- Alice is active. Bob is banned, Carol's ban has lapsed, and Dave is deleted.
  set role postgres;
  update auth.users set banned_until = now() + interval '1 day' where id = bob_id;
  update auth.users set banned_until = now() - interval '1 day' where id = carol_id;
  update auth.users set deleted_at = now() where id = dave_id;

  prepare check_request as select public.reject_disabled_user_requests();

  perform set_authenticated_context(alice_id);
  return query select lives_ok('check_request', 'an active user passes');

  perform set_authenticated_context(bob_id);
  return query select throws_ok('check_request', 'PT401', 'invalid, expired, or unknown credential',
    'a banned user is refused');

  perform set_authenticated_context(carol_id);
  return query select lives_ok('check_request', 'a user whose ban has lapsed passes');

  perform set_authenticated_context(dave_id);
  return query select throws_ok('check_request', 'PT401', 'invalid, expired, or unknown credential',
    'a deleted user is refused');

  set role postgres;
  set session request.jwt.claim.sub to '';
  set role anon;
  return query select lives_ok('check_request', 'an anonymous request passes');

  set role postgres;
  deallocate check_request;

  return query select ok(
    exists (
      select 1 from pg_db_role_setting s join pg_roles r on r.oid = s.setrole
      where r.rolname = 'authenticator'
        and 'pgrst.db_pre_request=public.reject_disabled_user_requests' = any(s.setconfig)
    ),
    'PostgREST runs the check before every request'
  );
end;
$$ language plpgsql;
