-- Users and grants across several tenants, for tests of which user grants a
-- caller may list.
--
--   * alice administers acmeCo/. The acmeCo/ -> sharedCo/ role grant extends
--     her administration to sharedCo/, as her `admin` grant carries `Delegate`.
--   * bob reads acmeCo/ and administers bobCo/.
--   * carol writes acmeCo/team/ and reads otherCo/, administering nothing.
--   * dave has no email, and erin is sharedCo/'s own administrator.
--
-- Grant ids are fixed so that listings, which order by id, are deterministic.
do $$
declare
  alice_uid uuid := '11111111-1111-1111-1111-111111111111';
  bob_uid uuid := '22222222-2222-2222-2222-222222222222';
  carol_uid uuid := '33333333-3333-3333-3333-333333333333';
  dave_uid uuid := '44444444-4444-4444-4444-444444444444';
  erin_uid uuid := '55555555-5555-5555-5555-555555555555';
begin

  insert into auth.users (id, email, raw_user_meta_data) values
    (alice_uid, 'alice@example.com', '{"full_name": "Alice Example", "picture": "https://example.com/alice.png"}'),
    (bob_uid, 'bob@example.com', '{}'),
    (carol_uid, 'carol@example.com', '{"name": "Carol Example"}'),
    (dave_uid, null, '{}'),
    (erin_uid, 'erin@example.com', '{}')
  ;

  insert into public.user_grants (id, user_id, object_role, capability, detail) values
    ('0000000000000101', alice_uid, 'acmeCo/', 'admin', 'tenant creator'),
    ('0000000000000102', bob_uid, 'acmeCo/', 'read', null),
    ('0000000000000103', carol_uid, 'acmeCo/team/', 'write', null),
    ('0000000000000104', bob_uid, 'bobCo/', 'admin', null),
    ('0000000000000105', dave_uid, 'otherCo/', 'read', null),
    ('0000000000000106', erin_uid, 'sharedCo/', 'admin', null),
    ('0000000000000107', carol_uid, 'otherCo/', 'read', null)
  ;

  insert into public.role_grants (subject_role, object_role, capability) values
    ('acmeCo/', 'sharedCo/', 'admin')
  ;

end
$$;
