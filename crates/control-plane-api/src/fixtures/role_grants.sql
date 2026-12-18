-- Role grants across several tenants, for tests of which role grants a caller
-- may list.
--
--   * alice administers acmeCo/ and bob administers bobCo/.
--   * carol reads acmeCo/, administering nothing.
--   * acmeCo/ shares into bobCo/shared/, so that grant has alice's tenant as
--     its subject and bob's as its object.
--   * otherCo/ is administered by no one here.
--
-- Grant ids are fixed so that listings, which order by id, are deterministic.
do $$
declare
  alice_uid uuid := '11111111-1111-1111-1111-111111111111';
  bob_uid uuid := '22222222-2222-2222-2222-222222222222';
  carol_uid uuid := '33333333-3333-3333-3333-333333333333';
begin

  insert into auth.users (id, email) values
    (alice_uid, 'alice@example.com'),
    (bob_uid, 'bob@example.com'),
    (carol_uid, 'carol@example.com')
  ;

  insert into public.user_grants (user_id, object_role, capability) values
    (alice_uid, 'acmeCo/', 'admin'),
    (bob_uid, 'bobCo/', 'admin'),
    (carol_uid, 'acmeCo/', 'read')
  ;

  insert into public.role_grants (id, subject_role, object_role, capability, detail) values
    ('0000000000000201', 'acmeCo/', 'acmeCo/', 'write', 'tenant self-grant'),
    ('0000000000000202', 'acmeCo/', 'ops/dp/public/', 'read', null),
    ('0000000000000203', 'acmeCo/', 'bobCo/shared/', 'read', null),
    ('0000000000000204', 'bobCo/', 'bobCo/', 'write', null),
    ('0000000000000205', 'otherCo/', 'otherCo/', 'write', null),
    ('0000000000000206', 'acmeCo/team/', 'acmeCo/data/', 'read', null),
    ('0000000000000207', 'estuary_support/', 'acmeCo/', 'admin', null)
  ;

end
$$;
