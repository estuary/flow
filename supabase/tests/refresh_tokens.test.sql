create function tests.test_create_refresh_token()
returns setof text as $$
declare
  response json;
begin
  delete from refresh_tokens;

  -- Drop priviledge to `authenticated` and authorize as Alice.
  perform set_authenticated_context('11111111-1111-1111-1111-111111111111');

  select create_refresh_token(false, '1 day', 'test detail') into response;

  return query select results_eq(
    $i$ select multi_use, valid_for, detail, uses, user_id from refresh_tokens $i$,
    $i$ values (false, interval '1 day', 'test detail', 0, '11111111-1111-1111-1111-111111111111'::uuid) $i$,
    'initial refresh_token created'
  );

  return query select ok(response::jsonb ? 'id', 'refresh_token response has id');
  return query select ok(response::jsonb ? 'secret', 'refresh_token response has secret');
end;
$$ language plpgsql;


create function tests.test_generate_access_token()
returns setof text as $$
declare
  rt refresh_tokens;
  new_rt refresh_tokens;
  rt_response jsonb;
  response json;
begin
  delete from refresh_tokens;

  -- Drop priviledge to `authenticated` and authorize as Alice.
  perform set_authenticated_context('11111111-1111-1111-1111-111111111111');

  select create_refresh_token(true, '1 day', 'test detail') into rt_response;

  set role postgres;
  select * into rt from refresh_tokens;

  -- Drop priviledge to `authenticated` and authorize as Alice.
  perform set_authenticated_context('11111111-1111-1111-1111-111111111111');

  -- Multi-use refresh_token used for this one, so expect only an access_token
  -- in response. Expect an update to `updated_at` and `uses` of the
  -- refresh_token
  select generate_access_token((rt_response->>'id')::flowid, rt_response->>'secret') into response;

  return query select ok(response::jsonb ? 'access_token', 'generate_access_token response has access_token');
  return query select ok(not (response::jsonb ? 'refresh_token'), 'generate_access_token response does not have refresh_token (multi-use)');

  set role postgres;

  -- The access token carries the claims a sign-in session takes from Alice's
  -- auth.users row, and none of a session's own claims.
  return query select is(
    (select v.payload::jsonb - 'iat' - 'exp'
      from verify(response->>'access_token', internal.access_token_jwt_secret()) v
      where v.valid),
    '{
      "sub": "11111111-1111-1111-1111-111111111111",
      "aud": "authenticated",
      "role": "authenticated",
      "email": "alice@example.com",
      "phone": "",
      "app_metadata": null,
      "user_metadata": null,
      "is_anonymous": false
    }'::jsonb,
    'access token carries the user claims'
  );

  select * into new_rt from refresh_tokens;
  return query select is(new_rt.uses, 1, 'refresh_tokens uses bumped');
  return query select is(new_rt.hash, rt.hash, 'refresh_token hash unchanged (multi-use)');
  return query select ok(rt.updated_at < (select updated_at from refresh_tokens), 'refresh_tokens updated_at bumped');

  -- Drop priviledge to `authenticated` and authorize as Alice.
  perform set_authenticated_context('11111111-1111-1111-1111-111111111111');

  -- Single-use refresh_token used for this one, so expect an access_token
  -- and a new refresh_token secret in response. Expect an update to `updated_at` and `uses` of the
  -- refresh_token
  set role postgres;
  update refresh_tokens set multi_use = false;
  perform set_authenticated_context('11111111-1111-1111-1111-111111111111');

  select generate_access_token((rt_response->>'id')::flowid, rt_response->>'secret') into response;

  return query select ok(response::jsonb ? 'access_token', 'generate_access_token response has access_token');
  return query select ok(response::jsonb ? 'refresh_token', 'generate_access_token response has refresh_token');
  return query select ok(response::jsonb->'refresh_token' ? 'id', 'generate_access_token response has refresh_token.id');
  return query select ok(response::jsonb->'refresh_token' ? 'secret', 'generate_access_token response has refresh_token.id');

  set role postgres;
  select * into new_rt from refresh_tokens;

  return query select is(new_rt.uses, 2, 'refresh_tokens uses bumped');
  return query select isnt(new_rt.hash, rt.hash, 'refresh_token hash changed');
  return query select ok(rt.updated_at < (select updated_at from refresh_tokens), 'refresh_tokens updated_at bumped');
end;
$$ language plpgsql;

-- This redeems the secret twice in sequence. pgTAP runs in one session, so it
-- can't cover two concurrent redemptions, which generate_access_token's
-- conditional update prevents.
create function tests.test_single_use_secret_cannot_be_redeemed_twice()
returns setof text as $$
declare
  rt_response jsonb;
  mint text;
begin
  delete from refresh_tokens;

  perform set_authenticated_context('11111111-1111-1111-1111-111111111111');
  select create_refresh_token(false, '1 day', 'test') into rt_response;
  mint := format('select generate_access_token(%L, %L)',
    rt_response->>'id', rt_response->>'secret');

  return query select lives_ok(mint, 'a single-use secret can be redeemed once');
  return query select throws_like(mint, 'invalid secret provided',
    'a single-use secret cannot be redeemed twice');
end;
$$ language plpgsql;

create function tests.test_generate_access_token_errors()
returns setof text as $$
declare
  rt refresh_tokens;
  rt_response jsonb;
begin
  delete from refresh_tokens;

  -- Drop priviledge to `authenticated` and authorize as Alice.
  perform set_authenticated_context('11111111-1111-1111-1111-111111111111');

  select create_refresh_token(true, '1 day', 'test detail') into rt_response;

  set role postgres;
  select * into rt from refresh_tokens;

  -- Drop priviledge to `authenticated` and authorize as Alice.
  perform set_authenticated_context('11111111-1111-1111-1111-111111111111');

  -- wrong id provided
  prepare wrong_id as select generate_access_token('00:00:00:00:00:00:00:00'::flowid, 'test');
  return query select throws_like('wrong_id', 'could not find refresh_token with the given `refresh_token_id`');

  -- wrong secret provided
  prepare wrong_secret as select generate_access_token($1, 'test');
  return query select throws_like('EXECUTE wrong_secret(''' || rt.id || ''')', 'invalid secret provided');

  -- wrong secret provided
  set role postgres;
  update refresh_tokens set updated_at = now() - (interval '1 day 1 second');

  -- Drop priviledge to `authenticated` and authorize as Alice.
  perform set_authenticated_context('11111111-1111-1111-1111-111111111111');
  prepare expired as select generate_access_token($1, $2);
  return query select throws_like('EXECUTE expired(''' || rt.id || ''', ''' || (rt_response->>'secret') || ''')', 'refresh_token has expired.');

  -- Revoked, as revokeApiKey and revokeRefreshToken do. The token was last
  -- updated at now(), so the expiry check alone would let it through.
  set role postgres;
  update refresh_tokens set updated_at = now(), valid_for = interval '0';

  perform set_authenticated_context('11111111-1111-1111-1111-111111111111');
  return query select throws_like('EXECUTE expired(''' || rt.id || ''', ''' || (rt_response->>'secret') || ''')', 'refresh_token has been revoked');

end;
$$ language plpgsql;

-- The GraphQL createRefreshToken/revokeRefreshToken mutations already reject a
-- service-account caller (verify_not_service_account), but the same table is
-- reachable through the SECURITY DEFINER create_refresh_token RPC over
-- PostgREST. Without this guard a service account could mint itself a fresh
-- refresh token there, escaping the admin-only createApiKey flow and the
-- admin-chosen expiry. Guard fires before the function's insert, so the test
-- stays within pgTAP's rolled-back transaction.
create function tests.test_service_account_cannot_self_mint_refresh_token()
returns setof text as $$
declare
  sa_user_id uuid := 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';
begin
  -- Seed a service-account identity: an auth.users row and its
  -- internal.service_accounts anchor, minted by Alice.
  set role postgres;
  insert into auth.users (id, email) values (sa_user_id, 'sa-bot@example.test');
  insert into internal.service_accounts (user_id, catalog_name, created_by)
    values (sa_user_id, 'aliceCo/ci-bot', '11111111-1111-1111-1111-111111111111');

  -- Authorize as the service account and attempt to self-mint.
  perform set_authenticated_context(sa_user_id);
  prepare sa_self_mint as select create_refresh_token(true, '1 day', 'self mint');
  return query select throws_like(
    'sa_self_mint',
    '%service accounts cannot mint their own refresh tokens%',
    'a service account cannot self-mint a refresh token via create_refresh_token'
  );
  deallocate sa_self_mint;
end;
$$ language plpgsql;

-- generate_access_token must refuse a disabled user's refresh token. Banning
-- a user normally revokes their tokens (on_user_disabled), so each ban here
-- skips triggers to leave the token valid.
create function tests.test_generate_access_token_refuses_disabled_users()
returns setof text as $$
declare
  alice_id uuid := '11111111-1111-1111-1111-111111111111';
  rt_response jsonb;
  mint text;
begin
  delete from refresh_tokens;

  perform set_authenticated_context(alice_id);
  select create_refresh_token(true, '365 days', 'test') into rt_response;
  mint := 'select generate_access_token(''' || (rt_response->>'id') || ''', '''
    || (rt_response->>'secret') || ''')';

  set role postgres;
  set local session_replication_role = replica;
  update auth.users set banned_until = now() + interval '1 day' where id = alice_id;
  set local session_replication_role = origin;
  return query select throws_like(mint, 'invalid secret provided',
    'a banned user cannot mint an access token');

  update auth.users set banned_until = now() - interval '1 second' where id = alice_id;
  return query select lives_ok(mint, 'a user whose ban has lapsed can mint again');

  set local session_replication_role = replica;
  update auth.users set deleted_at = now() where id = alice_id;
  set local session_replication_role = origin;
  return query select throws_like(mint, 'invalid secret provided',
    'a deleted user cannot mint an access token');
end;
$$ language plpgsql;

create function tests.test_generate_access_token_refuses_keys_of_disabled_authors()
returns setof text as $$
declare
  alice_id uuid := '11111111-1111-1111-1111-111111111111';
  bob_id uuid := '22222222-2222-2222-2222-222222222222';
  key_id flowid;
  mint text;
begin
  delete from refresh_tokens;

  -- Alice stands in for an active service account, and Bob authored its key.
  -- Skipping triggers keeps the key valid across Bob's ban.
  set role postgres;
  set local session_replication_role = replica;
  insert into refresh_tokens (user_id, created_by, multi_use, valid_for, hash)
    values (alice_id, bob_id, true, '1 day', crypt('secret', gen_salt('bf')))
    returning id into key_id;
  update auth.users set banned_until = now() + interval '1 day' where id = bob_id;
  set local session_replication_role = origin;

  mint := format('select generate_access_token(%L, %L)', key_id, 'secret');
  return query select throws_like(mint, 'invalid secret provided',
    'a key authored by a banned user cannot mint an access token');

  update auth.users set banned_until = now() - interval '1 second' where id = bob_id;
  return query select lives_ok(mint,
    'a key whose author''s ban has lapsed can mint again');

  set local session_replication_role = replica;
  update auth.users set deleted_at = now() where id = bob_id;
  set local session_replication_role = origin;
  return query select throws_like(mint, 'invalid secret provided',
    'a key authored by a deleted user cannot mint an access token');
end;
$$ language plpgsql;

create function tests.test_disabled_user_cannot_create_refresh_token()
returns setof text as $$
declare
  alice_id uuid := '11111111-1111-1111-1111-111111111111';
  bob_id uuid := '22222222-2222-2222-2222-222222222222';
  carol_id uuid := '33333333-3333-3333-3333-333333333333';
  dave_id uuid := '44444444-4444-4444-4444-444444444444';
begin
  -- Bob is banned, Carol's ban has lapsed, and Dave is deleted.
  set role postgres;
  update auth.users set banned_until = now() + interval '1 day' where id = bob_id;
  update auth.users set banned_until = now() - interval '1 second' where id = carol_id;
  update auth.users set deleted_at = now() where id = dave_id;

  perform set_authenticated_context(bob_id);
  return query select throws_like(
    $i$ select create_refresh_token(true, '365 days', 'banned') $i$,
    'cannot create a refresh token for or by a banned or deleted user',
    'a banned user cannot create a refresh token'
  );

  perform set_authenticated_context(carol_id);
  return query select lives_ok(
    $i$ select create_refresh_token(true, '365 days', 'lapsed') $i$,
    'a user whose ban has lapsed can create a refresh token'
  );

  perform set_authenticated_context(dave_id);
  return query select throws_like(
    $i$ select create_refresh_token(true, '365 days', 'deleted') $i$,
    'cannot create a refresh token for or by a banned or deleted user',
    'a deleted user cannot create a refresh token'
  );

  -- A service-account key is owned by the service account and authored by an
  -- admin (`created_by`). Alice stands in for an active service account.
  set role postgres;
  return query select throws_like(
    format($i$ insert into refresh_tokens (user_id, created_by, multi_use, valid_for, hash)
      values (%L, %L, true, '1 day', 'x') $i$, alice_id, bob_id),
    'cannot create a refresh token for or by a banned or deleted user',
    'a banned user cannot create a refresh token for another account'
  );
  return query select lives_ok(
    format($i$ insert into refresh_tokens (user_id, created_by, multi_use, valid_for, hash)
      values (%L, %L, true, '1 day', 'x') $i$, alice_id, carol_id),
    'a user whose ban has lapsed can create a refresh token for another account'
  );
end;
$$ language plpgsql;

create function tests.test_disabling_user_revokes_refresh_tokens()
returns setof text as $$
declare
  alice_id uuid := '11111111-1111-1111-1111-111111111111';
  bob_id uuid := '22222222-2222-2222-2222-222222222222';
  carol_id uuid := '33333333-3333-3333-3333-333333333333';
  bob_response jsonb;
  bob_mint text;
begin
  delete from refresh_tokens;

  perform set_authenticated_context(alice_id);
  perform create_refresh_token(true, '1 day', 'alice');
  perform set_authenticated_context(bob_id);
  select create_refresh_token(true, '1 day', 'bob') into bob_response;
  perform set_authenticated_context(carol_id);
  perform create_refresh_token(true, '1 day', 'carol');
  bob_mint := format('select generate_access_token(%L, %L)',
    bob_response->>'id', bob_response->>'secret');

  set role postgres;
  update auth.users set email = email, banned_until = banned_until, deleted_at = deleted_at where id = alice_id;
  update auth.users set banned_until = now() - interval '1 day' where id = alice_id;
  return query select results_eq(
    $i$ select detail, valid_for = interval '0' from refresh_tokens order by detail $i$,
    $i$ values ('alice', false), ('bob', false), ('carol', false) $i$,
    'an unrelated update or a past banned_until keeps refresh tokens valid'
  );

  update auth.users set banned_until = now() + interval '1 day' where id = bob_id;
  update auth.users set deleted_at = now() where id = carol_id;
  return query select results_eq(
    $i$ select detail, valid_for = interval '0' from refresh_tokens order by detail $i$,
    $i$ values ('alice', false), ('bob', true), ('carol', true) $i$,
    'banning or deleting a user revokes only their refresh tokens, and keeps the rows'
  );

  update auth.users set banned_until = null where id = bob_id;
  return query select throws_like(bob_mint, 'refresh_token has been revoked',
    'a revoked token stays unusable after the ban is lifted');
end;
$$ language plpgsql;

-- A service-account key is owned by the service account and records its
-- author in `created_by`. Disabling the author revokes the key.
create function tests.test_disabling_user_revokes_service_account_keys_they_created()
returns setof text as $$
declare
  alice_id uuid := '11111111-1111-1111-1111-111111111111';
  bob_id uuid := '22222222-2222-2222-2222-222222222222';
  carol_id uuid := '33333333-3333-3333-3333-333333333333';
begin
  delete from refresh_tokens;

  -- Alice stands in for the service account. She also holds her own token.
  set role postgres;
  -- The keys were last used a day ago, which revocation must preserve.
  insert into refresh_tokens (user_id, created_by, multi_use, valid_for, hash, detail, uses, updated_at) values
    (alice_id, null, true, '1 day', 'x', 'alice', 0, now()),
    (alice_id, bob_id, true, '7 days', 'x', 'key-by-bob', 3, now() - interval '1 day'),
    (alice_id, carol_id, true, '7 days', 'x', 'key-by-carol', 3, now() - interval '1 day');

  update auth.users set banned_until = now() - interval '1 day' where id = bob_id;
  return query select results_eq(
    $i$ select detail, valid_for = interval '0' from refresh_tokens order by detail $i$,
    $i$ values ('alice', false), ('key-by-bob', false), ('key-by-carol', false) $i$,
    'a past banned_until keeps the keys a user created valid'
  );

  update auth.users set banned_until = now() + interval '1 day' where id = bob_id;
  update auth.users set deleted_at = now() where id = carol_id;
  return query select results_eq(
    $i$ select detail, valid_for = interval '0', uses, updated_at = now() - interval '1 day'
        from refresh_tokens order by detail $i$,
    $i$ values ('alice', false, 0, false), ('key-by-bob', true, 3, true), ('key-by-carol', true, 3, true) $i$,
    'banning or deleting a user revokes the keys they created, keeping their usage'
  );
end;
$$ language plpgsql;

create function tests.test_revoked_refresh_token_cannot_be_restored()
returns setof text as $$
declare
  alice_id uuid := '11111111-1111-1111-1111-111111111111';
begin
  delete from refresh_tokens;

  perform set_authenticated_context(alice_id);
  perform create_refresh_token(true, '1 day', 'alice');

  -- A token's owner can neither update nor delete it over PostgREST.
  return query select throws_ok(
    $i$ update refresh_tokens set detail = 'renamed' $i$,
    '42501', null,
    'an owner cannot update a token''s detail'
  );
  return query select throws_ok(
    $i$ update refresh_tokens set valid_for = '1 year' $i$,
    '42501', null,
    'an owner cannot update a token''s valid_for'
  );
  return query select throws_ok(
    $i$ update refresh_tokens set multi_use = false $i$,
    '42501', null,
    'an owner cannot update a token''s multi_use'
  );
  return query select throws_ok(
    $i$ delete from refresh_tokens $i$,
    '42501', null,
    'an owner cannot delete a token'
  );

  -- Roles that can still update the table can't restore a revoked token.
  set role postgres;
  return query select lives_ok(
    $i$ update refresh_tokens set valid_for = '2 days' $i$,
    'a token that isn''t revoked can still have its valid_for changed'
  );
  return query select lives_ok(
    $i$ update refresh_tokens set valid_for = interval '0' $i$,
    'a token can be revoked'
  );
  return query select lives_ok(
    $i$ update refresh_tokens set valid_for = interval '0' $i$,
    'a revoked token can be revoked again'
  );
  return query select throws_like(
    $i$ update refresh_tokens set valid_for = '1 year' $i$,
    'cannot restore a revoked refresh token',
    'a revoked token cannot be restored'
  );
end;
$$ language plpgsql;
