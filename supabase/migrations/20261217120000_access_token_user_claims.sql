-- An access token exchanged from a refresh token carries the same user claims
-- as a sign-in session's token. The auth server signs those from the user's
-- auth.users row: email, phone, app_metadata, user_metadata and is_anonymous.
-- A sign-in token also carries claims of its session (session_id, aal, amr,
-- client_id, scope). An exchange has no session, so it omits them.

begin;

-- generate_access_token refuses a token whose owner or author is banned or
-- deleted. It raises the same message as a bad secret, so the response doesn't
-- reveal account status.
create or replace function public.generate_access_token(refresh_token_id public.flowid, secret text) returns json
    language plpgsql security definer
    as $$
declare
  rt refresh_tokens;
  rt_new_secret text;
  rt_new_hash text;
  access_token text;
  usr record;
begin

  select * into rt from refresh_tokens where
    refresh_tokens.id = refresh_token_id;

  if not found then
    raise 'could not find refresh_token with the given `refresh_token_id`';
  end if;

  if (rt.hash = crypt(secret, rt.hash)) is not true then
    raise 'invalid secret provided';
  end if;

  -- A zero valid_for marks a revoked token.
  if rt.valid_for = interval '0' then
    raise 'refresh_token has been revoked';
  end if;

  if (rt.updated_at + rt.valid_for) < now() then
    raise 'refresh_token has expired.';
  end if;

  -- Backstop for a disabled user's token that escaped or undid revocation
  -- (on_user_disabled). Checks the author too, for service-account keys.
  if exists (
    select 1 from auth.users u
    where u.id in (rt.user_id, rt.created_by)
      and (u.deleted_at is not null or u.banned_until > now())
  ) then
    raise 'invalid secret provided';
  end if;

  select u.email, u.phone, u.raw_app_meta_data, u.raw_user_meta_data, u.is_anonymous
    into usr
    from auth.users u
    where u.id = rt.user_id;

  -- The user claims match those the auth server signs from the same row:
  -- a missing email or phone is an empty string, and metadata is as stored.
  select sign(json_build_object(
    'exp', trunc(extract(epoch from (now() + interval '1 hour'))),
    'iat', trunc(extract(epoch from (now()))),
    'sub', rt.user_id,
    'aud', 'authenticated',
    'role', coalesce(rt.pg_role, 'authenticated'),
    'email', coalesce(usr.email, ''),
    'phone', coalesce(usr.phone, ''),
    'app_metadata', usr.raw_app_meta_data,
    'user_metadata', usr.raw_user_meta_data,
    'is_anonymous', coalesce(usr.is_anonymous, false)
  ), internal.access_token_jwt_secret()) into access_token
  limit 1;

  -- Update only if the token is still as checked above. A concurrent exchange
  -- of the same single-use secret changes its hash, and a concurrent
  -- revocation zeroes its valid_for. Either makes this exchange fail.
  if rt.multi_use = false then
    rt_new_secret = gen_random_uuid();
    rt_new_hash = crypt(rt_new_secret, gen_salt('bf'));
    update refresh_tokens
      set
        hash = rt_new_hash,
        uses = (uses + 1),
        updated_at = clock_timestamp()
      where refresh_tokens.id = rt.id
        and refresh_tokens.hash = rt.hash
        and refresh_tokens.valid_for <> interval '0';

    if not found then
      raise 'refresh_token is no longer valid';
    end if;
  else
    -- re-set the updated_at timer so the token's validity is refreshed
    update refresh_tokens
      set
        uses = (uses + 1),
        updated_at = clock_timestamp()
      where refresh_tokens.id = rt.id
        and refresh_tokens.valid_for <> interval '0';

    if not found then
      raise 'refresh_token has been revoked';
    end if;
  end if;

  if rt_new_secret is null then
    return json_build_object(
      'access_token', access_token
    );
  else
    return json_build_object(
      'access_token', access_token,
      'refresh_token', json_build_object(
        'id', rt.id,
        'secret', rt_new_secret
        )
    );
  end if;
end
$$;

commit;
