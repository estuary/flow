-- A banned or deleted user must not keep API access through Estuary refresh
-- tokens. Banning in GoTrue (auth.users.banned_until) blocks sign-in and revokes
-- Supabase sessions, but public.refresh_tokens are ours and GoTrue doesn't
-- touch them.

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

  select sign(json_build_object(
    'exp', trunc(extract(epoch from (now() + interval '1 hour'))),
    'iat', trunc(extract(epoch from (now()))),
    'sub', rt.user_id,
    'aud', 'authenticated',
    'role', coalesce(rt.pg_role, 'authenticated')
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
