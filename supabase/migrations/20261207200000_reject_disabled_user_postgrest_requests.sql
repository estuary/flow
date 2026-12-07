-- PostgREST checks a JWT's signature and expiry, but not whether its user is
-- banned or deleted. Such a user's access tokens stay usable until they
-- expire, so PostgREST runs this check before every request.

begin;

-- PostgREST calls the pre-request function as the request's role, with its JWT
-- claims set. It lives in `public` because every role PostgREST assumes can use
-- that schema; that also exposes it as an RPC, which only checks the caller.
-- An anonymous request has no `auth.uid()` and passes.
create function public.reject_disabled_user_requests()
returns void
language plpgsql
security definer
set search_path to ''
as $$
begin
  if exists (
    select 1 from auth.users u
    where u.id = auth.uid()
      and (u.deleted_at is not null or u.banned_until > now())
  ) then
    -- PostgREST maps SQLSTATE PTxyz to HTTP status xyz.
    raise sqlstate 'PT401' using message = 'invalid, expired, or unknown credential';
  end if;
end;
$$;

-- Role settings are shared by every database in the cluster, so only the
-- primary `postgres` database sets this, not each `#[sqlx::test]` database.
do $$
begin
    if current_database() = 'postgres' then
        alter role authenticator set pgrst.db_pre_request = 'public.reject_disabled_user_requests';
    end if;
end
$$;

notify pgrst, 'reload config';

commit;
