-- A banned or deleted user holds no refresh tokens. Banning or deleting a user
-- deletes their tokens, and no new token can be created for or by them.
-- generate_access_token refuses a disabled user's tokens only while the ban
-- lasts. Holding none keeps the user without tokens after an unban or a lapsed
-- `banned_until`.
--
-- The tokens a user created for another account (`created_by`, as for a
-- service-account key) are deleted too. The other account isn't banned, so
-- nothing else would stop the disabled user from using a key they created.

begin;

-- GoTrue may list every column when it saves a user, so `update of` alone
-- would fire on unrelated saves. The WHEN clause limits the delete to banned
-- or deleted users.
create function internal.delete_refresh_tokens_of_disabled_user()
returns trigger
language plpgsql
security definer
set search_path to ''
as $$
begin
  delete from public.refresh_tokens where user_id = new.id or created_by = new.id;
  return null;
end;
$$;

create trigger on_user_disabled
  after update of banned_until, deleted_at on auth.users
  for each row
  when (new.banned_until > now() or new.deleted_at is not null)
  execute function internal.delete_refresh_tokens_of_disabled_user();

-- A disabled user may still hold an unexpired access token, and every creation
-- path (the create_refresh_token RPC, GraphQL, OAuth, service-account keys)
-- inserts into public.refresh_tokens. Without this guard, a token created
-- during a ban would survive it. A service-account key is owned by the service
-- account and records its author in `created_by`, so both are checked.
create function internal.refuse_refresh_token_of_disabled_user()
returns trigger
language plpgsql
security definer
set search_path to ''
as $$
begin
  -- Lock the owner's and author's rows until this insert commits
  -- so a concurrent ban waits for the insert to commit. This prevents
  -- a race between the token insert and the ban check, which happens in
  -- separate transactions.
  perform 1 from auth.users u
    where u.id in (new.user_id, new.created_by)
    for share;

  if exists (
    select 1 from auth.users u
    where u.id in (new.user_id, new.created_by)
      and (u.deleted_at is not null or u.banned_until > now())
  ) then
    raise 'cannot create a refresh token for or by a banned or deleted user';
  end if;
  return new;
end;
$$;

create trigger on_refresh_token_insert
  before insert on public.refresh_tokens
  for each row
  execute function internal.refuse_refresh_token_of_disabled_user();

commit;
