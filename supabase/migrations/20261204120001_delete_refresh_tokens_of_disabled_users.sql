-- A banned or deleted user holds no refresh tokens. Banning or deleting a user
-- deletes their tokens, and no new token can be created for them.
-- generate_access_token refuses a disabled user's tokens only while the ban
-- lasts. Holding none keeps the user without tokens after an unban or a lapsed
-- `banned_until`.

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
  delete from public.refresh_tokens where user_id = new.id;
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
-- during a ban would survive it.
create function internal.refuse_refresh_token_of_disabled_user()
returns trigger
language plpgsql
security definer
set search_path to ''
as $$
begin
  if exists (
    select 1 from auth.users u
    where u.id = new.user_id
      and (u.deleted_at is not null or u.banned_until > now())
  ) then
    raise 'cannot create a refresh token for a banned or deleted user';
  end if;
  return new;
end;
$$;

create trigger on_refresh_token_insert
  before insert on public.refresh_tokens
  for each row
  execute function internal.refuse_refresh_token_of_disabled_user();

commit;
