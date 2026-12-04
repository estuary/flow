-- Banning or deleting a user also deletes their refresh tokens.
-- generate_access_token refuses a disabled user's tokens only while the ban
-- lasts. Deleting them keeps the tokens dead after an unban or a lapsed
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

commit;
