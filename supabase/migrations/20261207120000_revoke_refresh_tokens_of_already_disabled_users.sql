-- on_user_disabled revokes a user's refresh tokens, and those they created for
-- another account, only when they're banned or deleted after it was created.
-- Users already banned or soft-deleted before then may still have such tokens.
-- Those tokens work again once a ban lapses or is lifted, and a key created
-- for another account works throughout, so revoke them once here.

begin;

update public.refresh_tokens rt
  set valid_for = interval '0'
  from auth.users u
  where (u.id = rt.user_id or u.id = rt.created_by)
    and (u.deleted_at is not null or u.banned_until > now())
    and rt.valid_for <> interval '0';

commit;
