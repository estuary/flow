-- on_user_disabled deletes a user's refresh tokens, and those they created for
-- another account, only when they're banned or deleted after it was created.
-- Users already banned or soft-deleted before then may still have such tokens.
-- Those tokens work again once a ban lapses or is lifted, and a key created
-- for another account works throughout, so delete them once here.

begin;

delete from public.refresh_tokens rt
  using auth.users u
  where (u.id = rt.user_id or u.id = rt.created_by)
    and (u.deleted_at is not null or u.banned_until > now());

commit;
