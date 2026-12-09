-- A refresh token is revoked by setting its `valid_for` to zero (revokeApiKey,
-- revokeRefreshToken, on_user_disabled). Revocation must stick, or a token's
-- owner could restore it over PostgREST and use it after a ban ends.

begin;

-- No client manages refresh tokens over PostgREST. flowctl and the dashboard
-- go through create_refresh_token and the GraphQL mutations. Without UPDATE,
-- an owner can't restore a revoked token. Without DELETE, they can't erase a
-- revoked token's audit trail. Revoking at the table level also covers the
-- column grants.
revoke update, delete on public.refresh_tokens from authenticated;

-- Other roles can still update the table, so refuse restoring a revoked token
-- for every caller.
create function internal.refuse_unrevoking_refresh_token()
returns trigger
language plpgsql
security definer
set search_path to ''
as $$
begin
  raise 'cannot restore a revoked refresh token';
end;
$$;

create trigger on_refresh_token_unrevoke
  before update of valid_for on public.refresh_tokens
  for each row
  when (old.valid_for = interval '0' and new.valid_for <> interval '0')
  execute function internal.refuse_unrevoking_refresh_token();

commit;
