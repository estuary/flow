-- Apply once every agent-api instance writes estuary-data.com emails. An older
-- instance can still create an account at estuary.dev. Re-running this moves it.

begin;

update auth.users u
  set email = sa.catalog_name || '@service_accounts.estuary-data.com'
  from internal.service_accounts sa
  where sa.user_id = u.id;

commit;
