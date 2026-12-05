begin;

-- Estuary no longer hosts sandboxes. Agents run flowctl in an environment of
-- their own.
drop table internal.sandboxes;

-- No grant holds the `create_sandbox` bundle. This migration asserts that,
-- and fails rather than altering grants if one does. `create_sandbox` stays a
-- value of `capability_bundle`, unused, because dropping an enum value means
-- recreating its type.
do $$
begin
  if exists (select 1 from public.user_grants where 'create_sandbox' = any(bundles)) then
    raise exception 'a user grant holds the create_sandbox bundle';
  end if;
  if exists (select 1 from public.role_grants where 'create_sandbox' = any(bundles)) then
    raise exception 'a role grant holds the create_sandbox bundle';
  end if;
end
$$;

-- Remove the sandbox agreement and its acceptances. Both tables reject
-- mutation, so their triggers are set aside for these deletes. `sandbox` stays
-- a value of `internal.legal_terms_type`, unused, as above.
alter table internal.tenant_consent disable trigger tenant_consent_reject_mutation;
alter table internal.legal_terms disable trigger legal_terms_reject_mutation;

delete from internal.tenant_consent
  where terms_id in (select id from internal.legal_terms where type = 'sandbox');
delete from internal.legal_terms where type = 'sandbox';

alter table internal.tenant_consent enable trigger tenant_consent_reject_mutation;
alter table internal.legal_terms enable trigger legal_terms_reject_mutation;

commit;
