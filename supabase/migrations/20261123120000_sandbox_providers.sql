begin;

-- A sandbox is a record plus, once it has stopped, a snapshot of its `/work`.
-- While it runs, an ephemeral instance of a provider hosts it. The instance's
-- entrypoint is `flowctl raw sandbox-init`, which clients dial to run commands.
--
-- Each sandbox has a controller task whose id is the sandbox's id
-- (crates/control-plane-api/src/sandboxes/controller.rs). It is the only writer
-- of `status`, `provider`, `provider_state`, and `snapshot_at`. The API sends it
-- messages and never changes these columns itself.

create type internal.sandbox_status as enum (
  'starting',
  'running',
  'stopping',
  'stopped',
  'failed'
);

alter table internal.sandboxes
  add column status internal.sandbox_status not null default 'starting',
  add column provider text,
  add column provider_state jsonb,
  add column snapshot_at timestamptz;

comment on column internal.sandboxes.status is
  'Lifecycle status, which only the sandbox''s controller changes. Commands run '
  'only while it is running.';
comment on column internal.sandboxes.provider is
  'Kind of the provider which hosts the sandbox''s instance, such as docker. '
  'NULL while the sandbox has no instance.';
comment on column internal.sandboxes.provider_state is
  'Provider-assigned identity of the sandbox''s instance. NULL while the '
  'sandbox has no instance.';
comment on column internal.sandboxes.snapshot_at is
  'When the snapshot of the sandbox''s /work was last stored. NULL if it never '
  'stopped. A sandbox which has a snapshot fails to start without it.';

-- Existing sandboxes are hosted by Sprites, which are no longer a provider.
-- Their sprites are deleted out of band.
delete from internal.sandboxes;

alter table internal.sandboxes
  drop column handle,
  drop column baseline_checkpoint_id,
  add constraint sandboxes_instance check (
    (provider is null) = (provider_state is null)
    and case status
      when 'running' then provider_state is not null
      when 'stopping' then provider_state is not null
      when 'stopped' then provider_state is null
      when 'failed' then provider_state is null
      else true
    end
  );

commit;
