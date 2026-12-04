begin;

-- Credentials which a user approved for commands of a sandbox.
-- Tokens are minted from an approval when a command is run.
create table internal.sandbox_credentials (
  sandbox_id      public.flowid not null references internal.sandboxes (id) on delete cascade,
  workspace       text not null,
  name            text not null,
  capability_mask text[] not null,
  prefix_mask     text[] not null,
  approved_by     uuid not null references auth.users (id),
  created_at      timestamptz not null default now(),
  expires_at      timestamptz not null,
  primary key (sandbox_id, workspace, name)
);

comment on table internal.sandbox_credentials is
  'Approvals of credentials for the commands of a sandbox workspace.';
comment on column internal.sandbox_credentials.workspace is
  'Workspace of the sandbox whose commands receive the credential.';
comment on column internal.sandbox_credentials.name is
  'Name of the credential within its workspace.';
comment on column internal.sandbox_credentials.capability_mask is
  'Capabilities to which minted tokens are restricted.';
comment on column internal.sandbox_credentials.prefix_mask is
  'Catalog prefixes to which minted tokens are restricted.';
comment on column internal.sandbox_credentials.approved_by is
  'User who approved the credential.';
comment on column internal.sandbox_credentials.expires_at is
  'When the approval lapses. No token is minted from it afterwards.';

commit;
