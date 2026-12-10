# unseal

Turns a task's stored endpoint configuration into the plaintext configuration
handed to its connector. Called by both runtimes at the point where a connector
is dialed, and by `flowctl` when it runs one locally.

A configuration takes exactly one of two forms, and they are mutually exclusive:

- **Wrapped** (legacy): the document as a whole is a `sops` envelope, decrypted
  by shelling out to `sops` under the data-plane's KMS key. A plaintext
  `sops.overlay` may adjust non-security-relevant locations without
  re-encrypting -- and thus re-MAC-ing -- the document.
- **Plaintext with a `secrets` stanza**: the configuration carries no ciphertext
  of its own. Each secret is resolved by catalog name through the
  config-encryption service and merged in at the JSON pointer which names it.

## Key Types and Entry Points

- `resolve()` - The joint which tells the two forms apart and dispatches to the
  routines below, rejecting a document which is somehow both.
- `decrypt_sops()` - Decrypt a wrapped document with GCP KMS, AWS KMS, or age,
  stripping any `encrypted_suffix`. No other key service is supported for now,
  and a document which populates any other `sops` field is an error.
  A document with no `sops` stanza passes through unchanged.
- `overlay::decrypt_with_overlay()` - As above, additionally applying a
  `sops.overlay` which is first validated to touch only `nonsensitive: true`
  schema locations.
- `secrets::resolve()` - Resolve a `secrets` stanza into a plaintext
  configuration, generic over an async decrypt callback. This crate holds no
  transport and no tokens: callers supply the callback.

## Non-obvious Details

- Decryption shells out to the `sops` binary, located via `locate-bin`. An exit
  code of 128 means `sops` could not fetch its data key from the KMS, which is
  retried a few times with backoff because a transient KMS error exits that way.
- `secrets::resolve` builds each location with `json::ptr::create_value` and
  then merge-patches (RFC 7396) the resolved value there. Consequences, all
  intended: a numeric token indexes an array and pads it with `null`; a `null`
  secret *sets* its location to `null` rather than deleting it (the merge patch
  is rooted at the location, not at its parent); and the empty pointer
  merge-patches the document root.
- Error messages never carry secret material.
