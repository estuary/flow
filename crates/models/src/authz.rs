use enumset::{EnumSet, EnumSetType};
use serde::{Deserialize, Serialize};

/// The subject of an authorization check: whose grants to evaluate and any
/// restrictions on their use.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Subject {
    pub user_id: uuid::Uuid,
    /// Limits the user's reachable authority to these capability bits: the
    /// union of the bundles a restricted token names. None is unrestricted.
    pub capability_mask: Option<CapabilityBits>,
    /// Limits the user's reachable authority to the union of these prefixes.
    /// None is unrestricted; an empty list denies all access.
    pub prefix_mask: Option<Vec<String>>,
}

impl Subject {
    /// Creates a Subject covering the entirety of a user's grants, with no additional restrictions.
    pub fn unrestricted(user_id: uuid::Uuid) -> Self {
        Self {
            user_id,
            capability_mask: None,
            prefix_mask: None,
        }
    }
}

/// A set of capability bits. Used throughout the authorization BFS and at
/// authorization-check call sites.
pub type CapabilityBits = EnumSet<CapabilityBit>;

/// A fine-grained capability bit. Each check of the authorization model
/// requires one or more bits. Bits are internal: grants and token capability
/// masks name capability bundles, which are stable sets of bits.
#[derive(EnumSetType, Debug)]
#[cfg_attr(
    feature = "async-graphql",
    derive(async_graphql::Enum),
    graphql(name = "CapabilityBit", rename_items = "PascalCase")
)]
pub enum CapabilityBit {
    CatalogRead,
    JournalRead,
    JournalAppend,
    SpecEdit,
    // `CreateGrant` permits granting any legacy tier at a prefix, `admin`
    // included. Its holder may confer that tier on an identity it controls.
    // So holding this bit at a prefix is equivalent to holding the `Admin`
    // tier there. This is intended. Bundles carry it only alongside the
    // rest of `TeamAdmin`, but that is a convention: the bit is the mechanism.
    CreateGrant,
    DeleteGrant,
    // `ManageInviteLinks` permits creating invite links that grant any legacy
    // tier at a prefix, `admin` included. Its holder may redeem such a link
    // itself. So, like `CreateGrant`, holding this bit at a prefix is
    // equivalent to holding the `Admin` tier there. This is intended.
    ManageInviteLinks,
    // `ViewDataPlanePrivateNetworking` permits reading per-data-plane
    // private-networking configuration (such as the `private_links`
    // column).
    ViewDataPlanePrivateNetworking,
    // `ModifyDataPlanePrivateNetworking` permits mutating that same
    // configuration; the data-plane controller converges to it.
    ModifyDataPlanePrivateNetworking,
    // `ViewBilling` permits reading a tenant's billing surface (contact,
    // payment methods, invoices).
    ViewBilling,
    // `EditBilling` permits mutating a tenant's billing contact
    EditBilling,
    QueryServiceAccounts,
    CreateServiceAccount,
    // `CreateApiKey` permits minting an API key for a service account anchored
    // under a prefix. The key acts with all of the account's grants, which
    // may lie at any prefix. So holding this bit at a prefix is, in effect,
    // holding every capability bit granted to the service accounts anchored
    // under it. This is intended: a grant to a service account is exercised
    // by the holders of this bit at its anchor.
    CreateApiKey,
    RevokeApiKey,
    // `ViewSecret` permits listing the secrets under a prefix: their catalog
    // names and lifecycle ids, never their documents or plaintext.
    ViewSecret,
    // `EditSecret` permits setting and deleting secrets.
    EditSecret,
    // `DecryptSecret` permits a user to decrypt a secret and read its
    // plaintext value. Task decryption is authorized separately, by the
    // sibling rule, and does not consult this bit.
    DecryptSecret,
    Delegate,
    Assume,
    // `ViewSandbox` permits listing the sandboxes under a prefix, and reading
    // their state.
    ViewSandbox,
    // `EditSandbox` permits creating, starting, stopping, and deleting the
    // sandboxes under a prefix. Running a sandbox's commands and approving its
    // credentials also require that the caller created it, because its
    // commands share a user and can read one another's tokens.
    EditSandbox,
    ManageAlerts,
    ManageLegal,
}

impl std::fmt::Display for CapabilityBit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self, f)
    }
}

// A bundle is a stable promise: once public, its intent is fixed. It may gain
// bits as features ship, or as one of its bits is split into finer bits, so
// that it keeps meaning the same thing. Its meaning changes only by
// introducing a new bundle under a new name.
//
// A bundle may hold a single bit precisely so that bit can later split.
// Every sub-bit then stays in the original bundle, and new bundles name
// subsets of them.
//
// TODO: classify bundles as public or private. Both are accepted everywhere
// a bundle is parsed, and only public ones are advertised. A new bundle ships
// private first, so every replica and client can parse it before anything
// names it, and becomes public in a later release. That rule is what lets
// token verification reject unknown bundle names outright.
//
// A bundle's name is its variant's, in PascalCase (`TeamAdmin`). serde,
// strum, and GraphQL spell it so, which makes it the one name a client sees:
// in GraphQL, REST requests, token masks, and messages. A client may pass a
// name from a denial straight into its next request.
// `parse_capability_bundle` parses it. Only the Postgres `capability_bundle`
// enum spells it in snake_case (`team_admin`).
// The user authorization requests also accept a legacy tier (`read`,
// `write`, or `admin`), which names its equivalent bundle
// (`LegacyTier::bundle`).
//
// These notes are `//` comments because doc comments here are published as
// the GraphQL schema's description of `CapabilityBundle`.
/// A stable, named bundle of capability bits. Grants and token capability
/// masks name bundles rather than bits, so bits may be added, split, or
/// merged without changing stored grants or minted tokens.
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::VariantArray,
)]
#[cfg_attr(
    feature = "sqlx-support",
    derive(sqlx::Type),
    sqlx(type_name = "capability_bundle", rename_all = "snake_case")
)]
#[cfg_attr(
    feature = "async-graphql",
    derive(async_graphql::Enum),
    graphql(rename_items = "PascalCase")
)]
pub enum CapabilityBundle {
    Viewer,
    Writer,
    Editor,
    Admin,
    Billing,
    TeamAdmin,
    ManageServiceAccounts,
    ManageDataPlane,
    #[cfg_attr(
        feature = "async-graphql",
        graphql(
            deprecation = "Retired: it conveys no capability bits. `Editor` manages sandboxes."
        )
    )]
    CreateSandbox,
    Delegate,
    Assume,
    ViewBilling,
    EditBilling,
    EditSecret,
    ViewDataPlanePrivateNetworking,
    ModifyDataPlanePrivateNetworking,
    CatalogRead,
}

impl CapabilityBundle {
    pub fn bits(&self) -> CapabilityBits {
        use CapabilityBit::*;
        match self {
            // `ViewDataPlanePrivateNetworking` is bundled here because
            // `read` on a data-plane prefix already conveys deploy-level
            // trust (it's what authorizes deploying tasks into the plane),
            // so viewing the plane's private-networking configuration comes
            // with it. Mutating that configuration stays in the separately
            // granted `ManageDataPlane` bundle.
            Self::Viewer => Self::CatalogRead.bits() | JournalRead | ViewDataPlanePrivateNetworking,
            Self::Writer => Self::Viewer.bits() | JournalAppend,
            // `Editor` is the bundle for users who exercise authority
            // over a catalog namespace, not just observe it:
            // - `SpecEdit`: publish or modify specs at this prefix.
            // - `Delegate`: enters the user's `user_grant` into the
            //   `role_grants` graph for authorization checks. Without
            //   `Delegate` the user's BFS terminates at the user_grant
            //   edge, leaving them authorized only at their direct
            //   grant's prefix and blind to anything reachable via
            //   `role_grants`. Editors need this because they publish
            //   specs that reference resources at prefixes connected to
            //   theirs via role_grants (think `acmeCo/foo` reading from
            //   `sharedCo/upstream/` through an `acmeCo/ -> sharedCo/`
            //   edge), and publish-time validation has to cover the
            //   same graph the eventual running task does. `Delegate`
            //   is per-grant rather than implied by any capability so
            //   that different bundles can take different positions on
            //   chaining: `Viewer` deliberately omits it so view access
            //   to `acmeCo/` does not silently leak through to every
            //   upstream `acmeCo/` consumes from (the `C reads B reads
            //   A` privacy case). Editors opt in because they're the
            //   bundle whose purpose is to act over the namespace,
            //   which intrinsically reaches everything the namespace
            //   reaches.
            // - `JournalRead` grants an editor the ability to test or preview the
            //   tasks they author (e.g. `flowctl preview` against a
            //   derivation under edit).
            // - `CatalogRead` (inherited from `Viewer`): on a separate
            //   axis from the bits above. Included because editing
            //   without seeing the model is awkward, not because of
            //   functional coupling.
            // - `ViewSecret` / `EditSecret` / `DecryptSecret`: the secrets an
            //   editor's tasks reference are theirs to manage. Publish
            //   authority is already disclosure authority — someone who can
            //   publish a task at a prefix can point a connector at any
            //   sibling secret and exfiltrate its plaintext — so withholding
            //   decrypt from an editor buys nothing and only adds friction.
            // - `EditSandbox`: sandboxes are part of the namespace an editor
            //   manages.
            Self::Editor => {
                Self::CatalogRead.bits()
                    | JournalRead
                    | SpecEdit
                    | Delegate
                    | ViewSecret
                    | EditSecret
                    | DecryptSecret
                    | EditSandbox
            }
            Self::Admin => {
                Self::Editor.bits()
                    // Because Editor doesn't bundle `JournalAppend`,
                    // and we haven't unbundled things from Admin yet
                    | Self::Writer.bits()
                    | Self::TeamAdmin.bits()
                    | Self::Billing.bits()
                    | Self::ManageDataPlane.bits()
                    | ManageLegal
            }
            Self::Billing => ViewBilling | EditBilling,
            Self::ManageServiceAccounts => {
                QueryServiceAccounts | CreateServiceAccount | CreateApiKey | RevokeApiKey
            }
            Self::TeamAdmin => {
                CreateGrant
                    | DeleteGrant
                    | ManageInviteLinks
                    | ManageAlerts
                    | Self::ManageServiceAccounts.bits()
            }
            Self::ManageDataPlane => {
                ViewDataPlanePrivateNetworking | ModifyDataPlanePrivateNetworking
            }
            Self::Delegate => Delegate.into(),
            Self::Assume => Assume.into(),
            // Retired: see `public_bundles`.
            Self::CreateSandbox => CapabilityBits::empty(),
            Self::ViewBilling => ViewBilling.into(),
            Self::EditBilling => EditBilling.into(),
            Self::EditSecret => EditSecret.into(),
            Self::ViewDataPlanePrivateNetworking => ViewDataPlanePrivateNetworking.into(),
            Self::ModifyDataPlanePrivateNetworking => ModifyDataPlanePrivateNetworking.into(),
            Self::CatalogRead => CatalogRead | ViewSandbox,
        }
    }
}

/// Returns the bundles which may be advertised: listed in messages and
/// schemas, or reported as held.
// TODO: return only public bundles (see `CapabilityBundle`).
//
// `CreateSandbox` is retired, an exception to a bundle's stable promise that
// was allowed because no grant named it. `Editor` holds the sandbox bits
// instead. It conveys no bits, and an empty bundle is covered by any set of
// bits, so advertising it would report it held at every prefix.
pub fn public_bundles() -> impl Iterator<Item = CapabilityBundle> {
    <CapabilityBundle as strum::VariantArray>::VARIANTS
        .iter()
        .copied()
        .filter(|bundle| *bundle != CapabilityBundle::CreateSandbox)
}

/// Parses the name of any `CapabilityBundle`.
pub fn parse_capability_bundle(name: &str) -> Result<CapabilityBundle, String> {
    name.parse().map_err(|_| {
        let known: Vec<&str> = public_bundles().map(<&str>::from).collect();
        format!(
            "Unknown capability bundle {name:?}: use any of {}.",
            known.join(", ")
        )
    })
}

/// Parses a token's capability mask into the union of its named bundles.
pub fn parse_capability_mask(names: &[String]) -> Result<CapabilityBits, String> {
    names
        .iter()
        .try_fold(CapabilityBits::empty(), |bits, name| {
            Ok(bits | parse_capability_bundle(name)?.bits())
        })
}

/// Parses a token's prefix mask. Each prefix must be a nonempty catalog prefix.
/// The result is sorted, and drops duplicates and prefixes nested under
/// another listed prefix, since they add no authority.
pub fn parse_prefix_mask(prefixes: &[String]) -> Result<Vec<String>, String> {
    for prefix in prefixes {
        // CATALOG_PREFIX_RE also matches the empty string, which would be a
        // prefix of every name.
        if prefix.is_empty() || validator::Validate::validate(&crate::Prefix::new(prefix)).is_err()
        {
            return Err(format!(
                "Invalid prefix {prefix:?}: use a nonempty catalog prefix ending in '/'."
            ));
        }
    }
    let mut prefixes = prefixes.to_vec();
    prefixes.sort_unstable();
    prefixes.dedup_by(|prefix, previous| prefix.starts_with(previous.as_str()));

    Ok(prefixes)
}

/// Returns public bundles whose bits are all contained in `bits`.
pub fn bundles_covering(bits: CapabilityBits) -> impl Iterator<Item = CapabilityBundle> {
    public_bundles().filter(move |bundle| bits.is_superset(bundle.bits()))
}

/// Returns public bundles which contain all of `bits`, fewest bits first.
pub fn bundles_containing(bits: CapabilityBits) -> impl Iterator<Item = CapabilityBundle> {
    let mut bundles: Vec<_> = public_bundles()
        .filter(|bundle| bundle.bits().is_superset(bits))
        .collect();
    bundles.sort_by_key(|bundle| (bundle.bits().len(), <&str>::from(bundle)));
    bundles.into_iter()
}

impl From<CapabilityBundle> for CapabilityBits {
    fn from(bundle: CapabilityBundle) -> Self {
        bundle.bits()
    }
}

// The coarse tiers of the original authorization model. They remain the
// `grant_capability` column of grant and invite-link tables, and the GraphQL
// `Capability` enum. Authorization works only in `CapabilityBits`: convert
// with `bits` where a tier is read, and with `tier_of` where one is reported.
// Doc comments here are published in the GraphQL schema.
/// A legacy tier of the original authorization model: none, read, write, or
/// admin. A tier conveys the capability bits of its equivalent bundle
/// (`Viewer`, `Writer`, or `Admin`). Prefer capability bundles.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[cfg_attr(
    feature = "sqlx-support",
    derive(sqlx::Type),
    sqlx(type_name = "grant_capability", rename_all = "lowercase")
)]
#[cfg_attr(
    feature = "async-graphql",
    derive(async_graphql::Enum),
    graphql(name = "Capability", rename_items = "lowercase")
)]
pub enum LegacyTier {
    /// Note that the discriminants here align with those in the database type.
    None = 0,
    Read = 10,
    Write = 20,
    Admin = 30,
}

impl LegacyTier {
    /// Returns this tier's equivalent bundle. `None` has no equivalent.
    pub fn bundle(self) -> Option<CapabilityBundle> {
        match self {
            Self::None => None,
            Self::Read => Some(CapabilityBundle::Viewer),
            Self::Write => Some(CapabilityBundle::Writer),
            Self::Admin => Some(CapabilityBundle::Admin),
        }
    }

    /// Returns the capability bits this tier conveys: exactly those of its
    /// equivalent bundle, or none.
    pub fn bits(self) -> CapabilityBits {
        self.bundle()
            .map_or(CapabilityBits::empty(), |bundle| bundle.bits())
    }

    /// Returns the highest tier whose bits are all contained in `bits`.
    pub fn tier_of(bits: CapabilityBits) -> Self {
        [Self::Admin, Self::Write, Self::Read]
            .into_iter()
            .find(|tier| bits.is_superset(tier.bits()))
            .unwrap_or(Self::None)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn legacy_tier_of() {
        use super::{CapabilityBundle as B, LegacyTier as L};

        for tier in [L::None, L::Read, L::Write, L::Admin] {
            assert_eq!(L::tier_of(tier.bits()), tier);
        }
        let cases = [
            ("editor", B::Editor.bits()),
            ("writer_and_billing", B::Writer.bits() | B::Billing.bits()),
            (
                "admin_less_one_bit",
                B::Admin.bits() - super::CapabilityBit::ManageLegal,
            ),
            (
                "viewer_less_one_bit",
                B::Viewer.bits() - super::CapabilityBit::JournalRead,
            ),
            ("catalog_read", B::CatalogRead.bits()),
        ];
        let results = cases.map(|(name, bits)| (name, L::tier_of(bits)));
        insta::assert_json_snapshot!(results, @r#"
        [
          [
            "editor",
            "none"
          ],
          [
            "writer_and_billing",
            "write"
          ],
          [
            "admin_less_one_bit",
            "write"
          ],
          [
            "viewer_less_one_bit",
            "none"
          ],
          [
            "catalog_read",
            "none"
          ]
        ]
        "#);
    }

    #[test]
    fn bundles_covering() {
        let cases = [
            ("empty", super::CapabilityBits::empty()),
            (
                "partial",
                super::CapabilityBit::CatalogRead | super::CapabilityBit::ViewSandbox,
            ),
            ("single_bit", super::CapabilityBit::ViewBilling.into()),
            ("exact", super::CapabilityBundle::Viewer.bits()),
            (
                "overlapping",
                super::CapabilityBundle::Writer.bits() | super::CapabilityBundle::Billing.bits(),
            ),
        ];
        let results =
            cases.map(|(name, bits)| (name, super::bundles_covering(bits).collect::<Vec<_>>()));
        insta::assert_json_snapshot!(results, @r#"
        [
          [
            "empty",
            []
          ],
          [
            "partial",
            [
              "CatalogRead"
            ]
          ],
          [
            "single_bit",
            [
              "ViewBilling"
            ]
          ],
          [
            "exact",
            [
              "Viewer",
              "ViewDataPlanePrivateNetworking",
              "CatalogRead"
            ]
          ],
          [
            "overlapping",
            [
              "Viewer",
              "Writer",
              "Billing",
              "ViewBilling",
              "EditBilling",
              "ViewDataPlanePrivateNetworking",
              "CatalogRead"
            ]
          ]
        ]
        "#);
    }

    #[test]
    fn bundle_names_are_serde_names() {
        for bundle in <super::CapabilityBundle as strum::VariantArray>::VARIANTS {
            let name: &str = bundle.into();
            assert_eq!(serde_json::to_value(bundle).unwrap(), name);
            assert_eq!(bundle.to_string(), name);
            assert_eq!(super::parse_capability_bundle(name), Ok(*bundle));
        }
    }
}
