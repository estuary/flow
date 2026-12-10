use anyhow::Context;
use futures::StreamExt;
use std::collections::{BTreeMap, HashMap, HashSet};

// SnapshotData encapsulates all data required to construct a Snapshot.
#[derive(Clone, Debug, serde::Deserialize)]
pub struct SnapshotData {
    // Platform collections.
    pub collections: Vec<SnapshotCollection>,
    // Platform data-planes.
    pub data_planes: Vec<DataPlane>,
    // Data-plane migrations that are underway.
    pub migrations: Vec<SnapshotMigration>,
    // Platform role grants, as stored.
    pub role_grants: Vec<RoleGrantRow>,
    // Platform user grants, as stored.
    pub user_grants: Vec<UserGrantRow>,
    // Users who are currently banned.
    pub banned_users: Vec<BannedUser>,
    // Users who are deleted.
    pub deleted_users: Vec<uuid::Uuid>,
    pub storage_mapping_data_planes: BTreeMap<models::Prefix, Result<Vec<String>, String>>,
    // Platform tasks.
    pub tasks: Vec<SnapshotTask>,
}

/// A `role_grants` row, as stored.
#[derive(Clone, Debug, serde::Deserialize)]
pub struct RoleGrantRow {
    pub subject_role: models::Prefix,
    pub object_role: models::Prefix,
    #[serde(rename = "capability")]
    pub legacy_tier: models::authz::LegacyTier,
    #[serde(default)]
    pub bundles: Vec<models::authz::CapabilityBundle>,
}

/// A `user_grants` row, as stored.
#[derive(Clone, Debug, serde::Deserialize)]
pub struct UserGrantRow {
    pub user_id: uuid::Uuid,
    pub object_role: models::Prefix,
    #[serde(rename = "capability")]
    pub legacy_tier: models::authz::LegacyTier,
    #[serde(default)]
    pub bundles: Vec<models::authz::CapabilityBundle>,
}

/// Returns the capability bits conveyed by a grant row: those of its legacy
/// tier, and of each of its `bundles`.
fn grant_capability_bits(
    legacy_tier: models::authz::LegacyTier,
    bundles: &[models::authz::CapabilityBundle],
) -> models::authz::CapabilityBits {
    bundles
        .iter()
        .fold(legacy_tier.bits(), |bits, bundle| bits | bundle.bits())
}

// BannedUser is a user whose tokens must be refused until `banned_until`.
#[derive(Clone, Debug, serde::Deserialize)]
pub struct BannedUser {
    pub user_id: uuid::Uuid,
    pub banned_until: tokens::DateTime,
}

// Snapshot is a point-in-time view of control-plane state
// that influences authorization decisions.
pub struct Snapshot {
    // Time immediately before the snapshot was taken.
    pub taken: chrono::DateTime<chrono::Utc>,
    // Platform collections, indexed on `journal_template_name`.
    pub collections: Vec<SnapshotCollection>,
    // Indices of `collections`, indexed on `collection_name`.
    pub collections_idx_name: Vec<usize>,
    // Platform data-planes.
    data_planes: Vec<DataPlane>,
    // Indices of `data_planes`, indexed on `data_plane_fqdn`.
    data_planes_idx_fqdn: Vec<usize>,
    // Indices of `data_planes`, indexed on `data_plane_name`.
    data_planes_idx_name: Vec<usize>,
    // Data-plane migrations that are underway.
    pub migrations: Vec<SnapshotMigration>,
    // Platform role grants.
    pub role_grants: tables::RoleGrants,
    // Platform user grants.
    pub user_grants: tables::UserGrants,
    // Banned users, and the time each ban ends.
    banned_users: HashMap<uuid::Uuid, tokens::DateTime>,
    // Deleted users.
    deleted_users: HashSet<uuid::Uuid>,
    // Invalid data plane lists stay with their mapping so they don't block refresh.
    storage_mapping_data_planes: BTreeMap<models::Prefix, Result<Vec<String>, String>>,
    // Platform tasks, indexed on `shard_template_id`.
    pub tasks: Vec<SnapshotTask>,
    // Indices of `tasks`, indexed on `task_name`.
    pub tasks_idx_name: Vec<usize>,
    // Cancelling `revoke` triggers a Snapshot refresh ahead of its expiry.
    pub revoke: tokens::CancellationToken,
}

// SnapshotCollection is the state of a live collection which influences authorization.
// It's indexed on `journal_template_name`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct SnapshotCollection {
    // Template journal name which prefixes all journals of the collection.
    pub journal_template_name: String,
    // Catalog name of the collection.
    pub collection_name: models::Collection,
    // Data-plane where this collection lives.
    pub data_plane_id: models::Id,
}

// SnapshotTask is the state of a live task which influences authorization.
// It's indexed on `shard_template_id`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct SnapshotTask {
    // Template shard ID which prefixes all shard IDs of the task.
    pub shard_template_id: String,
    // Catalog name of the task.
    pub task_name: models::Name,
    // Catalog type of the task.
    pub spec_type: models::CatalogType,
    // Data-plane where this task lives.
    pub data_plane_id: models::Id,
}

// SnapshotMigration is the state of an underway data-plane migration.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct SnapshotMigration {
    // Catalog prefix to be migrated. This is *not* always slash terminated,
    // so that we can bulk migrate (for example) all tenants that start with 'e'.
    pub catalog_name_or_prefix: String,
    // Cordoning cutoff for this migration.
    // No authorizations are allowed to extend beyond `cordon_at`.
    pub cordon_at: chrono::DateTime<chrono::Utc>,
    // Data-plane being migrated from.
    pub src_plane_id: models::Id,
    // Data-plane being migrated to.
    pub tgt_plane_id: models::Id,
}

/// Why `Snapshot::usable_data_plane` refused a data plane.
#[derive(Debug, PartialEq, thiserror::Error)]
pub enum DataPlaneRefusal {
    /// The data plane doesn't exist, or the user may not use it.
    #[error("data plane not found or unauthorized")]
    NotFound,
    /// The user may use the data plane, but the credential's masks exclude it.
    #[error(
        "the presented credential lacks the capability bits required to use data plane '{name}': \
         it needs the Viewer bundle at a prefix covering it, such as '{}'",
        &name[..name.rfind('/').map_or(name.len(), |i| i + 1)]
    )]
    Masked { name: String },
}

/// Operational details of a data plane carried by an authorization Snapshot.
#[derive(Clone, Debug, serde::Deserialize)]
pub struct DataPlane {
    /// Control-plane identifier for this data-plane.
    pub control_id: models::Id,
    /// Name of this data-plane within the catalog namespace.
    pub data_plane_name: String,
    /// Unique and fully-qualified domain name of this data-plane.
    pub data_plane_fqdn: String,
    /// Whether this data-plane is closed to new selection. Closed planes keep
    /// serving existing tenants but are hidden from the default `dataPlanes`
    /// listing for new tenants.
    pub closed: bool,
    /// Name of the collection for ops logs of the data-plane.
    pub ops_logs_name: models::Collection,
    /// Name of the collection for ops stats of the data-plane.
    pub ops_stats_name: models::Collection,
    /// Address of brokers within the data-plane.
    pub broker_address: String,
    /// Address of reactors within the data-plane.
    pub reactor_address: String,
    /// Kafka-protocol URI for this dataplane's Dekaf instance.
    /// None if this data-plane has no Dekaf instance.
    pub dekaf_address: Option<String>,
    /// Schema registry endpoint for this dataplane's Dekaf instance.
    /// None if this data-plane has no Dekaf instance.
    pub dekaf_registry_address: Option<String>,
    // HMAC material is intentionally private and redacted from Debug output.
    #[serde(default)]
    hmac_keys: HmacKeys,
}

#[derive(Clone, Default, serde::Deserialize)]
#[serde(transparent)]
struct HmacKeys(Vec<String>);

impl std::fmt::Debug for HmacKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

impl DataPlane {
    /// Does this data plane have ready HMAC material for signing tokens?
    /// Managed planes are created keyless: they're added later during bring-up.
    pub fn can_sign(&self) -> bool {
        !self.hmac_keys.0.is_empty()
    }

    /// Sign Gazette claims, setting their issuer to this data plane's FQDN.
    pub fn sign_claims(&self, mut claims: proto_gazette::Claims) -> tonic::Result<String> {
        let encoding_key = data_plane_signing_key(self)?;
        claims.iss.clone_from(&self.data_plane_fqdn);
        tokens::jwt::sign(claims, &encoding_key)
    }

    /// Build an authenticated connector route into this data plane.
    pub fn connector_route(&self) -> tonic::Result<proto_grpc::connector::EndpointRouter> {
        let encoding_key = data_plane_signing_key(self)?;

        Ok(proto_grpc::connector::EndpointRouter::new(
            self.reactor_address.clone(),
            proto_grpc::Signer::new(self.data_plane_fqdn.clone(), encoding_key),
        ))
    }
}

impl Snapshot {
    /// Returns whether `subject` holds the `required` capability bits on
    /// `object_role_or_name`, evaluated against this Snapshot's grants.
    pub fn is_user_authorized(
        &self,
        subject: &models::authz::Subject,
        object_role_or_name: &str,
        required: impl Into<models::authz::CapabilityBits>,
    ) -> bool {
        tables::UserGrant::is_authorized(
            &self.role_grants,
            &self.user_grants,
            subject,
            object_role_or_name,
            required,
        )
    }

    /// Returns the union of capability bits `subject` holds at prefixes
    /// covering `object_role_or_name`, evaluated against this Snapshot's grants.
    pub fn user_capability_bits_at(
        &self,
        subject: &models::authz::Subject,
        object_role_or_name: &str,
    ) -> models::authz::CapabilityBits {
        tables::UserGrant::capability_bits_at(
            &self.role_grants,
            &self.user_grants,
            subject,
            object_role_or_name,
        )
    }

    /// Returns each prefix reachable for `subject`, mapped to the union of
    /// capability bits it holds there, evaluated against this Snapshot's grants.
    pub fn user_reachable_prefixes<'s>(
        &'s self,
        subject: &'s models::authz::Subject,
    ) -> std::collections::BTreeMap<&'s str, models::authz::CapabilityBits> {
        tables::UserGrant::reachable_prefixes(&self.role_grants, &self.user_grants, subject)
    }

    /// Returns whether the role or spec named `subject_role_or_name` holds
    /// the `required` capability bits to `object_role_or_name`, evaluated
    /// against this Snapshot's role grants. This walks the full grant graph — the same
    /// walk which authorizes running tasks (`authorize_task`).
    pub fn is_role_authorized(
        &self,
        subject_role_or_name: &str,
        object_role_or_name: &str,
        required: impl Into<models::authz::CapabilityBits>,
    ) -> bool {
        tables::RoleGrant::is_authorized(
            &self.role_grants,
            subject_role_or_name,
            object_role_or_name,
            required,
        )
    }

    /// Returns whether `user_id` is banned or deleted as of `now`.
    pub fn is_user_disabled(&self, user_id: uuid::Uuid, now: tokens::DateTime) -> bool {
        let is_deleted = self.deleted_users.contains(&user_id);
        let is_banned = self
            .banned_users
            .get(&user_id)
            .is_some_and(|until| *until > now);

        is_deleted || is_banned
    }

    /// Requests an early background refresh of this Snapshot by cancelling
    /// its `revoke` token. Call this upon denying an authorization: the
    /// needed grant may have been created after this Snapshot was taken,
    /// and an early refresh narrows the staleness window for a manual retry.
    pub fn request_refresh(&self) {
        self.revoke.cancel();
    }

    /// Construct a new, empty Snapshot.
    pub fn empty() -> Self {
        Self {
            taken: chrono::DateTime::UNIX_EPOCH,
            collections: Vec::new(),
            collections_idx_name: Vec::new(),
            data_planes: Vec::new(),
            data_planes_idx_fqdn: Vec::new(),
            data_planes_idx_name: Vec::new(),
            migrations: Vec::new(),
            role_grants: tables::RoleGrants::default(),
            user_grants: tables::UserGrants::default(),
            banned_users: HashMap::new(),
            deleted_users: HashSet::new(),
            storage_mapping_data_planes: BTreeMap::new(),
            tasks: Vec::new(),
            tasks_idx_name: Vec::new(),
            revoke: tokens::CancellationToken::new(),
        }
    }

    /// Construct a Snapshot from the provided SnapshotData.
    pub fn new(taken: tokens::DateTime, data: SnapshotData) -> Self {
        let SnapshotData {
            mut collections,
            mut data_planes,
            mut migrations,
            role_grants,
            user_grants,
            banned_users,
            deleted_users,
            storage_mapping_data_planes,
            mut tasks,
        } = data;

        let role_grants =
            tables::RoleGrants::from_iter(role_grants.into_iter().map(|row| tables::RoleGrant {
                subject_role: row.subject_role,
                object_role: row.object_role,
                capability_bits: grant_capability_bits(row.legacy_tier, &row.bundles),
            }));
        let user_grants =
            tables::UserGrants::from_iter(user_grants.into_iter().map(|row| tables::UserGrant {
                user_id: row.user_id,
                object_role: row.object_role,
                capability_bits: grant_capability_bits(row.legacy_tier, &row.bundles),
            }));

        let banned_users = banned_users
            .into_iter()
            .map(|user| (user.user_id, user.banned_until))
            .collect();
        let deleted_users = deleted_users.into_iter().collect();

        migrations.sort_by(|l, r| l.catalog_name_or_prefix.cmp(&r.catalog_name_or_prefix));

        // Shard ID and journal name templates are prefixes which are always
        // extended with a slash-separated suffix. Avoid inadvertent matches
        // over path component prefixes.
        for task in &mut tasks {
            task.shard_template_id.push('/');
        }
        for collection in &mut collections {
            collection.journal_template_name.push('/');
        }

        tasks.sort_by(|t1, t2| t1.shard_template_id.cmp(&t2.shard_template_id));
        collections.sort_by(|c1, c2| c1.journal_template_name.cmp(&c2.journal_template_name));
        data_planes.sort_by_key(|data_plane| data_plane.control_id);

        let mut collections_idx_name = Vec::from_iter(0..collections.len());
        let mut data_planes_idx_fqdn = Vec::from_iter(0..data_planes.len());
        let mut data_planes_idx_name = Vec::from_iter(0..data_planes.len());
        let mut tasks_idx_name = Vec::from_iter(0..tasks.len());

        collections_idx_name.sort_by(|i1, i2| {
            collections[*i1]
                .collection_name
                .cmp(&collections[*i2].collection_name)
        });
        data_planes_idx_fqdn.sort_by(|i1, i2| {
            data_planes[*i1]
                .data_plane_fqdn
                .cmp(&data_planes[*i2].data_plane_fqdn)
        });
        data_planes_idx_name.sort_by(|i1, i2| {
            data_planes[*i1]
                .data_plane_name
                .cmp(&data_planes[*i2].data_plane_name)
        });
        tasks_idx_name.sort_by(|i1, i2| tasks[*i1].task_name.cmp(&tasks[*i2].task_name));

        Snapshot {
            taken,
            collections,
            collections_idx_name,
            data_planes,
            data_planes_idx_fqdn,
            data_planes_idx_name,
            migrations,
            role_grants,
            user_grants,
            banned_users,
            deleted_users,
            storage_mapping_data_planes,
            tasks,
            tasks_idx_name,
            revoke: tokens::CancellationToken::new(),
        }
    }

    /// Returns true if the Snapshot was taken after (and is authoritative for)
    /// an operation that started at `started`, allowing for clock skew.
    pub fn taken_after(&self, started: tokens::DateTime) -> bool {
        self.taken > (started + Self::TEMPORAL_SKEW)
    }

    /// Returns the most specific covering storage mapping and its ordered data planes.
    /// An invalid list errors only when that mapping is selected.
    pub fn storage_mapping_for(
        &self,
        catalog_name: &str,
    ) -> anyhow::Result<Option<(&models::Prefix, &[String])>> {
        let Some((prefix, data_planes)) = self
            .storage_mapping_data_planes
            .range(..=models::Prefix::new(catalog_name))
            .rev()
            .find(|(prefix, _)| catalog_name.starts_with(prefix.as_str()))
        else {
            return Ok(None);
        };
        let data_planes = data_planes.as_ref().map_err(|error| {
            anyhow::anyhow!("invalid data planes for storage mapping {prefix}: {error}")
        })?;
        Ok(Some((prefix, data_planes)))
    }

    // Retrieve all tasks whose names start with the given `prefix`.
    pub fn tasks_by_prefix<'s>(
        &'s self,
        prefix: &'s str,
    ) -> impl Iterator<Item = &'s SnapshotTask> + 's {
        let start = self
            .tasks_idx_name
            .partition_point(|i| self.tasks[*i].task_name.as_str() < prefix);

        self.tasks_idx_name[start..]
            .iter()
            .map(|i| &self.tasks[*i])
            .take_while(move |task| task.task_name.as_str().starts_with(prefix))
    }

    // Retrieve all collections whose names start with the given `prefix`.
    pub fn collections_by_prefix<'s>(
        &'s self,
        prefix: &'s str,
    ) -> impl Iterator<Item = &'s SnapshotCollection> + 's {
        let start = self
            .collections_idx_name
            .partition_point(|i| self.collections[*i].collection_name.as_str() < prefix);

        self.collections_idx_name[start..]
            .iter()
            .map(|i| &self.collections[*i])
            .take_while(move |coll| coll.collection_name.as_str().starts_with(prefix))
    }

    // Retrieve task having the exact catalog `name`.
    pub fn task_by_catalog_name<'s>(&'s self, name: &str) -> Option<&'s SnapshotTask> {
        self.tasks_idx_name
            .binary_search_by(|i| self.tasks[*i].task_name.as_str().cmp(name))
            .ok()
            .map(|index| {
                let task = &self.tasks[self.tasks_idx_name[index]];
                assert_eq!(task.task_name.as_str(), name);
                task
            })
    }

    // Retrieve the task having a template ID matching `shard_id`.
    // `shard_id` must equal or have a *more* specific suffix than `shard_template_id`.
    pub fn task_by_shard_id<'s>(&'s self, shard_id: &str) -> Option<&'s SnapshotTask> {
        self.tasks
            .binary_search_by(|task| {
                if shard_id.starts_with(&task.shard_template_id) {
                    std::cmp::Ordering::Equal
                } else {
                    task.shard_template_id.as_str().cmp(shard_id)
                }
            })
            .ok()
            .map(|index| &self.tasks[index])
    }

    // Retrieve the collection having the exact catalog `name`.
    pub fn collection_by_catalog_name<'s>(&'s self, name: &str) -> Option<&'s SnapshotCollection> {
        self.collections_idx_name
            .binary_search_by(|i| self.collections[*i].collection_name.as_str().cmp(name))
            .ok()
            .map(|index| {
                let collection = &self.collections[self.collections_idx_name[index]];
                assert_eq!(collection.collection_name.as_str(), name);
                collection
            })
    }

    // Retrieve the collection having a template name matching `journal_name`.
    // `journal_name` must equal or have a *more* specific suffix than `journal_template_name`.
    pub fn collection_by_journal_name<'s>(
        &'s self,
        journal_name: &str,
    ) -> Option<&'s SnapshotCollection> {
        self.collections
            .binary_search_by(|collection| {
                if journal_name.starts_with(&collection.journal_template_name) {
                    std::cmp::Ordering::Equal
                } else {
                    collection.journal_template_name.as_str().cmp(journal_name)
                }
            })
            .ok()
            .map(|index| &self.collections[index])
    }

    // Retrieve the data-plane having the exact catalog `name`.
    pub fn data_plane_by_catalog_name<'s>(&'s self, name: &str) -> Option<&'s DataPlane> {
        self.data_planes_idx_name
            .binary_search_by(|i| self.data_planes[*i].data_plane_name.as_str().cmp(name))
            .ok()
            .map(|index| {
                let data_plane = &self.data_planes[self.data_planes_idx_name[index]];
                assert_eq!(data_plane.data_plane_name.as_str(), name);
                data_plane
            })
    }

    /// Retrieve the data plane named `name`, if `subject` may use it.
    ///
    /// TODO: no capability bit means "may use this data plane", so this
    /// requires the `Viewer` bundle. Such a bit would authorize deploying
    /// tasks into the data plane, and operating on them there.
    pub fn usable_data_plane<'s>(
        &'s self,
        subject: &models::authz::Subject,
        name: &str,
    ) -> Result<&'s DataPlane, DataPlaneRefusal> {
        let data_plane = self
            .data_plane_by_catalog_name(name)
            .ok_or(DataPlaneRefusal::NotFound)?;
        let required = models::authz::CapabilityBundle::Viewer;

        if self.is_user_authorized(subject, name, required) {
            return Ok(data_plane);
        }
        // The user may already read the data plane, so naming it discloses
        // nothing. Only the credential's masks refused it.
        if self.is_user_authorized(
            &models::authz::Subject::unrestricted(subject.user_id),
            name,
            required,
        ) {
            return Err(DataPlaneRefusal::Masked {
                name: name.to_string(),
            });
        }
        Err(DataPlaneRefusal::NotFound)
    }

    /// Iterate over all data planes in control-ID order.
    pub fn data_planes(&self) -> impl ExactSizeIterator<Item = &DataPlane> {
        self.data_planes.iter()
    }

    /// Retrieve the data plane having the exact control-plane ID.
    pub fn data_plane_by_id(&self, id: models::Id) -> Option<&DataPlane> {
        self.data_planes
            .binary_search_by_key(&id, |data_plane| data_plane.control_id)
            .ok()
            .map(|index| &self.data_planes[index])
    }

    /// Verify a data-plane token and return its DataPlane if valid.
    /// Returns `Ok(None)` if the data-plane FQDN is unknown or the token doesn't verify.
    /// We discard error information to avoid leaking the existence of data-planes.
    pub fn verify_data_plane_token<'s>(
        &'s self,
        iss_fqdn: &str,
        token: &str,
    ) -> tonic::Result<Option<&'s DataPlane>> {
        let data_plane = self
            .data_planes_idx_fqdn
            .binary_search_by(|i| self.data_planes[*i].data_plane_fqdn.as_str().cmp(iss_fqdn))
            .ok()
            .map(|index| {
                let data_plane = &self.data_planes[self.data_planes_idx_fqdn[index]];
                assert_eq!(data_plane.data_plane_fqdn, iss_fqdn);
                data_plane
            });

        // A keyless plane is carried by the Snapshot but cannot have issued a
        // token. Treat it as unknown rather than surfacing its lack of keys.
        let Some(data_plane) = data_plane.filter(|data_plane| data_plane.can_sign()) else {
            return Ok(None);
        };

        let (_encode_key, decode_keys) =
            tokens::jwt::parse_base64_hmac_keys(data_plane.hmac_keys.0.iter())?;

        Ok(
            tokens::jwt::verify::<proto_gazette::Claims>(token.as_bytes(), 0, &decode_keys)
                .ok()
                .map(|_verified| data_plane),
        )
    }

    // If there is a migration which covers `catalog_name`, running in `data_plane`,
    // then retrieve the time at which it's cordoned.
    pub fn cordon_at<'s>(
        &'s self,
        catalog_name: &str,
        data_plane: &DataPlane,
    ) -> Option<chrono::DateTime<chrono::Utc>> {
        self.migrations
            .binary_search_by(|migration| {
                if catalog_name.starts_with(&migration.catalog_name_or_prefix) {
                    std::cmp::Ordering::Equal
                } else {
                    migration.catalog_name_or_prefix.as_str().cmp(catalog_name)
                }
            })
            .ok()
            .and_then(|index| {
                let migration = &self.migrations[index];

                if migration.src_plane_id == data_plane.control_id
                    || migration.tgt_plane_id == data_plane.control_id
                {
                    Some(migration.cordon_at)
                } else {
                    None
                }
            })
    }

    // Minimal interval between Snapshot refreshes.
    // We will postpone a requested refresh prior to this interval.
    pub const MIN_REFRESH_INTERVAL: chrono::TimeDelta = chrono::TimeDelta::seconds(20);
    // Maximum interval between Snapshot refreshes.
    // We will refresh an older Snapshot in the background.
    pub const MAX_REFRESH_INTERVAL: chrono::TimeDelta = chrono::TimeDelta::minutes(5);
    // Maximum lifetime of an authorization produced from a Snapshot,
    // relative to the timestamp at which the Snapshot was taken.
    // This upper-bounds the lifetime of an authorization derived from a Snapshot.
    pub const MAX_AUTHORIZATION: chrono::TimeDelta = chrono::TimeDelta::minutes(80);
    /// Maximum amount of skew to allow for between distributed clocks,
    /// when evaluating "happened before" ordering of a Snapshot's taken
    /// timestamp and an externally-provided operation start timestamp.
    /// We assume linux servers running NTP, which are typically within 1ms of each other.
    pub const TEMPORAL_SKEW: chrono::TimeDelta = chrono::TimeDelta::milliseconds(250);
}

/// PgSnapshotSource is a tokens::Source which fetches Snapshots from Postgres.
pub struct PgSnapshotSource {
    /// Postgres Database connection pool.
    pg_pool: sqlx::PgPool,
    /// DateTime of the last Snapshot yielded by this Source.
    last_taken: tokens::DateTime,
    /// Cache of decrypted HMAC keys, keyed on data-plane name,
    /// having the original encrypted keys and their decryption.
    decrypted_hmac_keys: HashMap<String, (models::RawValue, Vec<String>)>,
}

impl PgSnapshotSource {
    pub fn new(pg_pool: sqlx::PgPool) -> Self {
        Self {
            pg_pool,
            last_taken: tokens::DateTime::UNIX_EPOCH,
            decrypted_hmac_keys: HashMap::new(),
        }
    }
}

impl tokens::Source for PgSnapshotSource {
    type Token = Snapshot;
    type Revoke = tokens::WaitForCancellationFutureOwned;

    async fn refresh(
        &mut self,
        _started: tokens::DateTime,
    ) -> tonic::Result<Result<(Self::Token, chrono::TimeDelta, Self::Revoke), chrono::TimeDelta>>
    {
        let mut taken = tokens::now();

        // Snapshot should be no more frequent then MIN_REFRESH_INTERVAL.
        let cool_off = (self.last_taken + Snapshot::MIN_REFRESH_INTERVAL) - taken;
        if let Some(cool_off) = cool_off.to_std().ok() {
            // `cool_off` is positive: we must wait.
            tokio::time::sleep(cool_off).await;
            taken += cool_off;
        }

        let result = try_fetch(&self.pg_pool, &mut self.decrypted_hmac_keys).await;
        match result {
            Ok(data) => {
                self.last_taken = taken;
                let snapshot = Snapshot::new(taken, data);
                let revoked = snapshot.revoke.clone().cancelled_owned();
                Ok(Ok((snapshot, Snapshot::MAX_REFRESH_INTERVAL, revoked)))
            }
            Err(err) => {
                tracing::error!(?err, "failed to fetch snapshot (will retry)");
                Ok(Err(Snapshot::MIN_REFRESH_INTERVAL))
            }
        }
    }
}

pub async fn try_fetch(
    pg_pool: &sqlx::PgPool,
    decrypted_hmac_keys: &mut HashMap<String, (models::RawValue, Vec<String>)>,
) -> anyhow::Result<SnapshotData> {
    tracing::info!("started to fetch authorization snapshot");

    let collections = sqlx::query_as!(
        SnapshotCollection,
        r#"
        SELECT
            l.journal_template_name AS "journal_template_name!",
            l.catalog_name AS "collection_name: models::Collection",
            l.data_plane_id AS "data_plane_id: models::Id"
        FROM live_specs l
        WHERE journal_template_name IS NOT NULL
        "#,
    )
    .fetch_all(pg_pool)
    .await
    .context("failed to fetch view of live collections")?;

    struct FetchedDataPlane {
        control_id: models::Id,
        data_plane_name: String,
        data_plane_fqdn: String,
        closed: bool,
        encrypted_hmac_keys: models::RawValue,
        ops_logs_name: models::Collection,
        ops_stats_name: models::Collection,
        broker_address: String,
        reactor_address: String,
        dekaf_address: Option<String>,
        dekaf_registry_address: Option<String>,
    }

    let data_planes = sqlx::query_as!(
        FetchedDataPlane,
        r#"
        SELECT
            d.id AS "control_id: models::Id",
            d.data_plane_name,
            d.data_plane_fqdn,
            d.closed,
            d.encrypted_hmac_keys as "encrypted_hmac_keys: models::RawValue",
            d.broker_address,
            d.reactor_address,
            d.dekaf_address,
            d.dekaf_registry_address,
            d.ops_logs_name AS "ops_logs_name: models::Collection",
            d.ops_stats_name AS "ops_stats_name: models::Collection"
        FROM data_planes d
        "#,
    )
    .fetch_all(pg_pool)
    .await
    .context("failed to fetch data_planes")?;

    let migrations = sqlx::query_as!(
        SnapshotMigration,
        r#"
        SELECT
            m.catalog_name_or_prefix,
            m.cordon_at,
            m.src_plane_id "src_plane_id: models::Id",
            m.tgt_plane_id "tgt_plane_id: models::Id"
        FROM data_plane_migrations m
        WHERE m.active
        "#,
    )
    .fetch_all(pg_pool)
    .await
    .context("failed to fetch migrations")?;

    let role_grants = sqlx::query_as!(
        RoleGrantRow,
        r#"
        SELECT
            g.subject_role AS "subject_role: models::Prefix",
            g.object_role AS "object_role: models::Prefix",
            g.capability AS "legacy_tier: models::authz::LegacyTier",
            g.bundles AS "bundles: Vec<models::authz::CapabilityBundle>"
        FROM role_grants g
        "#,
    )
    .fetch_all(pg_pool)
    .await
    .context("failed to fetch role_grants")?;

    let user_grants = sqlx::query_as!(
        UserGrantRow,
        r#"
        SELECT
            g.user_id AS "user_id: uuid::Uuid",
            g.object_role AS "object_role: models::Prefix",
            g.capability AS "legacy_tier: models::authz::LegacyTier",
            g.bundles AS "bundles: Vec<models::authz::CapabilityBundle>"
        FROM user_grants g
        "#,
    )
    .fetch_all(pg_pool)
    .await
    .context("failed to fetch user_grants")?;

    // chrono can't represent a `banned_until` of 'infinity', and one bad row
    // would fail the whole fetch, so clamp to a far-future time.
    let banned_users = sqlx::query_as!(
        BannedUser,
        r#"
        SELECT
            u.id AS "user_id: uuid::Uuid",
            LEAST(u.banned_until, '9999-12-31'::timestamptz) AS "banned_until!"
        FROM auth.users u
        WHERE u.banned_until > now()
        "#,
    )
    .fetch_all(pg_pool)
    .await
    .context("failed to fetch banned users")?;

    let deleted_users = sqlx::query_scalar!(
        r#"
        SELECT u.id AS "user_id: uuid::Uuid"
        FROM auth.users u
        WHERE u.deleted_at IS NOT NULL
        "#,
    )
    .fetch_all(pg_pool)
    .await
    .context("failed to fetch deleted users")?;

    let storage_mapping_data_planes = sqlx::query!(
        r#"
        SELECT catalog_prefix AS "catalog_prefix: models::Prefix",
               COALESCE(spec->'data_planes', '[]'::json)
                   AS "data_planes!: sqlx::types::Json<serde_json::Value>"
        FROM storage_mappings
        WHERE NOT starts_with(catalog_prefix, 'recovery/')
        "#,
    )
    .fetch_all(pg_pool)
    .await
    .context("failed to fetch storage mapping data planes")?
    .into_iter()
    .map(|row| {
        (
            row.catalog_prefix,
            serde_json::from_value::<Vec<String>>(row.data_planes.0)
                .map_err(|error| error.to_string()),
        )
    })
    .collect::<BTreeMap<_, _>>();

    let tasks = sqlx::query_as!(
        SnapshotTask,
        r#"
        SELECT
            l.shard_template_id AS "shard_template_id!",
            l.catalog_name AS "task_name: models::Name",
            l.spec_type AS "spec_type!: models::CatalogType",
            l.data_plane_id AS "data_plane_id: models::Id"
        FROM live_specs l
        WHERE shard_template_id IS NOT NULL
        "#,
    )
    .fetch_all(pg_pool)
    .await
    .context("failed to fetch view of live tasks")?;

    tracing::info!(
        collections = collections.len(),
        data_planes = data_planes.len(),
        migrations = migrations.len(),
        role_grants = role_grants.len(),
        user_grants = user_grants.len(),
        banned_users = banned_users.len(),
        deleted_users = deleted_users.len(),
        storage_mappings = storage_mapping_data_planes.len(),
        tasks = tasks.len(),
        "fetched authorization snapshot",
    );

    // A failed decryption fails the fetch, so the prior Snapshot remains in
    // use until `PgSnapshotSource::refresh` retries after MIN_REFRESH_INTERVAL.
    // Each successful decryption is retained in `decrypted_hmac_keys`, even if
    // another fails. Later fetches re-use it while its encrypted document is
    // unchanged, so a retry re-decrypts only the planes that failed.
    let mut decrypt_jobs = Vec::new();
    for dp in data_planes.iter() {
        // A plane without keys must not reach `decrypt_hmac_keys` (sops fails).
        if is_empty_object(&dp.encrypted_hmac_keys) {
            continue;
        }
        if let Some((enc, _dec)) = decrypted_hmac_keys.get(&dp.data_plane_name)
            && enc.get() == dp.encrypted_hmac_keys.get()
        {
            continue;
        }

        // Start a decryption of this data-plane's encrypted keys.
        decrypt_jobs.push(async move {
            let decrypted = decrypt_hmac_keys(&dp.encrypted_hmac_keys)
                .await
                .with_context(|| {
                    format!("decrypting HMAC keys of data-plane {}", dp.data_plane_name)
                })?;
            anyhow::Ok((dp, decrypted))
        });
    }
    // Bound concurrent `sops` invocations, as a cold start decrypts every plane.
    let first_err = {
        let mut decrypts = futures::stream::iter(decrypt_jobs).buffer_unordered(8);
        let mut first_err = None;

        while let Some(result) = decrypts.next().await {
            match result {
                Ok((dp, decrypted)) => {
                    decrypted_hmac_keys.insert(
                        dp.data_plane_name.clone(),
                        (dp.encrypted_hmac_keys.clone(), decrypted),
                    );
                }
                Err(err) => _ = first_err.get_or_insert(err),
            }
        }
        first_err
    };
    if let Some(err) = first_err {
        return Err(err);
    }

    let data_planes = data_planes
        .into_iter()
        .map(|dp| {
            let hmac_keys = if is_empty_object(&dp.encrypted_hmac_keys) {
                Vec::new()
            } else {
                // Every plane with encrypted keys now has a matching retained decryption.
                match decrypted_hmac_keys.get(&dp.data_plane_name) {
                    Some((enc, dec)) if enc.get() == dp.encrypted_hmac_keys.get() => dec.clone(),
                    _ => panic!(
                        "data-plane {} has no retained decryption of its HMAC keys",
                        dp.data_plane_name
                    ),
                }
            };
            DataPlane {
                control_id: dp.control_id,
                data_plane_name: dp.data_plane_name,
                data_plane_fqdn: dp.data_plane_fqdn,
                closed: dp.closed,
                hmac_keys: HmacKeys(hmac_keys),
                ops_logs_name: dp.ops_logs_name,
                ops_stats_name: dp.ops_stats_name,
                broker_address: dp.broker_address,
                reactor_address: dp.reactor_address,
                dekaf_address: dp.dekaf_address,
                dekaf_registry_address: dp.dekaf_registry_address,
            }
        })
        .collect();

    Ok(SnapshotData {
        collections,
        data_planes,
        migrations,
        role_grants,
        user_grants,
        banned_users,
        deleted_users,
        storage_mapping_data_planes,
        tasks,
    })
}

// `encrypted_hmac_keys` is a `json` column, so judge "empty" structurally
// rather than by its text.
fn is_empty_object(value: &models::RawValue) -> bool {
    serde_json::from_str::<std::collections::BTreeMap<String, serde::de::IgnoredAny>>(value.get())
        .is_ok_and(|obj| obj.is_empty())
}

pub(crate) async fn decrypt_hmac_keys(
    encrypted_hmac_keys: &models::RawValue,
) -> anyhow::Result<Vec<String>> {
    let sops = locate_bin::locate("sops").context("failed to locate sops")?;

    #[derive(serde::Deserialize)]
    struct HmacKeys {
        hmac_keys: Vec<String>,
    }

    let async_process::Output {
        stderr,
        stdout,
        status,
    } = async_process::input_output(
        async_process::Command::new(sops).args([
            "--decrypt",
            "--input-type",
            "json",
            "--output-type",
            "json",
            "/dev/stdin",
        ]),
        encrypted_hmac_keys.get().as_bytes(),
    )
    .await
    .context("failed to run sops")?;

    let stdout = zeroize::Zeroizing::from(stdout);
    if !status.success() {
        anyhow::bail!(
            "decrypting hmac sops document failed: {}",
            String::from_utf8_lossy(&stderr),
        );
    }

    Ok(serde_json::from_slice::<HmacKeys>(&stdout)
        .context("parsing decrypted sops document")?
        .hmac_keys)
}

fn data_plane_signing_key(data_plane: &DataPlane) -> tonic::Result<tokens::jwt::EncodingKey> {
    tokens::jwt::parse_base64_hmac_keys(data_plane.hmac_keys.0.iter().take(1))
        .map(|(encoding_key, _decoding_keys)| encoding_key)
        .map_err(|err| {
            tonic::Status::new(
                err.code(),
                format!(
                    "data-plane {} has no usable HMAC key: {}",
                    data_plane.data_plane_name,
                    err.message()
                ),
            )
        })
}

#[cfg(test)]
impl Snapshot {
    pub fn build_fixture(taken: Option<tokens::DateTime>) -> Self {
        let data = include_str!("snapshot_fixture.json");
        let data: SnapshotData = serde_json::from_str(data).unwrap();

        let taken = taken.unwrap_or_default();
        Snapshot::new(taken, data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_data_plane_debug_redacts_hmac_keys() {
        let snapshot = Snapshot::build_fixture(None);
        let debug = format!(
            "{:?}",
            snapshot.data_plane_by_id(models::Id::new([1; 8])).unwrap()
        );

        assert!(debug.contains("hmac_keys: <redacted>"));
        assert!(!debug.contains("a2V5MQ=="));
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_snapshot_fetch(pool: sqlx::PgPool) {
        fn served(data: &SnapshotData) -> BTreeMap<String, Vec<String>> {
            data.data_planes
                .iter()
                .map(|dp| (dp.data_plane_name.clone(), dp.hmac_keys.0.clone()))
                .collect()
        }
        fn retained(
            decrypted_keys: &HashMap<String, (models::RawValue, Vec<String>)>,
        ) -> BTreeMap<String, Vec<String>> {
            decrypted_keys
                .iter()
                .map(|(name, (_enc, dec))| (name.clone(), dec.clone()))
                .collect()
        }

        // Planes aws-us-west-2-c1 and gcp-us-central1-c2 have encrypted keys,
        // and az-westeurope-c3 has none.
        let mut decrypted_keys = HashMap::new();
        let result = try_fetch(&pool, &mut decrypted_keys)
            .await
            .expect("snapshot refresh should succeed");

        insta::assert_debug_snapshot!((served(&result), retained(&decrypted_keys)), @r#"
        (
            {
                "ops/dp/public/aws-us-west-2-c1": [
                    "c2VjcmV0",
                    "b3RoZXI=",
                ],
                "ops/dp/public/az-westeurope-c3": [],
                "ops/dp/public/gcp-us-central1-c2": [
                    "c2VjcmV0",
                    "b3RoZXI=",
                ],
            },
            {
                "ops/dp/public/aws-us-west-2-c1": [
                    "c2VjcmV0",
                    "b3RoZXI=",
                ],
                "ops/dp/public/gcp-us-central1-c2": [
                    "c2VjcmV0",
                    "b3RoZXI=",
                ],
            },
        )
        "#);

        // A retained decryption is served while its encrypted document is unchanged.
        decrypted_keys
            .get_mut("ops/dp/public/gcp-us-central1-c2")
            .unwrap()
            .1 = vec!["cmV0YWluZWQ=".to_string()];

        let result = try_fetch(&pool, &mut decrypted_keys)
            .await
            .expect("snapshot refresh should succeed");

        insta::assert_debug_snapshot!(served(&result), @r#"
        {
            "ops/dp/public/aws-us-west-2-c1": [
                "c2VjcmV0",
                "b3RoZXI=",
            ],
            "ops/dp/public/az-westeurope-c3": [],
            "ops/dp/public/gcp-us-central1-c2": [
                "cmV0YWluZWQ=",
            ],
        }
        "#);

        // Rotate the keys of gcp-us-central1-c2 to `["cm90YXRlZA=="]`,
        // and give az-westeurope-c3 keys which fail to decrypt.
        sqlx::query(
            r#"
            UPDATE data_planes SET encrypted_hmac_keys = CASE data_plane_name
                WHEN 'ops/dp/public/gcp-us-central1-c2' THEN $1::json
                ELSE '{"hmac_keys": ["ENC[invalid]"], "sops": {}}'::json
            END
            WHERE data_plane_name IN ('ops/dp/public/gcp-us-central1-c2', 'ops/dp/public/az-westeurope-c3')
            "#,
        )
        .bind(r#"{"hmac_keys":["ENC[AES256_GCM,data:VABDaFkHuFoPjGk9,iv:9FUGRLGiIDSbDIosX8XIp4cgC3iZK/gy3hynTTIxiUA=,tag:6xAUBfEdc120AHWn+t/ffQ==,type:str]"],"sops":{"age":[{"enc":"-----BEGIN AGE ENCRYPTED FILE-----\nYWdlLWVuY3J5cHRpb24ub3JnL3YxCi0+IFgyNTUxOSBWL3dHWU9ScGRtd053OGxr\nRWVWN3ZYQVNCZnZVbUhIZFViRDZVSUlBZ1dVCldvc0JxckQ3cXBROHRlVDcvN3R1\nOGpLOTFSMG9WdXRsRC9NQllKbzBBejAKLS0tIGo4eUdxZURiWWtaL0VjMHV3Kzlm\nK2IvelhmMmsvbEF0a2Y5c2dROWxRb0kKH5ZG/Wqd4eTToktWaK0bdOefmPQTCftM\nCOO1HDT3LMLnMwJ9rFjYIUM94X/L3u5+JlEBtmwXU+wgEqIU4GquQg==\n-----END AGE ENCRYPTED FILE-----\n","recipient":"age1z2qskpk8ww2rx5frxzykryufkfm9sj03v56m3qu54y0lgndytp3sdg24vs"}],"lastmodified":"2026-11-06T23:17:35Z","mac":"ENC[AES256_GCM,data:nkO6z/EPVoqMgpHhrHtcssSupJ1d4g6AoR67TCyMaElEzSnxkNKS5f/qFrEw836SlhE85weJXABCZhVH9PXFNjQbjB85cCtI/Boqc+UXaDjozORlN16z4piceIC3owhBQ7u/AT92nLiNOclR6H3lqhr53y/nJpJyCdlzCossK+I=,iv:abQa+DUI6Tfx1zCEwqX30Bx1/x9azUROwSw47QwUObg=,tag:k003rkci2MvU/B4QYZCcCg==,type:str]","unencrypted_suffix":"_unencrypted","version":"3.13.3"}}"#)
        .execute(&pool)
        .await
        .unwrap();

        // Decryption of az-westeurope-c3 fails.
        let err = try_fetch(&pool, &mut decrypted_keys)
            .await
            .expect_err("a failed decryption fails the fetch");

        insta::assert_snapshot!(err, @"decrypting HMAC keys of data-plane ops/dp/public/az-westeurope-c3");

        // The failed fetch still retained the rotated decryption of gcp-us-central1-c2.
        insta::assert_debug_snapshot!(retained(&decrypted_keys), @r#"
        {
            "ops/dp/public/aws-us-west-2-c1": [
                "c2VjcmV0",
                "b3RoZXI=",
            ],
            "ops/dp/public/gcp-us-central1-c2": [
                "cm90YXRlZA==",
            ],
        }
        "#);

        // Once az-westeurope-c3 is repaired, the next fetch serves the
        // retained decryptions of both other planes, and decrypts neither.
        sqlx::query(
            r#"
            UPDATE data_planes SET encrypted_hmac_keys = '{}'::json
            WHERE data_plane_name = 'ops/dp/public/az-westeurope-c3'
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        for (_enc, dec) in decrypted_keys.values_mut() {
            dec.push("cmV0YWluZWQ=".to_string());
        }

        let result = try_fetch(&pool, &mut decrypted_keys)
            .await
            .expect("snapshot refresh should succeed");

        insta::assert_debug_snapshot!((served(&result), retained(&decrypted_keys)), @r#"
        (
            {
                "ops/dp/public/aws-us-west-2-c1": [
                    "c2VjcmV0",
                    "b3RoZXI=",
                    "cmV0YWluZWQ=",
                ],
                "ops/dp/public/az-westeurope-c3": [],
                "ops/dp/public/gcp-us-central1-c2": [
                    "cm90YXRlZA==",
                    "cmV0YWluZWQ=",
                ],
            },
            {
                "ops/dp/public/aws-us-west-2-c1": [
                    "c2VjcmV0",
                    "b3RoZXI=",
                    "cmV0YWluZWQ=",
                ],
                "ops/dp/public/gcp-us-central1-c2": [
                    "cm90YXRlZA==",
                    "cmV0YWluZWQ=",
                ],
            },
        )
        "#);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../fixtures", scripts("storage_mappings"))
    )]
    async fn test_storage_mapping_lookup(pool: sqlx::PgPool) {
        sqlx::query(
            r#"
            INSERT INTO storage_mappings (catalog_prefix, spec) VALUES
                ('recovery/aliceCo/', '{"data_planes":42}'),
                ('aliceCo/with_under/', '{"data_planes":["second","first"]}'),
                ('aliceCo/planeless/', '{}'),
                ('aliceCo/invalid/', '{"data_planes":42}'),
                ('aliceCo/invalid/child/', '{"data_planes":["child"]}'),
                ('aliceCo/null/', '{"data_planes":null}')
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();
        let data = try_fetch(&pool, &mut Default::default())
            .await
            .expect("invalid mappings must not prevent snapshot refresh");
        let snapshot = Snapshot::new(tokens::now(), data);

        let lookups = [
            "aliceCo/task",
            "aliceCo/private/task",
            "aliceCo/private",
            "aliceCo/with_under/task",
            "aliceCo/withXunder/task",
            "aliceCo/planeless/task",
            "aliceCo/invalid/child/task",
            "aliceCo/invalid/task",
            "aliceCo/null/task",
            "carolCo/task",
            "recovery/aliceCo/task",
        ]
        .map(|name| match snapshot.storage_mapping_for(name) {
            Ok(Some((prefix, data_planes))) => format!("{name} => {prefix} {data_planes:?}"),
            Ok(None) => format!("{name} => no mapping"),
            Err(err) => format!("{name} => {err}"),
        });
        insta::assert_snapshot!(lookups.join("\n"), @r#"
        aliceCo/task => aliceCo/ ["ops/dp/public/aws-us-west-2-c1"]
        aliceCo/private/task => aliceCo/private/ ["ops/dp/public/gcp-us-central1-c2"]
        aliceCo/private => aliceCo/ ["ops/dp/public/aws-us-west-2-c1"]
        aliceCo/with_under/task => aliceCo/with_under/ ["second", "first"]
        aliceCo/withXunder/task => aliceCo/ ["ops/dp/public/aws-us-west-2-c1"]
        aliceCo/planeless/task => aliceCo/planeless/ []
        aliceCo/invalid/child/task => aliceCo/invalid/child/ ["child"]
        aliceCo/invalid/task => invalid data planes for storage mapping aliceCo/invalid/: invalid type: integer `42`, expected a sequence
        aliceCo/null/task => invalid data planes for storage mapping aliceCo/null/: invalid type: null, expected a sequence
        carolCo/task => no mapping
        recovery/aliceCo/task => no mapping
        "#);
    }

    #[test]
    fn test_taken_after_allows_for_temporal_skew() {
        let taken: tokens::DateTime = "2024-04-02T02:00:00Z".parse().unwrap();
        let snapshot = Snapshot::build_fixture(Some(taken));

        // The Snapshot is authoritative for operations which started more
        // than TEMPORAL_SKEW before it was taken.
        assert!(snapshot.taken_after(taken - chrono::TimeDelta::seconds(1)));
        assert!(
            snapshot
                .taken_after(taken - Snapshot::TEMPORAL_SKEW - chrono::TimeDelta::milliseconds(1))
        );

        // Within the skew allowance the clock ordering is ambiguous, so the
        // Snapshot is not authoritative — including at the exact boundary.
        assert!(!snapshot.taken_after(taken - Snapshot::TEMPORAL_SKEW));
        assert!(!snapshot.taken_after(taken));
        assert!(!snapshot.taken_after(taken + chrono::TimeDelta::seconds(1)));
    }

    #[test]
    fn test_task_lookups() {
        let snapshot = Snapshot::build_fixture(None);

        // Verify exact catalog name lookups.
        assert_eq!(
            snapshot
                .task_by_catalog_name("bobCo/widgets/materialize-mango")
                .unwrap()
                .task_name
                .as_str(),
            "bobCo/widgets/materialize-mango"
        );
        assert_eq!(
            snapshot
                .task_by_catalog_name("acmeCo/source-pineapple")
                .unwrap()
                .task_name
                .as_str(),
            "acmeCo/source-pineapple"
        );
        assert!(
            snapshot
                .task_by_catalog_name("bobCo/widgets/materialize-mang")
                .is_none()
        ); // Partial name should not match.

        // Verify shard ID lookups with exact and more specific matches.
        assert_eq!(
            snapshot
                .task_by_shard_id("capture/acmeCo/source-banana/0011223344556677/pivot=00")
                .unwrap()
                .task_name
                .as_str(),
            "acmeCo/source-banana"
        );
        assert_eq!(
            snapshot
                .task_by_shard_id(
                    "materialize/bobCo/widgets/materialize-mango/0011223344556677/pivot=00"
                )
                .unwrap()
                .task_name
                .as_str(),
            "bobCo/widgets/materialize-mango"
        );
        assert!(
            snapshot
                .task_by_shard_id("materialize/bobCo/widgets/materialize-mango")
                .is_none()
        ); // Must be _more_ specific to match.

        // Verify that non-existent shard IDs return None.
        assert!(
            snapshot
                .task_by_shard_id("capture/nonexistent-task/0011223344556677")
                .is_none()
        );
        assert!(
            snapshot
                .task_by_shard_id("materialize/acmeCo/nonexistent/0011223344556677")
                .is_none()
        );
    }

    #[test]
    fn test_collection_lookups() {
        let snapshot = Snapshot::build_fixture(None);

        // Verify exact catalog name lookups.
        assert_eq!(
            snapshot
                .collection_by_catalog_name("acmeCo/pineapples")
                .unwrap()
                .collection_name
                .as_str(),
            "acmeCo/pineapples"
        );
        assert_eq!(
            snapshot
                .collection_by_catalog_name("bobCo/widgets/mangoes")
                .unwrap()
                .collection_name
                .as_str(),
            "bobCo/widgets/mangoes"
        );
        assert!(
            snapshot
                .collection_by_catalog_name("acmeCo/nonexistent")
                .is_none()
        ); // Non-existent name should not match.

        // Verify journal name lookups with exact and more specific matches.
        assert_eq!(
            snapshot
                .collection_by_journal_name("acmeCo/pineapples/1122334455667788/suffix=00")
                .unwrap()
                .collection_name
                .as_str(),
            "acmeCo/pineapples"
        );
        assert_eq!(
            snapshot
                .collection_by_journal_name("bobCo/widgets/mangoes/1122334455667788/suffix=00")
                .unwrap()
                .collection_name
                .as_str(),
            "bobCo/widgets/mangoes"
        );
        assert!(
            snapshot
                .collection_by_journal_name("bobCo/widgets/mangoes")
                .is_none()
        ); // Must be _more_ specific to match.

        // Verify that non-existent journal names return None.
        assert!(
            snapshot
                .collection_by_journal_name("acmeCo/nonexistent/1122334455667788")
                .is_none()
        );
        assert!(
            snapshot
                .collection_by_journal_name("bobCo/widgets/nonexistent/1122334455667788")
                .is_none()
        );
    }

    #[test]
    fn test_data_plane_lookups() {
        let snapshot = Snapshot::build_fixture(None);

        assert_eq!(
            snapshot
                .data_plane_by_catalog_name("ops/dp/public/plane-one")
                .unwrap()
                .data_plane_name
                .as_str(),
            "ops/dp/public/plane-one"
        );
        assert_eq!(
            snapshot
                .data_plane_by_catalog_name("ops/dp/public/plane-two")
                .unwrap()
                .data_plane_name
                .as_str(),
            "ops/dp/public/plane-two"
        );
        assert!(
            snapshot
                .data_plane_by_catalog_name("ops/dp/public/plane-one/1")
                .is_none()
        ); // Non-existent name should not match.
    }

    #[test]
    fn test_verify_data_plane_token() {
        let snapshot = Snapshot::build_fixture(None);
        let now = tokens::now().timestamp() as u64;

        // Create a valid token signed with "key1".
        let claims = proto_gazette::Claims {
            iat: now,
            exp: now + 100,
            cap: proto_gazette::capability::APPEND,
            iss: "fqdn1".to_string(),
            sel: proto_gazette::LabelSelector::default(),
            sub: "subject".to_string(),
        };
        let key = tokens::jwt::EncodingKey::from_secret("key1".as_bytes());
        let token = tokens::jwt::sign(&claims, &key).unwrap();

        // Verify the token against the correct data plane.
        let result = snapshot.verify_data_plane_token("fqdn1", &token).unwrap();
        assert!(result.is_some());
        assert_eq!(result.unwrap().data_plane_fqdn, "fqdn1");

        // Verify the token against an incorrect data plane (wrong FQDN).
        let result = snapshot.verify_data_plane_token("fqdn2", &token).unwrap();
        assert!(result.is_none());

        // Verify an invalid token.
        let invalid_token = "invalid.token";
        let result = snapshot
            .verify_data_plane_token("fqdn1", invalid_token)
            .unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_cordon_at() {
        let snapshot = Snapshot::build_fixture(None);

        // Verify cordon_at for a catalog name covered by a migration in the source data plane.
        let src_data_plane = snapshot
            .data_planes
            .iter()
            .find(|dp| dp.control_id == models::Id::new([1; 8]))
            .unwrap();
        let cordon_time = snapshot.cordon_at("acmeCo/bananas", src_data_plane);
        assert!(cordon_time.is_some());
        assert_eq!(
            cordon_time.unwrap(),
            chrono::DateTime::from_timestamp(200_000, 0).unwrap()
        );

        // Verify cordon_at for a catalog name covered by a migration in the target data plane.
        let tgt_data_plane = snapshot
            .data_planes
            .iter()
            .find(|dp| dp.control_id == models::Id::new([2; 8]))
            .unwrap();
        let cordon_time = snapshot.cordon_at("acmeCo/bananas", tgt_data_plane);
        assert!(cordon_time.is_some());
        assert_eq!(
            cordon_time.unwrap(),
            chrono::DateTime::from_timestamp(200_000, 0).unwrap()
        );

        // Verify cordon_at for a catalog name not covered by any migration.
        let cordon_time = snapshot.cordon_at("acmeCo/nonexistent", src_data_plane);
        assert!(cordon_time.is_none());

        // Verify cordon_at for a catalog name with a more specific prefix match.
        let cordon_time = snapshot.cordon_at("bobCo/widgets/source-squash", src_data_plane);
        assert!(cordon_time.is_some());
        assert_eq!(
            cordon_time.unwrap(),
            chrono::DateTime::from_timestamp(300_000, 0).unwrap()
        );
    }

    /// `is_role_authorized` is the walk behind spec-to-spec publication
    /// checks. Requirements compare through bundle bits: a `write` grant
    /// satisfies a `Viewer` requirement, and a covering prefix grant
    /// authorizes every name beneath it.
    #[test]
    fn test_is_role_authorized() {
        let snapshot = Snapshot::build_fixture(None);

        // Directly granted: bobCo/tires/ reads acmeCo/shared/.
        assert!(snapshot.is_role_authorized(
            "bobCo/tires/capture",
            "acmeCo/shared/collection",
            models::authz::CapabilityBundle::Viewer,
        ));
        // A read grant does not satisfy a Writer requirement.
        assert!(!snapshot.is_role_authorized(
            "bobCo/tires/capture",
            "acmeCo/shared/collection",
            models::authz::CapabilityBundle::Writer,
        ));
        // A write grant satisfies a Viewer requirement: bobCo/ writes bobCo/.
        assert!(snapshot.is_role_authorized(
            "bobCo/widgets/capture",
            "bobCo/tires/collection",
            models::authz::CapabilityBundle::Viewer,
        ));
        // The sibling prefix holds no grant reaching acmeCo/.
        assert!(!snapshot.is_role_authorized(
            "bobCo/widgets/capture",
            "acmeCo/shared/collection",
            models::authz::CapabilityBundle::Viewer,
        ));
    }

    /// Each legacy `capability` value conveys its equivalent bundle's bits,
    /// unioned with the bits of the row's `bundles`.
    #[test]
    fn test_grant_capability_bits() {
        use models::authz::{CapabilityBundle as B, LegacyTier as L};

        let mut cases = Vec::new();
        for legacy in [L::None, L::Read, L::Write, L::Admin] {
            for bundles in [vec![], vec![B::ViewBilling], vec![B::Editor, B::TeamAdmin]] {
                let bits = super::grant_capability_bits(legacy, &bundles);
                cases.push(format!("{legacy:?} + {bundles:?} => {bits:?}"));
            }
        }
        insta::assert_json_snapshot!(cases, @r#"
        [
          "None + [] => EnumSet()",
          "None + [ViewBilling] => EnumSet(ViewBilling)",
          "None + [Editor, TeamAdmin] => EnumSet(CatalogRead | JournalRead | SpecEdit | CreateGrant | DeleteGrant | ManageInviteLinks | QueryServiceAccounts | CreateServiceAccount | CreateApiKey | RevokeApiKey | ViewSecret | EditSecret | DecryptSecret | Delegate | ManageAlerts)",
          "Read + [] => EnumSet(CatalogRead | JournalRead | ViewDataPlanePrivateNetworking)",
          "Read + [ViewBilling] => EnumSet(CatalogRead | JournalRead | ViewDataPlanePrivateNetworking | ViewBilling)",
          "Read + [Editor, TeamAdmin] => EnumSet(CatalogRead | JournalRead | SpecEdit | CreateGrant | DeleteGrant | ManageInviteLinks | ViewDataPlanePrivateNetworking | QueryServiceAccounts | CreateServiceAccount | CreateApiKey | RevokeApiKey | ViewSecret | EditSecret | DecryptSecret | Delegate | ManageAlerts)",
          "Write + [] => EnumSet(CatalogRead | JournalRead | JournalAppend | ViewDataPlanePrivateNetworking)",
          "Write + [ViewBilling] => EnumSet(CatalogRead | JournalRead | JournalAppend | ViewDataPlanePrivateNetworking | ViewBilling)",
          "Write + [Editor, TeamAdmin] => EnumSet(CatalogRead | JournalRead | JournalAppend | SpecEdit | CreateGrant | DeleteGrant | ManageInviteLinks | ViewDataPlanePrivateNetworking | QueryServiceAccounts | CreateServiceAccount | CreateApiKey | RevokeApiKey | ViewSecret | EditSecret | DecryptSecret | Delegate | ManageAlerts)",
          "Admin + [] => EnumSet(CatalogRead | JournalRead | JournalAppend | SpecEdit | CreateGrant | DeleteGrant | ManageInviteLinks | ViewDataPlanePrivateNetworking | ModifyDataPlanePrivateNetworking | ViewBilling | EditBilling | QueryServiceAccounts | CreateServiceAccount | CreateApiKey | RevokeApiKey | ViewSecret | EditSecret | DecryptSecret | Delegate | ManageAlerts | ManageLegal)",
          "Admin + [ViewBilling] => EnumSet(CatalogRead | JournalRead | JournalAppend | SpecEdit | CreateGrant | DeleteGrant | ManageInviteLinks | ViewDataPlanePrivateNetworking | ModifyDataPlanePrivateNetworking | ViewBilling | EditBilling | QueryServiceAccounts | CreateServiceAccount | CreateApiKey | RevokeApiKey | ViewSecret | EditSecret | DecryptSecret | Delegate | ManageAlerts | ManageLegal)",
          "Admin + [Editor, TeamAdmin] => EnumSet(CatalogRead | JournalRead | JournalAppend | SpecEdit | CreateGrant | DeleteGrant | ManageInviteLinks | ViewDataPlanePrivateNetworking | ModifyDataPlanePrivateNetworking | ViewBilling | EditBilling | QueryServiceAccounts | CreateServiceAccount | CreateApiKey | RevokeApiKey | ViewSecret | EditSecret | DecryptSecret | Delegate | ManageAlerts | ManageLegal)"
        ]
        "#);
    }
}
