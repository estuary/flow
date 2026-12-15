use super::{Failure, TaskLogRead};
use crate::server::authorize_user_task::evaluate_authorization;
use hmac::Mac;
use std::sync::Arc;
use std::time::Duration;

type Active = (uuid::Uuid, models::Name, TaskLogRead);

pub(crate) struct Reads {
    pub(super) signer: super::cursor::Signer,
    active: std::sync::Mutex<std::collections::HashSet<Active>>,
}

impl Reads {
    pub(crate) fn new(secret: &[u8]) -> Self {
        // Domain separation keeps cursors independent of JWTs while allowing
        // another API instance to continue the scan.
        let key = super::cursor::Signer::new_from_slice(secret)
            .unwrap()
            .chain_update(b"estuary/task-logs/v1")
            .finalize()
            .into_bytes();
        Self {
            signer: super::cursor::Signer::new_from_slice(&key).unwrap(),
            active: Default::default(),
        }
    }
}

/// A slow response retains its reader even when HTTP backpressure stops
/// polling it. Keep the slot until the reader is dropped.
pub(super) struct Permit {
    app: Arc<crate::App>,
    key: Active,
}

impl Permit {
    pub fn acquire(
        app: &Arc<crate::App>,
        grant: &Grant<'_>,
        read: TaskLogRead,
    ) -> Result<Self, Failure> {
        let key = (grant.subject.user_id, grant.task.clone(), read);
        let mut active = app.task_log_reads.active.lock().unwrap();
        let owner = models::tenant_from(&grant.task);
        if active.len() >= 8
            || active.contains(&key)
            || active
                .iter()
                .filter(|(_, name, _)| name.starts_with(owner))
                .count()
                >= 4
        {
            return Err(Failure::Busy);
        }
        active.insert(key.clone());
        Ok(Self {
            app: app.clone(),
            key,
        })
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.app
            .task_log_reads
            .active
            .lock()
            .unwrap()
            .remove(&self.key);
    }
}

pub(super) struct Grant<'a> {
    subject: &'a models::authz::Subject,
    pub task: models::Name,
    pub plane: &'a crate::snapshot::DataPlane,
    pub journal: String,
    pub shard: String,
    pub expires: u64,
    claims: proto_gazette::Claims,
}

pub(super) async fn authorize<'a>(
    env: &'a crate::Envelope,
    name: String,
) -> async_graphql::Result<Grant<'a>> {
    let task = models::Name::new(name);
    if !task.contains('/') || validator::Validate::validate(&task).is_err() {
        return Err(Failure::InvalidInput.into());
    }
    let subject = env.subject().map_err(|_| Failure::Forbidden)?;
    let policy = evaluate_authorization(
        env.snapshot(),
        subject,
        env.claims()?.email.as_deref(),
        &task,
        models::authz::CapabilityBundle::Viewer,
    );
    let (expiry, (plane, claims, journal, _, _, shard)) = match env
        .authorization_outcome(policy)
        .await
    {
        Ok(ok) => ok,
        Err(crate::ApiError::Status(status)) if status.code() == tonic::Code::PermissionDenied => {
            return Err(async_graphql::Error::new_with_source(
                super::super::authorization::AuthorizationDenied {
                    capability_bits: models::authz::CapabilityBit::JournalRead.into(),
                    message: "Task log access denied".to_string(),
                },
            ));
        }
        Err(crate::ApiError::Status(status))
            if matches!(
                status.code(),
                tonic::Code::Internal
                    | tonic::Code::Unavailable
                    | tonic::Code::DeadlineExceeded
                    | tonic::Code::NotFound
            ) =>
        {
            return Err(Failure::Unavailable.into());
        }
        Err(error) => return Err(error.into()),
    };
    let expires = (expiry.timestamp() as u64)
        .min(env.claims()?.exp)
        .min(tokens::now().timestamp() as u64 + 45);
    if tokens::now().timestamp() as u64 >= expires {
        return Err(Failure::Forbidden.into());
    }
    Ok(Grant {
        subject,
        task,
        plane,
        claims,
        journal,
        shard,
        expires,
    })
}

impl Grant<'_> {
    pub fn client(&self) -> Result<gazette::journal::Client, Failure> {
        static FRAGMENTS: std::sync::LazyLock<reqwest::Client> =
            std::sync::LazyLock::new(gazette::journal::Client::new_fragment_client);
        let mut claims = self.claims.clone();
        claims.iat = tokens::now().timestamp() as u64;
        claims.exp = self.expires;
        claims.sel.include = Some(labels::build_set([("name", self.journal.as_str())]));
        let token = self
            .plane
            .sign_claims(claims)
            .map_err(|_| Failure::Unavailable)?;
        let metadata = proto_grpc::Metadata::new()
            .with_bearer_token(&token)
            .map_err(|_| Failure::Unavailable)?;
        Ok(gazette::journal::Client::new(
            self.plane.broker_address.clone(),
            FRAGMENTS.clone(),
            metadata,
            gazette::Router::new("local"),
        ))
    }

    /// The task owner controls whether the API may process journal content. A
    /// missing policy or an out-of-date task placement can only allow direct reads.
    pub(super) async fn eligible(
        &self,
        app: &crate::App,
        shard: &str,
    ) -> Result<Option<models::Id>, Failure> {
        if !app.filtered_task_logs {
            return Ok(None);
        }
        let owner = models::tenant_from(&self.task);
        // Snapshot::new appends a slash to make this a prefix.
        let Some(shard) = shard.strip_suffix('/') else {
            return Ok(None);
        };
        let query = sqlx::query_scalar!(
            r#"SELECT l.id AS "id!: models::Id"
             FROM live_specs l JOIN tenants t ON t.tenant = $1::text
            WHERE l.catalog_name = $2::text AND l.data_plane_id = $3::flowid
              AND l.shard_template_id = $4 AND NOT t.sensitive"#,
            owner,
            self.task.as_str(),
            self.plane.control_id as models::Id,
            shard,
        );
        match tokio::time::timeout(Duration::from_secs(2), query.fetch_optional(&app.pg_pool)).await
        {
            Ok(Ok(id)) => Ok(id),
            _ => {
                tracing::warn!("task log policy unavailable");
                Err(Failure::Unavailable)
            }
        }
    }

    pub async fn check(&self, app: &crate::App, spec: models::Id) -> Result<(), Failure> {
        let refresh = app.snapshot.token();
        let snapshot = refresh.result().map_err(|_| Failure::Unavailable)?;
        let Ok((cordon, (plane, _, journal, _, _, shard))) = evaluate_authorization(
            snapshot,
            self.subject,
            None,
            &self.task,
            models::authz::CapabilityBundle::Viewer,
        ) else {
            return Err(Failure::Forbidden);
        };
        if refresh.is_expired()
            || snapshot.is_user_disabled(self.subject.user_id, tokens::now())
            || plane.control_id != self.plane.control_id
            || journal != self.journal
            || self.eligible(app, &shard).await? != Some(spec)
            || cordon.is_some_and(|deadline| deadline <= tokens::now())
            || tokens::now().timestamp() as u64 >= self.expires
        {
            return Err(Failure::Forbidden);
        }
        // A task reset can keep both the journal name and live spec ID.
        if shard != self.shard {
            return Err(Failure::InvalidCursor);
        }
        Ok(())
    }
}
