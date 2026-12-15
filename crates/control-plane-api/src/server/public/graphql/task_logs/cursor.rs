use super::{Failure, TaskLogRead};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::Mac;

pub(super) type Signer = hmac::Hmac<sha2::Sha256>;

/// Only offsets, counts and expiry travel on the wire. The keyed context
/// binds them to the exact read without exposing a search term or its hash.
pub(super) struct Cursors(Signer);

impl Cursors {
    pub fn new(
        grant: &super::access::Grant<'_>,
        spec: models::Id,
        claims: &crate::ControlClaims,
        key: &Signer,
        filter: &task_logs::Filter,
    ) -> Self {
        let context = serde_json::to_vec(&(
            claims.sub,
            &claims.prefix_mask,
            &claims.capability_mask,
            &grant.task,
            spec,
            &grant.shard,
            grant.plane.control_id,
            &grant.journal,
            filter,
        ))
        .unwrap();
        Self(key.clone().chain_update(context))
    }

    fn signer(&self, read: TaskLogRead) -> Signer {
        self.0.clone().chain_update(match read {
            TaskLogRead::History => b"H",
            TaskLogRead::Follow => b"F",
        })
    }

    pub fn encode(&self, read: TaskLogRead, cursor: task_logs::Cursor) -> String {
        let expires = tokens::now().timestamp() + 3600;
        let mut body = serde_json::to_vec(&(expires, cursor)).unwrap();
        let mac = self
            .signer(read)
            .chain_update(&body)
            .finalize()
            .into_bytes();
        body.extend_from_slice(&mac);
        URL_SAFE_NO_PAD.encode(body)
    }

    pub fn decode(&self, read: TaskLogRead, token: &str) -> Result<task_logs::Cursor, Failure> {
        let invalid = Failure::InvalidCursor;
        let decoded = URL_SAFE_NO_PAD.decode(token).map_err(|_| invalid)?;
        let (body, mac) = decoded.split_at(decoded.len().checked_sub(32).ok_or(invalid)?);
        self.signer(read)
            .chain_update(body)
            .verify_slice(mac)
            .map_err(|_| invalid)?;
        let (expires, cursor): (i64, task_logs::Cursor) =
            serde_json::from_slice(body).map_err(|_| invalid)?;
        if expires <= tokens::now().timestamp() {
            return Err(invalid);
        }
        Ok(cursor)
    }
}
