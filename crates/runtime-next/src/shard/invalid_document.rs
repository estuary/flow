//! Handling of documents which fail schema validation.
//!
//! A [`doc::FailedValidation`] describes where validation failed, and holds the
//! values found there apart. If the task enables it, a [`Handler`] seals those
//! values into an encrypted overlay of a single task log, and the session's
//! error has no values. Otherwise it merges the values into the error.
use anyhow::Context;

/// Shard-label feature flag (under the `estuary.dev/flag/` prefix) that, when
/// set to `"true"`, keeps document values out of the task's validation errors.
const ENCRYPTED_OVERLAY_FLAG: &str = "encrypted-overlay";

/// Bound on a logged overlay, which keeps logs to a size that is quick to read.
const MAX_SEALED_LEN: usize = 64 << 10;

/// Handles the invalid documents of a session.
pub(crate) struct Handler {
    // If None, merge values into errors instead of logging them.
    // TODO(johnny): With ENCRYPTED_OVERLAY_FLAG removed, this is None only for
    // processes which have no auth key.
    sealer: Option<overlay::Sealer>,
    logs_journal: String,
}

impl Handler {
    /// `sealer` is None if this process has no auth key, as in local previews.
    /// Nobody could open its overlays, so errors then show their values.
    pub fn new(sealer: Option<&overlay::Sealer>, labeling: &ops::proto::ShardLabeling) -> Self {
        let enabled = crate::leader::flag_enabled(&labeling.flags, ENCRYPTED_OVERLAY_FLAG);

        Self {
            sealer: sealer.filter(|_| enabled).cloned(),
            logs_journal: labeling.logs_journal.clone(),
        }
    }

    /// Map the `err` of a failed session into the error to return. If an invalid
    /// document caused it, then its values are either logged or merged.
    pub fn on_error(&self, logger: &impl crate::Logger, mut err: anyhow::Error) -> anyhow::Error {
        // Render the causes which precede the validation failure.
        let error = err
            .chain()
            .take_while(|cause| !cause.is::<doc::FailedValidation>())
            .map(|cause| cause.to_string())
            .collect::<Vec<_>>()
            .join(": ");

        let Some(failed) = doc::combine::failed_validation_mut(&mut err) else {
            return err;
        };
        let Some(sealer) = &self.sealer else {
            failed.merge_values();
            return err;
        };

        let overlay = failed
            .take_values()
            .context("values could not be redacted")
            .and_then(|values| self.seal_within(sealer, values, MAX_SEALED_LEN))
            .inspect_err(|err| {
                tracing::warn!(?err, "logging an invalid document without its values")
            })
            .ok();

        logger.event(crate::LogEvent::InvalidDocument {
            error: &error,
            failed,
            overlay: overlay.as_deref(),
        });
        err
    }

    fn seal(
        &self,
        sealer: &overlay::Sealer,
        values: &doc::validation::DocumentValues,
    ) -> anyhow::Result<String> {
        sealer.seal(&overlay::Contents {
            journal: self.logs_journal.clone(),
            overlay: serde_json::json!({
                "fields": {(crate::logger::INVALID_DOCUMENT_FIELD): values},
            }),
        })
    }

    /// Seal `values`, leaving some out if the overlay would exceed `max_len`.
    fn seal_within(
        &self,
        sealer: &overlay::Sealer,
        mut values: doc::validation::DocumentValues,
        max_len: usize,
    ) -> anyhow::Result<String> {
        let sealed = self.seal(sealer, &values)?;
        if sealed.len() <= max_len {
            return Ok(sealed);
        }

        // Keep the values at failed locations, which matter most. If there are
        // too many of them then keep the first ones.
        values.document = "<omitted because it is too large to log>".into();

        loop {
            let sealed = self.seal(sealer, &values)?;
            if sealed.len() <= max_len {
                return Ok(sealed);
            }
            let kept = &mut values.instance_values;
            anyhow::ensure!(!kept.is_empty(), "sealed values are too large to log");
            kept.truncate(kept.len() / 2);
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    const AUTH_KEY: &str = "dGVzdA=="; // "test"

    /// Build the Handler of a task which does or doesn't set the flag.
    fn handler(enabled: bool) -> Handler {
        let labeling = ops::proto::ShardLabeling {
            flags: [(ENCRYPTED_OVERLAY_FLAG.to_string(), enabled.to_string())].into(),
            logs_journal: "ops/logs/name=acmeCo%2Ftask".to_string(),
            ..Default::default()
        };
        let sealer = overlay::Sealer::from_base64_keys(AUTH_KEY).unwrap();
        Handler::new(sealer.as_ref(), &labeling)
    }

    fn validator(schema: &[u8]) -> doc::Validator {
        doc::Validator::new(doc::validation::build_bundle(schema).unwrap()).unwrap()
    }

    fn invalid(doc: serde_json::Value) -> doc::FailedValidation {
        validator(
            br#"{
                "properties": {
                    "count": {"type": "integer"},
                    "hashed": {"type": "integer", "redact": {"strategy": "sha256"}}
                }
            }"#,
        )
        .validate(&doc, |_| None)
        .unwrap_err()
    }

    /// An error as a scan returns it, from a Validator.
    fn scan_error() -> anyhow::Error {
        Err::<(), _>(invalid(
            serde_json::json!({"id": 1, "count": "many", "hashed": "abc"}),
        ))
        .context("source document of binding 0 is invalid")
        .context("scanning")
        .unwrap_err()
    }

    /// An error as a combiner returns it.
    fn combine_error() -> anyhow::Error {
        let spec = doc::combine::Spec::with_one_binding(
            true,
            Vec::new(),
            "acmeCo/collection",
            b"salt".to_vec(),
            validator(br#"{"properties": {"count": {"type": "integer"}}}"#),
        );
        let memtable = doc::combine::MemTable::new(spec);
        let doc = doc::HeapNode::from_node(&serde_json::json!({"count": "many"}), memtable.alloc());
        memtable.add(0, doc, false).unwrap();

        memtable
            .try_into_drainer()
            .and_then(|drainer| drainer.collect::<Result<Vec<_>, _>>())
            .map(|_| ())
            .context("draining")
            .unwrap_err()
    }

    /// Handle `err` with the flag set. Returns its log, both as written and with
    /// its overlay merged.
    fn log(err: anyhow::Error) -> (serde_json::Value, serde_json::Value) {
        let logger = crate::logger::RecordingLogger::default();
        let err = handler(true).on_error(&logger, err);
        assert!(!format!("{err:?} {err:#}").contains("many"));

        let logs = logger.logs.lock().unwrap();
        let [log] = logs.as_slice() else {
            panic!("expected one log, not {logs:?}");
        };
        let mut plain = serde_json::to_value(log).unwrap();
        plain["ts"] = "<ts>".into();

        let sealed = plain["fields"][overlay::FIELD].as_str().unwrap();
        assert!(sealed.len() <= MAX_SEALED_LEN);
        let contents = overlay::open([b"test".as_slice()], sealed).unwrap();
        assert_eq!(contents.journal, "ops/logs/name=acmeCo%2Ftask");

        let mut merged = plain.clone();
        overlay::merge(&mut merged, contents.overlay);
        for log in [&mut plain, &mut merged] {
            log["fields"][overlay::FIELD] = "<sealed>".into();
        }
        (plain, merged)
    }

    #[test]
    fn logs_an_invalid_document() {
        insta::assert_json_snapshot!(log(scan_error()));
    }

    #[test]
    fn logs_an_invalid_document_of_a_combiner() {
        let (plain, merged) = log(combine_error());
        assert_eq!(
            plain["fields"]["validation"]["document"],
            serde_json::Value::Null
        );
        assert_eq!(
            merged["fields"]["validation"]["document"],
            serde_json::json!({"count": "many"})
        );
    }

    /// Without the flag, or without an auth key, errors show values and nothing
    /// is logged.
    #[test]
    fn merges_values_into_errors() {
        let logger = crate::logger::RecordingLogger::default();
        let labeling = ops::proto::ShardLabeling {
            flags: [(ENCRYPTED_OVERLAY_FLAG.to_string(), "true".to_string())].into(),
            ..Default::default()
        };
        let mut errors = Vec::new();

        for handler in [handler(false), Handler::new(None, &labeling)] {
            for err in [scan_error(), combine_error()] {
                errors.push(format!("{:#}", handler.on_error(&logger, err)));
            }
        }
        assert!(logger.logs.lock().unwrap().is_empty());
        assert_eq!(errors[..2], errors[2..]);
        insta::assert_snapshot!(errors[..2].join("\n---\n"));
    }

    /// The bound on logged overlays doesn't apply to merged values.
    #[test]
    fn handles_a_large_document() {
        let mut doc: serde_json::Map<_, _> = (0..400)
            .map(|i| (format!("property{i}"), "x".repeat(400).into()))
            .collect();
        doc.insert("count".to_string(), "many".into());
        let doc = serde_json::Value::Object(doc);

        let (_, merged) = log(invalid(doc.clone()).into());
        insta::assert_json_snapshot!(merged["fields"]);

        let logger = crate::logger::RecordingLogger::default();
        let err = handler(false).on_error(&logger, invalid(doc.clone()).into());
        let failed = err.downcast_ref::<doc::FailedValidation>().unwrap();
        assert_eq!(failed.document(), Some(&doc));
    }

    #[test]
    fn keeps_the_first_of_too_many_values() {
        let doc: serde_json::Map<_, _> = (0..1_000)
            .map(|i| (format!("property{i}"), "x".repeat(200).into()))
            .collect();
        let failed = validator(br#"{"additionalProperties": {"type": "integer"}}"#)
            .validate(&serde_json::Value::Object(doc), |_| None)
            .unwrap_err();

        let (_, merged) = log(failed.into());
        let output = merged["fields"]["validation"]["basic_output"]
            .as_array()
            .unwrap();
        let kept = output
            .iter()
            .take_while(|error| error.get("instanceValue").is_some())
            .count();
        assert_eq!((output.len(), kept), (1_000, 125));
    }

    #[test]
    fn logs_without_values_which_cannot_be_redacted() {
        let mut failed = invalid(serde_json::json!({"count": "many"}));
        _ = failed.take_values();

        let logger = crate::logger::RecordingLogger::default();
        _ = handler(true).on_error(&logger, failed.into());
        let logs = logger.logs.lock().unwrap();
        assert_eq!(logs.len(), 1);
        assert!(!logs[0].fields_json_map.contains_key(overlay::FIELD));
    }

    #[test]
    fn ignores_other_errors() {
        let logger = crate::logger::RecordingLogger::default();
        let err = handler(true).on_error(&logger, anyhow::anyhow!("other"));
        assert_eq!(err.to_string(), "other");
        assert!(logger.logs.lock().unwrap().is_empty());
    }
}
