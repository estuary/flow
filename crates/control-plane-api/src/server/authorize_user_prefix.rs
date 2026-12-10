type Request = models::authorizations::UserPrefixAuthorizationRequest;
type Response = models::authorizations::UserPrefixAuthorization;

#[axum::debug_handler(state=std::sync::Arc<crate::App>)]
#[tracing::instrument(skip(env), err(Debug, level = tracing::Level::WARN))]
pub async fn authorize_user_prefix(
    mut env: crate::Envelope,
    super::Request(Request {
        prefix,
        data_plane,
        capability_bundle,
        started_unix,
    }): super::Request<Request>,
) -> Result<axum::Json<Response>, crate::server::error::ApiError> {
    // Legacy: if `started_unix` is set, then use as the logical request start
    // rounded up to the next second (as it was round down when encoded).
    if started_unix != 0 {
        env.set_started(
            tokens::DateTime::from_timestamp_secs(1 + started_unix as i64).unwrap_or_default(),
        );
    }

    let policy_result = evaluate_authorization(
        env.snapshot(),
        env.subject()?,
        env.claims()?.email.as_deref(),
        &prefix,
        &data_plane,
        capability_bundle,
    );

    // Legacy: if `started_unix` was set then use a custom 200 response for client-side retries.
    let (expiry, (data_plane, mut broker_claims, mut reactor_claims)) =
        match env.authorization_outcome(policy_result).await {
            Ok(ok) => ok,
            Err(crate::ApiError::AuthZRetry(retry)) if started_unix != 0 => {
                return Ok(axum::Json(Response {
                    retry_millis: (retry.retry_after - retry.failed).num_milliseconds() as u64,
                    ..Default::default()
                }));
            }
            Err(err) => return Err(err),
        };

    broker_claims.exp = expiry.timestamp() as u64;
    broker_claims.iat = env.started.timestamp() as u64;
    reactor_claims.exp = expiry.timestamp() as u64;
    reactor_claims.iat = env.started.timestamp() as u64;

    let broker_token = data_plane.sign_claims(broker_claims)?;
    let reactor_token = data_plane.sign_claims(reactor_claims)?;

    Ok(axum::Json(Response {
        broker_token,
        broker_address: data_plane.broker_address.clone(),
        reactor_token,
        reactor_address: data_plane.reactor_address.clone(),
        retry_millis: 0,
    }))
}

fn evaluate_authorization<'s>(
    snapshot: &'s crate::Snapshot,
    subject: &models::authz::Subject,
    user_email: Option<&str>,
    prefix: &models::Prefix,
    data_plane_name: &models::Name,
    capability_bundle: models::authz::CapabilityBundle,
) -> tonic::Result<(
    Option<chrono::DateTime<chrono::Utc>>,
    (
        &'s crate::snapshot::DataPlane,
        proto_gazette::Claims, // Broker claims.
        proto_gazette::Claims, // Reactor claims.
    ),
)> {
    let user_id = subject.user_id;

    let (claim_bits, cap) =
        super::evaluate_user_claims(snapshot, subject, user_email, prefix, capability_bundle)?;
    () = super::evaluate_support_apply(
        snapshot,
        subject,
        user_email,
        prefix,
        capability_bundle,
        claim_bits,
    )?;

    // TODO: no capability bit means "may use this data plane", so this
    // requires the `Viewer` bundle. Such a bit would authorize deploying
    // tasks into the data plane, and operating on them there.
    let (_, ()) = super::evaluate_names_authorization(
        snapshot,
        subject,
        user_email,
        models::authz::CapabilityBundle::Viewer,
        [data_plane_name],
    )?;

    let Some(data_plane) = snapshot.data_plane_by_catalog_name(data_plane_name) else {
        return Err(tonic::Status::not_found(format!(
            "data-plane {data_plane_name} not found"
        )));
    };
    let broker_claims = proto_gazette::Claims {
        cap,
        exp: 0, // Filled later.
        iat: 0, // Filled later.
        iss: data_plane.data_plane_fqdn.clone(),
        sub: user_id.to_string(),
        sel: proto_gazette::broker::LabelSelector {
            include: Some(labels::build_set([
                ("name:prefix", prefix.as_str()),
                ("name:prefix", &format!("recovery/capture/{prefix}")),
                ("name:prefix", &format!("recovery/derivation/{prefix}")),
                ("name:prefix", &format!("recovery/materialize/{prefix}")),
            ])),
            exclude: None,
        },
    };

    let reactor_claims = proto_gazette::Claims {
        cap: cap | proto_flow::capability::NETWORK_PROXY,
        exp: 0, // Filled later.
        iat: 0, // Filled later.
        iss: data_plane.data_plane_fqdn.clone(),
        sub: user_id.to_string(),
        sel: proto_gazette::broker::LabelSelector {
            include: Some(labels::build_set([
                ("id:prefix", format!("capture/{prefix}").as_str()),
                ("id:prefix", &format!("derivation/{prefix}")),
                ("id:prefix", &format!("materialize/{prefix}")),
            ])),
            exclude: None,
        },
    };

    Ok((
        None, // This API does not enforce cordons.
        (data_plane, broker_claims, reactor_claims),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_success_one() {
        let outcome = run(
            uuid::Uuid::from_bytes([32; 16]),
            Some("bob@bob".to_string()),
            models::Prefix::new("bobCo/tires/"),
            models::Name::new("ops/dp/public/plane-two"),
            models::authz::CapabilityBundle::Viewer,
        );

        insta::assert_json_snapshot!(outcome, @r###"
        {
          "Ok": [
            "broker.2",
            {
              "cap": 10,
              "exp": 0,
              "iat": 0,
              "iss": "fqdn2",
              "sel": {
                "include": {
                  "labels": [
                    {
                      "name": "name",
                      "value": "bobCo/tires/",
                      "prefix": true
                    },
                    {
                      "name": "name",
                      "value": "recovery/capture/bobCo/tires/",
                      "prefix": true
                    },
                    {
                      "name": "name",
                      "value": "recovery/derivation/bobCo/tires/",
                      "prefix": true
                    },
                    {
                      "name": "name",
                      "value": "recovery/materialize/bobCo/tires/",
                      "prefix": true
                    }
                  ]
                }
              },
              "sub": "20202020-2020-2020-2020-202020202020"
            },
            "reactor.2",
            {
              "cap": 262154,
              "exp": 0,
              "iat": 0,
              "iss": "fqdn2",
              "sel": {
                "include": {
                  "labels": [
                    {
                      "name": "id",
                      "value": "capture/bobCo/tires/",
                      "prefix": true
                    },
                    {
                      "name": "id",
                      "value": "derivation/bobCo/tires/",
                      "prefix": true
                    },
                    {
                      "name": "id",
                      "value": "materialize/bobCo/tires/",
                      "prefix": true
                    }
                  ]
                }
              },
              "sub": "20202020-2020-2020-2020-202020202020"
            }
          ]
        }
        "###);
    }

    #[test]
    fn test_success_two() {
        let outcome = run(
            uuid::Uuid::from_bytes([32; 16]),
            Some("bob@bob".to_string()),
            models::Prefix::new("acmeCo/shared/stuff/"),
            models::Name::new("ops/dp/public/plane-two"),
            models::authz::CapabilityBundle::Viewer,
        );

        insta::assert_json_snapshot!(outcome, @r###"
        {
          "Ok": [
            "broker.2",
            {
              "cap": 10,
              "exp": 0,
              "iat": 0,
              "iss": "fqdn2",
              "sel": {
                "include": {
                  "labels": [
                    {
                      "name": "name",
                      "value": "acmeCo/shared/stuff/",
                      "prefix": true
                    },
                    {
                      "name": "name",
                      "value": "recovery/capture/acmeCo/shared/stuff/",
                      "prefix": true
                    },
                    {
                      "name": "name",
                      "value": "recovery/derivation/acmeCo/shared/stuff/",
                      "prefix": true
                    },
                    {
                      "name": "name",
                      "value": "recovery/materialize/acmeCo/shared/stuff/",
                      "prefix": true
                    }
                  ]
                }
              },
              "sub": "20202020-2020-2020-2020-202020202020"
            },
            "reactor.2",
            {
              "cap": 262154,
              "exp": 0,
              "iat": 0,
              "iss": "fqdn2",
              "sel": {
                "include": {
                  "labels": [
                    {
                      "name": "id",
                      "value": "capture/acmeCo/shared/stuff/",
                      "prefix": true
                    },
                    {
                      "name": "id",
                      "value": "derivation/acmeCo/shared/stuff/",
                      "prefix": true
                    },
                    {
                      "name": "id",
                      "value": "materialize/acmeCo/shared/stuff/",
                      "prefix": true
                    }
                  ]
                }
              },
              "sub": "20202020-2020-2020-2020-202020202020"
            }
          ]
        }
        "###);
    }

    #[test]
    fn test_not_authorized_to_prefix() {
        let outcome = run(
            uuid::Uuid::from_bytes([32; 16]),
            Some("bob@bob".to_string()),
            models::Prefix::new("acmeCo/whoosh/"),
            models::Name::new("ops/dp/public/plane-two"),
            models::authz::CapabilityBundle::Writer,
        );

        insta::assert_json_snapshot!(outcome, @r#"
        {
          "Err": {
            "status": 403,
            "error": "the presented credential (user: bob@bob) lacks the journal and shard capability bits of the Writer capability bundle against 'acmeCo/whoosh/'"
          }
        }
        "#);
    }

    #[test]
    fn test_not_authorized_to_data_plane() {
        let outcome = run(
            uuid::Uuid::from_bytes([32; 16]),
            Some("bob@bob".to_string()),
            models::Prefix::new("bobCo/tires/"),
            models::Name::new("ops/dp/private/something"),
            models::authz::CapabilityBundle::Viewer,
        );

        insta::assert_json_snapshot!(outcome, @r###"
        {
          "Err": {
            "status": 403,
            "error": "the presented credential (user: bob@bob) lacks the capability bits required for this operation against 'ops/dp/private/something'"
          }
        }
        "###);
    }

    #[test]
    fn test_data_plane_not_found() {
        let outcome = run(
            uuid::Uuid::from_bytes([32; 16]),
            Some("bob@bob".to_string()),
            models::Prefix::new("bobCo/tires/"),
            models::Name::new("ops/dp/public/plane-missing"),
            models::authz::CapabilityBundle::Viewer,
        );

        insta::assert_json_snapshot!(outcome, @r###"
        {
          "Err": {
            "status": 404,
            "error": "data-plane ops/dp/public/plane-missing not found"
          }
        }
        "###);
    }

    #[test]
    fn test_capability_bundle_too_high() {
        let outcome = run(
            uuid::Uuid::from_bytes([32; 16]),
            Some("bob@bob".to_string()),
            models::Prefix::new("acmeCo/shared/stuff/"),
            models::Name::new("ops/dp/public/plane-two"),
            models::authz::CapabilityBundle::Writer,
        );

        insta::assert_json_snapshot!(outcome, @r#"
        {
          "Err": {
            "status": 403,
            "error": "the presented credential (user: bob@bob) lacks the journal and shard capability bits of the Writer capability bundle against 'acmeCo/shared/stuff/'"
          }
        }
        "#);
    }

    #[test]
    fn test_bob_cannot_get_admin_even_with_admin_grant() {
        // bob@bob has admin capability on bobCo/tires/ but lacks estuary_support/
        let outcome = run(
            uuid::Uuid::from_bytes([32; 16]),
            Some("bob@bob".to_string()),
            models::Prefix::new("bobCo/tires/"),
            models::Name::new("ops/dp/public/plane-two"),
            models::authz::CapabilityBundle::Admin,
        );

        insta::assert_json_snapshot!(outcome, @r###"
        {
          "Err": {
            "status": 403,
            "error": "the presented credential (user: bob@bob) requests APPLY to 'bobCo/tires/' through the Admin capability bundle, and APPLY requires the Admin capability bundle on 'estuary_support/'"
          }
        }
        "###);
    }

    #[test]
    fn test_admin_with_estuary_support_grant() {
        // alice@alice has estuary_support/ grant and can get admin capability
        let outcome = run(
            uuid::Uuid::from_bytes([64; 16]),
            Some("alice@alice".to_string()),
            models::Prefix::new("aliceCo/"),
            models::Name::new("ops/dp/public/plane-two"),
            models::authz::CapabilityBundle::Admin,
        );

        insta::assert_json_snapshot!(outcome, @r###"
        {
          "Ok": [
            "broker.2",
            {
              "cap": 30,
              "exp": 0,
              "iat": 0,
              "iss": "fqdn2",
              "sel": {
                "include": {
                  "labels": [
                    {
                      "name": "name",
                      "value": "aliceCo/",
                      "prefix": true
                    },
                    {
                      "name": "name",
                      "value": "recovery/capture/aliceCo/",
                      "prefix": true
                    },
                    {
                      "name": "name",
                      "value": "recovery/derivation/aliceCo/",
                      "prefix": true
                    },
                    {
                      "name": "name",
                      "value": "recovery/materialize/aliceCo/",
                      "prefix": true
                    }
                  ]
                }
              },
              "sub": "40404040-4040-4040-4040-404040404040"
            },
            "reactor.2",
            {
              "cap": 262174,
              "exp": 0,
              "iat": 0,
              "iss": "fqdn2",
              "sel": {
                "include": {
                  "labels": [
                    {
                      "name": "id",
                      "value": "capture/aliceCo/",
                      "prefix": true
                    },
                    {
                      "name": "id",
                      "value": "derivation/aliceCo/",
                      "prefix": true
                    },
                    {
                      "name": "id",
                      "value": "materialize/aliceCo/",
                      "prefix": true
                    }
                  ]
                }
              },
              "sub": "40404040-4040-4040-4040-404040404040"
            }
          ]
        }
        "###);
    }

    #[derive(serde::Serialize)]
    enum Outcome {
        Ok((String, proto_gazette::Claims, String, proto_gazette::Claims)),
        Err { status: u16, error: String },
    }

    fn run(
        user_id: uuid::Uuid,
        email: Option<String>,
        prefix: models::Prefix,
        data_plane: models::Name,
        capability_bundle: models::authz::CapabilityBundle,
    ) -> Outcome {
        let snapshot = crate::Snapshot::build_fixture(None);
        let subject = models::authz::Subject::unrestricted(user_id);

        match evaluate_authorization(
            &snapshot,
            &subject,
            email.as_deref(),
            &prefix,
            &data_plane,
            capability_bundle,
        ) {
            Ok((_cordon_at, (data_plane, mut broker_claims, mut reactor_claims))) => {
                // Zero out timestamps for stable snapshots.
                broker_claims.iat = 0;
                broker_claims.exp = 0;
                reactor_claims.iat = 0;
                reactor_claims.exp = 0;

                Outcome::Ok((
                    data_plane.broker_address.clone(),
                    broker_claims,
                    data_plane.reactor_address.clone(),
                    reactor_claims,
                ))
            }
            Err(status) => Outcome::Err {
                status: tokens::rest::grpc_status_code_to_http(status.code()),
                error: status.message().to_string(),
            },
        }
    }

    // Integration tests below use sqlx::test with actual database
    use crate::test_server;
    use flow_client_next as flow_client;

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_user_prefix_auth_success(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;
        let user_tokens = server.make_fixed_user_tokens(uuid::Uuid::from_bytes([0x11; 16]), None);
        tokio::time::pause();

        let source = flow_client::workflows::UserPrefixAuth {
            client: server.rest_client(),
            user_tokens: user_tokens.clone(),
            prefix: models::Prefix::new("aliceCo/"),
            data_plane: models::Name::new("ops/dp/public/aws-us-west-2-c1"),
            capability_bundle: models::authz::CapabilityBundle::Writer,
        };
        let refresh = tokens::watch(source).ready_owned().await;

        insta::assert_json_snapshot!(
            refresh.token().result().unwrap(),
            {".brokerToken" => "<redacted>", ".reactorToken" => "<redacted>"},
            @r###"
            {
              "brokerAddress": "broker.dp.one",
              "brokerToken": "<redacted>",
              "reactorAddress": "reactor.dp.one",
              "reactorToken": "<redacted>",
              "retryMillis": 0
            }
            "###,
        );
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_user_prefix_auth_failure(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        let server = test_server::TestServer::start(
            pool.clone(),
            test_server::snapshot(pool.clone(), true).await,
        )
        .await;
        let user_tokens = server.make_fixed_user_tokens(
            uuid::Uuid::from_bytes([0x11; 16]),
            Some("alice@example.com"),
        );
        tokio::time::pause();

        let source = flow_client::workflows::UserPrefixAuth {
            client: server.rest_client(),
            user_tokens: user_tokens.clone(),
            prefix: models::Prefix::new("Some/Other/Prefix/"),
            data_plane: models::Name::new("ops/dp/public/aws-us-west-2-c1"),
            capability_bundle: models::authz::CapabilityBundle::Writer,
        };
        let refresh = tokens::watch(source).ready_owned().await;

        insta::assert_debug_snapshot!(
            refresh.token().result().unwrap_err(),
            @r#"
        Status {
            code: PermissionDenied,
            message: "the presented credential (user: alice@example.com) lacks the journal and shard capability bits of the Writer capability bundle against 'Some/Other/Prefix/'",
            source: None,
        }
        "#,
        );
    }
}
