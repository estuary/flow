use crate::server::public::graphql::PgDataLoader;
use async_graphql::{Context, connection};
use chrono::{DateTime, Utc};
use std::collections::HashMap;

#[derive(async_graphql::SimpleObject, Clone, Debug)]
#[graphql(complex)]
pub struct SpecPublicationHistoryItem {
    /// The id of the publication
    pub publication_id: models::Id,
    /// Type of the published catalog specification, if recorded.
    /// This may be null for a deletion.
    pub catalog_type: Option<models::CatalogType>,
    /// Timestamp of the publication
    pub published_at: DateTime<Utc>,
    /// The id of the user who created the publication
    pub user_id: uuid::Uuid,
    /// The email of the user who created the publication, if known
    pub user_email: Option<String>,
    /// The full name of the user who created the publication, if known
    pub user_full_name: Option<String>,
    /// The URL of an avatar image for the user who created the publication, if known
    pub user_avatar_url: Option<String>,
    /// Description of the publication, including any automated model updates
    /// performed as part of the publication
    pub detail: Option<String>,
    #[graphql(skip)]
    pub model: Option<models::RawValue>,
}

#[async_graphql::ComplexObject]
impl SpecPublicationHistoryItem {
    /// Catalog specification published by this publication, or null for a deletion.
    pub async fn model<'a>(&'a self) -> Option<async_graphql::Json<&'a models::RawValue>> {
        self.model.as_ref().map(|model| async_graphql::Json(model))
    }
}

/// Key for loading a publication of a given spec.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PublicationInfoKey {
    pub catalog_name: models::Name,
    /// None selects the most recent publication.
    pub publication_id: Option<models::Id>,
    pub include_model: bool,
}

impl async_graphql::dataloader::Loader<PublicationInfoKey> for PgDataLoader {
    type Value = SpecPublicationHistoryItem;

    type Error = String;

    async fn load(
        &self,
        keys: &[PublicationInfoKey],
    ) -> Result<HashMap<PublicationInfoKey, Self::Value>, Self::Error> {
        let names: Vec<&'_ str> = keys.iter().map(|n| n.catalog_name.as_str()).collect();
        let publication_ids: Vec<Option<models::Id>> =
            keys.iter().map(|k| k.publication_id).collect();
        let include_models: Vec<bool> = keys.iter().map(|k| k.include_model).collect();
        let rows = sqlx::query!(
            r#"select
                ls.catalog_name as "catalog_name!: models::Name",
                args.publication_id as "requested_publication_id: models::Id",
                args.include_model as "include_model!: bool",
                ps.pub_id as "publication_id!: models::Id",
                ps.spec_type as "catalog_type: models::CatalogType",
                ps.published_at as "published_at!: DateTime<Utc>",
                ps.user_id as "user_id!: uuid::Uuid",
                u.email as "user_email: String",
                u.raw_user_meta_data->>'picture' as "user_avatar_url: String",
                u.raw_user_meta_data->>'full_name' as "user_full_name: String",
                ps.detail as "detail: String",
                case when args.include_model then ps.spec else null end as "model: models::RawValue"
              from unnest($1::catalog_name[], $2::flowid[], $3::boolean[]) as args(name, publication_id, include_model)
              join live_specs ls on args.name = ls.catalog_name
              join publication_specs ps on ls.id = ps.live_spec_id and ps.pub_id = coalesce(args.publication_id, ls.last_pub_id)
              left outer join auth.users u on ps.user_id = u.id
            "#,
            &names as &[&str],
            &publication_ids as &[Option<models::Id>],
            &include_models as &[bool]
        )
        .fetch_all(&self.0)
        .await
        .map_err(|e| format!("failed to fetch publication info: {e}"))?;

        let results = rows
            .into_iter()
            .map(|row| {
                let key = PublicationInfoKey {
                    catalog_name: row.catalog_name,
                    publication_id: row.requested_publication_id,
                    include_model: row.include_model,
                };
                let val = SpecPublicationHistoryItem {
                    publication_id: row.publication_id,
                    catalog_type: row.catalog_type,
                    published_at: row.published_at,
                    user_id: row.user_id,
                    user_email: row.user_email,
                    user_avatar_url: row.user_avatar_url,
                    user_full_name: row.user_full_name,
                    detail: row.detail,
                    model: row.model,
                };
                (key, val)
            })
            .collect();
        Ok(results)
    }
}

use super::TimestampCursor;

pub type SpecHistoryConnection = async_graphql::connection::Connection<
    TimestampCursor,
    SpecPublicationHistoryItem,
    connection::EmptyFields,
    connection::EmptyFields,
    connection::DefaultConnectionName,
    connection::DefaultEdgeName,
    connection::DisableNodesField,
>;

/// Fetches the publication history for a given live spec, **without performing
/// any authorization checks**.
pub async fn fetch_spec_history_no_authz(
    ctx: &Context<'_>,
    catalog_name: models::Name,
    include_model: bool,
    after: Option<String>,
    first: Option<i32>,
    before: Option<String>,
    last: Option<i32>,
) -> async_graphql::Result<SpecHistoryConnection> {
    const DEFAULT_PAGE_SIZE: usize = 10;

    let loader = ctx.data::<async_graphql::dataloader::DataLoader<PgDataLoader>>()?;

    connection::query_with::<TimestampCursor, _, _, _, async_graphql::Error>(
        after,
        before,
        first,
        last,
        |after, before, first, last| async move {
            let backward = before.is_some() || last.is_some();
            let (cursor, limit) = if backward {
                (before, last)
            } else {
                (after, first)
            };
            let bound = match cursor {
                Some(TimestampCursor(bound)) => bound,
                None if backward => tokens::now() + chrono::Duration::minutes(5),
                None => "2020-01-01T00:00:00Z".parse().unwrap(),
            };

            let (nodes, has_more) = loader
                .load_one(SpecHistoryKey {
                    catalog_name,
                    include_model,
                    bound,
                    limit: limit.unwrap_or(DEFAULT_PAGE_SIZE),
                    backward,
                })
                .await?
                .unwrap_or_default();

            let edges = nodes
                .into_iter()
                .map(|node| {
                    async_graphql::connection::Edge::new(TimestampCursor(node.published_at), node)
                })
                .collect();
            let mut conn = SpecHistoryConnection::new(backward && has_more, !backward && has_more);
            conn.edges = edges;
            async_graphql::Result::Ok(conn)
        },
    )
    .await
}

/// Key for loading one page of a spec's publication history.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SpecHistoryKey {
    catalog_name: models::Name,
    include_model: bool,
    /// Exclusive bound on `published_at`, from which the page extends.
    bound: DateTime<Utc>,
    limit: usize,
    /// Whether the page holds publications before `bound`, rather than after it.
    backward: bool,
}

impl async_graphql::dataloader::Loader<SpecHistoryKey> for PgDataLoader {
    /// Publications in ascending order, and whether more lie beyond the page.
    type Value = (Vec<SpecPublicationHistoryItem>, bool);

    type Error = String;

    #[tracing::instrument(name = "SpecHistoryKey.load", skip_all, fields(keys = keys.len()))]
    async fn load(
        &self,
        keys: &[SpecHistoryKey],
    ) -> Result<HashMap<SpecHistoryKey, Self::Value>, Self::Error> {
        let names: Vec<&str> = keys.iter().map(|k| k.catalog_name.as_str()).collect();
        let include_models: Vec<bool> = keys.iter().map(|k| k.include_model).collect();
        let bounds: Vec<DateTime<Utc>> = keys.iter().map(|k| k.bound).collect();
        // One more than the page, to learn whether there are more.
        let limits: Vec<i64> = keys.iter().map(|k| k.limit as i64 + 1).collect();
        let backwards: Vec<bool> = keys.iter().map(|k| k.backward).collect();

        let rows = sqlx::query!(
            r#"select
                args.key_index as "key_index!: i64",
                ps.pub_id as "publication_id!: models::Id",
                ps.spec_type as "catalog_type: models::CatalogType",
                ps.published_at as "published_at!: DateTime<Utc>",
                ps.user_id as "user_id!: uuid::Uuid",
                u.email as "user_email: String",
                u.raw_user_meta_data->>'picture' as "user_avatar_url: String",
                u.raw_user_meta_data->>'full_name' as "user_full_name: String",
                ps.detail as "detail: String",
                case when args.include_model then ps.spec else null end as "model: models::RawValue"
              from unnest($1::catalog_name[], $2::boolean[], $3::timestamptz[], $4::bigint[], $5::boolean[])
                with ordinality as args(name, include_model, bound, max_rows, backward, key_index)
              join live_specs ls on args.name = ls.catalog_name
              cross join lateral (
                (
                  select pub_id, spec_type, published_at, user_id, detail, spec
                  from publication_specs
                  where live_spec_id = ls.id and not args.backward and published_at > args.bound
                  order by published_at asc
                  limit args.max_rows
                )
                union all
                (
                  select pub_id, spec_type, published_at, user_id, detail, spec
                  from publication_specs
                  where live_spec_id = ls.id and args.backward and published_at < args.bound
                  order by published_at desc
                  limit args.max_rows
                )
              ) ps
              left outer join auth.users u on ps.user_id = u.id
              order by args.key_index, ps.published_at
            "#,
            &names as &[&str],
            &include_models as &[bool],
            &bounds as &[DateTime<Utc>],
            &limits as &[i64],
            &backwards as &[bool],
        )
        .fetch_all(&self.0)
        .await
        .map_err(|e| format!("failed to fetch publication history: {e}"))?;

        let mut pages: HashMap<SpecHistoryKey, Self::Value> = HashMap::new();
        for row in rows {
            // Ordinality counts from one.
            let key = &keys[row.key_index as usize - 1];
            let (items, _) = pages.entry(key.clone()).or_default();
            items.push(SpecPublicationHistoryItem {
                publication_id: row.publication_id,
                catalog_type: row.catalog_type,
                published_at: row.published_at,
                user_id: row.user_id,
                user_email: row.user_email,
                user_avatar_url: row.user_avatar_url,
                user_full_name: row.user_full_name,
                detail: row.detail,
                model: row.model,
            });
        }
        for (key, (items, has_more)) in pages.iter_mut() {
            *has_more = items.len() > key.limit;
            if *has_more {
                // The extra row is the one furthest from `bound`.
                items.remove(if key.backward { 0 } else { key.limit });
            }
        }
        Ok(pages)
    }
}

#[cfg(test)]
mod test {
    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn publication_for_id(pool: sqlx::PgPool) {
        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        const MODEL: &str = r#"{"schema":{"type":"object","description":"old"},"key":[]}"#;

        sqlx::query(
            "INSERT INTO publication_specs (live_spec_id, pub_id, published_at, spec, spec_type, user_id)
             SELECT id, p.pub_id::flowid, p.ts::timestamptz, $1::json, spec_type, $2
             FROM live_specs CROSS JOIN (VALUES
                 ('0000000000000010', '2024-01-01'),
                 ('0000000000000011', '2024-01-01')
             ) p(pub_id, ts) WHERE catalog_name = 'aliceCo/data/foo'",
        )
        .bind(MODEL)
        .bind(alice)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO publication_specs (live_spec_id, pub_id, spec, spec_type, user_id)
             SELECT id, '0000000000000012', spec, spec_type, $1 FROM live_specs
             WHERE catalog_name = 'aliceCo/in/capture-foo'",
        )
        .bind(alice)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO publication_specs (live_spec_id, pub_id, published_at, spec, spec_type, user_id)
             SELECT id, '0000000000000013', '2024-02-01', NULL, NULL, $1 FROM live_specs
             WHERE catalog_name = 'aliceCo/data/foo'",
        )
        .bind(alice)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE live_specs SET spec = NULL, spec_type = NULL, last_pub_id = '0000000000000013'
             WHERE catalog_name = 'aliceCo/data/foo'",
        )
        .execute(&pool)
        .await
        .unwrap();

        let server = crate::test_server::TestServer::start(
            pool.clone(),
            crate::test_server::snapshot(pool, false).await,
        )
        .await;
        let token = server.make_access_token(alice, None);
        const QUERY: &str = r#"
            query($name: Name!, $publicationId: Id!) {
                liveSpecs(by: { names: [$name] }) {
                    edges { node {
                        liveSpec { catalogType }
                        lastPublication { publicationId catalogType }
                        withModel: lastPublication { publicationId catalogType model }
                        publicationForId(id: $publicationId) { publicationId catalogType model }
                        withoutModel: publicationForId(id: $publicationId) { publicationId catalogType }
                        previous: publicationForId(id: "0000000000000010") { publicationId catalogType model }
                        publicationHistory {
                            edges { node { publicationId catalogType model } }
                            pageInfo { hasNextPage hasPreviousPage }
                        }
                        reverseHistory: publicationHistory(last: 10) {
                            edges { node { publicationId catalogType model } }
                        }
                    } }
                }
            }
        "#;

        // Aliases exercise distinct IDs and model selections in the same loader.
        // The lookup is exact even when two revisions share a timestamp.
        for (publication_id, found) in [
            ("0000000000000011", true),
            ("0000000000000013", true),
            ("0000000000000012", false),
            ("0000000000000099", false),
        ] {
            let raw: Box<serde_json::value::RawValue> = server
                .graphql(
                    &serde_json::json!({"query": QUERY, "variables": {
                        "name": "aliceCo/data/foo", "publicationId": publication_id,
                    }}),
                    Some(&token),
                )
                .await;
            let response: serde_json::Value = serde_json::from_str(raw.get()).unwrap();
            assert!(response.get("errors").is_none(), "{response}");
            let node = &response["data"]["liveSpecs"]["edges"][0]["node"];
            assert!(node["liveSpec"].is_null());
            assert_eq!(
                node["lastPublication"],
                serde_json::json!({
                    "publicationId": "0000000000000013", "catalogType": null,
                })
            );
            assert_eq!(
                node["withModel"],
                serde_json::json!({
                    "publicationId": "0000000000000013", "catalogType": null, "model": null,
                })
            );
            let mut expected = serde_json::Value::Null;
            if found {
                expected =
                    serde_json::json!({"publicationId": publication_id, "catalogType": null});
                if publication_id != "0000000000000013" {
                    expected["catalogType"] = "collection".into();
                }
            }
            assert_eq!(node["withoutModel"], expected);
            if found {
                expected["model"] = if publication_id == "0000000000000013" {
                    serde_json::Value::Null
                } else {
                    serde_json::from_str(MODEL).unwrap()
                };
            }
            assert_eq!(node["publicationForId"], expected);
            assert_eq!(
                node["previous"],
                serde_json::json!({
                    "publicationId": "0000000000000010", "catalogType": "collection",
                    "model": serde_json::from_str::<serde_json::Value>(MODEL).unwrap(),
                })
            );
            assert_eq!(
                node["publicationHistory"]["pageInfo"],
                serde_json::json!({"hasNextPage": false, "hasPreviousPage": false})
            );
            for history in ["publicationHistory", "reverseHistory"] {
                let edges = node[history]["edges"].as_array().unwrap();
                let mut actual_ids = edges
                    .iter()
                    .map(|edge| edge["node"]["publicationId"].as_str().unwrap())
                    .collect::<Vec<_>>();
                actual_ids.sort_unstable();
                assert_eq!(
                    actual_ids,
                    ["0000000000000010", "0000000000000011", "0000000000000013"]
                );
                for edge in edges {
                    if edge["node"]["publicationId"] == "0000000000000013" {
                        assert!(edge["node"]["model"].is_null());
                        assert!(edge["node"]["catalogType"].is_null());
                    } else {
                        assert_eq!(edge["node"]["catalogType"], "collection");
                        assert_eq!(
                            edge["node"]["model"],
                            serde_json::from_str::<serde_json::Value>(MODEL).unwrap()
                        );
                    }
                }
            }
            assert!(
                raw.get().contains(MODEL),
                "historical model key order changed: {raw:?}"
            );
        }

        for (name, access_token) in [
            ("ops/tasks/public/one/logs", Some(token.as_str())),
            ("aliceCo/data/foo", None),
        ] {
            let response: serde_json::Value = server.graphql(
                &serde_json::json!({"query": QUERY, "variables": {"name": name, "publicationId": "0000000000000011"}}),
                access_token,
            ).await;
            assert!(response.get("errors").is_some(), "{response}");
            assert!(response["data"].is_null(), "{response}");
        }
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn publication_for_id_checks_catalog_read(pool: sqlx::PgPool) {
        let alice = uuid::Uuid::from_bytes([0x11; 16]);
        let bob = uuid::Uuid::from_bytes([0x22; 16]);

        // Alice can read the capture, but her delegate-only path through the
        // fixture's aliceCo/out/ -> aliceCo/data/ grant conveys no CatalogRead.
        // Bob can read both through a viewer bundle with no legacy capability.
        sqlx::raw_sql(
            r#"
            UPDATE user_grants
            SET object_role = 'aliceCo/in/', capability = 'none', bundles = '{viewer}'
            WHERE user_id = '11111111-1111-1111-1111-111111111111';
            INSERT INTO auth.users (id, email)
            VALUES ('22222222-2222-2222-2222-222222222222', 'bob@example.com');
            INSERT INTO user_grants (user_id, object_role, capability, bundles) VALUES
                ('11111111-1111-1111-1111-111111111111', 'aliceCo/out/', 'none', '{delegate}'),
                ('22222222-2222-2222-2222-222222222222', 'aliceCo/', 'none', '{viewer}');
            UPDATE live_specs SET writes_to = ARRAY['aliceCo/data/foo']
            WHERE catalog_name = 'aliceCo/in/capture-foo';
            INSERT INTO publication_specs (live_spec_id, pub_id, spec, spec_type, user_id)
            SELECT id, '0000000000000002', '{"schema":{"type":"object"},"key":[]}', spec_type,
                   '11111111-1111-1111-1111-111111111111'
            FROM live_specs WHERE catalog_name = 'aliceCo/data/foo';
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let server = crate::test_server::TestServer::start(
            pool.clone(),
            crate::test_server::snapshot(pool, false).await,
        )
        .await;
        let mut responses = serde_json::Map::new();

        for (name, user_id) in [
            ("bundle_only_reader", bob),
            ("delegate_without_catalog_read", alice),
        ] {
            let token = server.make_access_token(user_id, None);
            let response: serde_json::Value = server
                .graphql(
                    &serde_json::json!({"query": r#"
                        query {
                            liveSpecs(by: { names: ["aliceCo/in/capture-foo"] }) {
                                edges { node { liveSpec { writesTo { edges { node {
                                    catalogName
                                    userCapability
                                    liveSpec { catalogType }
                                    publicationForId(id: "0000000000000002") {
                                        publicationId catalogType model
                                    }
                                } } } } } }
                            }
                        }
                    "#}),
                    Some(&token),
                )
                .await;
            assert!(response.get("errors").is_none(), "{response}");
            responses.insert(
                name.to_string(),
                response["data"]["liveSpecs"]["edges"][0]["node"]["liveSpec"]["writesTo"]["edges"]
                    [0]["node"]
                    .clone(),
            );
        }

        insta::assert_json_snapshot!(responses, @r#"
        {
          "bundle_only_reader": {
            "catalogName": "aliceCo/data/foo",
            "liveSpec": {
              "catalogType": "collection"
            },
            "publicationForId": {
              "catalogType": "collection",
              "model": {
                "key": [],
                "schema": {
                  "type": "object"
                }
              },
              "publicationId": "0000000000000002"
            },
            "userCapability": "read"
          },
          "delegate_without_catalog_read": {
            "catalogName": "aliceCo/data/foo",
            "liveSpec": null,
            "publicationForId": null,
            "userCapability": null
          }
        }
        "#);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn publication_history_pages_each_spec(pool: sqlx::PgPool) {
        let alice = uuid::Uuid::from_bytes([0x11; 16]);

        // Two specs with interleaved publications, and one without any.
        sqlx::query(
            "INSERT INTO publication_specs (live_spec_id, pub_id, published_at, spec, spec_type, user_id)
             SELECT id, p.pub_id::flowid, p.ts::timestamptz, spec, spec_type, $1
             FROM live_specs JOIN (VALUES
                 ('aliceCo/data/foo', '0000000000000021', '2024-01-01'),
                 ('aliceCo/in/capture-foo', '0000000000000031', '2024-01-02'),
                 ('aliceCo/data/foo', '0000000000000022', '2024-01-03'),
                 ('aliceCo/in/capture-foo', '0000000000000032', '2024-01-04'),
                 ('aliceCo/data/foo', '0000000000000023', '2024-01-05')
             ) p(name, pub_id, ts) ON catalog_name = p.name",
        )
        .bind(alice)
        .execute(&pool)
        .await
        .unwrap();

        let server = crate::test_server::TestServer::start(
            pool.clone(),
            crate::test_server::snapshot(pool, false).await,
        )
        .await;
        let token = server.make_access_token(alice, None);

        let response: serde_json::Value = server
            .graphql(
                &serde_json::json!({"query": r#"
                    fragment page on SpecPublicationHistoryItemConnection {
                        edges { node { publicationId } }
                        pageInfo { hasPreviousPage hasNextPage }
                    }
                    query {
                        liveSpecs(by: { prefix: "aliceCo/" }) { edges { node {
                            catalogName
                            all: publicationHistory { ...page }
                            first: publicationHistory(first: 2) { ...page }
                            last: publicationHistory(last: 2) { ...page }
                            after: publicationHistory(first: 1, after: "2024-01-02T00:00:00Z") { ...page }
                            before: publicationHistory(last: 1, before: "2024-01-04T00:00:00Z") { ...page }
                        } } }
                    }
                "#}),
                Some(&token),
            )
            .await;
        assert!(response.get("errors").is_none(), "{response}");

        let mut lines = Vec::new();
        for edge in response["data"]["liveSpecs"]["edges"].as_array().unwrap() {
            let node = &edge["node"];
            lines.push(node["catalogName"].as_str().unwrap().to_string());
            for page in ["all", "first", "last", "after", "before"] {
                let ids: Vec<&str> = node[page]["edges"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|edge| &edge["node"]["publicationId"].as_str().unwrap()[14..])
                    .collect();
                lines.push(format!(
                    "  {page}: {ids:?} previous={} next={}",
                    node[page]["pageInfo"]["hasPreviousPage"],
                    node[page]["pageInfo"]["hasNextPage"],
                ));
            }
        }
        insta::assert_snapshot!(lines.join("\n"), @r#"
        aliceCo/data/foo
          all: ["21", "22", "23"] previous=false next=false
          first: ["21", "22"] previous=false next=true
          last: ["22", "23"] previous=true next=false
          after: ["22"] previous=false next=true
          before: ["22"] previous=true next=false
        aliceCo/in/capture-foo
          all: ["31", "32"] previous=false next=false
          first: ["31", "32"] previous=false next=false
          last: ["31", "32"] previous=false next=false
          after: ["32"] previous=false next=false
          before: ["31"] previous=false next=false
        aliceCo/out/materialize-bar
          all: [] previous=false next=false
          first: [] previous=false next=false
          last: [] previous=false next=false
          after: [] previous=false next=false
          before: [] previous=false next=false
        "#);
    }
}
