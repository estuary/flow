use crate::server::public::graphql::live_spec_refs::{
    LiveSpecRef, PaginatedLiveSpecsRefs, live_spec_refs, paginate_live_specs_refs,
};
use async_graphql::{ComplexObject, Context, SimpleObject, dataloader};
use chrono::{DateTime, Utc};
use models::{CatalogType, Id};
use std::collections::HashMap;

#[derive(Debug, Clone, SimpleObject)]
#[graphql(complex)]
pub struct LiveSpec {
    pub live_spec_id: Id,
    pub catalog_name: String,
    pub catalog_type: CatalogType,
    pub last_build_id: Id,
    pub last_pub_id: Id,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub is_disabled: bool,
    pub data_plane_id: Id,
    pub model: Option<async_graphql::Json<async_graphql::Value>>,
    pub built_spec: Option<async_graphql::Json<async_graphql::Value>>,

    // These "connection" fields are represented here as plain strings of the
    // catalog names, which the resolver functions will expose as paginated
    // lists of `LiveSpecRef`s. This gives us an opportunity to check user
    // permissions for any live specs that are connected to this one.
    #[graphql(skip)]
    reads_from: Vec<String>,
    #[graphql(skip)]
    writes_to: Vec<String>,
    #[graphql(skip)]
    source_capture: Option<String>,
    #[graphql(skip)]
    written_by: Vec<String>,
    #[graphql(skip)]
    read_by: Vec<String>,
}

#[ComplexObject]
impl LiveSpec {
    async fn reads_from(
        &self,
        ctx: &Context<'_>,
        after: Option<String>,
        before: Option<String>,
        first: Option<i32>,
        last: Option<i32>,
    ) -> async_graphql::Result<Option<PaginatedLiveSpecsRefs>> {
        if self.reads_from.is_empty() {
            return Ok(None);
        }
        let env = ctx.data::<crate::Envelope>()?;
        let refs = live_spec_refs(env, self.reads_from.iter().cloned())?.collect();
        let conn = paginate_live_specs_refs(refs, after, before, first, last).await?;
        Ok(Some(conn))
    }

    async fn writes_to(
        &self,
        ctx: &Context<'_>,
        after: Option<String>,
        before: Option<String>,
        first: Option<i32>,
        last: Option<i32>,
    ) -> async_graphql::Result<Option<PaginatedLiveSpecsRefs>> {
        if self.writes_to.is_empty() {
            return Ok(None);
        }
        let env = ctx.data::<crate::Envelope>()?;
        let refs = live_spec_refs(env, self.writes_to.iter().cloned())?.collect();
        let conn = paginate_live_specs_refs(refs, after, before, first, last).await?;
        Ok(Some(conn))
    }

    async fn source_capture(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<Option<LiveSpecRef>> {
        let env = ctx.data::<crate::Envelope>()?;

        let Some(source_capture_name) = &self.source_capture else {
            return Ok(None);
        };
        Ok(live_spec_refs(env, [source_capture_name.clone()])?.next())
    }

    // Note that we must filter the `writtenBy` and `readBy` names before
    // paginating because the user may not have permission to see all the things
    // writing to the spec. This is different from `readsFrom` and `writesTo`,
    // because those are represented in the model itself, so having capability
    // to read the model will implicitly include the capability to know the
    // names of all the things that model reads from or writes to. But
    // `writtenBy` and `readBy` are determined by the existence of _other_
    // specs, and we must not leak their names to users who are not authorized
    // to see them.

    /// Returns a list of live specs that write to this spec. This will always
    /// be empty if this spec is a not a collection.
    async fn written_by(
        &self,
        ctx: &Context<'_>,
        after: Option<String>,
        before: Option<String>,
        first: Option<i32>,
        last: Option<i32>,
    ) -> async_graphql::Result<Option<PaginatedLiveSpecsRefs>> {
        if self.written_by.is_empty() {
            return Ok(None);
        }
        let env = ctx.data::<crate::Envelope>()?;
        let refs = live_spec_refs(env, self.written_by.iter().cloned())?
            .filter(|r| r.can_read)
            .collect();
        let conn = paginate_live_specs_refs(refs, after, before, first, last).await?;
        Ok(Some(conn))
    }

    /// Returns a list of live specs that read from this spec. This will always
    /// be empty if this spec is a not a collection.
    async fn read_by(
        &self,
        ctx: &Context<'_>,
        after: Option<String>,
        before: Option<String>,
        first: Option<i32>,
        last: Option<i32>,
    ) -> async_graphql::Result<Option<PaginatedLiveSpecsRefs>> {
        if self.read_by.is_empty() {
            return Ok(None);
        }
        let env = ctx.data::<crate::Envelope>()?;
        let refs = live_spec_refs(env, self.read_by.iter().cloned())?
            .filter(|r| r.can_read)
            .collect();
        let conn = paginate_live_specs_refs(refs, after, before, first, last).await?;
        Ok(Some(conn))
    }

    /// Name of the data-plane of `dataPlaneId`.
    async fn data_plane_name(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<String>> {
        let env = ctx.data::<crate::Envelope>()?;
        Ok(env
            .snapshot()
            .data_plane_by_id(self.data_plane_id)
            .map(|data_plane| data_plane.data_plane_name.clone()))
    }

    /// The fully-resolved effective alert config for this task, merging all
    /// ancestor prefix layers and controller defaults.
    #[tracing::instrument(name = "LiveSpec.effectiveAlertConfig", skip_all, fields(catalog_name = %self.catalog_name))]
    async fn effective_alert_config(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<super::alert_configs::EffectiveAlertConfig> {
        super::alert_configs::resolve_effective_alert_config(ctx, &self.catalog_name).await
    }

    /// The current inferred schema of this collection. Null if this spec is
    /// not a collection, or if no schema has been inferred for it.
    async fn inferred_schema(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<Option<InferredSchema>> {
        if self.catalog_type != CatalogType::Collection {
            return Ok(None);
        }
        let loader = ctx.data::<dataloader::DataLoader<super::PgDataLoader>>()?;
        let inferred = loader
            .load_one(InferredSchemaKey(self.catalog_name.clone()))
            .await?;
        Ok(inferred)
    }
}

/// A schema inferred from the documents of a collection.
#[derive(Debug, Clone, SimpleObject)]
pub struct InferredSchema {
    /// The inferred JSON schema.
    pub schema: async_graphql::Json<async_graphql::Value>,
    /// The md5 of the inferred schema.
    pub md5: String,
}

/// Typed key for loading inferred schemas by collection name
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InferredSchemaKey(pub String);

impl dataloader::Loader<InferredSchemaKey> for super::PgDataLoader {
    type Value = InferredSchema;
    type Error = async_graphql::Error;

    #[tracing::instrument(name = "InferredSchemaKey.load", skip_all, fields(keys = keys.len()))]
    async fn load(
        &self,
        keys: &[InferredSchemaKey],
    ) -> Result<HashMap<InferredSchemaKey, Self::Value>, Self::Error> {
        let names = keys.iter().map(|k| k.0.as_str()).collect::<Vec<_>>();
        let rows = crate::live_specs::fetch_inferred_schemas(&names, &self.0).await?;

        rows.into_iter()
            .map(|row| {
                let schema: async_graphql::Value = serde_json::from_str(row.schema.get())?;
                let inferred = InferredSchema {
                    schema: async_graphql::Json(schema),
                    md5: row.md5,
                };
                Ok((InferredSchemaKey(row.collection_name), inferred))
            })
            .collect()
    }
}

/// Typed key for loading live specs by catalog_name
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LiveSpecKey {
    pub catalog_name: String,
    /// Whether to include the model in the LiveSpec
    pub with_model: bool,
    /// Whether to include the built_spec in the LiveSpec
    pub with_built: bool,
}

impl dataloader::Loader<LiveSpecKey> for super::PgDataLoader {
    type Value = LiveSpec;
    type Error = async_graphql::Error;

    #[tracing::instrument(name = "LiveSpecKey.load", skip_all, fields(keys = keys.len()))]
    async fn load(
        &self,
        keys: &[LiveSpecKey],
    ) -> Result<HashMap<LiveSpecKey, Self::Value>, Self::Error> {
        let names = keys
            .iter()
            .map(|k| k.catalog_name.as_str())
            .collect::<Vec<_>>();
        let spec_selected = keys.iter().map(|k| k.with_model).collect::<Vec<_>>();
        let built_selected = keys.iter().map(|k| k.with_built).collect::<Vec<_>>();

        tracing::debug!(count = names.len(), "loading live_specs");
        sqlx::query!(
            r#"select
                ls.catalog_name,
                inputs.with_model as "with_model!: bool",
                inputs.with_built as "with_built!: bool",
                ls.id as "live_spec_id: models::Id",
                ls.spec_type as "spec_type!: models::CatalogType",
                case when inputs.with_model then ls.spec::text else null end as "model: crate::TextJson<async_graphql::Value>",
                ls.last_build_id as "last_build_id: models::Id",
                ls.last_pub_id as "last_pub_id: models::Id",
                ls.data_plane_id as "data_plane_id: models::Id",
                ls.created_at,
                ls.updated_at,
                case when inputs.with_built then ls.built_spec::text else null end as "built_spec: crate::TextJson<async_graphql::Value>",
                coalesce(ls.spec->'shards'->>'disable', ls.spec->'derive'->'shards'->>'disable', 'false')::boolean as "is_disabled!: bool",
                ls.reads_from as "reads_from?: Vec<String>",
                ls.writes_to as "writes_to?: Vec<String>",
                case json_typeof(ls.spec->'source')
                when 'object' then ls.spec->'source'->>'capture'
                when 'string' then ls.spec->>'source'
                else null
                end as "source_capture?: String",
                array_agg(distinct in_flows_specs.catalog_name) filter (where ls.spec_type = 'collection' and in_flows.flow_type = 'capture') as "written_by?: Vec<String>",
                array_agg(distinct out_flows_specs.catalog_name) filter (where ls.spec_type = 'collection' and out_flows.flow_type is not null) as "read_by?: Vec<String>"
            from unnest($1::catalog_name[], $2::boolean[], $3::boolean[]) inputs(name, with_model, with_built)
            join live_specs ls on inputs.name = ls.catalog_name and ls.spec_type is not null
            left outer join live_spec_flows in_flows on in_flows.target_id = ls.id
            left outer join live_spec_flows out_flows on out_flows.source_id = ls.id
            left outer join live_specs in_flows_specs on in_flows_specs.id = in_flows.source_id
            left outer join live_specs out_flows_specs on out_flows_specs.id = out_flows.target_id
            group by ls.id, inputs.with_model, inputs.with_built
            "#,
            &names as &[&str],
            spec_selected.as_slice(),
            built_selected.as_slice(),
        )
        .fetch_all(&self.0)
        .await
        .map_err(|e| async_graphql::Error::from(e))
        .map(|rows| {
            rows.into_iter()
                .map(|row| {
                    let key = LiveSpecKey {
                        catalog_name: row.catalog_name.clone(),
                        with_model: row.with_model,
                        with_built: row.with_built,
                    };
                    let mut live = LiveSpec {
                        catalog_name: row.catalog_name,
                        live_spec_id: row.live_spec_id,
                        catalog_type: row.spec_type,
                        model: row.model.map(|m| async_graphql::Json(m.0)),
                        last_build_id: row.last_build_id,
                        last_pub_id: row.last_pub_id,
                        data_plane_id: row.data_plane_id,
                        created_at: row.created_at,
                        updated_at: row.updated_at,
                        built_spec: row.built_spec.map(|b| async_graphql::Json(b.0)),
                        is_disabled: row.is_disabled,
                        reads_from: row.reads_from.unwrap_or_default(),
                        writes_to: row.writes_to.unwrap_or_default(),
                        source_capture: row.source_capture,
                        written_by: row.written_by.unwrap_or_default(),
                        read_by: row.read_by.unwrap_or_default(),
                    };
                    // These must be in sorted order for pagination to work, because we
                    // use the catalog name as the pagination cursor.
                    live.reads_from.sort();
                    live.writes_to.sort();
                    live.read_by.sort();
                    live.written_by.sort();
                    (key, live)
                })
                .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::test_server;

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_graphql_live_specs_by_prefix(pool: sqlx::PgPool) {
        let _guard = test_server::init();
        let server =
            test_server::TestServer::start(pool.clone(), test_server::snapshot(pool, true).await)
                .await;

        let token = server.make_access_token(uuid::Uuid::from_bytes([0x11; 16]), None);

        let response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        liveSpecs(by: { prefix: "aliceCo/" }) {
                            edges {
                                node {
                                    catalogName
                                    userCapability
                                    liveSpec {
                                        catalogType
                                        dataPlaneId
                                    }
                                }
                            }
                        }
                    }
                "#
                }),
                Some(&token),
            )
            .await;

        insta::assert_json_snapshot!(response,
          @r#"
        {
          "data": {
            "liveSpecs": {
              "edges": [
                {
                  "node": {
                    "catalogName": "aliceCo/data/foo",
                    "liveSpec": {
                      "catalogType": "collection",
                      "dataPlaneId": "111111fffe111111"
                    },
                    "userCapability": "admin"
                  }
                },
                {
                  "node": {
                    "catalogName": "aliceCo/in/capture-foo",
                    "liveSpec": {
                      "catalogType": "capture",
                      "dataPlaneId": "111111fffe111111"
                    },
                    "userCapability": "admin"
                  }
                },
                {
                  "node": {
                    "catalogName": "aliceCo/out/materialize-bar",
                    "liveSpec": {
                      "catalogType": "materialization",
                      "dataPlaneId": "111111fffe111111"
                    },
                    "userCapability": "admin"
                  }
                }
              ]
            }
          }
        }
        "#);
    }

    #[sqlx::test(
        migrations = "../../supabase/migrations",
        fixtures(path = "../../../fixtures", scripts("data_planes", "alice"))
    )]
    async fn test_graphql_live_spec_inferred_schema(pool: sqlx::PgPool) {
        let _guard = test_server::init();

        sqlx::query(
            r#"insert into inferred_schemas (collection_name, schema, flow_document) values (
                'aliceCo/data/foo',
                '{"type":"object","properties":{"id":{"type":"string"}},"x-collection-generation-id":"0000000000001234"}',
                '{}'
            )"#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let server =
            test_server::TestServer::start(pool.clone(), test_server::snapshot(pool, true).await)
                .await;

        let token = server.make_access_token(uuid::Uuid::from_bytes([0x11; 16]), None);

        // A collection returns its inferred schema, and other spec types return null.
        let response: serde_json::Value = server
            .graphql(
                &serde_json::json!({
                    "query": r#"
                    query {
                        liveSpecs(by: { names: ["aliceCo/data/foo", "aliceCo/in/capture-foo"] }) {
                            edges {
                                node {
                                    catalogName
                                    liveSpec {
                                        inferredSchema {
                                            md5
                                            schema
                                        }
                                    }
                                }
                            }
                        }
                    }
                "#
                }),
                Some(&token),
            )
            .await;

        insta::assert_json_snapshot!(response,
          @r#"
        {
          "data": {
            "liveSpecs": {
              "edges": [
                {
                  "node": {
                    "catalogName": "aliceCo/data/foo",
                    "liveSpec": {
                      "inferredSchema": {
                        "md5": "219d799613d917d622f39126f4f249d3",
                        "schema": {
                          "properties": {
                            "id": {
                              "type": "string"
                            }
                          },
                          "type": "object",
                          "x-collection-generation-id": "0000000000001234"
                        }
                      }
                    }
                  }
                },
                {
                  "node": {
                    "catalogName": "aliceCo/in/capture-foo",
                    "liveSpec": {
                      "inferredSchema": null
                    }
                  }
                }
              ]
            }
          }
        }
        "#);
    }
}
