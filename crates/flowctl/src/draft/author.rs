use crate::{
    catalog::SpecSummaryItem,
    draft::encrypt,
    local_specs,
    output::{CliOutput, JsonCell, to_table_row},
};
use models::CatalogType;

#[derive(Debug, clap::Args)]
#[clap(rename_all = "kebab-case")]
#[clap(group(clap::ArgGroup::new("action").required(true).args(["source", "remove"])))]
pub struct Author {
    /// Path or URL to a Flow specification file to author.
    #[clap(long)]
    source: Option<String>,
    /// Name of a specification to remove from the draft. May be repeated.
    #[clap(long, value_name = "NAME")]
    remove: Vec<String>,
}

/// Encrypts any unencrypted endpoint configurations in the draft catalog,
/// and then upserts the draft specs to the given draft ID.
pub async fn author(
    ctx: &crate::CliContext,
    draft_id: models::Id,
    draft: &mut tables::DraftCatalog,
) -> anyhow::Result<Vec<SpecSummaryItem>> {
    encrypt::encrypt_configs(draft, ctx).await?;
    upsert_draft_specs(ctx, draft_id, &*draft).await
}

pub async fn upsert_draft_specs(
    ctx: &crate::CliContext,
    draft_id: models::Id,
    draft: &tables::DraftCatalog,
) -> anyhow::Result<Vec<SpecSummaryItem>> {
    let tables::DraftCatalog {
        collections,
        captures,
        materializations,
        tests,
        ..
    } = draft;

    let mut specs = Vec::new();
    let mut summary = Vec::new();

    let mut push = |catalog_name: &str,
                    spec_type: CatalogType,
                    model: Option<models::RawValue>,
                    expect_pub_id: Option<models::Id>| {
        specs.push(super::DraftSpecInput {
            catalog_name: models::Name::new(catalog_name),
            // A drafted deletion has neither a model nor a type.
            catalog_type: model.is_some().then_some(spec_type),
            model,
            expect_pub_id,
            detail: None,
        });
        summary.push(SpecSummaryItem {
            catalog_name: catalog_name.to_string(),
            spec_type,
        });
    };

    for row in collections.iter() {
        push(
            &row.collection,
            CatalogType::Collection,
            to_raw_model(&row.model),
            row.expect_pub_id,
        );
    }
    for row in captures.iter() {
        push(
            &row.capture,
            CatalogType::Capture,
            to_raw_model(&row.model),
            row.expect_pub_id,
        );
    }
    for row in materializations.iter() {
        push(
            &row.materialization,
            CatalogType::Materialization,
            to_raw_model(&row.model),
            row.expect_pub_id,
        );
    }
    for row in tests.iter() {
        push(
            &row.test,
            CatalogType::Test,
            to_raw_model(&row.model),
            row.expect_pub_id,
        );
    }

    super::stage_draft_specs(ctx, draft_id, specs).await?;

    Ok(summary)
}

/// Serialize models directly to JSON without going through serde_json::Value
/// in order to avoid re-ordering fields which breaks sops hmac hashes.
fn to_raw_model<M: serde::Serialize>(model: &Option<M>) -> Option<models::RawValue> {
    model
        .as_ref()
        .map(|model| serde_json::value::to_raw_value(model).unwrap().into())
}

pub async fn do_author(
    ctx: &mut crate::CliContext,
    Author { source, remove }: &Author,
) -> anyhow::Result<()> {
    let draft_id = ctx.config.selected_draft()?;

    let Some(source) = source else {
        return do_remove(ctx, draft_id, remove).await;
    };
    let mut draft = local_specs::load_and_validate(ctx, source).await?.draft;
    let rows = author(ctx, draft_id, &mut draft).await?;

    ctx.write_all(rows, ())
}

/// Removes specs from the draft, which is distinct from drafting their
/// deletion. Names which aren't in the draft are skipped, with a warning.
async fn do_remove(
    ctx: &mut crate::CliContext,
    draft_id: models::Id,
    names: &[String],
) -> anyhow::Result<()> {
    #[derive(serde::Serialize)]
    struct Row {
        catalog_name: models::Name,
    }
    impl CliOutput for Row {
        type TableAlt = ();
        type CellValue = JsonCell;

        fn table_headers(_alt: Self::TableAlt) -> Vec<&'static str> {
            vec!["Removed"]
        }

        fn into_table_row(self, _alt: Self::TableAlt) -> Vec<Self::CellValue> {
            to_table_row(self, &["/catalog_name"])
        }
    }

    let names: Vec<_> = names.iter().map(models::Name::new).collect();
    let removed = super::unstage_draft_specs(ctx, draft_id, names.clone()).await?;
    for name in names.iter().filter(|name| !removed.contains(name)) {
        tracing::warn!(%name, "specification is not in the draft");
    }

    ctx.write_all(
        removed.into_iter().map(|catalog_name| Row { catalog_name }),
        (),
    )
}
