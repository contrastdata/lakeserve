//! Which DataFrames return the same rows, and which ones a session asked to cache.

use datafusion::physical_plan::fingerprint::{Fingerprint, Fingerprinter};
use datafusion::prelude::SessionContext;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::manager::cached::CacheKey;
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_plan::error::PlanError;
use lakeserve_plan::semantics::rows_fingerprint;
use prost::Message;

use crate::error::{ProtoFieldExt, SparkError, SparkResult};
use crate::session::SparkSession;
use crate::spark::connect as sc;
use crate::spark::connect::plan::OpType;
use crate::spark::connect::{analyze_plan_request as request, analyze_plan_response as response};

/// What tells the rows of `relation` from those of others: the fingerprint of its plan, or that of
/// the message for a plan without one, such as one with `uuid()`.
async fn rows_of(ctx: &SessionContext, relation: sc::Relation) -> SparkResult<Fingerprint> {
    let mut message = Fingerprinter::part();
    message.write_hash(&relation.encode_to_vec());
    let config = ctx.extension::<SparkSession>()?.plan_config()?;
    let fingerprint = rows_fingerprint(ctx, config, relation.try_into()?).await?;
    Ok(fingerprint.unwrap_or_else(|| message.finish()))
}

fn relation(plan: Option<sc::Plan>) -> SparkResult<sc::Relation> {
    match plan.required("plan")?.op_type.required("plan op")? {
        OpType::Root(relation) => Ok(relation),
        _ => Err(SparkError::invalid("relation expected")),
    }
}

pub(crate) async fn handle_analyze_same_semantics(
    ctx: &SessionContext,
    request: request::SameSemantics,
) -> SparkResult<response::SameSemantics> {
    let target = rows_of(ctx, relation(request.target_plan)?).await?;
    let other = rows_of(ctx, relation(request.other_plan)?).await?;
    Ok(response::SameSemantics {
        result: target == other,
    })
}

pub(crate) async fn handle_analyze_semantic_hash(
    ctx: &SessionContext,
    request: request::SemanticHash,
) -> SparkResult<response::SemanticHash> {
    let rows = rows_of(ctx, relation(request.plan)?).await?;
    let [a, b, c, d, ..] = *rows.as_bytes();
    Ok(response::SemanticHash {
        result: i32::from_le_bytes([a, b, c, d]),
    })
}

/// The key under which a session caches `relation`: a table or view has the one that
/// `CACHE TABLE` gives it, whatever its rows are by now.
async fn cache_key(ctx: &SessionContext, relation: sc::Relation) -> SparkResult<CacheKey> {
    let query = spec::QueryPlan::try_from(relation.clone())?;
    if let spec::QueryNode::Read {
        read_type: spec::ReadType::NamedTable(table),
        is_streaming: false,
    } = query.node
        && table.temporal.is_none()
        && table.sample.is_none()
        && table.options.is_empty()
    {
        let table = Vec::<String>::from(table.name);
        let catalogs = ctx.extension::<CatalogManager>()?;
        let key = catalogs.cache_key_of_table(&table).await;
        return Ok(key.map_err(PlanError::from)?);
    }
    Ok(CacheKey::Query(*rows_of(ctx, relation).await?.as_bytes()))
}

pub(crate) async fn handle_analyze_persist(
    ctx: &SessionContext,
    request: request::Persist,
) -> SparkResult<response::Persist> {
    let level = match request.storage_level {
        Some(level) => level.try_into()?,
        None => spec::StorageLevel::DEFAULT,
    };
    let key = cache_key(ctx, request.relation.required("relation")?).await?;
    let catalogs = ctx.extension::<CatalogManager>()?;
    catalogs.cache(key, level).map_err(PlanError::from)?;
    Ok(response::Persist {})
}

pub(crate) async fn handle_analyze_unpersist(
    ctx: &SessionContext,
    request: request::Unpersist,
) -> SparkResult<response::Unpersist> {
    let key = cache_key(ctx, request.relation.required("relation")?).await?;
    let catalogs = ctx.extension::<CatalogManager>()?;
    catalogs.uncache(&key).map_err(PlanError::from)?;
    Ok(response::Unpersist {})
}

pub(crate) async fn handle_analyze_get_storage_level(
    ctx: &SessionContext,
    request: request::GetStorageLevel,
) -> SparkResult<response::GetStorageLevel> {
    let key = cache_key(ctx, request.relation.required("relation")?).await?;
    let catalogs = ctx.extension::<CatalogManager>()?;
    let level = catalogs.cached_level(&key).map_err(PlanError::from)?;
    Ok(response::GetStorageLevel {
        storage_level: Some(level.unwrap_or(spec::StorageLevel::NONE).into()),
    })
}
