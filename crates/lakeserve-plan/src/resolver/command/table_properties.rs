use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion_expr::LogicalPlan;
use fancy_regex::Regex;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::{LakehouseOperation, TableKind, TableStatus};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::datasource::{
    DataSourceRegistry, OptionLayer, SourceInfo, is_lakehouse_format,
};
use lakeserve_source::lakesource::{IndexCoverage, TEXT_INDEX_PREFIX};
use url::Url;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;

pub(super) enum View {
    Properties(Option<String>),
    Indexes { extended: bool, verify: bool },
}

/// The properties of a table or a view, with what the session hides redacted.
pub(super) struct TableProperties {
    /// What the catalog says, unless the table is named by its path.
    pub status: Option<TableStatus>,
    pub properties: BTreeMap<String, String>,
    coverage: BTreeMap<String, IndexCoverage>,
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_show_table_properties(
        &self,
        table: spec::ObjectName,
        view: View,
    ) -> PlanResult<LogicalPlan> {
        let TableProperties {
            status,
            mut properties,
            coverage,
        } = self.table_properties(&table, &view).await?;
        let temporary = status.is_some_and(|status| status.kind.is_temporary());
        let property = match view {
            View::Properties(property) => property,
            View::Indexes { extended, verify } => {
                let rows = properties
                    .iter()
                    .filter_map(|(key, column)| {
                        let name = key.strip_prefix(TEXT_INDEX_PREFIX)?;
                        (!temporary && !name.is_empty() && !column.is_empty())
                            .then_some((name, column))
                    })
                    .collect::<Vec<_>>();
                let schema = lakeserve_common_datafusion::command::show_indexes_schema(extended);
                let mut columns: Vec<ArrayRef> = vec![
                    Arc::new(StringArray::from_iter_values(
                        rows.iter().map(|(name, _)| *name),
                    )),
                    Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                        "text",
                        rows.len(),
                    ))),
                    Arc::new(StringArray::from_iter_values(
                        rows.iter().map(|(_, col)| col.as_str()),
                    )),
                ];
                if extended {
                    let values = rows
                        .iter()
                        .map(|(name, _)| &coverage[*name])
                        .collect::<Vec<_>>();
                    columns.extend(coverage_columns(&values, verify));
                }
                let batch = RecordBatch::try_new(schema, columns)?;
                return Ok(self.ctx.read_batch(batch)?.into_unoptimized_plan());
            }
        };
        let rows: Vec<_> = if temporary {
            vec![]
        } else if let Some(key) = property {
            let value = properties.remove(&key).unwrap_or_else(|| {
                let name: Vec<String> = table.into();
                format!("Table {} does not have property: {key}", name.join("."))
            });
            vec![(key, value)]
        } else {
            properties.into_iter().collect()
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|(key, _)| key),
                )),
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|(_, value)| value),
                )),
            ],
        )?;
        Ok(self.ctx.read_batch(batch)?.into_unoptimized_plan())
    }

    pub(super) async fn table_properties(
        &self,
        table: &spec::ObjectName,
        view: &View,
    ) -> PlanResult<TableProperties> {
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let mut coverage = BTreeMap::new();
        // For EXTENDED, resolve definitions and files from the very same metadata version.
        // Both forms still apply the session's property redaction below.
        let mut read =
            async |format: &str, info: SourceInfo| -> PlanResult<Vec<(String, String)>> {
                let source = registry.get_lake_source(format)?;
                if let View::Indexes {
                    extended: true,
                    verify,
                } = *view
                {
                    let indexes = source
                        .index_coverage(&self.ctx.state(), info, verify)
                        .await?;
                    let mut properties = vec![];
                    for index in indexes {
                        properties.push((
                            format!("{TEXT_INDEX_PREFIX}{}", index.name),
                            index.column.clone(),
                        ));
                        coverage.insert(index.name.clone(), index);
                    }
                    Ok(properties)
                } else {
                    Ok(source.table_properties(&self.ctx.state(), info).await?)
                }
            };
        let path_table = match table.parts() {
            [format, path]
                if is_lakehouse_format(format.as_ref())
                    && (Path::new(path.as_ref()).is_absolute()
                        || Url::parse(path.as_ref()).is_ok_and(|url| !url.cannot_be_a_base())) =>
            {
                Some((
                    format.as_ref().to_ascii_lowercase(),
                    path.as_ref().to_string(),
                ))
            }
            _ => None,
        };
        let (properties, status) = if let Some((format, path)) = path_table {
            let properties = read(
                &format,
                SourceInfo {
                    paths: vec![path],
                    lakehouse_table: None,
                    schema: None,
                    constraints: Default::default(),
                    partition_by: vec![],
                    bucket_by: None,
                    sort_order: vec![],
                    options: vec![],
                    read_case_sensitive: self.config.case_sensitive,
                },
            )
            .await?;
            (properties, None)
        } else {
            let status = self
                .ctx
                .extension::<CatalogManager>()?
                .get_table_or_view(table.parts())
                .await?;
            let properties = match &status.kind {
                TableKind::Table {
                    format,
                    location,
                    properties,
                    ..
                } if is_lakehouse_format(format) => {
                    let location = location
                        .clone()
                        .ok_or_else(|| PlanError::invalid("table does not have a location"))?;
                    let table_name: Vec<String> = table.clone().into();
                    let context = self
                        .resolve_lakehouse_table_context(
                            &table_name,
                            LakehouseOperation::Read,
                            Some(format),
                            vec![],
                        )
                        .await?;
                    read(
                        format,
                        SourceInfo {
                            paths: vec![location],
                            lakehouse_table: Some(context),
                            schema: None,
                            constraints: Default::default(),
                            partition_by: vec![],
                            bucket_by: None,
                            sort_order: vec![],
                            options: vec![OptionLayer::TablePropertyList {
                                items: properties.clone(),
                            }],
                            read_case_sensitive: self.config.case_sensitive,
                        },
                    )
                    .await?
                }
                _ if matches!(view, View::Indexes { .. }) => vec![],
                kind => kind.properties().to_vec(),
            };
            (properties, Some(status))
        };
        let mut properties: BTreeMap<_, _> = properties
            .into_iter()
            .filter(|(key, _)| {
                !matches!(
                    key.as_str(),
                    "comment"
                        | "collation"
                        | "location"
                        | "provider"
                        | "owner"
                        | "external"
                        | "is_managed_location"
                        | "table_type"
                )
            })
            .collect();
        // Spark's SQLConf.redactOptions applies both patterns to keys and values.
        for pattern in [
            &self.config.redaction_options_regex,
            &self.config.redaction_regex,
        ] {
            let pattern = Regex::new(pattern).map_err(|error| {
                PlanError::invalid(format!("invalid property redaction pattern: {error}"))
            })?;
            for (key, value) in &mut properties {
                let is_match = |text: &str| {
                    pattern.is_match(text).map_err(|error| {
                        PlanError::invalid(format!("property redaction failed: {error}"))
                    })
                };
                if is_match(key)? || is_match(value)? {
                    *value = "*********(redacted)".to_string();
                }
            }
        }
        Ok(TableProperties {
            status,
            properties,
            coverage,
        })
    }
}

fn coverage_columns(rows: &[&IndexCoverage], verify: bool) -> Vec<ArrayRef> {
    let counts = |get: fn(&IndexCoverage) -> u64| -> ArrayRef {
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| get(r))))
    };
    vec![
        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.snapshot_id))),
        Arc::new(BooleanArray::from_iter(
            rows.iter().map(|r| Some(r.enabled)),
        )),
        counts(|r| r.files),
        counts(|r| r.indexed_files),
        counts(|r| r.files - r.indexed_files - r.unknown_files),
        counts(|r| r.unknown_files),
        counts(|r| r.rows),
        counts(|r| r.indexed_rows),
        counts(|r| r.data_bytes),
        counts(|r| r.indexed_data_bytes),
        counts(|r| r.index_bytes),
        Arc::new(Float64Array::from_iter(rows.iter().map(|r| {
            (r.data_bytes > 0).then(|| 100.0 * r.indexed_data_bytes as f64 / r.data_bytes as f64)
        }))),
        Arc::new(UInt64Array::from_iter(
            rows.iter().map(|r| verify.then_some(r.unreadable_files)),
        )),
    ]
}
