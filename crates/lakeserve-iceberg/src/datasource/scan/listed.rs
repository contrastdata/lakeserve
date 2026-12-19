//! A scan as a read of its snapshot's files relation: the files are listed by the plan, and read
//! as they are listed.
//!
//! ```text
//! FilterExec                 the filters, on the rows read
//!   IcebergReadFilesExec     reads each listed file
//!     IcebergListFilesExec   lists the files the filters may match
//! ```

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
use datafusion::catalog::Session;
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, Result, Statistics, ToDFSchema};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::utils::conjunction;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use lakeserve_common_datafusion::session::job::JobService;

use super::list_files::{Answers, FileColumn, IcebergListFilesExec, ListFiles};
use super::read_files::{FileRows, IcebergReadFilesExec};
use super::snapshot_files::SnapshotFiles;
use super::{IcebergScan, global_limit, iceberg_schema_evolution_adapter, statistics_bounds};
use crate::cache::IcebergMetadataCache;
use crate::datasource::expressions::simplify_expr;
use crate::datasource::predicate::Predicate;
use crate::datasource::type_converter::iceberg_field_id;
use crate::io::StoreContext;
use crate::spec::transform::Transform;
use crate::utils::{get_object_store_from_session, parse_table_uri};

/// Bound both manifest and probe fan-out. A small live file count
/// alone can hide many deleted entries in a long manifest history.
pub(super) fn files_fit_one_wave(files: &SnapshotFiles, concurrency: usize) -> bool {
    let manifests = files.data_manifests();
    if manifests.len() > super::files_relation::MANIFEST_FETCH_CONCURRENCY {
        return false;
    }
    let mut bytes_left = 8u64 << 20;
    let mut probes_left = concurrency as u64;
    manifests.iter().all(|manifest| {
        let entry = &manifest.entry;
        let (Ok(bytes), Some(probes)) = (
            u64::try_from(entry.manifest_length),
            super::planning::manifest_files(entry),
        ) else {
            return false;
        };
        if bytes > bytes_left || probes > probes_left {
            return false;
        }
        bytes_left -= bytes;
        probes_left -= probes;
        true
    })
}

impl IcebergScan {
    /// The field IDs of the identity partitions of every spec of the table, if every spec has
    /// the same ones: the read takes their values from the listing. `None` if specs differ, as a
    /// file of a spec without one holds its values itself.
    fn shared_identities(&self) -> Option<Vec<i32>> {
        let mut specs = self.partition_specs.iter().map(|spec| {
            spec.fields()
                .iter()
                .filter(|field| field.transform == Transform::Identity)
                .map(|field| field.source_id)
                .collect::<BTreeSet<_>>()
        });
        let first = specs.next().unwrap_or_default();
        // A UUID's partition value is not the value the column reads as, as its metrics are not:
        // the files hold it.
        let uuid = first.iter().any(|id| {
            self.arrow_schema.fields().iter().any(|field| {
                iceberg_field_id(field).ok().flatten() == Some(*id)
                    && lakeserve_common_datafusion::uuid::is_uuid_field(field)
            })
        });
        (!uuid && specs.all(|identities| identities == first)).then(|| first.into_iter().collect())
    }

    /// Whether the scan reads its snapshot's files as its plan lists them, rather than from a
    /// list chosen at planning: if it can (see [`crate::logical::IcebergFileBindingRewriter`]),
    /// its manifests are in an object store, whose every request waits for the network, and they
    /// are not at hand. Files chosen at planning give the plan what it does with them: estimates
    /// by their statistics, and the reuse of what queries compute from them.
    pub(crate) async fn streams_files(
        &self,
        session: &dyn Session,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<bool> {
        let cache = self.metadata_cache(session)?;
        if self.snapshot.is_none() || !self.streamed.unwrap_or(cache.stream_files) {
            return Ok(false);
        }
        let table_url = parse_table_uri(&self.table_uri)?;
        let store_ctx = StoreContext::new(
            get_object_store_from_session(session, &table_url)?,
            &table_url,
        )?
        .with_metadata_cache(Some(Arc::clone(&cache)))
        .with_manifest_schemas(Arc::clone(&self.schema_history));
        let files = self.load_snapshot_files(&cache, &store_ctx).await?;
        if !self.can_stream_files(session, &files) {
            return Ok(false);
        }
        if self.streamed == Some(true) {
            return Ok(true);
        }
        if table_url.scheme() == "file"
            || self.manifests_at_hand(&files, &cache, filters, limit).await
        {
            return Ok(false);
        }
        // Streaming cannot know coverage until the last file arrives.
        // For a bounded exact lookup, one round of manifest fetches lets
        // planning discard the predicate column or answer a count outright.
        // Bounded unordered limits can stop after the first exact posting
        // list. Larger limits and snapshots still stream progressively.
        let concurrency = session
            .config()
            .options()
            .execution
            .meta_fetch_concurrency
            .get();
        Ok(!(limit.is_none_or(|n| {
            (1..=super::equality::SMALL_LIMIT).contains(&n) && !files.has_delete_manifests()
        }) && self.has_exact_lookup(filters)
            && files_fit_one_wave(&files, concurrency)))
    }

    /// Whether the manifests that the scan with `filters` and `limit` reads are decoded, which
    /// planning its files then reads none of: those whose partition summaries `filters` may
    /// match, or, for an unfiltered limit, the first that hold its rows. The few that resolving
    /// the table reads early (see [`SnapshotFiles::read_early`]) count as decoded whether or not
    /// those reads have ended, as planning joins them: the plan then does not depend on how far
    /// they got while the rest of the query resolved.
    pub(super) async fn manifests_at_hand(
        &self,
        files: &SnapshotFiles,
        cache: &IcebergMetadataCache,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> bool {
        if files.read_early() || files.listing(&cache.manifests).await.is_some() {
            return true;
        }
        let predicate =
            (!filters.is_empty()).then(|| Predicate::conjunction(&self.schema, filters));
        let mut rows_wanted = limit
            .filter(|_| filters.is_empty())
            .map(|limit| limit as u64);
        for manifest in files.data_manifests().iter() {
            if rows_wanted == Some(0) {
                break;
            }
            let summarized_out = predicate.as_ref().is_some_and(|predicate| {
                let spec = self
                    .partition_specs
                    .iter()
                    .find(|spec| spec.spec_id() == manifest.entry.partition_spec_id);
                match (spec, manifest.entry.partitions.as_ref()) {
                    (Some(spec), Some(summaries)) => {
                        !predicate.manifest(spec, summaries).may_match()
                    }
                    _ => false,
                }
            });
            if summarized_out {
                continue;
            }
            let Some(decoded) = manifest.cached_files(&cache.manifests).await else {
                return false;
            };
            if let Some(rows) = rows_wanted.as_mut() {
                let held = decoded
                    .iter()
                    .map(|file| file.data_file.record_count())
                    .sum();
                *rows = rows.saturating_sub(held);
            }
        }
        true
    }

    /// The scan, reading its files as they are listed if `streamed`, else from a list chosen at
    /// planning, wherever it can.
    pub(crate) fn with_streamed_files(self, streamed: bool) -> Self {
        Self {
            streamed: Some(streamed),
            ..self
        }
    }

    /// The data files of the scan's snapshot, by its summary.
    pub(crate) fn data_files(&self) -> Option<u64> {
        self.snapshot
            .as_ref()?
            .summary
            .additional_properties
            .get("total-data-files")?
            .parse()
            .ok()
    }

    /// The scan, reading only the files that an aggregate does not answer by `answers`.
    pub(crate) fn without_answered(&self, answers: Arc<Answers>) -> Self {
        Self {
            unanswered: Some(answers),
            ..self.clone()
        }
    }

    /// The listing of the files that an aggregate answers by `answers` from their metadata,
    /// with their rows and the bounds and null counts of the columns `columns`.
    pub(crate) fn answered_listing(
        &self,
        answers: Arc<Answers>,
        filters: &[Expr],
        columns: Vec<FileColumn>,
    ) -> Result<IcebergListFilesExec> {
        let snapshot = self
            .snapshot
            .clone()
            .ok_or_else(|| datafusion::common::plan_datafusion_err!("no snapshot to list"))?;
        IcebergListFilesExec::try_new(ListFiles {
            table_url: self.table_uri.clone(),
            snapshot,
            format_version: self.format_version,
            schema: self.schema.clone(),
            schemas: Arc::clone(&self.schema_history),
            specs: self.partition_specs.clone(),
            predicate: (!filters.is_empty()).then(|| Predicate::conjunction(&self.schema, filters)),
            filter: None,
            read_schema: Arc::clone(&self.arrow_schema),
            limit: None,
            top_n: None,
            statistics: columns,
            text_indexes: false,
            identities: vec![],
            answers: Some((answers, true)),
        })
    }

    /// Whether the scan chooses its files at planning wherever it could read them as they are
    /// listed.
    pub(crate) fn plans_files(&self) -> bool {
        self.streamed == Some(false)
    }

    /// Whether the scan can read its files as they are listed. With a mesh, a scan's files are
    /// chosen at planning, where placing the query on workers takes them.
    fn can_stream_files(&self, session: &dyn Session, files: &SnapshotFiles) -> bool {
        session
            .config()
            .get_extension::<JobService>()
            .is_none_or(|service| !service.runner().topology().has_mesh)
            && self.file_sample.is_none()
            && self.scoped.is_none()
            && !self.input_file_metadata_required
            && self.copy_on_write_predicate.is_none()
            && self.file_column_name.is_none()
            && self.row_index_column_name.is_none()
            && !files.has_delete_manifests()
            && self.shared_identities().is_some()
    }

    /// What planning knows, without reading a manifest, of the rows of a read with `filters`
    /// whose columns are `schema`'s: the rows of the manifests whose partition summaries the
    /// filters may match, by the manifest list, their bytes in the snapshot's share, and the
    /// distinct values of the columns that the table's statistics files count, at most the rows;
    /// with how many such manifests there are, without which the read is empty, and the data
    /// files they list, if the manifest list counts them.
    async fn listed_statistics(
        &self,
        session: &dyn Session,
        filters: &[Expr],
        schema: &ArrowSchema,
    ) -> Result<(Statistics, usize, Option<u64>)> {
        let table = self.table_statistics();
        let summary = self
            .snapshot
            .as_ref()
            .map(|snapshot| &snapshot.summary.additional_properties);
        let total = |key: &str| summary.and_then(|summary| summary.get(key)?.parse::<u64>().ok());
        let table_url = parse_table_uri(&self.table_uri)?;
        let cache = self.metadata_cache(session)?;
        let store_ctx = StoreContext::new(
            get_object_store_from_session(session, &table_url)?,
            &table_url,
        )?
        .with_metadata_cache(Some(Arc::clone(&cache)))
        .with_manifest_schemas(Arc::clone(&self.schema_history));
        let files = self.load_snapshot_files(&cache, &store_ctx).await?;
        let predicate =
            (!filters.is_empty()).then(|| Predicate::conjunction(&self.schema, filters));
        let (mut listed, mut kept, mut candidates) = (0u64, 0u64, 0usize);
        let mut files_listed = Some(0u64);
        for manifest in files.data_manifests().iter() {
            let rows = super::planning::manifest_rows(&manifest.entry);
            listed = listed.saturating_add(rows);
            let may_match = predicate.as_ref().is_none_or(|predicate| {
                let spec = self
                    .partition_specs
                    .iter()
                    .find(|spec| spec.spec_id() == manifest.entry.partition_spec_id);
                match (spec, manifest.entry.partitions.as_ref()) {
                    (Some(spec), Some(summaries)) => {
                        predicate.manifest(spec, summaries).may_match()
                    }
                    _ => true,
                }
            });
            if may_match {
                kept = kept.saturating_add(rows);
                candidates += 1;
                files_listed = files_listed
                    .zip(super::planning::manifest_files(&manifest.entry))
                    .map(|(files, more)| files.saturating_add(more));
            }
        }
        // A manifest list without counts says nothing of the rows: the summary's stand.
        let rows = match total("total-records") {
            Some(records) if listed == 0 => records,
            _ => kept,
        };
        let share = if listed == 0 {
            1.0
        } else {
            kept as f64 / listed as f64
        };
        let rows = usize::try_from(rows).unwrap_or(usize::MAX);
        let column_statistics = schema
            .fields()
            .iter()
            .map(|field| {
                let column = self
                    .output_schema
                    .index_of(field.name())
                    .ok()
                    .and_then(|index| table.column_statistics.get(index));
                let distinct_count = column
                    .and_then(|column| column.distinct_count.get_value())
                    .map_or(Precision::Absent, |&ndv| Precision::Inexact(ndv.min(rows)));
                ColumnStatistics {
                    distinct_count,
                    // A fixed width's decoded bytes follow from the rows, as planning's estimate
                    // of them does; a variable width's need the files' column sizes.
                    byte_size: lakeserve_common_datafusion::statistics::decoded_size_estimate(
                        field.data_type(),
                        rows as u64,
                        None,
                    ),
                    ..ColumnStatistics::new_unknown()
                }
            })
            .collect();
        let statistics = Statistics {
            num_rows: Precision::Inexact(rows),
            total_byte_size: total("total-files-size").map_or(Precision::Absent, |bytes| {
                Precision::Inexact((bytes as f64 * share).round() as usize)
            }),
            column_statistics,
        };
        Ok((statistics, candidates, files_listed))
    }

    /// The scan of the snapshot's files that `filters` may match, read as they are listed.
    pub(super) async fn scan_listed_files(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let snapshot = self
            .snapshot
            .clone()
            .ok_or_else(|| datafusion::common::plan_datafusion_err!("no snapshot to list"))?;
        let identities = self.shared_identities().unwrap_or_default();
        let (_, pushdown_filters) = self.separate_filters(filters);
        let columns = self.expanded_projection(projection, &pushdown_filters);
        let field_ids = self
            .arrow_schema
            .fields()
            .iter()
            .map(|field| iceberg_field_id(field).ok().flatten())
            .collect::<Vec<_>>();
        let is_identity =
            |index: usize| field_ids[index].is_some_and(|id| identities.contains(&id));
        // The read's schema: the table's columns, those of identity partitions last, as the
        // partition columns whose values the listing gives.
        let file_columns = (0..self.arrow_schema.fields().len())
            .filter(|&index| !is_identity(index))
            .collect::<Vec<_>>();
        // Do not materialize an unused partition value: a date in an old file may
        // be out of range for the timestamp the table now declares.
        let partition_columns = (0..self.arrow_schema.fields().len())
            .filter(|&index| {
                is_identity(index) && columns.as_ref().is_none_or(|read| read.contains(&index))
            })
            .collect::<Vec<_>>();
        let file_schema = Arc::new(ArrowSchema::new_with_metadata(
            file_columns
                .iter()
                .map(|&index| self.arrow_schema.field(index).clone())
                .collect::<Vec<Field>>(),
            self.arrow_schema.metadata().clone(),
        ));
        let read_index = |index: usize| {
            file_columns
                .iter()
                .position(|&column| column == index)
                .or_else(|| {
                    partition_columns
                        .iter()
                        .position(|&column| column == index)
                        .map(|position| file_columns.len() + position)
                })
        };
        // The columns read, and those whose bounds prune files: the projected and filtered.
        let read = match &columns {
            Some(columns) => columns.clone(),
            None => (0..self.arrow_schema.fields().len()).collect(),
        };
        // A UUID's metrics bound its bytes, not the strings it reads as.
        let column = |index: usize| {
            let field = self.arrow_schema.field(index);
            field_ids[index]
                .filter(|_| !lakeserve_common_datafusion::uuid::is_uuid_field(field))
                .map(|field_id| FileColumn {
                    field_id,
                    data_type: field.data_type().clone(),
                })
        };
        let statistics = file_columns
            .iter()
            .map(|&index| read.contains(&index).then(|| column(index)).flatten())
            .collect::<Vec<_>>();
        let identities = partition_columns
            .iter()
            .filter_map(|&index| column(index))
            .collect::<Vec<_>>();

        let unfiltered = filters.is_empty();
        let mut list = ListFiles {
            table_url: self.table_uri.clone(),
            snapshot: snapshot.clone(),
            format_version: self.format_version,
            schema: self.schema.clone(),
            schemas: Arc::clone(&self.schema_history),
            specs: self.partition_specs.clone(),
            predicate: (!unfiltered).then(|| Predicate::conjunction(&self.schema, filters)),
            filter: conjunction(filters.to_vec()).and_then(|filter| {
                let schema = self.arrow_schema.as_ref().clone().to_dfschema().ok()?;
                simplify_expr(session, &schema, filter).ok()
            }),
            read_schema: Arc::clone(&self.arrow_schema),
            limit: limit.filter(|_| unfiltered),
            top_n: self.top_n.clone().filter(|_| unfiltered),
            statistics: statistics.iter().flatten().cloned().collect(),
            text_indexes: false,
            identities: identities.clone(),
            answers: self
                .unanswered
                .as_ref()
                .map(|answers| (Arc::clone(answers), false)),
        };

        let table_url = parse_table_uri(&self.table_uri)?;
        let store_ctx = StoreContext::new(
            get_object_store_from_session(session, &table_url)?,
            &table_url,
        )?;
        let object_store_url = self.object_store_url()?;
        let reader_factory = self.reader_factory(session, &object_store_url)?;
        let options = session.config().options().execution.parquet.clone();
        let mut parquet_options =
            crate::datasource::parquet::parquet_options(&self.arrow_schema, false, options);
        let table_schema = TableSchema::builder(file_schema)
            .with_table_partition_cols(
                partition_columns
                    .iter()
                    .map(|&index| Arc::new(self.arrow_schema.field(index).clone()))
                    .collect::<Vec<_>>(),
            )
            .build();
        let source = ParquetSource::new(table_schema)
            .with_parquet_file_reader_factory(reader_factory)
            .with_statistics_bounds(statistics_bounds(session));
        let partitions = session.config().target_partitions().max(1);
        let projection_indices = read
            .iter()
            .map(|&index| {
                read_index(index).ok_or_else(|| {
                    datafusion::common::internal_datafusion_err!("column {index} not read")
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let lookup = self.equality_lookup(session, &pushdown_filters, &object_store_url, &source);
        list.text_indexes = lookup.is_some();
        let listing: Arc<dyn ExecutionPlan> = Arc::new(IcebergListFilesExec::try_new(list)?);
        // The files arrive after the source is built. If a lookup can supply
        // a packed mask, keep the condition recorder from expanding its runs.
        if lookup.is_some() {
            parquet_options.global.condition_cache = false;
        }
        let source = Arc::new(source.with_table_parquet_options(parquet_options));
        let config = FileScanConfigBuilder::new(object_store_url, source)
            .with_file_groups(vec![FileGroup::new(vec![]); partitions])
            .with_projection_indices(Some(projection_indices))?
            .with_limit(if pushdown_filters.is_empty() {
                limit
            } else {
                None
            })
            .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
            .build();
        let rows = FileRows {
            lookup,
            table_url: self.table_uri.clone(),
            store_ctx,
            statistics,
            identities,
            scan_table: self.scan_table(),
            limited: limit.is_some(),
        };
        let (statistics, candidates, files_listed) = self
            .listed_statistics(session, filters, config.projected_schema()?.as_ref())
            .await?;
        if candidates == 0 {
            // No manifest may hold a row: the scan is known empty, as a join with it is.
            return Ok(Arc::new(EmptyExec::new(
                self.projected_arrow_schema(projection)?,
            )));
        }
        let mut plan: Arc<dyn ExecutionPlan> = Arc::new(IcebergReadFilesExec::new(
            listing,
            config,
            rows,
            statistics,
            files_listed,
        ));
        if let Some(predicate) = conjunction(pushdown_filters.to_vec()) {
            let schema = plan.schema().to_dfschema()?;
            let predicate = simplify_expr(session, &schema, predicate)?;
            plan = Arc::new(FilterExec::try_new(predicate, plan)?);
        }
        let target = self.projected_arrow_schema(projection)?;
        plan = self.project_scan_schema(plan, &target)?;
        if let Some(limit) = limit {
            plan = global_limit(plan, limit);
        }
        Ok(plan)
    }
}
