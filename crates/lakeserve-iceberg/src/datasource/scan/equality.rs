//! File-local equality pruning. Both ways of listing files probe only after manifest
//! pruning, and before reading any Parquet metadata. Only an exact, fully covered planned
//! scan can discharge the probed conjunct before projecting Parquet columns.

mod limit;
mod pattern;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use datafusion::catalog::Session;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    DeferredParquetRowSelection, ParquetAccessPlan, ParquetRowSelection,
};
use datafusion::datasource::physical_plan::{FileSource, ParquetSource};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::physical_plan::metrics::{Count, MetricBuilder};
use futures::{StreamExt, stream};
use lakeserve_common_datafusion::scan::RequiredRowSelection;
use lakeserve_common_datafusion::session::job::JobService;
pub(super) use limit::SMALL_LIMIT;
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout_at};

use super::IcebergScan;
use crate::datasource::predicate::{Operation, Predicate};
use crate::equality_index::receipt::Attachment;
use crate::equality_index::{
    Analyzer, IndexCache, IndexConfig, IndexedField, inverted, matches_index,
};
use crate::spec::{DataFile, PrimitiveLiteral};

// Bound the requests and temporary selections of one file. A larger SQL
// expression can still supply a useful independent conjunct.
const MAX_TERMS: usize = 16;

/// The clauses of one file whose posting lists are read and decoded at the same time.
const CLAUSES: usize = 4;

/// Bit i proves every physical row passes conjunct i of the planned
/// pushdown filters. These are immutable manifest facts, independent of
/// which clauses the current reader can answer from a companion.
struct ManifestMatches(u64);

pub(super) struct ParquetSuffix(pub(super) usize);

impl ManifestMatches {
    const LIMIT: usize = u64::BITS as usize;

    fn required(filters: &[Expr], residual: &[Expr]) -> Option<u64> {
        if residual.is_empty() {
            return Some(0);
        }
        if residual.len() > Self::LIMIT {
            return None;
        }
        let conjuncts = filters
            .iter()
            .flat_map(split_conjunction)
            .take(Self::LIMIT)
            .collect::<Vec<_>>();
        residual.iter().try_fold(0, |bits, expr| {
            let i = conjuncts.iter().position(|item| *item == expr)?;
            Some(bits | (1 << i))
        })
    }
}

#[derive(PartialEq)]
struct Needle {
    field_id: i32,
    lookup: inverted::Lookup,
}

impl Needle {
    async fn probe(
        &self,
        reader: &inverted::Reader<'_>,
        budget: &ProbeBudget,
    ) -> Option<inverted::Matches> {
        // Dictionary scans can hold a large buffer. Release the slot
        // before the same file asks for a slot to decode its postings.
        let _permit = if self.lookup.scans_dictionary() {
            budget.decode_permit(None, false).await?
        } else {
            None
        };
        reader
            .probe_with_budget(self.field_id, &self.lookup, &budget.broad_patterns)
            .await
    }
}

fn positive_leaf(predicate: &Predicate, field: IndexedField) -> Option<Needle> {
    let IndexedField { field_id, kind } = field;
    let lookup = match predicate {
        Predicate::IsTrue(inner) => return positive_leaf(inner, field),
        Predicate::Leaf {
            id,
            operation: Operation::HasToken(value),
            ..
        } if *id == field_id && kind == Analyzer::Text => inverted::Lookup::string(kind, value)?,
        Predicate::Leaf {
            id,
            operation: Operation::HasTokenPrefix(value),
            ..
        } if *id == field_id && kind == Analyzer::Text => inverted::Lookup::prefix(value, false)?,
        Predicate::Leaf {
            id,
            operation: Operation::HasPhrase(value),
            ..
        } if *id == field_id && kind == Analyzer::Text => {
            inverted::Lookup::phrase(value, MAX_TERMS)?
        }
        Predicate::Leaf {
            id,
            operation: Operation::StartsWith(value),
            ..
        } if *id == field_id && kind == Analyzer::Text => inverted::Lookup::prefix(value, true)?,
        _ => match (kind, predicate.equality(field_id)?) {
            (Analyzer::String | Analyzer::Text, PrimitiveLiteral::String(v)) => {
                inverted::Lookup::equality(kind, v)?
            }
            (Analyzer::Integer, PrimitiveLiteral::Int(v)) => {
                inverted::Lookup::integer(i64::from(*v))
            }
            (Analyzer::Integer, PrimitiveLiteral::Long(v)) => inverted::Lookup::integer(*v),
            _ => return None,
        },
    };
    Some(Needle { field_id, lookup })
}

/// Distinct exact values of the same scalar column are disjoint. Tokens
/// and different columns can overlap, even in the same disjunction.
fn scalar_field(terms: &[Needle]) -> Option<i32> {
    let field = terms.first()?.field_id;
    terms
        .iter()
        .all(|t| t.field_id == field && t.lookup.is_value())
        .then_some(field)
}

/// Keep ANDs inside an OR in their original shape. Expanding into pairs of
/// clauses can be exponential. Each leaf refers to one distinct posting list.
enum Formula {
    Term(usize),
    All(Vec<Self>),
    Any(Vec<Self>),
}

impl Formula {
    fn compile(
        predicate: &Predicate,
        config: &IndexConfig,
        terms: &mut Vec<Needle>,
        leaves: &mut usize,
    ) -> Option<Self> {
        match predicate {
            Predicate::And(children) | Predicate::Or(children) if !children.is_empty() => {
                let nodes = children
                    .iter()
                    .map(|child| Self::compile(child, config, terms, leaves))
                    .collect::<Option<Vec<_>>>()?;
                Some(if matches!(predicate, Predicate::And(_)) {
                    Self::All(nodes)
                } else {
                    Self::Any(nodes)
                })
            }
            _ => {
                *leaves = leaves.checked_sub(1)?;
                let term = config
                    .fields
                    .iter()
                    .find_map(|&field| positive_leaf(predicate, field))?;
                let i = terms.iter().position(|t| *t == term).unwrap_or_else(|| {
                    terms.push(term);
                    terms.len() - 1
                });
                Some(Self::Term(i))
            }
        }
    }

    fn disjunction(&self) -> bool {
        match self {
            Self::Term(_) => true,
            Self::Any(nodes) => nodes.iter().all(Self::disjunction),
            Self::All(_) => false,
        }
    }

    fn evaluate(&self, lists: &[RowSelection]) -> RowSelection {
        match self {
            Self::Term(i) => lists[*i].clone(),
            Self::All(nodes) | Self::Any(nodes) => {
                let first = nodes[0].evaluate(lists);
                nodes[1..].iter().fold(first, |left, right| {
                    let right = right.evaluate(lists);
                    match self {
                        Self::All(_) => left.intersection(&right),
                        _ => left.union(&right),
                    }
                })
            }
        }
    }
}

/// A top-level conjunct must be covered in full. For ordinary disjunctions
/// (including IN) we can union one term at a time and sum disjoint frequencies.
struct Clause {
    terms: Vec<Needle>,
    nested: Option<Formula>,
    exclude: bool,
}

impl Clause {
    fn new(predicate: &Predicate, config: &IndexConfig) -> Option<Self> {
        let (predicate, exclude) = match predicate {
            Predicate::Not(inner) => (inner.as_ref(), true),
            other => (other, false),
        };
        let mut terms = Vec::new();
        let mut leaves = MAX_TERMS;
        let formula = Formula::compile(predicate, config, &mut terms, &mut leaves)?;
        Some(Self {
            terms,
            nested: (!formula.disjunction()).then_some(formula),
            exclude,
        })
    }

    /// Waits for the posting lists of `group`, the matches of this clause's terms in one file,
    /// and decodes the rows that pass the clause.
    async fn selection(&self, group: Vec<inverted::Matches>, bound: usize) -> Option<RowSelection> {
        let selection = if let Some(formula) = &self.nested {
            let mut lists = Vec::with_capacity(group.len());
            for term in group {
                lists.push(term.selection().await?);
            }
            formula.evaluate(&lists)
        } else {
            inverted::Matches::union(group, bound).await?
        };
        Some(if self.exclude {
            complement(selection)
        } else {
            selection
        })
    }

    fn scalar_field(&self) -> Option<i32> {
        if self.nested.is_some() || self.exclude {
            return None;
        }
        scalar_field(&self.terms)
    }

    fn token_field(&self) -> Option<i32> {
        let id = self.terms.first()?.field_id;
        self.terms
            .iter()
            .all(|term| term.field_id == id && term.lookup.is_token())
            .then_some(id)
    }

    fn prefixes(&self) -> usize {
        self.terms.iter().filter(|t| t.lookup.is_prefix()).count()
    }

    fn probes(&self) -> usize {
        self.terms.iter().map(|t| t.lookup.required_terms()).sum()
    }
}

fn complement(selection: RowSelection) -> RowSelection {
    if let Some(mask) = selection.as_mask() {
        return RowSelection::from_boolean_buffer(!mask);
    }
    RowSelection::from(
        selection
            .iter()
            .map(|s| RowSelector {
                skip: !s.skip,
                ..*s
            })
            .collect::<Vec<_>>(),
    )
}

/// Bound optional I/O for the entire lookup, even if a failing store stalls
/// every wave. Start at execution time when manifests are streamed.
pub(super) fn probe_deadline() -> Instant {
    Instant::now() + Duration::from_secs(2)
}

/// One budget shared by all the files of one execution. A streamed plan
/// can run again, or be cloned with a new input while its first read runs.
pub(super) struct ProbeBudget {
    deadline: Instant,
    remaining_bytes: AtomicUsize,
    // A file can hold a mask while it waits for subsequent terms.
    // Limit large in-flight decodes separately from retained selections.
    large_decodes: Semaphore,
    // One pattern per file. Short-circuit repeated overflows in this
    // execution only, without penalizing a new query or another snapshot.
    broad_patterns: AtomicUsize,
}

impl ProbeBudget {
    pub(super) fn new(deadline: Instant) -> Self {
        Self {
            deadline,
            remaining_bytes: AtomicUsize::new(RequiredRowSelection::MAX_BYTES),
            // Two permits per large decode, one for a compact count.
            large_decodes: Semaphore::new(8),
            broad_patterns: AtomicUsize::new(0),
        }
    }

    // A single permit covers all temporary selections of one file. Sparse
    // probes need at most two runs per hit, regardless of the file size.
    async fn decode_permit(
        &self,
        hits: Option<usize>,
        compact_count: bool,
    ) -> Option<Option<tokio::sync::SemaphorePermit<'_>>> {
        if hits != Some(0)
            && self.remaining_bytes.load(Ordering::Relaxed) < size_of::<RowSelector>()
        {
            return None;
        }
        if hits.is_none_or(|n| n > 1024) {
            let weight = if compact_count { 1 } else { 2 };
            return Some(Some(self.large_decodes.acquire_many(weight).await.ok()?));
        }
        Some(None)
    }
}

/// Frequencies alone suffice for some counts. All other probes supply
/// physical positions, which may still require a SQL check on this file.
enum Probe {
    Count(usize),
    Rows {
        selection: RowSelection,
        recheck: bool,
    },
}

pub(super) struct EqualityLookup {
    // Only a probe that can return false positives needs a SQL recheck. A worker that
    // would otherwise drop a selection gets a mandatory selection or keeps the filter.
    needs_recheck: AtomicBool,
    has_mesh: bool,
    clauses: Vec<Clause>,
    /// Conjuncts not covered by the lookup. None disables both shortcuts.
    residual: Option<Vec<Expr>>,
    url: ObjectStoreUrl,
    cache: IndexCache,
    pruned: Count,
    matched: Count,
    fallback: Count,
    counted: Count,
    candidate_rows: Count,
    direct_files: Count,
}

impl IcebergScan {
    /// A time range may be true for every row of some files but still
    /// require checking a boundary file. Use the same three-valued proof
    /// as manifest pruning, before the scan loses the original metrics.
    pub(super) fn mark_index_count_matches(
        &self,
        filters: &[Expr],
        files: &mut [PartitionedFile],
        data: &[Arc<DataFile>],
    ) {
        if filters.is_empty() || self.index_config.is_none() {
            return;
        }
        let predicates = filters
            .iter()
            .flat_map(split_conjunction)
            .take(ManifestMatches::LIMIT)
            .map(|expr| Predicate::new(&self.schema, expr))
            .collect::<Vec<_>>();
        if predicates.len() < 2 {
            return;
        }
        for (file, data) in files.iter_mut().zip(data) {
            let spec = self
                .partition_specs
                .iter()
                .find(|s| s.spec_id() == data.partition_spec_id);
            let mut bits = 0;
            for (i, predicate) in predicates.iter().enumerate() {
                if predicate.file(data, spec).all_match() {
                    bits |= 1 << i;
                }
            }
            if bits != 0 {
                file.extensions.insert(ManifestMatches(bits));
            }
        }
    }

    // Only scans with a declared text index can take responsibility
    // for a new pattern filter. Every fallback still evaluates the full
    // expression in SQL. Metadata-only operations remain unchanged.
    pub(super) fn has_pattern_lookup(&self, expr: &Expr) -> bool {
        self.index_config
            .as_ref()
            .is_some_and(|index| pattern::needle(&self.schema, index, expr).is_some())
    }

    /// A cold scan may benefit from proving a whole conjunct before
    /// opening any data files. This is a planning hint only. The actual
    /// probe still verifies coverage, type, and the physical pushdowns.
    pub(super) fn has_exact_lookup(&self, filters: &[Expr]) -> bool {
        let Some(index) = &self.index_config else {
            return false;
        };
        filters.iter().flat_map(split_conjunction).any(|expr| {
            Clause::new(&Predicate::new(&self.schema, expr), index).is_some_and(|c| !c.exclude)
                || self.has_pattern_lookup(expr)
        })
    }

    /// Only predicates that the scan itself will evaluate may narrow the read. A rewrite's
    /// candidate-file predicate, for instance, must never restrict the rows of a kept file.
    pub(super) fn equality_lookup(
        &self,
        session: &dyn Session,
        filters: &[Expr],
        url: &ObjectStoreUrl,
        source: &ParquetSource,
    ) -> Option<Arc<EqualityLookup>> {
        let config = self.index_config.as_ref()?;
        if filters.is_empty() || self.copy_on_write_predicate.is_some() || self.is_scoped() {
            return None;
        }
        // Accept a whole disjunction or retain it for SQL. A later
        // independent clause may still be usable within the same budget.
        let mut clauses: Vec<Clause> = vec![];
        let mut exclusions = vec![];
        let mut remaining = MAX_TERMS;
        // A prefix can read a whole dictionary interval and posting span.
        // Allow only one such expansion per file, including exclusions.
        let mut prefixes = 1;
        let mut residual = vec![];
        for expr in filters.iter().flat_map(split_conjunction) {
            let Some(clause) = Clause::new(&Predicate::new(&self.schema, expr), config)
                .filter(|c| c.probes() <= remaining && c.prefixes() <= prefixes)
            else {
                residual.push(expr.clone());
                continue;
            };
            if clause.exclude {
                exclusions.push((expr, clause));
                continue;
            }
            remaining -= clause.probes();
            prefixes -= clause.prefixes();
            if let Some(id) = clause.scalar_field()
                && let Some(previous) = clauses
                    .iter_mut()
                    .find(|clause| clause.scalar_field() == Some(id))
            {
                previous.terms.retain(|key| clause.terms.contains(key));
            } else {
                clauses.push(clause);
            }
        }
        // An OR of point misses can still rule out the whole file before
        // the more expensive, single-needle pattern needs a dictionary.
        clauses.sort_unstable_by_key(|c| c.terms.len());
        // Point and prefix probes have priority. At most one remaining
        // conjunct may expand over the full dictionary.
        if remaining != 0
            && prefixes != 0
            && let Some(needle) = pattern::select(&self.schema, config, &mut residual)
        {
            remaining -= 1;
            prefixes -= 1;
            clauses.push(Clause {
                terms: vec![needle],
                exclude: false,
                nested: None,
            });
        }
        if clauses.is_empty() {
            return None;
        }
        // Missing tokens include NULL rows. Only subtract from a positive
        // token match on the very same field, which proves it is non-null.
        // Never subtract approximate whole-value matches or prefixes.
        for (expr, clause) in exclusions {
            if clause.probes() <= remaining
                && clause.prefixes() <= prefixes
                && let Some(id) = clause.token_field()
                && clauses
                    .iter()
                    .any(|c| !c.exclude && c.token_field() == Some(id))
            {
                remaining -= clause.probes();
                prefixes -= clause.prefixes();
                clauses.push(clause);
            } else {
                residual.push(expr.clone());
            }
        }
        // Reserve a probe for every alternative before using spare
        // dictionary reads to find a more selective word for equality.
        for needle in clauses.iter_mut().flat_map(|c| &mut c.terms) {
            needle.lookup.limit_extra(&mut remaining);
        }
        let has_mesh = session
            .config()
            .get_extension::<JobService>()
            .is_some_and(|s| s.runner().topology().has_mesh);
        Some(Arc::new(EqualityLookup {
            needs_recheck: AtomicBool::new(false),
            has_mesh,
            clauses,
            residual: (!self.input_file_metadata_required).then_some(residual),
            url: url.clone(),
            cache: self.metadata_cache(session).ok()?.text_index_cache()?,
            pruned: MetricBuilder::new(source.metrics())
                .global_counter("equality_index_files_pruned"),
            matched: MetricBuilder::new(source.metrics())
                .global_counter("equality_index_files_matched"),
            fallback: MetricBuilder::new(source.metrics())
                .global_counter("equality_index_files_fallback"),
            counted: MetricBuilder::new(source.metrics())
                .global_counter("equality_index_files_counted"),
            direct_files: MetricBuilder::new(source.metrics())
                .global_counter("equality_index_files_direct"),
            candidate_rows: MetricBuilder::new(source.metrics())
                .global_counter("equality_index_candidate_rows"),
        }))
    }
}

impl EqualityLookup {
    fn row_residual(&self) -> Option<&[Expr]> {
        if self.needs_recheck.load(Ordering::Relaxed) {
            return None;
        }
        self.residual.as_deref()
    }

    /// Called only by the planned scan after it has verified complete coverage.
    pub(super) fn direct_residual(&self, files: &mut [PartitionedFile]) -> Option<&[Expr]> {
        let residual = self.row_residual()?;
        if self.has_mesh {
            // Check again after LIMIT has trimmed the last selection, which can add a final
            // skip run. Never remove a predicate unless the entire scan can travel.
            let mut left = RequiredRowSelection::MAX_BYTES;
            for file in files.iter() {
                let rows = file.extensions.get::<ParquetRowSelection>()?.selection();
                left = left.checked_sub(RequiredRowSelection::bytes(rows))?;
            }
        }
        // Local and worker scans both need these rows once the filter is gone.
        // Send only the shorter suffix learned at build time. The generic
        // estimate can include large, unused Bloom filters.
        for file in files.iter_mut() {
            let parquet_suffix = file.extensions.get::<ParquetSuffix>().map(|hint| hint.0);
            file.extensions
                .insert(RequiredRowSelection { parquet_suffix });
        }
        self.direct_files.add(files.len());
        Some(residual)
    }

    /// Split a projection of constants into exact index answers and a
    /// normal filtered scan. An unindexed or unreadable file must neither
    /// invalidate other files' counts nor contribute to both branches.
    /// Probes needing SQL verification keep their mask for the scan.
    pub(super) async fn count(
        self: &Arc<Self>,
        store: &Arc<dyn ObjectStore>,
        files: &mut Vec<PartitionedFile>,
        filters: &[Expr],
        concurrency: usize,
        deadline: Instant,
        limit: Option<usize>,
    ) -> Option<usize> {
        let required = ManifestMatches::required(filters, self.residual.as_ref()?)?;
        let budget = &Arc::new(ProbeBudget::new(deadline));
        let own_tasks = files.len() > 1 && self.reads_lists(required == 0);
        let mut counts = vec![None; files.len()];
        // For a small projection of constants, a proven count already
        // satisfies LIMIT. Probe in the same growing waves as row
        // selections. If the first file provides no proven hits, use
        // normal concurrency for the rest so misses pay one extra wave
        // at most. Unresolved files never contribute to the proof.
        let target = limit.filter(|n| required == 0 && (1..=SMALL_LIMIT).contains(n));
        let mut total = 0usize;
        let mut start = 0;
        while start < files.len() {
            let end = if target.is_some() && (start == 0 || total != 0) {
                (start * 2 + 1).min(files.len())
            } else {
                files.len()
            };
            stream::iter(files[start..end].iter_mut().zip(&mut counts[start..end]))
                .for_each_concurrent(concurrency.max(1), |(file, count)| async move {
                    // A posting count is physical. A file with position deletes
                    // still needs its mask intersected with live rows by Parquet.
                    let proven = required == 0
                        || file
                            .extensions
                            .get::<ManifestMatches>()
                            .is_some_and(|bits| bits.0 & required == required);
                    let physical =
                        proven && !file.extensions.contains::<DeferredParquetRowSelection>();
                    *count = if own_tasks {
                        self.probe_on_task(store, file, budget, physical).await
                    } else {
                        self.probe_file(store, file, budget, physical).await
                    };
                })
                .await;
            total = counts[start..end]
                .iter()
                .flatten()
                .try_fold(total, |sum, &n| sum.checked_add(n))?;
            if target.is_some_and(|n| total >= n) {
                break;
            }
            start = end;
        }
        self.counted
            .add(counts.iter().flatten().filter(|&&n| n != 0).count());
        let mut counts = counts.into_iter();
        files.retain(|_| counts.next().flatten().is_none());
        Some(total)
    }

    fn eligible(&self, file: &PartitionedFile) -> bool {
        file.range.is_none()
            && !file.extensions.contains::<ParquetAccessPlan>()
            && !file.extensions.contains::<ParquetRowSelection>()
            && self.clauses.iter().any(|clause| {
                !clause.exclude
                    && clause
                        .terms
                        .iter()
                        .all(|term| match file.extensions.get::<Attachment>() {
                            Some(index) => index.receipt.has_id(term.field_id),
                            None => matches_index(&file.object_meta.location, term.field_id),
                        })
            })
    }

    /// Old, unindexed and unreadable indexes leave the entire file to normal pruning.
    /// Position deletes are deferred selections, intersected by Parquet in file coordinates.
    pub(super) async fn select(
        &self,
        store: &Arc<dyn ObjectStore>,
        file: &mut PartitionedFile,
        budget: &ProbeBudget,
    ) -> bool {
        self.probe_file(store, file, budget, false).await.is_none()
    }

    /// The dictionary alone counts one word or value. Any other probe
    /// decodes lists, and may also have to combine them.
    fn reads_lists(&self, count_only: bool) -> bool {
        !count_only
            || !matches!(self.clauses.as_slice(), [Clause { terms, .. }]
                if matches!(terms.as_slice(), [term] if term.lookup.counts_from_dictionary()))
    }

    /// Once its pages are cached a probe never waits, so files polled from
    /// one task would be decoded one after another on a single core. The
    /// decode budget still bounds how many hold their lists at once.
    async fn probe_on_task(
        self: &Arc<Self>,
        store: &Arc<dyn ObjectStore>,
        file: &mut PartitionedFile,
        budget: &Arc<ProbeBudget>,
        count_only: bool,
    ) -> Option<usize> {
        let (lookup, store, budget) = (Arc::clone(self), Arc::clone(store), Arc::clone(budget));
        let mut probed = file.clone();
        let task = SpawnedTask::spawn(async move {
            let count = lookup
                .probe_file(&store, &mut probed, &budget, count_only)
                .await;
            (probed, count)
        });
        // A cancelled task leaves the file as it was, for the normal scan.
        let Ok((probed, count)) = task.join_unwind().await else {
            self.fallback.add(1);
            return None;
        };
        *file = probed;
        count
    }

    /// Some(n) resolves this file, including a proven miss. None leaves it
    /// in the Parquet scan, possibly with a candidate selection attached.
    async fn probe_file(
        &self,
        store: &Arc<dyn ObjectStore>,
        file: &mut PartitionedFile,
        budget: &ProbeBudget,
        count_only: bool,
    ) -> Option<usize> {
        if Instant::now() >= budget.deadline || !self.eligible(file) {
            self.fallback.add(1);
            return None;
        }
        let Some(&rows) = file
            .statistics
            .as_ref()
            .and_then(|s| s.num_rows.get_value())
        else {
            self.fallback.add(1);
            return None;
        };
        let probe = timeout_at(
            budget.deadline,
            self.read(store, file, rows, budget, count_only),
        )
        .await
        .ok()
        .flatten();
        let (selection, recheck) = match probe {
            Some(Probe::Count(n)) if count_only && n <= rows => {
                if n == 0 {
                    self.pruned.add(1);
                }
                return Some(n);
            }
            Some(Probe::Rows { selection, recheck }) if selection.total_row_count() == rows => {
                (selection, recheck)
            }
            _ => {
                self.fallback.add(1);
                return None;
            }
        };
        let selected = selection.row_count();
        if selected == 0 {
            self.pruned.add(1);
            return Some(0);
        }
        if recheck {
            self.needs_recheck.store(true, Ordering::Relaxed);
        } else if count_only {
            return Some(selected);
        }
        // Even a union of complementary packed masks fits in one run.
        let selection = if selected == rows {
            RowSelection::from(vec![RowSelector::select(rows)])
        } else {
            selection
        };
        let bytes = RequiredRowSelection::bytes(&selection);
        if budget
            .remaining_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(bytes)
            })
            .is_err()
        {
            self.fallback.add(1);
            return None;
        }
        self.matched.add(1);
        self.candidate_rows.add(selected);
        file.extensions.insert(ParquetRowSelection::new(selection));
        if selected < rows
            && let Some(stats) = file.statistics.take()
        {
            file.statistics = Some(Arc::new(Arc::unwrap_or_clone(stats).to_inexact()));
        }
        None
    }

    async fn open(
        &self,
        store: &Arc<dyn ObjectStore>,
        file: &PartitionedFile,
        rows: usize,
    ) -> Option<inverted::Reader<'_>> {
        inverted::Reader::open_index(
            store,
            &self.url,
            &file.object_meta,
            rows as u64,
            &self.cache,
            file.extensions.get::<Attachment>(),
            false,
        )
        .await
    }

    async fn read(
        &self,
        store: &Arc<dyn ObjectStore>,
        file: &mut PartitionedFile,
        rows: usize,
        budget: &ProbeBudget,
        count_only: bool,
    ) -> Option<Probe> {
        let skip = || Probe::Rows {
            selection: RowSelection::from(vec![RowSelector::skip(rows)]),
            recheck: false,
        };
        let first = self.clauses.first()?;
        if first.terms.is_empty() {
            return Some(skip());
        }
        let reader = self.open(store, file, rows).await?;
        if let Some(n) = reader.shorter_suffix(file.metadata_size_hint) {
            file.extensions.insert(ParquetSuffix(n));
        }
        // The common point probe needs no temporary lists.
        if self.clauses.len() == 1
            && let [needle] = first.terms.as_slice()
        {
            let hits = needle.probe(&reader, budget).await?;
            let recheck = hits.needs_recheck;
            if count_only
                && !recheck
                && let Some(n) = hits.count()
            {
                return Some(Probe::Count(n));
            }
            let _permit = budget.decode_permit(hits.decode_bound(), false).await?;
            return Some(Probe::Rows {
                selection: hits.selection().await?,
                recheck,
            });
        }

        // Probe dictionaries before fetching any posting lists. A missing
        // required clause rules out the entire file, regardless of SQL order.
        // Within a file, start with the smallest upper bound on matches.
        let mut groups = Vec::with_capacity(self.clauses.len());
        let mut covered = false;
        let mut recheck = false;
        'clauses: for clause in &self.clauses {
            // Adding an index must not discard existing pruning on older
            // files. A complete AND conjunct is useful on its own. Never
            // take a subset of an OR group, and keep the full SQL filter.
            if !clause
                .terms
                .iter()
                .all(|term| reader.covers(term.field_id, &term.lookup))
            {
                recheck = true;
                continue;
            }
            covered = true;
            let mut group = Vec::with_capacity(clause.terms.len());
            let mut bound = 0;
            for needle in &clause.terms {
                let Some(hits) = needle.probe(&reader, budget).await else {
                    // Only a separate positive conjunct may scan the
                    // dictionary. If it is too broad, keep earlier matches
                    // as candidates and verify the full filter in SQL.
                    if needle.lookup.scans_dictionary() && !groups.is_empty() {
                        recheck = true;
                        continue 'clauses;
                    }
                    return None;
                };
                recheck |= hits.needs_recheck;
                match hits.count() {
                    Some(0) if clause.nested.is_none() => continue,
                    Some(n) if n == rows && clause.nested.is_none() => {
                        group.clear();
                        bound = rows;
                        break;
                    }
                    n => {
                        bound += n.unwrap_or(rows);
                        group.push(hits);
                    }
                }
            }
            // Distinct equality values of one scalar field cannot overlap.
            // Token ORs and nested expressions still need the row positions.
            if count_only && !recheck && self.clauses.len() == 1 && clause.scalar_field().is_some()
            {
                return Some(Probe::Count(bound));
            }
            if bound == 0 {
                if clause.exclude {
                    continue;
                }
                return Some(skip());
            }
            if group.is_empty() {
                if clause.exclude {
                    return Some(skip());
                }
            } else {
                groups.push((bound, clause, group));
            }
        }
        if !covered {
            return None;
        }
        if groups.is_empty() {
            return Some(Probe::Rows {
                selection: RowSelection::from(vec![RowSelector::select(rows)]),
                recheck,
            });
        }
        groups.sort_unstable_by_key(|(bound, clause, _)| (clause.exclude, *bound));
        let hits = groups
            .iter()
            .flat_map(|(_, _, group)| group)
            .map(inverted::Matches::decode_bound)
            .sum();
        // Pure counts release their masks on completion. For compact
        // inputs overlap more files, preserving short-circuits within
        // each file. A nested expression holds all its terms at once.
        let compact_count = count_only
            && !recheck
            && groups.iter().all(|(_, clause, group)| {
                clause.nested.is_none() && group.iter().all(inverted::Matches::compact_posting)
            });
        let _permit = budget.decode_permit(hits, compact_count).await?;
        // Overlap up to four clauses, in order: stopping at the first empty intersection drops the
        // later ones.
        let mut selections = Vec::with_capacity(groups.len());
        for (bound, clause, group) in groups {
            selections.push(clause.selection(group, bound));
        }
        let mut selections = stream::iter(selections).buffered(CLAUSES);
        let mut result: Option<RowSelection> = None;
        while let Some(selection) = selections.next().await {
            let selection = selection?;
            let combined = match result {
                Some(left) => left.intersection(&selection),
                None => selection,
            };
            if !combined.selects_any() {
                return Some(skip());
            }
            result = Some(combined);
        }
        Some(Probe::Rows {
            selection: result?,
            recheck,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn compact_counts_share_the_existing_decode_budget() {
        use std::time::Duration;

        let budget = ProbeBudget::new(probe_deadline());
        let mut permits = vec![];
        for _ in 0..4 {
            let slot = budget.decode_permit(None, false).await;
            assert!(matches!(slot, Some(Some(_))));
            permits.push(slot);
        }
        let waits = |compact| {
            tokio::time::timeout(
                Duration::from_millis(1),
                budget.decode_permit(Some(2048), compact),
            )
        };
        assert!(waits(true).await.is_err());
        drop(permits.pop());
        let half = waits(true).await;
        assert!(matches!(half, Ok(Some(Some(_)))));
        assert!(waits(false).await.is_err());
        assert!(matches!(waits(true).await, Ok(Some(Some(_)))));
        drop(half);
        assert!(matches!(waits(false).await, Ok(Some(Some(_)))));
    }
}
