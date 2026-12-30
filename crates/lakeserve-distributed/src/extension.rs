//! Physical operators linked into both ends of the mesh by an embedding server.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use datafusion_proto::physical_plan::from_proto::parse_physical_exprs;
use datafusion_proto::physical_plan::to_proto::serialize_physical_exprs;
use datafusion_proto::physical_plan::{PhysicalPlanDecodeContext, PhysicalProtoConverterExtension};
use datafusion_proto::protobuf::PhysicalExprNode;
use lakeserve_mesh::WorkerInfo;
use lakeserve_mesh::proto::ExtensionNode;
use prost::Message;
use twox_hash::XxHash3_64;

use crate::fingerprint::build_fingerprint;
use crate::planner::portability::is_builtin;
use crate::scan_predicates::with_predicates;

/// One indivisible output partition of a scan, in the scan's partition order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanUnit {
    /// A stable cache affinity key. Equal keys prefer the same worker but can be separated.
    pub locality: String,
    /// Estimated bytes read, for balancing work among workers.
    pub bytes: u64,
    /// Estimated rows, if known.
    pub rows: Option<u64>,
}

/// A scan that can run arbitrary subsets of its original DataFusion partitions.
/// The provider owns the boundaries. For example, if an operator needs a key's complete
/// ordered history, put all fragments of that key in one unit and merge them in the scan.
pub trait DistributedScan {
    /// One entry per output partition. The scan's PlanProperties describe their order and keys.
    fn units(&self) -> &[ScanUnit];

    /// Rebuild the scan at the same snapshot, reading only these original partition indices
    /// (sorted, unique), one output partition per index. Keep schema and ordering unchanged.
    fn with_units(&self, indices: &[usize]) -> Result<Arc<dyn ExecutionPlan>>;

    /// The conjuncts over this scan's output columns by which it reads less, or None if it takes
    /// none (the default). A scan that takes them also takes part in runtime filters: a hash
    /// join above, on any worker, narrows it to the keys of its build side.
    ///
    /// Report every `DynamicFilterPhysicalExpr` the scan accepted from DataFusion's filter
    /// pushdown here, and a conjunct that is not dynamic too if the scan needs it on a worker.
    /// Lakeserve sends the conjuncts with the scan and restores them with
    /// [`Self::with_predicates`], so leave them out of [`ExecutionCodec::encode`].
    ///
    /// A dynamic filter only spares reads. The join above still drops the rows that do not
    /// match, so the scan may return rows that the filter rules out. Lakeserve removes a filter
    /// that nothing will fill, adds one where a join's keys come from this scan, and fills it
    /// before the scan is executed or while it runs. So evaluate its current value again as the
    /// scan reads on, and do not wait for it. The keys of a small build arrive as an
    /// `InListExpr` of the join's keys, or of a `struct` of several, among the conjuncts of a
    /// `KeySetExpr`'s inner test, as they do in one process.
    fn predicates(&self) -> Option<&[PhysicalExprRef]> {
        None
    }

    /// Rebuild the scan with these conjuncts in place of [`Self::predicates`]. Keep its units,
    /// schema and ordering unchanged. [`Self::with_units`] keeps the conjuncts in turn.
    fn with_predicates(&self, _predicates: Vec<PhysicalExprRef>) -> Result<Arc<dyn ExecutionPlan>> {
        plan_err!("this scan takes no predicates")
    }
}

/// What a worker may do with a particular read-only operator.
pub enum ExecutionPlacement<'a> {
    /// A leaf whose work is divided at the boundaries the provider supplies.
    Scan(&'a dyn DistributedScan),
    /// A unary operator that processes each input partition independently. It must also work
    /// when partitions are renumbered, without any cross-partition state or coordinator data.
    PerPartition,
}

/// Estimated work of a row-independent operator. Times are amortized wall
/// times per input row at one site, including any local batching and concurrency.
/// Estimates affect placement only. They never change the rows evaluated.
#[derive(Clone, Copy, Debug)]
pub struct RowCost {
    pub coordinator: Duration,
    pub worker: Duration,
    /// Output rows per input before any separate filter. Must be finite and nonnegative.
    pub rows_per_input: f64,
    /// Full output row width, or use the planner's schema estimate.
    pub bytes_per_output: Option<u64>,
    /// Fraction kept by the supplied immediate filter, if known (0 to 1).
    pub filter_selectivity: Option<f64>,
}

/// One operator's wire format and explicit consent to worker placement. Implementations must
/// be safe to retry. Encode only portable state such as snapshot IDs and ranges. Never send
/// credentials or rely on a coordinator-local store, session, or process.
pub trait ExecutionCodec: Debug + Send + Sync {
    /// The unique ExecutionPlan::name of this operator.
    fn name(&self) -> &'static str;
    /// Bump when either the encoding or the meaning of a plan changes.
    fn version(&self) -> u32;
    /// Downcast to the supported type. Return None for any instance that must stay local.
    fn placement<'a>(&self, plan: &'a dyn ExecutionPlan) -> Option<ExecutionPlacement<'a>>;
    /// Further restrict the compatible pool for the query, including retries.
    /// Use stable worker IDs. The worker must still validate its own deployment.
    fn supports_worker(&self, _plan: &dyn ExecutionPlan, _worker: &WorkerInfo) -> bool {
        true
    }
    /// Opt a portable PerPartition node into placement on either side of a
    /// gather. Only for operators independent of batch and partition boundaries.
    /// The predicate, when present, belongs to the filter directly above the node.
    /// No I/O. Missing estimates preserve normal stage placement.
    fn row_cost(
        &self,
        _plan: &dyn ExecutionPlan,
        _predicate: Option<&Arc<dyn PhysicalExpr>>,
    ) -> Option<RowCost> {
        None
    }
    /// Encode this node only. Lakeserve transports its children separately.
    fn encode(&self, plan: &dyn ExecutionPlan) -> Result<Vec<u8>>;
    /// Rebuild the operator from its state and the already decoded children.
    fn decode(
        &self,
        bytes: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
    ) -> Result<Arc<dyn ExecutionPlan>>;
}

/// The codecs of one coordinator or worker. Install the same set on both ends.
/// Workers take this from their SessionConfig extensions.
#[derive(Debug, Default)]
pub struct ExecutionCodecs {
    entries: BTreeMap<&'static str, Arc<dyn ExecutionCodec>>,
    fingerprint: Option<u64>,
}

/// The stage codec for sessions with no additional operators.
pub(crate) static BUILTINS: ExecutionCodecs = ExecutionCodecs {
    entries: BTreeMap::new(),
    fingerprint: None,
};

impl ExecutionCodecs {
    pub fn try_new(codecs: impl IntoIterator<Item = Arc<dyn ExecutionCodec>>) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for codec in codecs {
            let name = codec.name();
            if name.is_empty() || is_builtin(name) || entries.insert(name, codec).is_some() {
                return plan_err!("empty, built-in or duplicate execution codec name {name:?}");
            }
        }
        // Keep the stock protocol unchanged. Lengths disambiguate names, and registration
        // order has no bearing on compatibility.
        let fingerprint = (!entries.is_empty()).then(|| {
            let mut bytes = build_fingerprint().to_le_bytes().to_vec();
            for (name, codec) in &entries {
                bytes.extend((name.len() as u64).to_le_bytes());
                bytes.extend(name.as_bytes());
                bytes.extend(codec.version().to_le_bytes());
            }
            XxHash3_64::oneshot(&bytes)
        });
        Ok(Self {
            entries,
            fingerprint,
        })
    }

    /// The mesh build fingerprint including these operators and their wire versions.
    pub fn fingerprint(&self) -> u64 {
        self.fingerprint.unwrap_or_else(build_fingerprint)
    }

    pub(crate) fn placement<'a>(
        &self,
        plan: &'a dyn ExecutionPlan,
    ) -> Option<ExecutionPlacement<'a>> {
        let codec = self.entries.get(plan.name())?;
        // Delegating wrappers already participate as their inner plan. A global fetch
        // cannot become one fetch per worker.
        if plan.downcast_delegate().is_some() || plan.fetch().is_some() {
            return None;
        }
        match codec.placement(plan)? {
            ExecutionPlacement::Scan(scan)
                if plan.children().is_empty()
                    && !scan.units().is_empty()
                    && scan.units().len() == plan.properties().partitioning.partition_count() =>
            {
                Some(ExecutionPlacement::Scan(scan))
            }
            ExecutionPlacement::PerPartition => {
                let children = plan.children();
                let [input] = children.as_slice() else {
                    return None;
                };
                (plan.properties().partitioning.partition_count()
                    == input.properties().partitioning.partition_count())
                .then_some(ExecutionPlacement::PerPartition)
            }
            _ => None,
        }
    }

    pub(crate) fn codec(&self, plan: &dyn ExecutionPlan) -> Option<&dyn ExecutionCodec> {
        self.entries.get(plan.name()).map(AsRef::as_ref)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn encode_extension(
        &self,
        plan: &dyn ExecutionPlan,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Option<ExtensionNode>> {
        let Some(codec) = self.entries.get(plan.name()) else {
            return Ok(None);
        };
        let predicates = match self.placement(plan) {
            None => return plan_err!("{} cannot run on a worker", plan.name()),
            Some(ExecutionPlacement::Scan(scan)) => scan.predicates().unwrap_or_default(),
            Some(ExecutionPlacement::PerPartition) => &[],
        };
        // Encoded with the plan's other expressions, so that a dynamic filter stays one with that
        // of the join that fills it.
        let predicates = serialize_physical_exprs(predicates, self, proto_converter)?;
        Ok(Some(ExtensionNode {
            name: codec.name().into(),
            version: codec.version(),
            payload: codec.encode(plan)?,
            predicates: predicates.iter().map(Message::encode_to_vec).collect(),
        }))
    }

    pub(crate) fn decode_extension(
        &self,
        node: ExtensionNode,
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let codec = self
            .entries
            .get(node.name.as_str())
            .filter(|codec| codec.version() == node.version)
            .ok_or_else(|| {
                plan_datafusion_err!(
                    "unknown execution codec {} version {}",
                    node.name,
                    node.version
                )
            })?;
        let plan = codec.decode(&node.payload, inputs, ctx)?;
        if plan.name() != node.name
            || plan.children().len() != inputs.len()
            || self.placement(plan.as_ref()).is_none()
        {
            return plan_err!("invalid plan returned by execution codec {}", node.name);
        }
        if node.predicates.is_empty() {
            return Ok(plan);
        }
        let Some(ExecutionPlacement::Scan(scan)) = self.placement(plan.as_ref()) else {
            return plan_err!("{} has predicates but is not a scan", node.name);
        };
        let predicates = node
            .predicates
            .iter()
            .map(|bytes| {
                PhysicalExprNode::decode(bytes.as_slice())
                    .map_err(|e| plan_datafusion_err!("failed to decode a scan's predicate: {e}"))
            })
            .collect::<Result<Vec<_>>>()?;
        let decode = PhysicalPlanDecodeContext::new(ctx, self);
        let predicates =
            parse_physical_exprs(&predicates, &decode, &plan.schema(), proto_converter)?;
        with_predicates(plan.as_ref(), scan, predicates)
    }
}
