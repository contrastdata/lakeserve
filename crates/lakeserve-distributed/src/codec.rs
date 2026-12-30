//! The codec of the stages that workers run: the remote plan codec of [`crate::proto`], and the
//! operators of the execution crate and the embedding server.

use std::sync::Arc;

use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::common::{DataFusionError, Result, internal_datafusion_err, plan_datafusion_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{AggregateUDF, HigherOrderUDF, ScalarUDF, WindowUDF};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
use datafusion::physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx;
use datafusion::physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::physical_plan::from_proto::{
    parse_physical_exprs, parse_physical_sort_exprs,
};
use datafusion_proto::physical_plan::to_proto::{
    serialize_physical_exprs, serialize_physical_sort_exprs,
};
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{PhysicalExprNode, PhysicalSortExprNode};
use lakeserve_execution::group_limit::GroupLimitExec;
use lakeserve_execution::row_fetch::RowFetchExec;
use lakeserve_execution::window_group_limit::{Placement, Ranked, WindowGroupLimitExec};
use lakeserve_mesh::proto::stage_node::Kind;
use lakeserve_mesh::proto::{
    GroupLimitNode, RowFetchNode, SharedBuildNode, StageNode, WindowGroupLimitNode,
};
use prost::Message;

use crate::ExecutionCodecs;
use crate::proto::{
    RemoteExecutionCodec, decode_remote_physical_plan, encode_remote_physical_plan,
};
use crate::shared_build::SharedBuildExec;

impl PhysicalExtensionCodec for ExecutionCodecs {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let node = StageNode::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode a stage node: {e}"))?;
        match node.kind {
            Some(Kind::Extension(node)) => {
                self.decode_extension(node, inputs, ctx, proto_converter)
            }
            Some(Kind::Remote(node)) => {
                RemoteExecutionCodec.try_decode(&node, inputs, ctx, proto_converter)
            }
            Some(Kind::RowFetch(RowFetchNode {
                source,
                row_id,
                file_bits,
                fill_positions,
                fill_columns,
                schema,
            })) => {
                let [input] = inputs else {
                    return Err(plan_datafusion_err!("a row fetch has one input"));
                };
                let source = decode_remote_physical_plan(ctx, self, &source)?;
                let index = |value: u64| {
                    usize::try_from(value).map_err(|_| {
                        plan_datafusion_err!("row fetch position {value} is too large")
                    })
                };
                if fill_positions.len() != fill_columns.len() {
                    return Err(plan_datafusion_err!("a row fetch fills positions in pairs"));
                }
                let fills = fill_positions
                    .into_iter()
                    .zip(fill_columns)
                    .map(|(position, column)| Ok((index(position)?, index(column)?)))
                    .collect::<Result<Vec<_>>>()?;
                let schema = StreamReader::try_new(schema.as_slice(), None)?.schema();
                Ok(Arc::new(RowFetchExec::try_new(
                    Arc::clone(input),
                    source,
                    index(row_id)?,
                    file_bits,
                    fills,
                    schema,
                )?))
            }
            Some(Kind::WindowGroupLimit(node)) => {
                let [input] = inputs else {
                    return Err(plan_datafusion_err!("a window group limit has one input"));
                };
                self.decode_window_group_limit(node, input, ctx, proto_converter)
            }
            Some(Kind::GroupLimit(node)) => {
                let [input] = inputs else {
                    return Err(plan_datafusion_err!("a group limit has one input"));
                };
                self.decode_group_limit(node, input, ctx, proto_converter)
            }
            Some(Kind::SharedBuild(SharedBuildNode { id, placeholder })) => {
                if !inputs.is_empty() {
                    return Err(plan_datafusion_err!("a shared build has no inputs"));
                }
                let placeholder = decode_remote_physical_plan(ctx, self, &placeholder)?;
                Ok(Arc::new(SharedBuildExec::new(id, placeholder)))
            }
            None => Err(plan_datafusion_err!("a stage node has no kind")),
        }
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        if let Some(shared) = node.downcast_ref::<SharedBuildExec>() {
            let kind = Kind::SharedBuild(SharedBuildNode {
                id: shared.id(),
                placeholder: encode_remote_physical_plan(self, Arc::clone(shared.placeholder()))?,
            });
            return StageNode { kind: Some(kind) }
                .encode(buf)
                .map_err(|e| internal_datafusion_err!("failed to encode a stage node: {e}"));
        }
        let kind = if let Some(fetch) = node.downcast_ref::<RowFetchExec>() {
            let mut schema = vec![];
            StreamWriter::try_new(&mut schema, &fetch.schema())?.finish()?;
            Kind::RowFetch(RowFetchNode {
                source: encode_remote_physical_plan(self, Arc::clone(fetch.source()))?,
                row_id: fetch.row_id() as u64,
                file_bits: fetch.file_bits(),
                fill_positions: fetch
                    .fills()
                    .iter()
                    .map(|&(position, _)| position as u64)
                    .collect(),
                fill_columns: fetch
                    .fills()
                    .iter()
                    .map(|&(_, column)| column as u64)
                    .collect(),
                schema,
            })
        } else if let Some(limit) = node.downcast_ref::<WindowGroupLimitExec>() {
            Kind::WindowGroupLimit(self.encode_window_group_limit(limit, proto_converter)?)
        } else if let Some(limit) = node.downcast_ref::<GroupLimitExec>() {
            Kind::GroupLimit(self.encode_group_limit(limit, proto_converter)?)
        } else if let Some(extension) = self.encode_extension(node.as_ref(), proto_converter)? {
            Kind::Extension(extension)
        } else {
            let mut remote = vec![];
            RemoteExecutionCodec.try_encode(node, &mut remote, proto_converter)?;
            Kind::Remote(remote)
        };
        StageNode { kind: Some(kind) }
            .encode(buf)
            .map_err(|e| internal_datafusion_err!("failed to encode a stage node: {e}"))
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        RemoteExecutionCodec.try_decode_udf(name, buf)
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        RemoteExecutionCodec.try_encode_udf(node, buf)
    }

    fn try_decode_higher_order_function(
        &self,
        name: &str,
        buf: &[u8],
    ) -> Result<Arc<HigherOrderUDF>> {
        RemoteExecutionCodec.try_decode_higher_order_function(name, buf)
    }

    fn try_encode_higher_order_function(
        &self,
        node: &HigherOrderUDF,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        RemoteExecutionCodec.try_encode_higher_order_function(node, buf)
    }

    fn try_decode_expr(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn PhysicalExpr>],
        ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        RemoteExecutionCodec.try_decode_expr(buf, inputs, ctx)
    }

    fn try_encode_expr(
        &self,
        node: &Arc<dyn PhysicalExpr>,
        buf: &mut Vec<u8>,
        ctx: &PhysicalExprEncodeCtx<'_>,
    ) -> Result<()> {
        RemoteExecutionCodec.try_encode_expr(node, buf, ctx)
    }

    fn try_decode_udaf(&self, name: &str, buf: &[u8]) -> Result<Arc<AggregateUDF>> {
        RemoteExecutionCodec.try_decode_udaf(name, buf)
    }

    fn try_encode_udaf(&self, node: &AggregateUDF, buf: &mut Vec<u8>) -> Result<()> {
        RemoteExecutionCodec.try_encode_udaf(node, buf)
    }

    fn try_decode_udwf(&self, name: &str, buf: &[u8]) -> Result<Arc<WindowUDF>> {
        RemoteExecutionCodec.try_decode_udwf(name, buf)
    }

    fn try_encode_udwf(&self, node: &WindowUDF, buf: &mut Vec<u8>) -> Result<()> {
        RemoteExecutionCodec.try_encode_udwf(node, buf)
    }
}

impl ExecutionCodecs {
    /// A group limit. One that admits the groups its partitions see does so in the process that
    /// runs them, which a plan that runs whole on one worker is shipped to only: the planner
    /// leaves it out of the stages of several (see `distribute`).
    fn encode_group_limit(
        &self,
        limit: &GroupLimitExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<GroupLimitNode> {
        let groups = serialize_physical_exprs(limit.groups(), self, proto_converter)?;
        let keys = limit
            .keys()
            .map(|keys| {
                let mut buf = vec![];
                let mut writer = StreamWriter::try_new(&mut buf, &keys.schema())?;
                writer.write(keys)?;
                writer.finish()?;
                drop(writer);
                Ok::<_, DataFusionError>(buf)
            })
            .transpose()?;
        let scan_filters = serialize_physical_exprs(&limit.scan_filters(), self, proto_converter)?;
        Ok(GroupLimitNode {
            groups: groups.iter().map(Message::encode_to_vec).collect(),
            limit: limit.limit() as u64,
            keys,
            as_seen: limit.admits_as_seen(),
            scan_filters: scan_filters.iter().map(Message::encode_to_vec).collect(),
        })
    }

    fn decode_group_limit(
        &self,
        node: GroupLimitNode,
        input: &Arc<dyn ExecutionPlan>,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let exprs = |encoded: &[Vec<u8>]| {
            encoded
                .iter()
                .map(|bytes| {
                    PhysicalExprNode::decode(bytes.as_slice())
                        .map_err(|e| plan_datafusion_err!("failed to decode a group limit: {e}"))
                })
                .collect::<Result<Vec<_>>>()
        };
        let decode = PhysicalPlanDecodeContext::new(ctx, self);
        let schema = input.schema();
        let groups =
            parse_physical_exprs(&exprs(&node.groups)?, &decode, &schema, proto_converter)?;
        let limit = usize::try_from(node.limit)
            .map_err(|_| plan_datafusion_err!("group limit {} is too large", node.limit))?;
        if node.as_seen {
            // The scans below decoded the same filters, which are theirs.
            let filters = exprs(&node.scan_filters)?;
            let filters = parse_physical_exprs(&filters, &decode, &schema, proto_converter)?;
            let limit =
                GroupLimitExec::with_scan_filters(Arc::clone(input), groups, limit, filters)?;
            return Ok(Arc::new(limit));
        }
        let Some(keys) = node.keys else {
            let limit = GroupLimitExec::new(Arc::clone(input), groups, limit)?;
            return Ok(Arc::new(limit.admitted_later()));
        };
        let mut batches = StreamReader::try_new(keys.as_slice(), None)?;
        let keys = match (batches.next().transpose()?, batches.next()) {
            (Some(keys), None) => keys,
            _ => return Err(plan_datafusion_err!("a group limit has one batch of keys")),
        };
        Ok(Arc::new(GroupLimitExec::with_keys(
            Arc::clone(input),
            groups,
            keys,
        )?))
    }

    fn encode_window_group_limit(
        &self,
        limit: &WindowGroupLimitExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<WindowGroupLimitNode> {
        let partition_by = serialize_physical_exprs(limit.partition_by(), self, proto_converter)?;
        let order_by =
            serialize_physical_sort_exprs(limit.order_by().iter().cloned(), self, proto_converter)?;
        Ok(WindowGroupLimitNode {
            partition_by: partition_by.iter().map(Message::encode_to_vec).collect(),
            order_by: order_by.iter().map(Message::encode_to_vec).collect(),
            limit: limit.limit() as u64,
            distinct_values: limit.ranked() == Ranked::Values,
            below_exchange: limit.placement() == Placement::BelowExchange,
            probe_rows: limit.probe_rows() as u64,
        })
    }

    fn decode_window_group_limit(
        &self,
        node: WindowGroupLimitNode,
        input: &Arc<dyn ExecutionPlan>,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let decode_err = |e| plan_datafusion_err!("failed to decode a window group limit: {e}");
        let partition_by = node
            .partition_by
            .iter()
            .map(|bytes| PhysicalExprNode::decode(bytes.as_slice()).map_err(decode_err))
            .collect::<Result<Vec<_>>>()?;
        let order_by = node
            .order_by
            .iter()
            .map(|bytes| PhysicalSortExprNode::decode(bytes.as_slice()).map_err(decode_err))
            .collect::<Result<Vec<_>>>()?;
        let decode = PhysicalPlanDecodeContext::new(ctx, self);
        let schema = input.schema();
        let partition_by = parse_physical_exprs(&partition_by, &decode, &schema, proto_converter)?;
        let order_by = parse_physical_sort_exprs(&order_by, &decode, &schema, proto_converter)?;
        let Some(order_by) = LexOrdering::new(order_by) else {
            return Err(plan_datafusion_err!("a window group limit has an ordering"));
        };
        let limit = usize::try_from(node.limit)
            .map_err(|_| plan_datafusion_err!("window group limit {} is too large", node.limit))?;
        let ranked = if node.distinct_values {
            Ranked::Values
        } else {
            Ranked::Rows
        };
        let placement = if node.below_exchange {
            Placement::BelowExchange
        } else {
            Placement::BelowSort
        };
        let probe_rows = usize::try_from(node.probe_rows).map_err(|_| {
            plan_datafusion_err!("window group limit probe {} is too large", node.probe_rows)
        })?;
        Ok(Arc::new(WindowGroupLimitExec::try_new(
            Arc::clone(input),
            partition_by,
            order_by,
            limit,
            ranked,
            placement,
            probe_rows,
        )?))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::common::tree_node::TreeNode;
    use lakeserve_common_datafusion::scan::parquet_scan;

    use super::*;
    use crate::extension::BUILTINS;
    use crate::test::{fetched_schema, files, parquet_scan_of, scan_with_row_id};

    #[test]
    fn window_group_limits_round_trip() {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_expr::expressions::{Column, lit};
        use datafusion::physical_expr_common::physical_expr::PhysicalExpr;

        let scan = parquet_scan_of(files(&["t.parquet"]), None);
        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let options = SortOptions {
            descending: true,
            nulls_first: false,
        };
        let order_by = LexOrdering::new([
            PhysicalSortExpr::new(Arc::clone(&a), options),
            PhysicalSortExpr::new_default(lit(1i64)),
        ])
        .unwrap();
        for (ranked, placement) in [
            (Ranked::Rows, Placement::BelowExchange),
            (Ranked::Values, Placement::BelowSort),
        ] {
            let limit: Arc<dyn ExecutionPlan> = Arc::new(
                WindowGroupLimitExec::try_new(
                    Arc::clone(&scan),
                    vec![Arc::clone(&a)],
                    order_by.clone(),
                    7,
                    ranked,
                    placement,
                    12_345,
                )
                .unwrap(),
            );
            let bytes = encode_remote_physical_plan(&BUILTINS, Arc::clone(&limit)).unwrap();
            let decoded =
                decode_remote_physical_plan(&TaskContext::default(), &BUILTINS, &bytes).unwrap();
            let decoded = decoded.downcast_ref::<WindowGroupLimitExec>().unwrap();
            assert_eq!(decoded.partition_by(), [Arc::clone(&a)]);
            assert_eq!(decoded.order_by(), &order_by);
            assert_eq!(decoded.limit(), 7);
            assert_eq!(decoded.ranked(), ranked);
            assert_eq!(decoded.placement(), placement);
            assert_eq!(decoded.probe_rows(), 12_345);
            assert!(parquet_scan(decoded.input()).is_some());
        }
    }

    #[test]
    fn group_limits_round_trip_with_the_keys_they_admit() {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_expr_common::physical_expr::PhysicalExpr;
        use datafusion::physical_plan::displayable;

        let scan = parquet_scan_of(files(&["t.parquet"]), None);
        let groups: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("a", 0))];
        let keys = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(vec![Some(1), None]))],
        )
        .unwrap();
        let dynamic = Arc::new(GroupLimitExec::new(Arc::clone(&scan), groups.clone(), 2).unwrap());
        let admitted: Arc<dyn ExecutionPlan> = Arc::new(dynamic.admit(keys.clone()).unwrap());
        let bytes = encode_remote_physical_plan(&BUILTINS, Arc::clone(&admitted)).unwrap();
        let decoded =
            decode_remote_physical_plan(&TaskContext::default(), &BUILTINS, &bytes).unwrap();
        let decoded = decoded.downcast_ref::<GroupLimitExec>().unwrap();
        assert_eq!(decoded.groups(), groups.as_slice());
        assert_eq!(decoded.limit(), 2);
        assert_eq!(decoded.keys(), Some(&keys));
        assert!(!decoded.admits_as_seen());
        assert_eq!(
            displayable(decoded).one_line().to_string(),
            displayable(admitted.as_ref()).one_line().to_string()
        );
        let later: Arc<dyn ExecutionPlan> = Arc::new(dynamic.admitted_later());
        let bytes = encode_remote_physical_plan(&BUILTINS, later).unwrap();
        let decoded =
            decode_remote_physical_plan(&TaskContext::default(), &BUILTINS, &bytes).unwrap();
        let decoded = decoded.downcast_ref::<GroupLimitExec>().unwrap();
        assert_eq!((decoded.limit(), decoded.keys()), (2, None));
        assert!(!decoded.admits_as_seen());
    }

    #[test]
    fn group_limits_that_admit_the_groups_they_see_keep_their_scans_filters() {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::physical_plan::FileSource;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_expr_common::physical_expr::{
            PhysicalExpr, snapshot_physical_expr,
        };

        let groups: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("a", 0))];
        let unfiltered = parquet_scan_of(files(&["t.parquet"]), None);
        let filters = GroupLimitExec::new(unfiltered, groups.clone(), 1)
            .unwrap()
            .scan_filters();
        assert_eq!(filters.len(), 1);
        let scan = parquet_scan_of(files(&["t.parquet"]), Some(Arc::clone(&filters[0])));
        let limit: Arc<dyn ExecutionPlan> =
            Arc::new(GroupLimitExec::with_scan_filters(scan, groups.clone(), 1, filters).unwrap());
        let bytes = encode_remote_physical_plan(&BUILTINS, limit).unwrap();
        let decoded =
            decode_remote_physical_plan(&TaskContext::default(), &BUILTINS, &bytes).unwrap();
        let decoded = decoded.downcast_ref::<GroupLimitExec>().unwrap();
        assert!(decoded.admits_as_seen());
        assert_eq!(decoded.limit(), 1);
        let (_, source) = parquet_scan(decoded.input()).unwrap();
        let scan_filter = source.filter().unwrap();
        assert_eq!(
            decoded.scan_filters()[0].expression_id(),
            scan_filter.expression_id()
        );
        // What the decoded limit admits reaches the decoded scan.
        let keys = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(vec![7]))],
        )
        .unwrap();
        decoded.admit(keys).unwrap();
        let settled = snapshot_physical_expr(scan_filter).unwrap().to_string();
        assert!(settled.contains('7'), "{settled}");
    }

    #[test]
    fn stages_round_trip_with_row_fetches_and_remote_nodes() {
        // A scan is a node of the remote codec; the fetch's source travels as a plan of its own.
        let fetch: Arc<dyn ExecutionPlan> = Arc::new(
            RowFetchExec::try_new(
                scan_with_row_id("a"),
                scan_with_row_id("b"),
                1,
                24,
                vec![(1, 0)],
                fetched_schema(),
            )
            .unwrap(),
        );
        let bytes = encode_remote_physical_plan(&BUILTINS, Arc::clone(&fetch)).unwrap();
        let decoded =
            decode_remote_physical_plan(&TaskContext::default(), &BUILTINS, &bytes).unwrap();
        let decoded = decoded.downcast_ref::<RowFetchExec>().unwrap();
        assert_eq!(decoded.schema(), fetch.schema());
        assert_eq!(decoded.fills(), [(1, 0)]);
        assert_eq!((decoded.row_id(), decoded.file_bits()), (1, 24));
        let source = fetch.downcast_ref::<RowFetchExec>().unwrap().source();
        assert_eq!(decoded.source().schema(), source.schema());
        let (config, _) = parquet_scan(decoded.source()).unwrap();
        assert_eq!(config.file_groups[0].len(), 1);
        assert!(parquet_scan(decoded.input()).is_some());

        // A plan without Lakeserve's operators decodes to what the remote codec would give.
        let scan = parquet_scan_of(files(&["t.parquet"]), None);
        let bytes = encode_remote_physical_plan(&BUILTINS, Arc::clone(&scan)).unwrap();
        let decoded =
            decode_remote_physical_plan(&TaskContext::default(), &BUILTINS, &bytes).unwrap();
        assert!(
            decoded
                .exists(|node| Ok(parquet_scan(node).is_some()))
                .unwrap()
        );
        assert_eq!(decoded.schema(), scan.schema());
    }
}
