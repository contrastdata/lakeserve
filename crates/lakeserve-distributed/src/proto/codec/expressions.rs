//! Encoding and decoding of the physical expressions that DataFusion's codec does not know.

use super::*;

impl RemoteExecutionCodec {
    pub(super) fn decode_expr(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn PhysicalExpr>],
        _ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let node = ExtendedPhysicalExprNode::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode physical expr: {e}"))?;
        let expr_kind = node
            .expr_kind
            .ok_or_else(|| plan_datafusion_err!("missing physical expr node"))?;
        match expr_kind {
            ExprKind::SchemaEvolutionDefault(node) => {
                if !inputs.is_empty() {
                    return plan_err!("SchemaEvolutionDefaultExpr has no inputs");
                }
                Ok(Arc::new(SchemaEvolutionDefaultExpr::try_new(
                    try_decode_field_ref(&node.field)?,
                )?))
            }
            ExprKind::SchemaEvolutionCast(node) => {
                let (input, input_field, target_field, matching, timezone_mode) = self
                    .try_decode_cast_column_expr(&node, inputs, "SchemaEvolutionCastColumnExpr")?;
                let cast = match timezone_mode {
                    SchemaEvolutionTimezoneMode::Strict => {
                        SchemaEvolutionCastColumnExpr::new_with_matching(
                            input,
                            input_field,
                            target_field,
                            None,
                            matching,
                        )
                    }
                    SchemaEvolutionTimezoneMode::Relaxed => {
                        SchemaEvolutionCastColumnExpr::new_relaxed_timezone(
                            input,
                            input_field,
                            target_field,
                            None,
                            matching,
                        )
                    }
                };
                Ok(Arc::new(cast))
            }
            // Lambdas are handled in converter.rs; this arm is a fallback.
            ExprKind::Lambda(node) => {
                if inputs.len() != 1 {
                    return plan_err!("LambdaExpr expects exactly one input, got {}", inputs.len());
                }
                Ok(Arc::new(LambdaExpr::try_new(
                    node.params,
                    Arc::clone(&inputs[0]),
                )?))
            }
            ExprKind::LambdaVariable(node) => {
                let field = try_decode_field_ref(&node.field)?;
                let index = usize::try_from(node.index).map_err(|_| {
                    plan_datafusion_err!(
                        "LambdaVariable index {} does not fit in usize",
                        node.index
                    )
                })?;
                Ok(Arc::new(LambdaVariable::new(index, field)))
            }
            ExprKind::IcebergPartitionTransform(node) => {
                if inputs.len() != 1 {
                    return plan_err!(
                        "IcebergPartitionTransformExpr expects exactly one input, got {}",
                        inputs.len()
                    );
                }
                let transform = node
                    .transform
                    .parse::<IcebergTransform>()
                    .map_err(|error| {
                        plan_datafusion_err!(
                            "failed to decode Iceberg partition transform: {error}"
                        )
                    })?;
                if transform == IcebergTransform::Unknown {
                    return plan_err!(
                        "unsupported Iceberg partition transform: {}",
                        node.transform
                    );
                }
                Ok(Arc::new(IcebergPartitionTransformExpr::new(
                    Arc::clone(&inputs[0]),
                    transform,
                )))
            }
            ExprKind::KeySet(node) => {
                if inputs.len() != node.summaries.len() {
                    return plan_err!(
                        "KeySetExpr has {} keys and {} summaries",
                        inputs.len(),
                        node.summaries.len()
                    );
                }
                let summaries = node
                    .summaries
                    .iter()
                    .map(|bytes| {
                        Ok((!bytes.is_empty())
                            .then(|| KeySummary::try_from_bytes(bytes))
                            .transpose()?
                            .map(Arc::new))
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Arc::new(KeySetExpr::try_new(
                    inputs.to_vec(),
                    summaries,
                    None,
                )?))
            }
            // Decoded in converter.rs; this arm is a fallback.
            ExprKind::SubqueryValue(node) => {
                let [value] = inputs else {
                    return plan_err!("a subquery value has one input, got {}", inputs.len());
                };
                crate::proto::subquery_values::decoded(value, node.index);
                Ok(Arc::clone(value))
            }
            other => plan_err!("Unsupported physical expr node: {other:?}"),
        }
    }

    pub(super) fn encode_expr(
        &self,
        node: &Arc<dyn PhysicalExpr>,
        buf: &mut Vec<u8>,
        _ctx: &PhysicalExprEncodeCtx<'_>,
    ) -> Result<()> {
        // Lambdas are handled in converter.rs; the lambda arm below is a fallback.
        let expr_kind = if let Some(cast) = node.downcast_ref::<SchemaEvolutionCastColumnExpr>() {
            let node = self.try_encode_cast_column_expr(
                cast.input_field().as_ref(),
                cast.target_field().as_ref(),
                cast.matching(),
                cast.timezone_mode(),
            )?;
            ExprKind::SchemaEvolutionCast(node)
        } else if let Some(default) = node.downcast_ref::<SchemaEvolutionDefaultExpr>() {
            ExprKind::SchemaEvolutionDefault(r#gen::SchemaEvolutionDefaultExprNode {
                field: try_encode_field_ref(default.field())?,
            })
        } else if let Some(lambda) = node.downcast_ref::<LambdaExpr>() {
            ExprKind::Lambda(LambdaExprNode {
                params: lambda.params().to_vec(),
            })
        } else if let Some(var) = node.downcast_ref::<LambdaVariable>() {
            let index = u32::try_from(var.index()).map_err(|_| {
                plan_datafusion_err!("LambdaVariable index {} does not fit in u32", var.index())
            })?;
            let field = try_encode_field_ref(var.field())?;
            ExprKind::LambdaVariable(LambdaVariableExprNode { index, field })
        } else if let Some(key_set) = node.downcast_ref::<KeySetExpr>()
            && key_set.inner().is_none()
        {
            ExprKind::KeySet(r#gen::KeySetExprNode {
                summaries: key_set
                    .summaries()
                    .iter()
                    .map(|summary| summary.as_ref().map(|s| s.to_bytes()).unwrap_or_default())
                    .collect(),
            })
        } else if let Some(transform) = node.downcast_ref::<IcebergPartitionTransformExpr>() {
            if transform.transform() == IcebergTransform::Unknown {
                return plan_err!("cannot encode unknown Iceberg partition transform");
            }
            ExprKind::IcebergPartitionTransform(IcebergPartitionTransformExprNode {
                transform: transform.transform().to_string(),
            })
        } else {
            return plan_err!("unsupported physical expr extension: {node}");
        };

        let node = ExtendedPhysicalExprNode {
            expr_kind: Some(expr_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode physical expr: {e}"))
    }
}
