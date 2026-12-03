//! A partitioning on its own, which only the codec's round-trip tests encode: plans carry theirs.

use datafusion::arrow::datatypes::Schema;
use datafusion::common::{Result, plan_datafusion_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::Partitioning;
use datafusion_proto::physical_plan::from_proto::parse_protobuf_partitioning;
use datafusion_proto::physical_plan::to_proto::serialize_partitioning;
use datafusion_proto::physical_plan::{PhysicalExtensionCodec, PhysicalPlanDecodeContext};
use datafusion_proto::protobuf::Partitioning as ProtoPartitioning;

use super::converter::RemotePhysicalProtoConverter;
use super::decode::try_decode_message;
use super::encode::try_encode_message;

pub fn encode_remote_partitioning(
    codec: &dyn PhysicalExtensionCodec,
    partitioning: &Partitioning,
) -> Result<Vec<u8>> {
    let converter = RemotePhysicalProtoConverter::default();
    let partitioning = serialize_partitioning(partitioning, codec, &converter)?;
    try_encode_message(partitioning)
}

pub fn decode_remote_partitioning(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    buf: &[u8],
    schema: &Schema,
) -> Result<Partitioning> {
    let partitioning = try_decode_message::<ProtoPartitioning>(buf)?;
    let converter = RemotePhysicalProtoConverter::default();
    parse_protobuf_partitioning(
        Some(&partitioning),
        &PhysicalPlanDecodeContext::new(ctx, codec),
        schema,
        &converter,
    )?
    .ok_or_else(|| plan_datafusion_err!("no partitioning found"))
}
