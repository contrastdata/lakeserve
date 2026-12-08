mod codec;
mod converter;
mod decode;
mod encode;
#[cfg(test)]
mod partitioning;

pub use codec::RemoteExecutionCodec;
pub use converter::{scalar_subquery_value, subquery_values};
pub use decode::{decode_remote_physical_expr, decode_remote_physical_plan};
pub use encode::{encode_remote_physical_expr, encode_remote_physical_plan};
#[cfg(test)]
pub use partitioning::{decode_remote_partitioning, encode_remote_partitioning};

pub(crate) mod r#gen {
    include!(concat!(env!("OUT_DIR"), "/lakeserve.plan.rs"));
}
