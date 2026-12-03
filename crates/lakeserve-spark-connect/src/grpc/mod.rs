//! The gRPC server that serves Spark Connect, with health checks, optional reflection and a
//! tracing layer that starts a span for each request.

mod builder;
mod trace_layer;

pub(crate) use builder::{ServerBuilder, ServerBuilderOptions};
