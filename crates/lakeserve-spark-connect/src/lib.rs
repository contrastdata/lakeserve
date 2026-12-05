//! The Spark Connect gRPC server and the HTTP query endpoint beside it: [`entrypoint::serve`]
//! serves both, and [`server::SparkConnectServer`] runs each request's plan in its session.
//! [`local::LocalServer`] runs statements in this process, for `lakeserve local`.

pub mod auth;
mod config;
mod debug;
pub mod entrypoint;
mod error;
mod executor;
mod grpc;
pub mod http;
pub mod ingest;
pub mod local;
pub mod maintenance;
mod proto;
pub mod query_events;
mod schema;
pub mod server;
mod service;
mod session;
pub mod session_manager;
#[cfg(test)]
mod testing;

pub use error::{SparkError, SparkResult};

pub mod spark {
    #[expect(clippy::all, clippy::allow_attributes)]
    pub mod connect {
        tonic::include_proto!("spark.connect");
        tonic::include_proto!("spark.connect.serde");

        pub const FILE_DESCRIPTOR_SET: &[u8] =
            tonic::include_file_descriptor_set!("spark_connect_descriptor");
    }

    #[expect(clippy::doc_markdown)]
    pub mod config {
        include!(concat!(env!("OUT_DIR"), "/spark_config.rs"));
    }
}
