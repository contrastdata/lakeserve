//! The Lakeserve mesh: persistent TCP connections between the coordinator and its workers,
//! framing with control frames ahead of data, streams with byte credits, and worker membership.
//!
//! The two ends of a connection prove to each other that they know the mesh's shared secret when
//! they connect. The frames that follow are neither encrypted nor authenticated: anyone on the
//! network path between two nodes can read, alter and inject query plans, session settings, file
//! paths and rows, and any holder of the secret is fully trusted. The mesh must therefore run on a
//! private network that admits only the cluster's nodes, out of reach of clients. All nodes of a
//! cluster run the same build; workers of another build take no queries.

mod config;
mod connection;
mod error;
mod frame;
mod membership;
mod meter;
mod runtime;
mod stream;

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/lakeserve.mesh.rs"));
}

pub use config::{MeshCompression, MeshConfig};
pub use connection::{Connection, Secret, accept_connections};
pub use error::{MeshError, MeshResult};
pub use frame::{Frame, FrameKind};
pub use membership::{
    BlockReadSink, Coordinator, Membership, Registration, ReportSink, RequestSink, RoutingReport,
    WorkerInfo, register,
};
pub use meter::SendMeter;
pub use runtime::bind_listener;
pub use stream::{ControlFrame, Mux, StreamReceiver, StreamSender};
