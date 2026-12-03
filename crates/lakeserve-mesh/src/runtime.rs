//! The mesh runtime: the threads of the mesh's connections, stream routing, heartbeats and accept
//! loops, kept apart from the threads that query operators can hold for seconds, so that a busy
//! node is not taken for a lost one. A socket is driven by the runtime that created or accepted
//! it, so the mesh creates its sockets there.

use std::future::Future;
use std::net::SocketAddr;

use tokio::net::TcpListener;
use tokio::runtime::Handle;

use crate::error::{MeshError, MeshResult};

/// Runs `future` to completion on `runtime`, for work that creates sockets.
pub(crate) async fn on_runtime<F, T>(runtime: &Handle, future: F) -> MeshResult<T>
where
    F: Future<Output = MeshResult<T>> + Send + 'static,
    T: Send + 'static,
{
    runtime.spawn(future).await.map_err(|e| {
        if e.is_panic() {
            std::panic::resume_unwind(e.into_panic())
        }
        MeshError::Closed
    })?
}

/// A listener driven by `runtime`; accept from it in tasks spawned there.
pub async fn bind_listener(address: SocketAddr, runtime: &Handle) -> MeshResult<TcpListener> {
    on_runtime(
        runtime,
        async move { Ok(TcpListener::bind(address).await?) },
    )
    .await
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_listener_accepts_on_its_runtime_while_the_caller_is_busy() {
        let mesh = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let caller = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let listener = caller
            .block_on(bind_listener("127.0.0.1:0".parse().unwrap(), mesh.handle()))
            .unwrap();
        let address = listener.local_addr().unwrap();
        let accepted = mesh.spawn(async move { listener.accept().await.map(|_| ()) });
        // The caller's thread blocks here, outside its runtime.
        let connected = std::net::TcpStream::connect(address);
        assert!(connected.is_ok());
        mesh.block_on(accepted).unwrap().unwrap();
    }
}
