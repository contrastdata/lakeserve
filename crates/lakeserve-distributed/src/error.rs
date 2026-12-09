//! Errors of the work that workers do for one another.

use datafusion::common::DataFusionError;
use lakeserve_common_datafusion::error::{CommonErrorCause, UnavailableError};
use lakeserve_mesh::proto::{ErrorKind, ErrorMessage};
use lakeserve_mesh::{MeshResult, StreamSender};

/// An error for a query that a lost worker cannot finish, which may run again without it.
pub(crate) fn worker_lost(message: String) -> DataFusionError {
    DataFusionError::External(Box::new(UnavailableError::new(message)))
}

/// A remote error's `message` without the prefix of its kind, which the error made of it here
/// adds again.
pub(crate) fn without_kind_prefix(message: &str) -> &str {
    ["Execution error: ", "Resources exhausted: "]
        .iter()
        .find_map(|prefix| message.strip_prefix(prefix))
        .unwrap_or(message)
}

/// Fails a mesh stream with `error`, telling its reader whether the work may run elsewhere or ran
/// out of memory.
pub(crate) async fn fail_stream(stream: StreamSender, error: &DataFusionError) -> MeshResult<()> {
    let kind = match CommonErrorCause::retryable_root(error) {
        Some(DataFusionError::ResourcesExhausted(_)) => ErrorKind::ResourcesExhausted,
        _ => ErrorKind::Unspecified,
    };
    stream
        .fail(ErrorMessage {
            retryable: UnavailableError::caused(error),
            message: error.to_string(),
            kind: kind.into(),
        })
        .await
}
