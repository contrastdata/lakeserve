//! Cancellation of an in-process catalog submission. A catalog that opts in may be
//! preparing the request on another runtime when the caller drops its upload guard.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use crate::error::{CatalogError, CatalogResult};

const UNTRACKED: u8 = 0;
const PREPARING: u8 = 1;
const SUBMITTED: u8 = 2;
const CLOSED: u8 = 3;

tokio::task_local! {
    static ATTEMPT: Arc<AtomicU8>;
}

pub async fn track<T>(submitted: &mut bool, operation: impl Future<Output = T>) -> T {
    if *submitted {
        return operation.await;
    }
    struct Guard<'a> {
        attempt: Arc<AtomicU8>,
        submitted: &'a mut bool,
    }
    impl Drop for Guard<'_> {
        fn drop(&mut self) {
            if self.attempt.swap(CLOSED, Ordering::AcqRel) == PREPARING {
                *self.submitted = false;
            }
        }
    }
    let attempt = Arc::new(AtomicU8::new(UNTRACKED));
    *submitted = true;
    let _guard = Guard {
        attempt: Arc::clone(&attempt),
        submitted,
    };
    ATTEMPT.scope(attempt, operation).await
}

pub(crate) fn inheriting<F: Future>(operation: F) -> impl Future<Output = F::Output> {
    let attempt = ATTEMPT.try_with(Arc::clone).ok();
    async move {
        match attempt {
            Some(attempt) => ATTEMPT.scope(attempt, operation).await,
            None => operation.await,
        }
    }
}

/// Opt into precise cancellation before the first await. The provider must claim every send.
pub fn preparing() {
    transition(UNTRACKED, PREPARING);
}

/// A negative reply proved that the last send did not publish. Not for ambiguous outcomes.
pub fn preparing_retry() {
    transition(SUBMITTED, PREPARING);
}

fn transition(from: u8, to: u8) {
    let _ = ATTEMPT.try_with(|state| {
        let _ = state.compare_exchange(from, to, Ordering::AcqRel, Ordering::Acquire);
    });
}

/// Claim the send after all asynchronous preparation, before the mutating HTTP request.
pub fn submitting() -> CatalogResult<()> {
    if matches!(
        ATTEMPT.try_with(|state| {
            state.compare_exchange(PREPARING, SUBMITTED, Ordering::AcqRel, Ordering::Acquire)
        }),
        Ok(Err(CLOSED))
    ) {
        return Err(CatalogError::CommitRejected(
            "publication was cancelled before submission".into(),
        ));
    }
    Ok(())
}
