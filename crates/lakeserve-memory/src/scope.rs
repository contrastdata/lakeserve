use std::cell::RefCell;
use std::ptr;
use std::sync::{Arc, Weak};

use crate::allocator::{exchange_scope, scope};
use crate::query::QueryMemory;

/// Runs `f` on this thread for `query`: what it allocates and frees counts toward the query.
pub fn in_scope<R>(query: &Arc<QueryMemory>, f: impl FnOnce() -> R) -> R {
    let _scope = Scope::enter(Arc::as_ptr(query));
    f()
}

/// Runs `f` for no query: what it frees, such as memory a query adopted, counts only toward the
/// server.
pub fn detached<R>(f: impl FnOnce() -> R) -> R {
    let _scope = Scope::enter(ptr::null());
    f()
}

/// `f`, made to work for the query this thread works for now, if any, on whichever thread runs it,
/// as a blocking task does: see [`Tracked::inheriting`](crate::Tracked::inheriting) for futures.
pub fn inheriting<R>(f: impl FnOnce() -> R) -> impl FnOnce() -> R {
    let query = current();
    move || match query {
        Some(query) => in_scope(&query, f),
        None => detached(f),
    }
}

/// The query this thread works for, if any.
pub fn current() -> Option<Arc<QueryMemory>> {
    let query = scope();
    if query.is_null() {
        return None;
    }
    // SAFETY: a non-null scope points to the query of an `in_scope` call on this thread's stack,
    // which borrows an `Arc` that keeps it alive for as long as it is the scope.
    unsafe {
        Arc::increment_strong_count(query);
        Some(Arc::from_raw(query))
    }
}

/// Whether this thread works for `query` now.
pub fn works_for(query: &Arc<QueryMemory>) -> bool {
    ptr::eq(scope(), Arc::as_ptr(query))
}

thread_local! {
    /// The query whose stream returned a value to its caller on this thread, outside the query's
    /// scope, during the current [`handed`] call.
    static HANDED: RefCell<Weak<QueryMemory>> = const { RefCell::new(Weak::new()) };
}

/// Tells the caller of [`handed`] on this thread that what a stream of `query` returns now, to a
/// poll outside the query's scope, is the query's.
pub fn hand_to_caller(query: &Arc<QueryMemory>) {
    let _ = HANDED.try_with(|handed| *handed.borrow_mut() = Arc::downgrade(query));
}

/// Runs `f`, such as a poll of a query's stream, and returns the query whose stream handed what
/// `f` returned to the caller, if any: the caller frees it in that query's scope, as the query
/// allocated it.
pub fn handed<R>(f: impl FnOnce() -> R) -> (R, Option<Arc<QueryMemory>>) {
    let _ = HANDED.try_with(|handed| handed.take());
    let out = f();
    let query = HANDED
        .try_with(|handed| handed.take().upgrade())
        .ok()
        .flatten();
    (out, query)
}

/// Restores the scope before, unwinding included.
struct Scope {
    previous: *const QueryMemory,
}

impl Scope {
    fn enter(query: *const QueryMemory) -> Self {
        Self {
            previous: exchange_scope(query),
        }
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        exchange_scope(self.previous);
        // Polls, blocking tasks and detached work all leave a scope, even on
        // cancellation. Check here, outside the allocator, once back outside
        // the query that ran on this thread.
        #[cfg(feature = "mimalloc")]
        if self.previous.is_null() {
            crate::mimalloc::collect_if_requested();
        }
    }
}
