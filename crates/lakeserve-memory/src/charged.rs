use std::mem::ManuallyDrop;
use std::ops::Deref;
use std::sync::Arc;

use crate::query::QueryMemory;
use crate::scope::detached;

/// A value a query holds that another thread allocated, such as a buffer a fetch shared between
/// scans filled on the IO runtime.
///
/// Its bytes count toward the query while it lives. It is freed outside any query's scope, so the
/// thread that drops it charges no query for memory that query never counted as allocated.
#[derive(Debug)]
pub struct Charged<T> {
    value: ManuallyDrop<T>,
    bytes: usize,
    query: Arc<QueryMemory>,
}

impl<T> Charged<T> {
    /// Charges `bytes` of `value` to `query`.
    pub fn new(value: T, bytes: usize, query: Arc<QueryMemory>) -> Self {
        query.adopt(bytes);
        Self {
            value: ManuallyDrop::new(value),
            bytes,
            query,
        }
    }
}

impl<T> Deref for Charged<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T, U: ?Sized> AsRef<U> for Charged<T>
where
    T: AsRef<U>,
{
    fn as_ref(&self) -> &U {
        self.value.as_ref()
    }
}

impl<T> Drop for Charged<T> {
    fn drop(&mut self) {
        let value = &mut self.value;
        // SAFETY: `value` is dropped once, here, and not used after.
        detached(|| unsafe { ManuallyDrop::drop(value) });
        self.query.release(self.bytes);
    }
}

/// A value shared between queries, such as a cache's entry, that counts toward none of them.
///
/// It is allocated outside any query's scope, with [`detached`], and freed outside any query's
/// scope too, by whichever thread drops it: a query that evicts it, or drops the last reference
/// to it, is not credited with memory it never counted.
#[derive(Debug)]
pub struct Shared<T> {
    value: ManuallyDrop<T>,
}

impl<T> Shared<T> {
    pub fn new(value: T) -> Self {
        Self {
            value: ManuallyDrop::new(value),
        }
    }
}

impl Shared<Vec<u8>> {
    /// Transfer a buffer allocated in the current scope to shared ownership.
    ///
    /// Its allocation stays charged to the server until the final owner drops it.
    /// Only use for a buffer allocated entirely in this scope, never for a buffer
    /// allocated by another query or received from an I/O task.
    pub fn from_current_scope(buffer: Vec<u8>) -> Self {
        if let Some(query) = crate::current() {
            query.allocated().add(-buffer.capacity().cast_signed());
        }
        Self::new(buffer)
    }
}

impl<T> Deref for Shared<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T, U: ?Sized> AsRef<U> for Shared<T>
where
    T: AsRef<U>,
{
    fn as_ref(&self) -> &U {
        self.value.as_ref()
    }
}

impl<T> Drop for Shared<T> {
    fn drop(&mut self) {
        let value = &mut self.value;
        // SAFETY: `value` is dropped once, here, and not used after.
        detached(|| unsafe { ManuallyDrop::drop(value) });
    }
}
