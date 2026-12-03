//! What a query's stream returns to work outside the query, in a process whose global allocator
//! reports to the server.

use std::alloc::System;
use std::error::Error;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, stream};
use lakeserve_execution::memory_pool::QueryStream;
use lakeserve_memory::{QueryMemory, SERVER, TrackingAllocator, handed, in_scope};

#[global_allocator]
static GLOBAL: TrackingAllocator<System> = TrackingAllocator::new(System, &SERVER);

const ROWS: usize = 1 << 20;

#[test]
fn a_batch_returned_outside_its_query_is_freed_in_the_query_s_scope() -> Result<(), Box<dyn Error>>
{
    let query = QueryMemory::new();
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let batches = stream::repeat_with({
        let schema = Arc::clone(&schema);
        move || -> datafusion::common::Result<RecordBatch> {
            let column = Arc::new(Int64Array::from(vec![1i64; ROWS]));
            Ok(RecordBatch::try_new(Arc::clone(&schema), vec![column])?)
        }
    })
    .take(2);
    let mut results = QueryStream::new(
        Box::pin(RecordBatchStreamAdapter::new(schema, batches)),
        Arc::clone(&query),
    );
    let mut cx = Context::from_waker(Waker::noop());
    // Polled outside the query, the stream tells whose its batch is.
    let (next, owner) = handed(|| results.poll_next_unpin(&mut cx));
    let Poll::Ready(Some(batch)) = next else {
        return Err("no batch".into());
    };
    assert!(
        owner
            .as_ref()
            .is_some_and(|owner| Arc::ptr_eq(owner, &query))
    );
    assert!(query.allocated().used() >= 8 * ROWS);
    in_scope(&query, || drop(batch));
    // Polled in the query's scope, it does not.
    let (next, owner) = in_scope(&query, || handed(|| results.poll_next_unpin(&mut cx)));
    assert!(owner.is_none());
    in_scope(&query, || drop(next));
    in_scope(&query, || drop(results));
    let left = query.allocated().signed();
    assert!(left.unsigned_abs() < 64 << 10, "{left}");
    Ok(())
}
