// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A cache whose misses load once for every caller awaiting the key. The load runs on a task of
//! its own, so a caller that goes away, such as a cancelled query, does not cancel what the
//! others await; the load stops when the last of them goes away.
//!
//! Moka's own `try_get_with` runs the load on the first caller's task. When that caller is
//! dropped, the load goes with it and a waiting caller starts the load again: a second request
//! for the same object.

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::ops::Deref;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use datafusion::common::{DataFusionError, Result};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use moka::future::Cache;
use tokio::task::AbortHandle;

type Flights<K, V> = Mutex<HashMap<K, Weak<Flight<K, V>>>>;

/// A [`Cache`] that shares the loads of its misses among their callers.
pub(crate) struct SharedLoadCache<K: Hash + Eq, V> {
    cache: Cache<K, V>,
    flights: Arc<Flights<K, V>>,
}

impl<K: Hash + Eq, V> Clone for SharedLoadCache<K, V> {
    fn clone(&self) -> Self {
        Self {
            cache: self.cache.clone(),
            flights: Arc::clone(&self.flights),
        }
    }
}

impl<K: Hash + Eq, V> Deref for SharedLoadCache<K, V> {
    type Target = Cache<K, V>;

    fn deref(&self) -> &Cache<K, V> {
        &self.cache
    }
}

impl<K: Hash + Eq, V> From<Cache<K, V>> for SharedLoadCache<K, V> {
    fn from(cache: Cache<K, V>) -> Self {
        Self {
            cache,
            flights: Arc::default(),
        }
    }
}

impl<K, V> SharedLoadCache<K, V>
where
    K: Hash + Eq + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// The value of `key`, from the cache or else from the load in flight for it, starting
    /// `load()` on a task of its own when none is. The task keeps a value it loads in the cache.
    pub async fn get_or_load<F, Fut>(&self, key: &K, load: F) -> Result<V, Arc<DataFusionError>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<V>> + Send + 'static,
    {
        if let Some(value) = self.cache.get(key).await {
            return Ok(value);
        }
        let flight = self.join(key, load);
        flight.result.clone().await
    }

    /// The load in flight for `key`, which the caller holds while it awaits it.
    fn join<F, Fut>(&self, key: &K, load: F) -> Arc<Flight<K, V>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<V>> + Send + 'static,
    {
        let mut flights = self.flights.lock().unwrap_or_else(PoisonError::into_inner);
        // A load that ended stays joinable until its callers wake: one that failed must not
        // hand its error to a caller that came later, and one that succeeded left its value in
        // the cache, where a new load finds it.
        if let Some(flight) =
            (flights.get(key).and_then(Weak::upgrade)).filter(|flight| !flight.abort.is_finished())
        {
            return flight;
        }
        let (cache, task_key, load) = (self.cache.clone(), key.clone(), load());
        let task = tokio::spawn(async move {
            // A load that ended since the caller looked left its value in the cache.
            if let Some(value) = cache.get(&task_key).await {
                return Ok(value);
            }
            let value = load.await?;
            cache.insert(task_key, value.clone()).await;
            Ok(value)
        });
        let abort = task.abort_handle();
        // A load that panics fails its callers alike rather than panicking each of them.
        let result = task
            .map(|joined| {
                joined
                    .unwrap_or_else(|e| Err(DataFusionError::ExecutionJoin(Box::new(e))))
                    .map_err(Arc::new)
            })
            .boxed()
            .shared();
        let flight = Arc::new(Flight {
            key: key.clone(),
            flights: Arc::downgrade(&self.flights),
            result,
            abort,
        });
        flights.insert(key.clone(), Arc::downgrade(&flight));
        flight
    }

    /// How many loads are in flight, for tests.
    #[cfg(test)]
    fn loads_in_flight(&self) -> usize {
        let flights = self.flights.lock().unwrap_or_else(PoisonError::into_inner);
        flights.values().filter(|f| f.strong_count() > 0).count()
    }

    /// How many callers hold loads in flight, for tests.
    #[cfg(test)]
    pub(crate) fn callers_in_flight(&self) -> usize {
        let flights = self.flights.lock().unwrap_or_else(PoisonError::into_inner);
        flights.values().map(Weak::strong_count).sum()
    }
}

/// A load in flight, held by the callers awaiting it: the last one to let it go stops it.
struct Flight<K: Hash + Eq, V> {
    key: K,
    flights: Weak<Flights<K, V>>,
    result: Shared<BoxFuture<'static, Result<V, Arc<DataFusionError>>>>,
    abort: AbortHandle,
}

impl<K: Hash + Eq, V> Drop for Flight<K, V> {
    fn drop(&mut self) {
        self.abort.abort();
        let Some(flights) = self.flights.upgrade() else {
            return;
        };
        let mut flights = flights.lock().unwrap_or_else(PoisonError::into_inner);
        // A caller may have started another load of the key since the last holder let go.
        if flights
            .get(&self.key)
            .is_some_and(|f| std::ptr::eq(f.as_ptr(), self))
        {
            flights.remove(&self.key);
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::sync::{Notify, oneshot};

    use super::*;

    fn cache() -> SharedLoadCache<String, u64> {
        Cache::builder().max_capacity(16).build().into()
    }

    /// A load that counts its starts and waits for `release` before returning `value`.
    fn gated_load(
        starts: &Arc<AtomicUsize>,
        release: &Arc<Notify>,
        value: u64,
    ) -> impl FnOnce() -> BoxFuture<'static, Result<u64>> + use<> {
        let (starts, release) = (Arc::clone(starts), Arc::clone(release));
        move || {
            async move {
                starts.fetch_add(1, Ordering::SeqCst);
                release.notified().await;
                Ok(value)
            }
            .boxed()
        }
    }

    async fn wait_for(starts: &AtomicUsize, n: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while starts.load(Ordering::SeqCst) < n {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the load started");
    }

    #[tokio::test]
    async fn cancelling_the_first_caller_keeps_the_load_for_the_second() {
        let cache = cache();
        let (starts, release) = (Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
        let key = "m1.avro".to_string();

        let first = tokio::spawn({
            let (cache, key, load) = (cache.clone(), key.clone(), gated_load(&starts, &release, 7));
            async move { cache.get_or_load(&key, load).await }
        });
        wait_for(&starts, 1).await;
        let second = tokio::spawn({
            let (cache, key, load) = (cache.clone(), key.clone(), gated_load(&starts, &release, 8));
            async move { cache.get_or_load(&key, load).await }
        });
        tokio::task::yield_now().await;
        // The second caller holds the load before the first goes away.
        tokio::time::timeout(Duration::from_secs(5), async {
            while holders(&cache, &key) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the second caller joined the load");

        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        // Give a restarted load the chance to start, as a waiter of moka's would.
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(starts.load(Ordering::SeqCst), 1);

        release.notify_one();
        assert_eq!(second.await.unwrap().unwrap(), 7);
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert_eq!(cache.get(&key).await, Some(7));
        assert_eq!(cache.loads_in_flight(), 0);
    }

    #[tokio::test]
    async fn the_last_caller_going_away_stops_the_load() {
        let cache = cache();
        let (starts, release) = (Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
        let (dropped_tx, dropped_rx) = oneshot::channel::<()>();
        let key = "m1.avro".to_string();

        let caller = tokio::spawn({
            let (cache, key, starts, release) = (
                cache.clone(),
                key.clone(),
                Arc::clone(&starts),
                Arc::clone(&release),
            );
            async move {
                cache
                    .get_or_load(&key, move || async move {
                        // The receiver hears when the load itself is dropped.
                        let _dropped = dropped_tx;
                        starts.fetch_add(1, Ordering::SeqCst);
                        release.notified().await;
                        Ok(1)
                    })
                    .await
            }
        });
        wait_for(&starts, 1).await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(5), dropped_rx)
            .await
            .expect("the load stopped")
            .unwrap_err();
        assert_eq!(cache.loads_in_flight(), 0);
        assert!(cache.flights.lock().unwrap().is_empty());
        assert_eq!(cache.get(&key).await, None);

        // A later caller loads the key again.
        let load = gated_load(&starts, &release, 2);
        let again = tokio::spawn({
            let (cache, key) = (cache.clone(), key.clone());
            async move { cache.get_or_load(&key, load).await }
        });
        wait_for(&starts, 2).await;
        release.notify_one();
        assert_eq!(again.await.unwrap().unwrap(), 2);
    }

    #[tokio::test]
    async fn callers_share_a_failure_and_a_later_caller_retries() {
        let cache = cache();
        let (starts, release) = (Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
        let failing = {
            let (starts, release) = (Arc::clone(&starts), Arc::clone(&release));
            move || async move {
                starts.fetch_add(1, Ordering::SeqCst);
                release.notified().await;
                Err::<u64, _>(DataFusionError::Execution("unavailable".into()))
            }
        };
        let key = "m1.avro".to_string();
        let first = tokio::spawn({
            let (cache, key) = (cache.clone(), key.clone());
            async move { cache.get_or_load(&key, failing).await }
        });
        wait_for(&starts, 1).await;
        // A second caller joins the failing load, and is then not polled again for a while.
        let mut second = Box::pin(cache.get_or_load(&key, || async { Ok(9) }));
        assert!(futures::poll!(&mut second).is_pending());
        assert_eq!(holders(&cache, &key), 2);

        release.notify_one();
        let error = first.await.unwrap().unwrap_err();
        assert!(error.to_string().contains("unavailable"));
        assert_eq!(cache.get(&key).await, None);

        // The ended load is still held, but a caller that comes now loads again.
        assert_eq!(holders(&cache, &key), 1);
        let value = cache.get_or_load(&key, || async { Ok(3) }).await.unwrap();
        assert_eq!(value, 3);
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        // The caller that joined the failed load gets its error.
        assert!(
            second
                .await
                .unwrap_err()
                .to_string()
                .contains("unavailable")
        );

        // A hit does not build a load.
        let value = cache
            .get_or_load(&key, || async {
                Err(DataFusionError::Internal("the cache holds the key".into()))
            })
            .await
            .unwrap();
        assert_eq!(value, 3);
    }

    /// How many callers hold the load in flight for `key`.
    fn holders(cache: &SharedLoadCache<String, u64>, key: &String) -> usize {
        let flights = cache.flights.lock().unwrap();
        flights.get(key).map_or(0, Weak::strong_count)
    }
}
