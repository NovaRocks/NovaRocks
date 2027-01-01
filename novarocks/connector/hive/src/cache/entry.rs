// SPDX-License-Identifier: Apache-2.0

//! Map membership is the right to publish. Loaders only write into the
//! original slot, never back into the map by key after an await.
use super::*;
use hashlink::LinkedHashMap;
use std::sync::{
    OnceLock,
    atomic::{AtomicBool, Ordering},
};
use tokio::time::Instant;

pub(super) struct Cache<K, V> {
    entries: Mutex<LinkedHashMap<K, Arc<Slot<V>>>>,
    capacity: usize,
    ttl: Option<Duration>,
    refresh: Option<Duration>,
}

pub(super) struct Slot<V> {
    value: OnceLock<(Instant, V)>,
    loader: tokio::sync::Mutex<()>,
    refreshing: AtomicBool,
}

impl<V> Slot<V> {
    fn empty() -> Arc<Self> {
        Arc::new(Self {
            value: OnceLock::new(),
            loader: tokio::sync::Mutex::new(()),
            refreshing: AtomicBool::new(false),
        })
    }

    pub(super) fn get(&self) -> Option<&V> {
        self.value.get().map(|(_, v)| v)
    }

    pub(super) fn publish(&self, value: V) -> &V {
        &self.value.get_or_init(|| (Instant::now(), value)).1
    }

    // A waiter owns neither the original load nor its cancellation.
    pub(super) async fn claim(&self, ctx: &Context) -> Result<tokio::sync::MutexGuard<'_, ()>> {
        if let Ok(guard) = self.loader.try_lock() {
            return Ok(guard);
        }
        let control = ctx.original_operation_control();
        let mut wait = std::pin::pin!(self.loader.lock());
        let mut stop = ctx.stop().stopped();
        loop {
            control.check_active()?;
            let deadline = control.deadline();
            tokio::select! {
                guard=&mut wait=>{control.check_active()?;return Ok(guard)}
                _=&mut stop=>{}
                _=tokio::time::sleep_until(deadline.into())=>{}
                _=control.deadline_shortened_since(deadline)=>{}
            }
        }
    }
}

impl<K: Hash + Eq + Clone, V> Cache<K, V> {
    pub(super) fn new(capacity: usize, ttl: Option<Duration>) -> Self {
        Self {
            entries: Mutex::default(),
            capacity,
            ttl,
            refresh: None,
        }
    }
    pub(super) fn with_refresh(mut self, interval: Option<Duration>) -> Self {
        self.refresh = interval.filter(|&interval| self.ttl.is_some_and(|ttl| interval < ttl));
        self
    }
    fn expired(&self, slot: &Slot<V>) -> bool {
        self.ttl
            .is_some_and(|ttl| slot.value.get().is_some_and(|(t, _)| t.elapsed() >= ttl))
    }
    pub(super) fn slot(&self, key: &K) -> Arc<Slot<V>> {
        if self.ttl == Some(Duration::ZERO) {
            return Slot::empty();
        }
        let mut entries = self.entries.lock().expect("Hive metastore cache");
        if let Some(slot) = entries.to_back(key) {
            if !self.expired(slot) {
                return slot.clone();
            }
            // A by-value key and a named key can be equal. Expiry ends the
            // previous holder's spelling as well as its value.
            entries.remove(key);
        }
        let slot = Slot::empty();
        entries.insert(key.clone(), slot.clone());
        if entries.len() > self.capacity {
            entries.pop_front();
        }
        slot
    }
}

// Cancellation or unwind must also release the right to retry a refresh.
struct Refresh<V>(Arc<Slot<V>>);
impl<V> Drop for Refresh<V> {
    fn drop(&mut self) {
        self.0.refreshing.store(false, Ordering::Relaxed);
    }
}

impl Metastore {
    // A hit never waits for refresh capacity. The next read can try again.
    // The installation owns the jobs and aborts them when it leaves the FE.
    pub(super) fn refresh<K, V, F>(
        &self,
        cache: fn(&Layer) -> &Cache<K, V>,
        key: &K,
        slot: &Arc<Slot<V>>,
        reload: impl FnOnce(Arc<Client>, K) -> F + Send + 'static,
    ) where
        K: Hash + Eq + Clone + Send + 'static,
        V: Send + Sync + 'static,
        F: Future<Output = Result<Option<V>>> + Send + 'static,
    {
        let Some(interval) = cache(&self.shared).refresh else {
            return;
        };
        if !slot
            .value
            .get()
            .is_some_and(|(t, _)| t.elapsed() >= interval)
        {
            return;
        }
        let Ok(permit) = self.permits.clone().try_acquire_owned() else {
            return;
        };
        if slot.refreshing.swap(true, Ordering::Relaxed) {
            return;
        }
        let (key, slot, client, shared) = (
            key.clone(),
            slot.clone(),
            self.client.clone(),
            self.shared.clone(),
        );
        let mut jobs = self.refreshes.lock().expect("Hive metastore refreshes");
        while jobs.try_join_next().is_some() {}
        let refresh = Refresh(slot.clone());
        #[expect(
            clippy::disallowed_methods,
            reason = "the installed metastore reaps completed refreshes and its JoinSet aborts all outstanding reads on unload"
        )]
        jobs.spawn(async move {
            let _refresh = refresh;
            let _permit = permit;
            if let Ok(result) = reload(client, key.clone()).await {
                let current = cache(&shared);
                let mut entries = current.entries.lock().expect("Hive metastore cache");
                if entries.get(&key).is_some_and(|v| Arc::ptr_eq(&slot, v))
                    && !current.expired(&slot)
                {
                    if let Some(value) = result {
                        let replacement = Slot::empty();
                        replacement.publish(value);
                        entries.insert(key, replacement);
                    } else {
                        entries.remove(&key);
                    }
                }
            }
        });
    }
}

impl<K: Hash + Eq, V> Cache<K, V> {
    pub(super) fn clear(&self) {
        self.entries.lock().expect("Hive metastore cache").clear();
    }
    pub(super) fn remove(&self, key: &K) {
        self.entries
            .lock()
            .expect("Hive metastore cache")
            .remove(key);
    }
    pub(super) fn invalidate(&self, remove: impl Fn(&K) -> bool) {
        self.entries
            .lock()
            .expect("Hive metastore cache")
            .retain_with_order(|key, _| !remove(key));
    }
}
