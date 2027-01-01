// SPDX-License-Identifier: Apache-2.0

//! Map membership is the right to publish. Loaders only write into the
//! original slot, never back into the map by key after an await.
use super::*;
use hashlink::LinkedHashMap;
use std::sync::OnceLock;
use tokio::time::Instant;

pub(super) struct Cache<K, V> {
    entries: Mutex<LinkedHashMap<K, Arc<Slot<V>>>>,
    capacity: usize,
    ttl: Option<Duration>,
}

pub(super) struct Slot<V> {
    value: OnceLock<(Instant, V)>,
    loader: tokio::sync::Mutex<()>,
}

impl<V> Slot<V> {
    fn empty() -> Arc<Self> {
        Arc::new(Self {
            value: OnceLock::new(),
            loader: tokio::sync::Mutex::new(()),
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
        }
    }
    pub(super) fn slot(&self, key: &K) -> Arc<Slot<V>> {
        if self.ttl == Some(Duration::ZERO) {
            return Slot::empty();
        }
        let mut entries = self.entries.lock().expect("Hive metastore cache");
        if let Some(slot) = entries.to_back(key)
            && !self
                .ttl
                .is_some_and(|ttl| slot.value.get().is_some_and(|(t, _)| t.elapsed() >= ttl))
        {
            return slot.clone();
        }
        let slot = Slot::empty();
        entries.insert(key.clone(), slot.clone());
        if entries.len() > self.capacity {
            entries.pop_front();
        }
        slot
    }
}
