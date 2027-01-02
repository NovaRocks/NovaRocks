// SPDX-License-Identifier: Apache-2.0

//! Only the original, still resident slot can receive a complete listing.
//! In-flight readers stream independently without holding a lock across pages.
use super::{ConnectorRequestContext, SchemaTableName, prefix};
use crate::properties::FileCacheSettings;
use hashlink::LinkedHashMap;
use novarocks_connector_types::ConnectorControlRuntimeId;
use novarocks_fs::FsListEntry;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    table: SchemaTableName,
    // Include the scheme, bucket and every separator in the listed prefix.
    root: String,
    recursive: bool,
}

impl Key {
    fn matches_table(&self, db: &str, table: &str) -> bool {
        self.table.schema_name() == db && self.table.table_name() == table
    }

    fn retained(&self) -> usize {
        size_of::<Self>()
            + size_of::<Slot>()
            + self.root.len()
            + self.table.schema_name().len()
            + self.table.table_name().len()
    }
}

#[derive(Default)]
pub(super) struct Complete {
    pub(super) files: Vec<FsListEntry>,
    pub(super) checked_absence: bool,
    bytes: usize,
}

struct Slot {
    data: Option<Arc<Complete>>,
    written: Instant,
    bytes: usize,
}

#[derive(Default)]
struct Entries {
    slots: LinkedHashMap<Key, Arc<Slot>>,
    bytes: usize,
}

impl Entries {
    fn insert(&mut self, key: Key, slot: Arc<Slot>, limit: usize) {
        if let Some(previous) = self.slots.remove(&key) {
            self.bytes -= previous.bytes;
        }
        if slot.bytes > limit {
            return;
        }
        while self.bytes > limit - slot.bytes {
            let (_, first) = self.slots.pop_front().expect("nonempty directory cache");
            self.bytes -= first.bytes;
        }
        self.bytes += slot.bytes;
        self.slots.insert(key, slot);
    }
}

struct Layer {
    entries: Mutex<Entries>,
    limit: usize,
    ttl: Option<Duration>,
}

impl Layer {
    fn new(limit: usize, ttl: Option<Duration>) -> Self {
        Self {
            entries: Mutex::default(),
            limit,
            ttl,
        }
    }

    fn reserve(&self, key: &Key) -> Arc<Slot> {
        let mut entries = self.entries.lock().expect("Hive directory cache");
        if let Some(slot) = entries.slots.to_back(key)
            && (slot.data.is_none() || self.ttl.is_none_or(|ttl| slot.written.elapsed() < ttl))
        {
            return slot.clone();
        }
        let slot = Arc::new(Slot {
            data: None,
            written: Instant::now(),
            bytes: key.retained(),
        });
        entries.insert(key.clone(), slot.clone(), self.limit);
        slot
    }

    fn publish(&self, key: &Key, original: &Arc<Slot>, data: Arc<Complete>) {
        let mut entries = self.entries.lock().expect("Hive directory cache");
        if entries
            .slots
            .get(key)
            .is_some_and(|slot| Arc::ptr_eq(slot, original))
        {
            let slot = Arc::new(Slot {
                bytes: original.bytes + data.bytes,
                written: Instant::now(),
                data: Some(data),
            });
            entries.insert(key.clone(), slot, self.limit);
        }
    }

    fn invalidate(&self, remove: impl Fn(&Key) -> bool) {
        let mut entries = self.entries.lock().expect("Hive directory cache");
        let Entries { slots, bytes } = &mut *entries;
        slots.retain_with_order(|key, slot| {
            if remove(key) {
                *bytes -= slot.bytes;
                false
            } else {
                true
            }
        });
    }

    fn remove(&self, key: &Key) {
        let mut entries = self.entries.lock().expect("Hive directory cache");
        if let Some(slot) = entries.slots.remove(key) {
            entries.bytes -= slot.bytes;
        }
    }
}

pub(super) enum Lookup {
    Hit(Arc<Complete>),
    Miss(Load),
}

pub(super) struct Load {
    key: Key,
    pending: Vec<(Arc<Layer>, Arc<Slot>)>,
    data: Complete,
}

impl Load {
    fn reserve(&mut self, layer: Arc<Layer>) -> Option<Arc<Complete>> {
        if layer.limit < self.key.retained() {
            return None;
        }
        let slot = layer.reserve(&self.key);
        if let Some(data) = &slot.data {
            return Some(data.clone());
        }
        self.pending.push((layer, slot));
        None
    }

    pub(super) fn push(&mut self, entry: &FsListEntry) {
        if self.pending.is_empty() {
            return;
        }
        self.data.bytes += size_of::<FsListEntry>() + entry.location().len();
        self.pending
            .retain(|(layer, slot)| self.data.bytes <= layer.limit - slot.bytes);
        if self.pending.is_empty() {
            // An oversized directory still streams to the current reader.
            self.data = Complete::default();
        } else {
            self.data.files.push(entry.clone());
        }
    }

    pub(super) fn finish(mut self, checked_absence: bool) {
        if !self.pending.is_empty() {
            self.data.checked_absence = checked_absence;
            let data = Arc::new(self.data);
            for (layer, slot) in self.pending {
                layer.publish(&self.key, &slot, data.clone());
            }
        }
    }
}

#[derive(Default)]
struct Queries(Mutex<BTreeMap<ConnectorControlRuntimeId, Arc<Layer>>>);

pub(crate) struct DirectoryCache {
    runtime: ConnectorControlRuntimeId,
    settings: FileCacheSettings,
    shared: Arc<Layer>,
}

impl DirectoryCache {
    pub(crate) fn new(runtime: ConnectorControlRuntimeId, settings: FileCacheSettings) -> Self {
        let shared = Arc::new(Layer::new(settings.shared_bytes, Some(settings.ttl)));
        Self {
            runtime,
            settings,
            shared,
        }
    }

    fn query(&self, request: &ConnectorRequestContext) -> Arc<Layer> {
        let queries = request.request_scope_extension_or_insert_with(Queries::default);
        queries
            .0
            .lock()
            .expect("Hive request directories")
            .entry(self.runtime)
            .or_insert_with(|| Arc::new(Layer::new(self.settings.query_bytes, None)))
            .clone()
    }

    pub(super) fn lookup(
        &self,
        request: &ConnectorRequestContext,
        table: &SchemaTableName,
        root: &str,
        recursive: bool,
    ) -> Lookup {
        let key = Key {
            table: table.clone(),
            root: root.to_owned(),
            recursive,
        };
        let mut load = Load {
            key,
            pending: Vec::new(),
            data: Complete::default(),
        };
        if self.settings.query_bytes != 0
            && let Some(data) = load.reserve(self.query(request))
        {
            return Lookup::Hit(data);
        }
        if !self.settings.ttl.is_zero()
            && self
                .settings
                .enabled(table.schema_name(), table.table_name())
            && let Some(data) = load.reserve(self.shared.clone())
        {
            for (layer, slot) in load.pending {
                layer.publish(&load.key, &slot, data.clone());
            }
            return Lookup::Hit(data);
        }
        Lookup::Miss(load)
    }

    // The manifest has fresh evidence that its target listing is stale.
    // Drop both copies, including this statement's own earlier observation.
    pub(super) fn invalidate_target(
        &self,
        request: &ConnectorRequestContext,
        table: &SchemaTableName,
        parent: &str,
    ) {
        let key = Key {
            table: table.clone(),
            root: prefix(parent),
            recursive: true,
        };
        self.query(request).remove(&key);
        self.shared.remove(&key);
    }

    pub(crate) fn invalidate_all(&self) {
        *self.shared.entries.lock().expect("Hive directory cache") = Entries::default();
    }

    pub(crate) fn invalidate_table(&self, db: &str, table: &str) {
        self.shared.invalidate(|key| key.matches_table(db, table));
    }

    pub(crate) fn invalidate_location(&self, db: &str, table: &str, location: &str) {
        let root = prefix(location);
        self.shared
            .invalidate(|key| key.matches_table(db, table) && key.root == root);
    }
}

#[cfg(test)]
mod tests;
