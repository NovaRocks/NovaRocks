// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! FE-local hints for optional rewrite. Every use still needs the statement's
//! own authorization, public view, storage, binding and publication checks.
//! All operations under the index lock are synchronous and use only local data.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_types::{
    ConnectorControlRuntimeId, ConnectorInstanceId, ConnectorTableObjectId, ConnectorViewIdentity,
};
use novarocks_sql::compiler::MvIdentity;

use crate::persistence::codec::BindingDocument;
use crate::persistence::identity::ObjectIdentity;
use crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceRef {
    pub occurrence_id: u32,
    pub table: TableIdentity,
    pub object_id: ObjectIdentity,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Candidate {
    pub public_name: ConnectorViewIdentity,
    pub view_uuid: [u8; 16],
    pub storage_object_id: ConnectorTableObjectId,
    pub sources: Vec<SourceRef>,
}

impl Candidate {
    /// The first binding can predate publication of the public UUID. Always
    /// take that UUID from the confirmed view, including an adjudicated CREATE.
    pub fn from_binding(
        public_name: &ConnectorViewIdentity,
        view_uuid: [u8; 16],
        storage_object_id: &ConnectorTableObjectId,
        binding: &BindingDocument,
    ) -> Self {
        let sources = binding
            .occurrences
            .iter()
            .map(|source| SourceRef {
                occurrence_id: source.occurrence_id,
                table: TableIdentity::new(
                    &source.catalog_at_binding,
                    &source.namespace_at_binding,
                    &source.relation_at_binding,
                ),
                object_id: source.object_id.clone(),
            })
            .collect();
        Self {
            public_name: public_name.clone(),
            view_uuid,
            storage_object_id: storage_object_id.clone(),
            sources,
        }
    }

    pub fn from_current(current: &MvKeyedObservedCurrentDocuments) -> Self {
        Self::from_binding(
            &current.public_view.identity,
            current.public_view.version.uuid,
            &current.view.object_id,
            &current.versions.binding_document,
        )
    }

    pub fn identity(&self) -> MvIdentity {
        MvIdentity::new(self.public_name.instance_id.clone(), self.view_uuid)
    }
}

#[derive(Clone, Debug)]
pub struct RewriteHit {
    pub runtime: ConnectorControlRuntimeId,
    pub candidate: Arc<Candidate>,
}

impl RewriteHit {
    pub fn is_visible(&self, current: Option<ConnectorControlRuntimeId>) -> bool {
        current == Some(self.runtime)
    }
}

struct Partition {
    runtime: ConnectorControlRuntimeId,
    by_name: HashMap<ConnectorViewIdentity, Arc<Candidate>>,
    by_base: HashMap<TableIdentity, HashSet<ConnectorViewIdentity>>,
}

impl Partition {
    fn new(runtime: ConnectorControlRuntimeId) -> Self {
        Self {
            runtime,
            by_name: HashMap::new(),
            by_base: HashMap::new(),
        }
    }

    fn unlink(&mut self, name: &ConnectorViewIdentity) {
        let Some(previous) = self.by_name.remove(name) else {
            return;
        };
        for source in &previous.sources {
            if let Some(names) = self.by_base.get_mut(&source.table) {
                names.remove(name);
                if names.is_empty() {
                    self.by_base.remove(&source.table);
                }
            }
        }
    }

    fn replace(&mut self, candidate: Candidate) {
        self.link(Arc::new(candidate));
    }

    fn link(&mut self, candidate: Arc<Candidate>) {
        let name = &candidate.public_name;
        self.unlink(name);
        for source in &candidate.sources {
            self.by_base
                .entry(source.table.clone())
                .or_default()
                .insert(name.clone());
        }
        self.by_name.insert(name.clone(), candidate);
    }

    fn collect_hits(&self, bases: &HashSet<TableIdentity>, hits: &mut Vec<RewriteHit>) {
        let mut seen = HashSet::new();
        for name in bases
            .iter()
            .filter_map(|base| self.by_base.get(base))
            .flatten()
        {
            if !seen.insert(name) {
                continue;
            }
            let candidate = &self.by_name[name];
            if candidate
                .sources
                .iter()
                .all(|source| bases.contains(&source.table))
            {
                hits.push(RewriteHit {
                    runtime: self.runtime,
                    candidate: Arc::clone(candidate),
                });
            }
        }
    }
}

#[derive(Default)]
struct IndexState {
    partitions: HashMap<ConnectorInstanceId, Partition>,
    sequence: u64,
    // Only changes visible to a pending installer need a revision, including
    // clearing an absent name and removing the last edge for a deleted name.
    revisions: HashMap<ConnectorViewIdentity, u64>,
    installers: BTreeMap<u64, usize>,
}

impl IndexState {
    fn changed(&mut self, name: &ConnectorViewIdentity) -> u64 {
        self.sequence = self
            .sequence
            .checked_add(1)
            .expect("MV index sequence overflow");
        if !self.installers.is_empty() {
            self.revisions.insert(name.clone(), self.sequence);
        }
        self.sequence
    }

    fn changed_since(&self, name: &ConnectorViewIdentity, start: u64) -> bool {
        self.revisions
            .get(name)
            .is_some_and(|revision| *revision > start)
    }

    /// Only ordinary admitted writers can replace a runtime partition.
    fn partition(
        &mut self,
        catalog: &ConnectorInstanceId,
        writer: ConnectorControlRuntimeId,
    ) -> &mut Partition {
        if self
            .partitions
            .get(catalog)
            .is_some_and(|p| p.runtime != writer)
        {
            let previous = self.partitions.remove(catalog).unwrap();
            for name in previous.by_name.keys() {
                self.changed(name);
            }
        }
        self.partitions
            .entry(catalog.clone())
            .or_insert_with(|| Partition::new(writer))
    }

    fn write(&mut self, writer: ConnectorControlRuntimeId, candidate: Candidate) -> u64 {
        let name = candidate.public_name.clone();
        self.partition(&name.instance_id, writer).replace(candidate);
        self.changed(&name)
    }

    fn clear_if_view(
        &mut self,
        writer: ConnectorControlRuntimeId,
        name: &ConnectorViewIdentity,
        uuid: [u8; 16],
    ) -> u64 {
        let partition = self.partition(&name.instance_id, writer);
        if partition
            .by_name
            .get(name)
            .is_some_and(|entry| entry.view_uuid == uuid)
        {
            partition.unlink(name);
        }
        self.changed(name)
    }

    fn begin_install(&mut self, index: &RewriteIndex) -> InstallTicket {
        let start = self.sequence;
        *self.installers.entry(start).or_default() += 1;
        InstallTicket {
            index: index.clone(),
            start,
        }
    }
}

/// Clones share one FE's index. A new FE starts with no candidates.
// Design: ADR-0338 (docs/adr/ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md)
#[derive(Clone, Default)]
pub struct RewriteIndex {
    state: Arc<Mutex<IndexState>>,
}

impl RewriteIndex {
    fn lock(&self) -> MutexGuard<'_, IndexState> {
        self.state.lock().expect("MV rewrite index lock poisoned")
    }

    /// Include physical aliases resolved by the statement in the base set.
    /// The caller samples admission after this snapshot and before truncation.
    pub fn snapshot_hits(&self, bases: &HashSet<TableIdentity>) -> Vec<RewriteHit> {
        let mut hits = Vec::new();
        for partition in self.lock().partitions.values() {
            partition.collect_hits(bases, &mut hits);
        }
        hits.sort_unstable_by(|a, b| {
            let left = &a.candidate.public_name;
            let right = &b.candidate.public_name;
            (&left.instance_id, &left.namespace, &left.view).cmp(&(
                &right.instance_id,
                &right.namespace,
                &right.view,
            ))
        });
        hits
    }

    pub fn write(
        &self,
        current: Option<ConnectorControlRuntimeId>,
        writer: ConnectorControlRuntimeId,
        candidate: Candidate,
    ) -> Option<u64> {
        (current == Some(writer)).then(|| self.lock().write(writer, candidate))
    }

    pub fn clear_if_view(
        &self,
        current: Option<ConnectorControlRuntimeId>,
        writer: ConnectorControlRuntimeId,
        name: &ConnectorViewIdentity,
        uuid: [u8; 16],
    ) -> Option<u64> {
        (current == Some(writer)).then(|| self.lock().clear_if_view(writer, name, uuid))
    }

    /// Clear the confirmed old identity and invalidate both names before
    /// releasing the lock for the destination read, even on a cold index.
    pub fn begin_rename(
        &self,
        current: Option<ConnectorControlRuntimeId>,
        writer: ConnectorControlRuntimeId,
        old: &ConnectorViewIdentity,
        uuid: [u8; 16],
        new: &ConnectorViewIdentity,
    ) -> Option<InstallTicket> {
        if current != Some(writer) || old.instance_id != new.instance_id {
            return None;
        }
        let mut state = self.lock();
        state.clear_if_view(writer, old, uuid);
        state.changed(new);
        Some(state.begin_install(self))
    }

    pub fn begin_install(&self) -> InstallTicket {
        self.lock().begin_install(self)
    }

    /// A query can evict only the exact entry whose identity it disproved.
    pub fn remove_if_same(
        &self,
        current: Option<ConnectorControlRuntimeId>,
        original: &Arc<Candidate>,
    ) -> bool {
        let name = &original.public_name;
        let mut state = self.lock();
        let Some(partition) = state.partitions.get_mut(&name.instance_id) else {
            return false;
        };
        if current != Some(partition.runtime)
            || !partition
                .by_name
                .get(name)
                .is_some_and(|entry| Arc::ptr_eq(entry, original))
        {
            return false;
        }
        partition.unlink(name);
        state.changed(name);
        true
    }
}

/// A start sequence retained across I/O, without retaining the index lock.
/// Dropping the ticket also retires the registration on cancellation.
#[must_use]
pub struct InstallTicket {
    index: RewriteIndex,
    start: u64,
}

impl InstallTicket {
    pub fn changed_since(&self, name: &ConnectorViewIdentity) -> bool {
        self.index.lock().changed_since(name, self.start)
    }

    pub fn install_if_unchanged(
        &self,
        current: Option<ConnectorControlRuntimeId>,
        writer: ConnectorControlRuntimeId,
        candidate: Candidate,
    ) -> bool {
        if current != Some(writer) {
            return false;
        }
        let mut state = self.index.lock();
        if state.changed_since(&candidate.public_name, self.start) {
            return false;
        }
        state.write(writer, candidate);
        true
    }
}

impl Drop for InstallTicket {
    fn drop(&mut self) {
        let mut state = self.index.lock();
        let count = state
            .installers
            .get_mut(&self.start)
            .expect("registered MV installer");
        *count -= 1;
        if *count == 0 {
            state.installers.remove(&self.start);
            match state.installers.first_key_value() {
                None => state.revisions.clear(),
                Some((&oldest, _)) if oldest > self.start => {
                    state.revisions.retain(|_, revision| *revision > oldest)
                }
                _ => {}
            }
        }
    }
}

/// Absence from the desired list is stronger evidence than a missing local pin.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogStatus {
    Deleted,
    Unavailable,
    Admitted(ConnectorControlRuntimeId),
}

impl CatalogStatus {
    pub fn retired(self, runtime: ConnectorControlRuntimeId) -> bool {
        match self {
            Self::Deleted => true,
            Self::Unavailable => false,
            Self::Admitted(current) => current != runtime,
        }
    }
}

#[derive(Default)]
pub struct Coverage {
    pub candidates: Vec<Candidate>,
    pub failed_namespaces: HashSet<Arc<str>>,
    pub failed_views: HashSet<ConnectorViewIdentity>,
}

pub struct RewriteRound {
    ticket: InstallTicket,
    starts: HashMap<ConnectorInstanceId, ConnectorControlRuntimeId>,
    prepared: HashMap<ConnectorInstanceId, Partition>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PartitionChange {
    pub adopted: bool,
    pub retired: bool,
    pub discarded: bool,
}

/// Keep the ticket and displaced maps alive until the caller leaves the stop gate.
pub struct Publication {
    pub changes: HashMap<ConnectorInstanceId, PartitionChange>,
    _round: RewriteRound,
    _displaced: Vec<Partition>,
}

impl RewriteIndex {
    pub fn begin_round(&self) -> RewriteRound {
        let mut state = self.lock();
        RewriteRound {
            starts: state
                .partitions
                .iter()
                .map(|(k, p)| (k.clone(), p.runtime))
                .collect(),
            ticket: state.begin_install(self),
            prepared: HashMap::new(),
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn observed_entries(&self, catalog: &ConnectorInstanceId) -> Vec<RewriteHit> {
        self.lock()
            .partitions
            .get(catalog)
            .into_iter()
            .flat_map(|p| {
                p.by_name.values().map(|entry| RewriteHit {
                    runtime: p.runtime,
                    candidate: entry.clone(),
                })
            })
            .collect()
    }

    pub fn partition_counts(&self) -> Vec<(ConnectorInstanceId, ConnectorControlRuntimeId, usize)> {
        self.lock()
            .partitions
            .iter()
            .map(|(name, p)| (name.clone(), p.runtime, p.by_name.len()))
            .collect()
    }
}

impl RewriteRound {
    pub fn starts(&self) -> &HashMap<ConnectorInstanceId, ConnectorControlRuntimeId> {
        &self.starts
    }

    /// A complete namespace inventory covers missing namespaces as well.
    /// Only explicit failures inherit an old reference, within the same runtime.
    pub fn prepare(
        &mut self,
        catalog: ConnectorInstanceId,
        runtime: ConnectorControlRuntimeId,
        coverage: Coverage,
    ) -> Result<(), String> {
        let mut graph = Partition::new(runtime);
        for candidate in coverage.candidates {
            let name = &candidate.public_name;
            if name.instance_id != catalog
                || coverage.failed_namespaces.contains(&name.namespace)
                || coverage.failed_views.contains(name)
                || graph.by_name.contains_key(name)
            {
                return Err("inconsistent MV rewrite coverage".into());
            }
            graph.replace(candidate);
        }
        if !coverage.failed_namespaces.is_empty() || !coverage.failed_views.is_empty() {
            let retained: Vec<_> = {
                let state = self.ticket.index.lock();
                state
                    .partitions
                    .get(&catalog)
                    .filter(|p| p.runtime == runtime)
                    .into_iter()
                    .flat_map(|p| p.by_name.iter())
                    .filter(|(name, _)| {
                        coverage.failed_namespaces.contains(&name.namespace)
                            || coverage.failed_views.contains(*name)
                    })
                    .map(|(_, v)| v.clone())
                    .collect()
            };
            for candidate in retained {
                graph.link(candidate);
            }
        }
        if self.prepared.insert(catalog, graph).is_some() {
            return Err("duplicate MV rewrite partition".into());
        }
        Ok(())
    }

    // Design: ADR-0343 (docs/adr/ADR-0343-reconcile-mv-rewrite-candidates-from-iceberg.md)
    /// All admission checks have already run. Decide against one live snapshot
    /// before advancing any revision, including revisions for retired names.
    pub fn publish(mut self, current: &HashMap<ConnectorInstanceId, CatalogStatus>) -> Publication {
        let mut changes = HashMap::with_capacity(current.len());
        let mut displaced = Vec::with_capacity(current.len());
        let mut state = self.ticket.index.lock();
        for (name, status) in current {
            let start = self.starts.get(name).copied();
            let live = state.partitions.get(name).map(|p| p.runtime);
            let scan = self.prepared.get(name).map(|p| p.runtime);
            let adopted = scan.is_some_and(|id| {
                *status == CatalogStatus::Admitted(id)
                    && (start.is_none() || start == scan)
                    && (live == scan || (start.is_none() && live.is_none()))
            });
            changes.insert(
                name.clone(),
                PartitionChange {
                    adopted,
                    retired: start == live && start.is_some_and(|id| status.retired(id)),
                    discarded: scan.is_some() && !adopted,
                },
            );
        }
        // Include tombstones and names which did not exist in either scan.
        for name in state.revisions.keys() {
            let catalog = &name.instance_id;
            if changes.get(catalog).is_some_and(|change| change.adopted)
                && state.changed_since(name, self.ticket.start)
            {
                let graph = self.prepared.get_mut(catalog).expect("adopted partition");
                match state
                    .partitions
                    .get(catalog)
                    .and_then(|p| p.by_name.get(name))
                {
                    Some(entry) => graph.link(entry.clone()),
                    None => graph.unlink(name),
                }
            }
        }
        let observed = state.installers.len() > 1 || state.installers[&self.ticket.start] > 1;
        for (catalog, change) in &changes {
            if !change.adopted && !change.retired {
                continue;
            }
            let old = state.partitions.remove(catalog);
            let new = change
                .adopted
                .then(|| self.prepared.remove(catalog).expect("adopted partition"));
            if observed {
                for (name, entry) in new.iter().flat_map(|p| &p.by_name) {
                    if !old
                        .as_ref()
                        .and_then(|p| p.by_name.get(name))
                        .is_some_and(|v| Arc::ptr_eq(v, entry))
                    {
                        state.changed(name);
                    }
                }
                for name in old.iter().flat_map(|p| p.by_name.keys()) {
                    if !new.as_ref().is_some_and(|p| p.by_name.contains_key(name)) {
                        state.changed(name);
                    }
                }
            }
            displaced.extend(old);
            if let Some(graph) = new {
                state.partitions.insert(catalog.clone(), graph);
            }
        }
        drop(state);
        Publication {
            changes,
            _round: self,
            _displaced: displaced,
        }
    }
}
