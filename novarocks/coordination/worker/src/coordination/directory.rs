// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! The Worker control task owns publication, removal and the drain transition.
//! An RPC holds one address across delivery, including a rejected delivery.

use super::{
    access::LastAccess,
    message::{NodeMessage, NodeRequest, RequestKind, Sender},
};
use novarocks_execution_types::{NodeExecutionRef, QueryExecutionId, TaskIdentity};
use novarocks_process_stop::{Category, stop};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

pub(crate) struct Address<T> {
    pub identity: NodeExecutionRef,
    pub instance: NonZeroU64,
    pub sender: Arc<Sender>,
    pub access: LastAccess,
    pub published: Arc<T>,
}

impl<T> Address<T> {
    /// The caller has authorized this identity and checked any header replay
    /// for an exact match. A conflicting header goes straight to the writer.
    pub fn request(&self, request: Box<NodeRequest>) -> Result<(), NodeMessage> {
        if matches!(
            request.kind,
            RequestKind::Header(_)
                | RequestKind::Create { .. }
                | RequestKind::Update(..)
                | RequestKind::Advance(..)
                | RequestKind::Cancel(_)
                | RequestKind::DynamicFilters { .. }
        ) {
            self.access.record(request.arrival);
        }
        self.sender.send(NodeMessage::Request(request))
    }
}

// The sole entry for a node incarnation. Removing it hands both references
// to the same cleanup job. Readers clone only the side they need.
pub(crate) struct Registration<T, D> {
    pub control: Arc<Address<T>>,
    data: Arc<D>,
}
type Table<T, D> = BTreeMap<QueryExecutionId, Registration<T, D>>;

struct Registry<T, D> {
    addresses: RwLock<Table<T, D>>,
    serving: Arc<crate::WorkerDrainState>,
}

// Design: ADR-0414 (docs/adr/ADR-0414-separate-coordination-from-statements-and-worker-execution.md)
pub(crate) struct Directory<T, D = ()>(Arc<Registry<T, D>>);
pub(crate) struct Routes<T, D = ()>(Arc<Registry<T, D>>);

fn corrupt() -> ! {
    stop(
        Category::SharedCorruption,
        "worker_directory",
        "node execution directory lock poisoned",
    )
}

impl<T> Default for Directory<T> {
    fn default() -> Self {
        Self::with_serving(Arc::default())
    }
}
impl<T, D> Directory<T, D> {
    pub fn with_serving(serving: Arc<crate::WorkerDrainState>) -> Self {
        Self(Arc::new(Registry {
            addresses: RwLock::new(BTreeMap::new()),
            serving,
        }))
    }
}

impl<T, D> Directory<T, D> {
    pub fn reader(&self) -> Routes<T, D> {
        Routes(self.0.clone())
    }

    fn write(&mut self) -> RwLockWriteGuard<'_, Table<T, D>> {
        self.0.addresses.write().unwrap_or_else(|_| corrupt())
    }

    /// The control core has elected a single instance for this execution.
    /// The original header is already the first item in its inbox.
    pub fn publish(&mut self, address: Arc<Address<T>>, data: Arc<D>) {
        let mut table = self.write();
        let std::collections::btree_map::Entry::Vacant(entry) =
            table.entry(address.identity.query_execution_id())
        else {
            drop(table);
            stop(
                Category::SharedCorruption,
                "worker_directory",
                "duplicate node execution election",
            )
        };
        entry.insert(Registration {
            control: address,
            data,
        });
    }

    pub fn remove(
        &mut self,
        identity: NodeExecutionRef,
        instance: NonZeroU64,
    ) -> Option<Registration<T, D>> {
        let mut table = self.write();
        let key = identity.query_execution_id();
        let current = table.get(&key)?;
        if current.control.instance != instance || current.control.identity != identity {
            return None;
        }
        table.remove(&key)
    }

    pub fn begin_drain(&mut self) {
        self.0.serving.publish_drain();
    }
}

impl<T, D> Clone for Routes<T, D> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T, D> Routes<T, D> {
    fn read(&self) -> RwLockReadGuard<'_, Table<T, D>> {
        self.0.addresses.read().unwrap_or_else(|_| corrupt())
    }

    pub fn get(&self, identity: NodeExecutionRef) -> Option<Arc<Address<T>>> {
        self.read()
            .get(&identity.query_execution_id())
            .map(|record| &record.control)
            .filter(|address| address.identity == identity)
            .cloned()
    }

    /// Task identities omit the coordinator. Recover it from the one live
    /// instance and verify the worker before releasing the same read lock.
    pub fn task(&self, task: TaskIdentity) -> Option<Arc<Address<T>>> {
        self.read()
            .get(&task.query_execution_id())
            .map(|record| &record.control)
            .filter(|address| task.verify_node_execution(address.identity).is_ok())
            .cloned()
    }

    pub fn addresses(&self) -> Vec<Arc<Address<T>>> {
        self.read().values().map(|r| r.control.clone()).collect()
    }

    pub fn is_draining(&self) -> bool {
        self.0.serving.is_draining()
    }
}

use super::writer::{Board, Route};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::TaskState;
use std::sync::Weak;

pub(crate) trait ControlRoutes: Send + Sync {
    fn get(&self, identity: NodeExecutionRef) -> Option<Route>;
    fn task(&self, task: TaskIdentity) -> Option<Route>;
    fn addresses(&self) -> Vec<Route>;
    fn is_draining(&self) -> bool;
}
impl<D: Send + Sync> ControlRoutes for Routes<Board, D> {
    fn get(&self, identity: NodeExecutionRef) -> Option<Route> {
        self.get(identity)
    }
    fn task(&self, task: TaskIdentity) -> Option<Route> {
        self.task(task)
    }
    fn addresses(&self) -> Vec<Route> {
        self.addresses()
    }
    fn is_draining(&self) -> bool {
        self.is_draining()
    }
}

/// The typed read projection does not keep the directory or its contents alive.
/// A successful lookup pins the original instance for the operation.
pub struct WorkerDataRoutes<D>(Weak<Registry<Board, D>>);
impl<D> Clone for WorkerDataRoutes<D> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<D> Directory<Board, D> {
    pub fn data_routes(&self) -> WorkerDataRoutes<D> {
        WorkerDataRoutes(Arc::downgrade(&self.0))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum RootAccessError {
    ForeignProcess(WorkerProcessId),
    WrongOwner,
    UnknownNodeExecution(WorkerProcessId),
}

/// Only consulted when neither a channel nor its closed frontier exists.
/// Keep split progress, counters and diagnostics off the per-page read path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RootTaskStatus {
    pub installed: bool,
    pub state: TaskState,
}

impl<D> WorkerDataRoutes<D> {
    fn lookup(
        &self,
        id: QueryExecutionId,
        matches: impl FnOnce(NodeExecutionRef) -> bool,
    ) -> Option<(Route, Arc<D>)> {
        let registry = self.0.upgrade()?;
        let records = registry.addresses.read().unwrap_or_else(|_| corrupt());
        let entry = records.get(&id)?;
        matches(entry.control.identity).then(|| (entry.control.clone(), entry.data.clone()))
    }
    pub fn node(&self, node: NodeExecutionRef) -> Option<Arc<D>> {
        self.lookup(node.query_execution_id(), |id| id == node)
            .map(|(_, data)| data)
    }
    pub fn execution(&self, id: QueryExecutionId) -> Option<Arc<D>> {
        self.lookup(id, |_| true).map(|(_, data)| data)
    }
    pub fn task(&self, task: TaskIdentity) -> Option<Arc<D>> {
        self.lookup(task.query_execution_id(), |node| {
            task.verify_node_execution(node).is_ok()
        })
        .map(|(_, data)| data)
    }
    pub fn nodes(&self) -> Vec<Arc<D>> {
        let Some(registry) = self.0.upgrade() else {
            return Vec::new();
        };
        registry
            .addresses
            .read()
            .unwrap_or_else(|_| corrupt())
            .values()
            .map(|entry| entry.data.clone())
            .collect()
    }
    pub fn authorize_root(
        &self,
        control: &crate::WorkerTaskControl,
        owner: Option<NodeExecutionRef>,
        task: TaskIdentity,
    ) -> Result<(Arc<D>, Option<RootTaskStatus>), RootAccessError> {
        let backend = control.worker_process_id();
        if task.worker_process_id() != backend {
            return Err(RootAccessError::ForeignProcess(backend));
        }
        if owner.is_some_and(|node| task.verify_node_execution(node).is_err()) {
            return Err(RootAccessError::WrongOwner);
        }
        let (route, data) = self
            .lookup(task.query_execution_id(), |node| {
                owner.is_none_or(|id| id == node) && task.verify_node_execution(node).is_ok()
            })
            .ok_or(RootAccessError::UnknownNodeExecution(backend))?;
        // Even a read deferred during preparation renews the original node.
        route.access.record(control.arrival_time());
        let status = route
            .published
            .binding(task)
            .and_then(|binding| binding.snapshot().ok())
            .map(|row| RootTaskStatus {
                installed: row.status.installed(),
                state: row.status.state(),
            });
        Ok((data, status))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod access_tests;
