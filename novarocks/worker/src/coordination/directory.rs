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

type Table<T> = BTreeMap<QueryExecutionId, Arc<Address<T>>>;

struct Registry<T> {
    addresses: RwLock<Table<T>>,
    serving: Arc<crate::WorkerDrainState>,
}

pub(crate) struct Directory<T>(Arc<Registry<T>>);
pub(crate) struct Routes<T>(Arc<Registry<T>>);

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
impl<T> Directory<T> {
    pub fn with_serving(serving: Arc<crate::WorkerDrainState>) -> Self {
        Self(Arc::new(Registry {
            addresses: RwLock::new(BTreeMap::new()),
            serving,
        }))
    }
}

impl<T> Directory<T> {
    pub fn reader(&self) -> Routes<T> {
        Routes(self.0.clone())
    }

    fn write(&mut self) -> RwLockWriteGuard<'_, Table<T>> {
        self.0.addresses.write().unwrap_or_else(|_| corrupt())
    }

    /// The control core has elected a single instance for this execution.
    /// The original header is already the first item in its inbox.
    pub fn publish(&mut self, address: Arc<Address<T>>) {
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
        entry.insert(address);
    }

    pub fn remove(
        &mut self,
        identity: NodeExecutionRef,
        instance: NonZeroU64,
    ) -> Option<Arc<Address<T>>> {
        let mut table = self.write();
        let key = identity.query_execution_id();
        let current = table.get(&key)?;
        if current.instance != instance || current.identity != identity {
            return None;
        }
        table.remove(&key)
    }

    pub fn begin_drain(&mut self) {
        self.0.serving.publish_drain();
    }
}

impl<T> Clone for Routes<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Routes<T> {
    fn read(&self) -> RwLockReadGuard<'_, Table<T>> {
        self.0.addresses.read().unwrap_or_else(|_| corrupt())
    }

    pub fn get(&self, identity: NodeExecutionRef) -> Option<Arc<Address<T>>> {
        self.read()
            .get(&identity.query_execution_id())
            .filter(|address| address.identity == identity)
            .cloned()
    }

    /// Task identities omit the coordinator. Recover it from the one live
    /// instance and verify the worker before releasing the same read lock.
    pub fn task(&self, task: TaskIdentity) -> Option<Arc<Address<T>>> {
        self.read()
            .get(&task.query_execution_id())
            .filter(|address| task.verify_node_execution(address.identity).is_ok())
            .cloned()
    }

    pub fn addresses(&self) -> Vec<Arc<Address<T>>> {
        self.read().values().cloned().collect()
    }

    pub fn is_draining(&self) -> bool {
        self.0.serving.is_draining()
    }
}

#[cfg(test)]
mod tests;
