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

//! One physical join per installed execution, observed by the registry and by shutdown.

use super::{handle::Handle, writer};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared, join_all},
};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_execution_types::QueryExecutionId;
use novarocks_logical_execution::input::RegistryClose;
use novarocks_query::api::logical_runtime::{
    InstalledLogicalExecution, LogicalExit, LogicalInstallRefusal,
};
use parking_lot::Mutex;
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
    time::Instant,
};

pub(super) type Join = Shared<BoxFuture<'static, LogicalExit>>;

struct Entry {
    handle: Weak<Handle>,
    join: Join,
}

#[derive(Default)]
struct Table {
    closed: bool,
    tasks: BTreeMap<QueryExecutionId, Entry>,
}

#[derive(Clone, Default)]
pub(crate) struct Running(Arc<Mutex<Table>>);

impl Running {
    pub(super) fn install(
        &self,
        executor: &CoordinationExecutor,
        id: QueryExecutionId,
        handle: &Arc<Handle>,
        task: impl Future<Output = LogicalExit> + Send + 'static,
    ) -> Result<(), LogicalInstallRefusal> {
        let mut table = self.0.lock();
        if table.closed {
            return Err(LogicalInstallRefusal::RuntimeClosed);
        }
        if table.tasks.contains_key(&id) {
            return Err(LogicalInstallRefusal::DuplicateExecution);
        }
        let original = executor.spawn_supervisor(task);
        let owner = Arc::downgrade(&self.0);
        let join = async move {
            let exit = original.await.unwrap_or_else(|error| {
                tracing::error!(?id,%error,"Execution supervisor did not return");
                LogicalExit::OwnerFailed(writer::infrastructure(
                    "logical execution infrastructure failed",
                ))
            });
            if let Some(owner) = owner.upgrade() {
                owner.lock().tasks.remove(&id);
            }
            exit
        }
        .boxed()
        .shared();
        handle.bind(join.clone());
        table.tasks.insert(
            id,
            Entry {
                handle: Arc::downgrade(handle),
                join,
            },
        );
        Ok(())
    }

    pub(crate) fn remaining(&self) -> Vec<QueryExecutionId> {
        self.0.lock().tasks.keys().copied().collect()
    }

    pub(crate) fn close_registration(&self) {
        self.0.lock().closed = true;
    }

    pub(crate) fn close(&self) {
        let handles = {
            let mut table = self.0.lock();
            table.closed = true;
            table
                .tasks
                .values()
                .filter_map(|e| e.handle.upgrade())
                .collect::<Vec<_>>()
        };
        for handle in handles {
            handle.request_close(RegistryClose::Shutdown);
        }
    }

    pub(crate) async fn shutdown_until(&self, until: Instant) -> Vec<QueryExecutionId> {
        self.close();
        let jobs = self
            .0
            .lock()
            .tasks
            .values()
            .map(|e| e.join.clone())
            .collect::<Vec<_>>();
        let _ = tokio::time::timeout_at(until.into(), join_all(jobs)).await;
        self.remaining()
    }
}

#[cfg(test)]
impl super::install::Process {
    /// Complete a registered execution with an unresolved original, using
    /// the same process table and cleanup owner as normal supervision.
    pub(crate) async fn finish_unproven(&self, original: Box<dyn Send>) {
        use novarocks_query::reclaim::{DetachedQuery, QueryReclaimer, QueryWorkKind};
        let activation = crate::task_execution::tests::start().activation.identity;
        let inbox = super::message::Inbox::default();
        let (handle, _commands) = Handle::new(activation, &inbox.sender);
        let reaper = self.reaper.clone();
        let id = activation.execution();
        self.running
            .install(&self.coordination, id, &handle, async move {
                reaper.retain(
                    DetachedQuery {
                        query_id: Arc::from(id.query_id().to_string()),
                        kind: QueryWorkKind::LogicalCleanup,
                        waited: std::time::Duration::ZERO,
                        effects: Default::default(),
                    },
                    original,
                );
                LogicalExit::OwnerFailed(writer::infrastructure("test original remains unproven"))
            })
            .unwrap();
        assert!(matches!(
            std::future::poll_fn(|cx| handle.poll_exit(cx)).await,
            LogicalExit::OwnerFailed(_)
        ));
        assert!(self.running.remaining().is_empty());
    }
}

#[cfg(test)]
mod tests;
