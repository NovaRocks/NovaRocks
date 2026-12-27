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

//! One physical join per accepted execution, observed by the registry and by shutdown.

use super::{handle::Handle, writer};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared, join_all},
};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_execution_types::QueryExecutionId;
use novarocks_logical_execution::input::RegistryClose;
use novarocks_query::api::logical_runtime::{
    AcceptedExecution, InstalledLogicalExecution, LogicalExit, LogicalInstallRefusal,
};
use novarocks_query::cancellation::deadlines::StatementContext;
use novarocks_query_admission::CancellationReason;
use parking_lot::Mutex;
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
    time::Instant,
};

pub(super) type Join = Shared<BoxFuture<'static, LogicalExit>>;

struct Entry {
    control: Control,
    join: Join,
}

/// Who can stop the execution. Before installation only its work can be cancelled.
enum Control {
    Accepted(StatementContext),
    Installed(Weak<Handle>),
}

#[derive(Default)]
struct Table {
    closed: bool,
    tasks: BTreeMap<QueryExecutionId, Entry>,
}

fn leave(table: &Weak<Mutex<Table>>, id: QueryExecutionId) {
    let ended = table
        .upgrade()
        .and_then(|table| table.lock().tasks.remove(&id));
    drop(ended);
}

#[derive(Clone, Default)]
pub(crate) struct Running(
    Arc<Mutex<Table>>,
    pub(super) novarocks_query::coordination::executor::RemoteTracking,
);

impl Running {
    pub(crate) fn snapshot(
        &self,
    ) -> (
        usize,
        novarocks_query::coordination::executor::RemoteTrackingSnapshot,
    ) {
        (self.0.lock().tasks.len(), self.1.snapshot())
    }
}

impl Running {
    /// Starts the execution's own task. A refusal drops the task unpolled.
    pub(super) fn accept(
        &self,
        executor: &CoordinationExecutor,
        id: QueryExecutionId,
        accepted: AcceptedExecution,
    ) -> Result<(), LogicalInstallRefusal> {
        let mut table = self.0.lock();
        if table.closed {
            return Err(LogicalInstallRefusal::RuntimeClosed);
        }
        if table.tasks.contains_key(&id) {
            return Err(LogicalInstallRefusal::DuplicateExecution);
        }
        // Nobody polls the join of an execution that ended before it had a
        // handle, so the task leaves the table itself.
        let owner = Arc::downgrade(&self.0);
        let original = executor.spawn_supervisor({
            let owner = owner.clone();
            async move {
                let exit = accepted.task.await;
                leave(&owner, id);
                exit
            }
        });
        let join = async move {
            original.await.unwrap_or_else(|error| {
                tracing::error!(?id,%error,"Execution supervisor did not return");
                leave(&owner, id);
                LogicalExit::OwnerFailed(writer::infrastructure(
                    "logical execution infrastructure failed",
                ))
            })
        }
        .boxed()
        .shared();
        table.tasks.insert(
            id,
            Entry {
                control: Control::Accepted(accepted.cancel),
                join,
            },
        );
        Ok(())
    }

    /// Gives an accepted execution its writer handle. Shutdown reaches it
    /// through that handle from here on.
    pub(super) fn install(
        &self,
        id: QueryExecutionId,
        handle: &Arc<Handle>,
    ) -> Result<(), LogicalInstallRefusal> {
        let mut table = self.0.lock();
        if table.closed {
            return Err(LogicalInstallRefusal::RuntimeClosed);
        }
        let entry = table
            .tasks
            .get_mut(&id)
            .filter(|entry| matches!(entry.control, Control::Accepted(_)))
            .ok_or(LogicalInstallRefusal::DuplicateExecution)?;
        entry.control = Control::Installed(Arc::downgrade(handle));
        handle.bind(entry.join.clone());
        Ok(())
    }

    pub(crate) fn remaining(&self) -> Vec<QueryExecutionId> {
        self.0.lock().tasks.keys().copied().collect()
    }

    /// Refuses new executions and cancels those without a writer. Installed
    /// executions keep running.
    pub(crate) fn stop_accepting(&self) {
        let uninstalled = {
            let mut table = self.0.lock();
            table.closed = true;
            table
                .tasks
                .values()
                .filter_map(|entry| match &entry.control {
                    Control::Accepted(cancel) => Some(cancel.clone()),
                    Control::Installed(_) => None,
                })
                .collect::<Vec<_>>()
        };
        for cancel in uninstalled {
            // An execution that already ended needs no cancellation.
            let _ = cancel.cancel(CancellationReason::ServerShutdown);
        }
    }

    pub(crate) fn close(&self) {
        self.stop_accepting();
        let handles = self
            .0
            .lock()
            .tasks
            .values()
            .filter_map(|entry| match &entry.control {
                Control::Accepted(_) => None,
                Control::Installed(handle) => handle.upgrade(),
            })
            .collect::<Vec<_>>();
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
        let work = tests::Work::new();
        let (installed, start) = tokio::sync::oneshot::channel();
        let task = Box::pin(async move {
            start.await.unwrap();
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
        });
        self.running
            .accept(&self.coordination, id, work.accept(task))
            .unwrap();
        self.running.install(id, &handle).unwrap();
        installed.send(()).unwrap();
        assert!(matches!(
            std::future::poll_fn(|cx| handle.poll_exit(cx)).await,
            LogicalExit::OwnerFailed(_)
        ));
        assert!(self.running.remaining().is_empty());
    }
}

#[cfg(test)]
mod tests;
