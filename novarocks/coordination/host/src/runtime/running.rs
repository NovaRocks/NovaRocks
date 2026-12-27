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
use crate::execution::logical_runtime::{
    AcceptedExecution, InstalledLogicalExecution, LogicalExit, LogicalInstallRefusal,
};
use crate::runtime::ports::*;
use futures::{
    FutureExt,
    future::{BoxFuture, Shared, join_all},
};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_execution_types::QueryExecutionId;
use novarocks_logical_execution::input::RegistryClose;
use novarocks_query_admission::CancellationReason;
use novarocks_statement_context::deadlines::StatementContext;
use parking_lot::Mutex;
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
    time::Instant,
};

pub type Join = Shared<BoxFuture<'static, LogicalExit>>;

struct Entry<A: Bindings> {
    control: Control<A>,
    join: Join,
}

/// Who can stop the execution. Before installation only its work can be cancelled.
enum Control<A: Bindings> {
    Accepted(StatementContext),
    Installed(Weak<Handle<A>>),
}

#[derive(Default)]
struct Table<A: Bindings> {
    closed: bool,
    tasks: BTreeMap<QueryExecutionId, Entry<A>>,
}

fn leave<A: Bindings>(table: &Weak<Mutex<Table<A>>>, id: QueryExecutionId) {
    let ended = table
        .upgrade()
        .and_then(|table| table.lock().tasks.remove(&id));
    drop(ended);
}

#[derive(Clone, Default)]
pub struct Running<A: Bindings>(
    Arc<Mutex<Table<A>>>,
    pub(super) crate::execution::executor::RemoteTracking,
);

impl<A: Bindings> Running<A> {
    pub fn snapshot(&self) -> (usize, crate::execution::executor::RemoteTrackingSnapshot) {
        (self.0.lock().tasks.len(), self.1.snapshot())
    }

    /// Starts the execution's own task. A refusal drops the task unpolled.
    pub fn accept(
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
    pub fn install(
        &self,
        id: QueryExecutionId,
        handle: &Arc<Handle<A>>,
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

    pub fn remaining(&self) -> Vec<QueryExecutionId> {
        self.0.lock().tasks.keys().copied().collect()
    }

    /// Refuses new executions and cancels those without a writer. Installed
    /// executions keep running.
    pub fn stop_accepting(&self) {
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

    pub fn close(&self) {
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

    pub async fn shutdown_until(&self, until: Instant) -> Vec<QueryExecutionId> {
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
