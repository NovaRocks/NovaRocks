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

pub(crate) type Running = novarocks_coordination::runtime::running::Running<super::Coordinator>;
use super::handle::Handle;
use super::writer;
use futures::future::BoxFuture;
use novarocks_coordination::execution::logical_runtime::{
    AcceptedExecution, InstalledLogicalExecution, LogicalExit, LogicalInstallRefusal,
};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_logical_execution::input::RegistryClose;
use novarocks_workload_control::CancellationReason;
use std::{sync::Arc, time::Instant};
mod tests;
pub(crate) trait FinishUnproven {
    async fn finish_unproven(&self, original: Box<dyn Send>);
}
impl FinishUnproven for super::install::Process {
    /// Complete a registered execution with an unresolved original, using
    /// the same process table and cleanup owner as normal supervision.
    async fn finish_unproven(&self, original: Box<dyn Send>) {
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
