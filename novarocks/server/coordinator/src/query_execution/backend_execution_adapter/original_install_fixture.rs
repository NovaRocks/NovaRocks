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

//! Passive metadata and pause for the SAME production installation.
//! No Ready source, M author, Work, Scope, Source or HostRegistry is retained.

use super::*;
use crate::fixtures::recipe::HoldGate;
use crate::task_execution::activation::release::ResourceExit;
use novarocks_coordination::send::job::HeaderPause;
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_execution_types::TaskIdentity;
use novarocks_query::preparation::credentials::AttemptCredentialStorage;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OriginalEstablishFixtureRefusal {
    AlreadyReleased,
    ForeignNodeExecution,
    AlreadyConfigured,
}

#[derive(Default)]
pub(crate) struct OriginalInstallProbe {
    rows: Mutex<Vec<Arc<OriginalInstallRow>>>,
    candidates: Mutex<Vec<Arc<OriginalCandidateObservation>>>,
}
pub(crate) struct OriginalInstallRow {
    pub(crate) activation: AttemptActivationIdentity,
    pub(crate) root: TaskIdentity,
    pub(crate) tasks: Vec<TaskIdentity>,
    pub(crate) node_executions: Vec<NodeExecutionRef>,
    pub(crate) credentials: Weak<AttemptCredentialStorage>,
    pub(crate) read_observation:
        Arc<novarocks_coordinator_rpc::task_result_transport::OriginalRootReadObservation>,
    released: AtomicBool,
    changed: tokio::sync::Notify,
    actual_exit: Mutex<Option<ResourceExit>>,
    original_disposal_gate: Mutex<Option<Weak<HoldGate>>>,
    establish_target: Mutex<Option<NodeExecutionRef>>,
    establish_handoff: Mutex<Option<Arc<HeaderPause>>>,
}
impl OriginalInstallProbe {
    pub(crate) fn row(&self, index: usize) -> Option<Arc<OriginalInstallRow>> {
        self.rows.lock().unwrap().get(index).cloned()
    }
    pub(super) fn capture(
        &self,
        activation: AttemptActivationIdentity,
        graph: &novarocks_coordination::graph::TaskGraph,
        credentials: Weak<AttemptCredentialStorage>,
        original_root_port: Weak<RpcBoundedRootReadPort>,
    ) -> Arc<OriginalInstallRow> {
        assert_eq!(graph.execution_id(), activation.execution());
        let mut rows = self.rows.lock().unwrap();
        if let Some(row) = rows.iter().find(|row| row.activation == activation) {
            assert_eq!(row.root, graph.root_identity());
            assert_eq!(
                row.tasks,
                graph
                    .tasks()
                    .map(|task| task.identity())
                    .collect::<Vec<_>>()
            );
            assert!(Weak::ptr_eq(&row.credentials, &credentials));
            return row.clone();
        }
        let read_observation = Arc::new(
            novarocks_coordinator_rpc::task_result_transport::OriginalRootReadObservation::default(
            ),
        );
        original_root_port
            .upgrade()
            .expect("same original Root port")
            .observe_original_read_for_fixture(Arc::downgrade(&read_observation));
        let row = Arc::new(OriginalInstallRow {
            activation,
            root: graph.root_identity(),
            tasks: graph.tasks().map(|task| task.identity()).collect(),
            node_executions: graph.node_executions().copied().collect(),
            credentials,
            read_observation,
            released: AtomicBool::new(false),
            changed: tokio::sync::Notify::new(),
            actual_exit: Mutex::new(None),
            original_disposal_gate: Mutex::new(None),
            establish_target: Mutex::new(None),
            establish_handoff: Mutex::new(None),
        });
        rows.push(row.clone());
        row
    }
}
impl OriginalInstallRow {
    /// Configure only the SAME preinstall row's real node execution.
    pub(crate) fn hold_original_establish(
        &self,
        target: NodeExecutionRef,
    ) -> Result<(), OriginalEstablishFixtureRefusal> {
        let mut configured = self.establish_target.lock().unwrap();
        if self.released.load(Ordering::Acquire) {
            return Err(OriginalEstablishFixtureRefusal::AlreadyReleased);
        }
        if target.query_execution_id() != self.activation.execution()
            || !self.node_executions.contains(&target)
        {
            return Err(OriginalEstablishFixtureRefusal::ForeignNodeExecution);
        }
        if configured.is_some() {
            return Err(OriginalEstablishFixtureRefusal::AlreadyConfigured);
        }
        *configured = Some(target);
        *self.establish_handoff.lock().unwrap() = Some(Arc::new(HeaderPause::new(target)));
        Ok(())
    }

    pub(crate) fn original_establish_handoff(&self) -> Option<Arc<HeaderPause>> {
        self.establish_handoff.lock().unwrap().clone()
    }
    pub(crate) fn hold_original_disposal(&self, original: &Arc<HoldGate>) {
        assert!(!self.released.load(Ordering::Acquire));
        assert!(
            self.original_disposal_gate
                .lock()
                .unwrap()
                .replace(Arc::downgrade(original))
                .is_none()
        );
    }
    pub(super) fn original_disposal_gate(&self) -> Option<Weak<HoldGate>> {
        self.original_disposal_gate.lock().unwrap().clone()
    }
    pub(crate) fn release(&self) {
        {
            // Serialize the preinstall test configuration against release.
            let _configuration = self.establish_target.lock().unwrap();
            self.released.store(true, Ordering::Release);
        }
        self.changed.notify_waiters();
    }
    pub(super) async fn wait_for_release(&self) {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.released.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }
    pub(super) fn bind_actual_exit(&self, original: ResourceExit) {
        assert!(self.actual_exit.lock().unwrap().replace(original).is_none());
    }
    pub(crate) fn actual_exit_observed(&self) -> bool {
        self.actual_exit
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(ResourceExit::confirmed)
    }
}

pub(crate) struct OriginalCandidateObservation {
    pub(crate) execution: novarocks_execution_types::QueryExecutionId,
    pub(crate) root: TaskIdentity,
    pub(crate) tasks: Vec<TaskIdentity>,
    pub(crate) node_executions: Vec<NodeExecutionRef>,
    released: AtomicBool,
    wake: futures::task::AtomicWaker,
}
impl OriginalCandidateObservation {
    pub(crate) fn release(&self) {
        self.released.store(true, Ordering::Release);
        self.wake.wake();
    }
    pub(super) fn poll_released(&self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        self.wake.register(cx.waker());
        if self.released.load(Ordering::Acquire) {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    }
}
impl OriginalInstallProbe {
    pub(crate) fn candidate(&self, index: usize) -> Option<Arc<OriginalCandidateObservation>> {
        self.candidates.lock().unwrap().get(index).cloned()
    }
    pub(super) fn capture_candidate(
        &self,
        manifest: &TaskManifestBinding,
    ) -> Arc<OriginalCandidateObservation> {
        let mut candidates = self.candidates.lock().unwrap();
        if let Some(original) = candidates
            .iter()
            .find(|row| row.execution == manifest.execution())
        {
            assert_eq!(original.root, manifest.root());
            return original.clone();
        }
        let row = Arc::new(OriginalCandidateObservation {
            execution: manifest.execution(),
            root: manifest.root(),
            tasks: manifest
                .tasks()
                .iter()
                .map(|task| task.identity())
                .collect(),
            node_executions: manifest
                .node_executions()
                .iter()
                .map(|row| row.node_execution())
                .collect(),
            released: AtomicBool::new(false),
            wake: futures::task::AtomicWaker::new(),
        });
        candidates.push(row.clone());
        row
    }
}

use novarocks_execution_types::NodeExecutionRef;
use novarocks_query::{
    coordination::projection::testing::{InstallProbe, Row},
    preparation::artifact::TaskManifestBinding,
};
use std::pin::Pin;
impl InstallProbe<RpcBoundedRootReadPort> for OriginalInstallProbe {
    fn candidate<'a>(
        &'a self,
        manifest: &'a Arc<TaskManifestBinding>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let candidate = self.capture_candidate(manifest);
            std::future::poll_fn(|cx| candidate.poll_released(cx)).await;
        })
    }
    fn capture<'a>(
        &'a self,
        activation: AttemptActivationIdentity,
        graph: &'a novarocks_coordination::graph::TaskGraph,
        credentials: Weak<AttemptCredentialStorage>,
        root: Weak<RpcBoundedRootReadPort>,
    ) -> Pin<Box<dyn Future<Output = Arc<dyn Row>> + Send + 'a>> {
        Box::pin(async move {
            let row = self.capture(activation, graph, credentials, root);
            row.wait_for_release().await;
            row as Arc<dyn Row>
        })
    }
}
impl Row for OriginalInstallRow {
    fn install(&self, exit: ResourceExit) -> (Option<Arc<HeaderPause>>, Option<Weak<HoldGate>>) {
        self.bind_actual_exit(exit);
        (
            self.original_establish_handoff(),
            self.original_disposal_gate(),
        )
    }
}
