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

//! The join owner can recover the entire original node if its supervisor
//! disappears, including all outstanding replies, jobs, and the shared host.
use super::{
    endpoints::EndpointSeal,
    message::{NodeMessage, RequestReply, StreamEvent},
    reply::ReplySlot,
    subscription::WorkerObservationError,
    writer::NodeTask,
};
use crate::{TaskIngressRetirement, WorkerRequestError};
use futures::FutureExt;
use novarocks_execution::runtime::task::ExecutionFailure;
use novarocks_execution_types::{
    AbortCause, TaskConclusion, TaskConclusionPort, TaskConclusionProposal, TaskFailurePhase,
    TaskState, TaskStatus, TerminationDetail, failure::FailureFact,
    root_lifetime::RootRetentionClose,
};
use novarocks_worker_decisions::{
    control::Report,
    node_execution::{NodeExecutionAbortOrigin, NodeExecutionClose},
    retention::RetentionOrigin,
};
use std::{
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex, atomic::Ordering},
};

pub(crate) type Recovery = Arc<Mutex<Option<Box<NodeTask>>>>;
pub(crate) struct Guard {
    node: Option<Box<NodeTask>>,
    recovery: Recovery,
}
impl Guard {
    pub fn new(node: Box<NodeTask>, recovery: Recovery) -> Self {
        Self {
            node: Some(node),
            recovery,
        }
    }
    pub async fn supervise(mut self) {
        let node = self.node.as_mut().expect("owned node");
        let result = AssertUnwindSafe(node.drive()).catch_unwind().await;
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::error!(node=?node.instance.node,?error,"Worker node decision failed");
                node.take_over().await;
            }
            Err(panic) => {
                tracing::error!(node=?node.instance.node,"Worker node writer panicked");
                node.dispose(panic);
                node.take_over().await;
            }
        }
        self.finish().await;
    }
    pub async fn recover(mut self) {
        self.node
            .as_mut()
            .expect("recovered node")
            .take_over()
            .await;
        self.finish().await;
    }
    async fn finish(&mut self) {
        let node = self.node.as_mut().expect("original node");
        let tasks = std::mem::take(&mut node.tasks);
        node.dispose(tasks);
        while let Some((job, result)) = node.cleanup.next().await {
            if let Err(error) = result {
                tracing::warn!(node=?node.instance.node,?job,%error,"Worker cleanup job panicked");
            }
        }
        self.node.take();
    }
}
impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(node) = self.node.take() {
            *self.recovery.lock().expect("node recovery") = Some(node);
        }
    }
}

#[derive(Debug)]
struct ProtocolOwnerFailed;
impl std::fmt::Display for ProtocolOwnerFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Task protocol owner failed")
    }
}
impl std::error::Error for ProtocolOwnerFailed {}
impl novarocks_execution_types::failure::FailureProjection for ProtocolOwnerFailed {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            novarocks_execution_types::failure::FailureClass::Invariant,
            crate::failure_reason::WorkerFailureReason::ProtocolOwnerFailed.reason(),
        )
    }
}

impl NodeTask {
    // Design: ADR-0378 (docs/adr/ADR-0378-run-worker-node-executions-with-one-writer.md)
    async fn take_over(&mut self) {
        self.core.take();
        self.inbox.close();
        self.route.published.failed.store(true, Ordering::Release);
        self.report(Report::WriterFailed);
        tracing::error!(node=?self.instance.node, business_jobs=self.business.len(), cleanup_jobs=self.cleanup.len(), "Supervisor took over failed node execution");
        for (task, row) in &self.tasks {
            if !row.exited {
                let stage = *row.execution.control.stage.lock().expect("task stage");
                tracing::error!(%task, ?stage, "Task awaiting exit after node writer failure");
            }
        }
        let close =
            self.route
                .published
                .closed
                .get()
                .copied()
                .unwrap_or(NodeExecutionClose::Abort(
                    NodeExecutionAbortOrigin::RequestOrPolicy {
                        cause: AbortCause::QueryFailed,
                    },
                ));
        let retention = self
            .route
            .published
            .retention
            .get()
            .copied()
            .unwrap_or_else(|| {
                RetentionOrigin::new(self.services.clock.now(), self.services.config.info_max_age)
            });
        self.publish_failure();
        self.close_admission(close, retention);
        self.seal_all(match close {
            NodeExecutionClose::Release => RootRetentionClose::NodeExecutionReleased,
            NodeExecutionClose::Abort(NodeExecutionAbortOrigin::LocalAbandonment) => {
                RootRetentionClose::Abandoned
            }
            NodeExecutionClose::Abort(_) => RootRetentionClose::NodeExecutionAborted,
        });
        // Even a released node cannot vouch for its inputs any more.
        self.route.published.endpoints.seal(EndpointSeal::Aborted);
        self.reject_waiters();
        self.report(Report::HeaderDecided);
        self.stop_tasks();
        while let Some((job, result)) = self.business.next().await {
            self.finish_application(job);
            if let Err(error) = result {
                tracing::warn!(node=?self.instance.node,?job,%error,"Failed node job exited abnormally");
            }
        }
        self.route
            .published
            .applying
            .lock()
            .expect("node update times")
            .clear();
        for task in self.tasks.keys().copied().collect::<Vec<_>>() {
            self.finish_execution(task)
        }
        self.release();
        while let Some((job, result)) = self.cleanup.next().await {
            if let Err(error) = result {
                tracing::warn!(node=?self.instance.node,?job,%error,"Failed node cleanup exited abnormally");
            }
        }
        if !self.release_published {
            self.publish_release()
        }
        let mut closed = self.services.ingress_closed.clone();
        while !*closed.borrow_and_update() {
            let remaining = retention
                .expires_at()
                .saturating_duration_since(self.services.clock.now());
            if remaining.is_zero() {
                self.report(Report::RetentionExpired);
                break;
            }
            tokio::select! {
                result=closed.changed()=>{if result.is_err(){break;}},
                _=tokio::time::sleep(remaining)=>{},
            }
        }
    }
    fn publish_failure(&mut self) {
        for (&task, row) in &self.tasks {
            let control = &row.execution.control;
            if control.accepted().is_some() {
                continue;
            }
            let mut snapshot = row
                .binding
                .snapshot()
                .map(|s| (*s).clone())
                .unwrap_or_else(|_| {
                    super::publication::TaskReadSnapshot::new(
                        TaskStatus::created(task),
                        novarocks_worker_decisions::convergence::TaskConvergence::new().snapshot(),
                    )
                });
            let current = &snapshot.status;
            let phase = if current.installed() {
                TaskFailurePhase::Execution
            } else {
                TaskFailurePhase::Preparation
            };
            let candidate = control.prepare(TaskConclusionProposal::Failed {
                cause: ExecutionFailure::from_domain(ProtocolOwnerFailed),
                phase,
            });
            let TaskConclusion::Terminated(termination) = &candidate.conclusion else {
                unreachable!()
            };
            let mut status = TaskStatus::try_new_with_installed(
                task,
                current
                    .version()
                    .next()
                    .expect("owner failure status version"),
                TaskState::Failing,
                Some(termination.clone()),
                current.output(),
                current.installed(),
            )
            .expect("owner failure preserves installed status")
            .with_resources(current.resources())
            .with_split_progress(current.split_progress().clone());
            if let Some(filter) = current.dynamic_filters() {
                status = status.with_dynamic_filters(filter)
            }
            if let Some(writer) = current.writer() {
                status = status.with_writer(writer)
            }
            control.publish(1, candidate.conclusion, candidate.source);
            snapshot.status = status;
            row.binding.commit(snapshot);
        }
    }
    fn reject_waiters(&mut self) {
        let fail = |reply: ReplySlot<RequestReply>| {
            let _ = reply.commit(Err(WorkerRequestError::OwnerFailed));
        };
        self.subscriptions.owner_failed();
        if let Some(slot) = self.initial.take() {
            fail(slot)
        }
        for (_, waiting) in std::mem::take(&mut self.replies) {
            fail(waiting.reply);
            if let Some(body) = waiting.body {
                self.dispose(body);
            }
        }
        for (_, slot) in std::mem::take(&mut self.streams) {
            let _ = slot.commit(Err(WorkerObservationError::OwnerFailed));
        }
        self.inbox.mark_batch();
        while let Some(message) = self.inbox.next_in_batch() {
            match message {
                NodeMessage::Request(req) => {
                    fail(req.reply.clone());
                    self.dispose(req);
                }
                NodeMessage::Subscription(StreamEvent::Open { reply, .. }) => {
                    let _ = reply.commit(Err(WorkerObservationError::OwnerFailed));
                }
                NodeMessage::Installed {
                    task,
                    endpoints,
                    mut installation,
                } => {
                    self.route
                        .published
                        .endpoints
                        .adopt(task, installation.take_exchange_endpoints());
                    let (_, root, _) = installation.into_parts();
                    if let Some(row) = self.tasks.get_mut(&task) {
                        row.endpoints = Some(endpoints)
                    } else {
                        self.dispose(endpoints)
                    }
                    if let Some(root) = root
                        && let Ok(Some(seal)) = self.route.published.roots.adopt(root)
                    {
                        self.seal(seal);
                    }
                }
                other => self.dispose(other),
            }
        }
    }
    fn stop_tasks(&mut self) {
        for row in self.tasks.values_mut() {
            if row.exited {
                continue;
            }
            let execution = &mut row.execution;
            execution.control.signal();
            let waits = &mut execution.waits;
            if let Some(start) = waits.start.take() {
                let _ = start.send(());
            }
            if let Some(ack) = waits.stopped.take() {
                let _ = ack.send(());
            }
            if let Some(mode) = waits.retirement.take() {
                let failed = matches!(
                    execution.control.cause(),
                    Some(TerminationDetail::Failed(_))
                );
                let installed = row.binding.snapshot().is_ok_and(|s| s.status.installed());
                let _ = mode.send(if installed && failed {
                    TaskIngressRetirement::PreserveFailureStop
                } else {
                    TaskIngressRetirement::Remove
                });
            }
        }
    }
}

#[cfg(test)]
mod tests;
