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

//! One observer of the original scope latch. Stopping observation never
//! requests query cancellation or supplies an actual-exit certificate.

use crate::logical_source::{
    LogicalFactSource, LogicalFuture, LogicalHostFact, LogicalSourceClosed,
};
use novarocks_logical_execution::cancel::LogicalCancellationReason;
use novarocks_query_admission::CancellationReason;
use novarocks_statement_context::deadlines::CancellationView;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

pub struct CancelObserver {
    original: CancellationView,
    started: AtomicBool,
    stopped: AtomicBool,
    changed: Notify,
}

impl CancelObserver {
    pub fn new(original: CancellationView) -> Self {
        Self {
            original,
            started: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            changed: Notify::new(),
        }
    }

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }

    pub fn observe<'a>(
        &'a self,
        source: &'a mut dyn LogicalFactSource,
    ) -> LogicalFuture<'a, Result<(), LogicalSourceClosed>> {
        Box::pin(async move {
            if self.started.swap(true, Ordering::AcqRel) {
                return Err(LogicalSourceClosed);
            }
            let stopped = self.changed.notified();
            tokio::pin!(stopped);
            stopped.as_mut().enable();
            if self.stopped.load(Ordering::Acquire) {
                return Ok(());
            }
            let reason = tokio::select! {
                biased;
                _ = &mut stopped => return Ok(()),
                reason = self.original.cancelled() => reason,
            };
            // Once selected, the original standing source retains delivery.
            // Closing the carrier source settles this wait during retirement.
            source
                .send(LogicalHostFact::Cancelled(project_reason(reason)))
                .await
        })
    }
}

pub(super) fn project_reason(reason: CancellationReason) -> LogicalCancellationReason {
    use CancellationReason as R;
    match reason {
        R::ClusterMemory(reason) => LogicalCancellationReason::ClusterMemory(reason),
        // The original statement reports which limit was reached. The logical
        // execution only needs to stop as it does for the statement deadline.
        R::DeadlineExceeded | R::PlanningTimeExceeded { .. } => {
            LogicalCancellationReason::DeadlineExceeded
        }
        R::CoordinatorDrainDeadlineExceeded => {
            LogicalCancellationReason::CoordinatorDrainDeadlineExceeded
        }
        R::ServerShutdown => LogicalCancellationReason::ServerShutdown,
        R::StatementAbandoned => LogicalCancellationReason::OwnerDropped,
        R::Requested => LogicalCancellationReason::Requested,
        R::ClientCancelRequested => LogicalCancellationReason::ClientCancelRequested,
        R::ClientDisconnected => LogicalCancellationReason::ClientDisconnected,
        R::ExplicitKill { .. } => LogicalCancellationReason::ExplicitKill,
        R::ExplicitKillConnection { .. } => LogicalCancellationReason::ExplicitKillConnection,
    }
}

#[cfg(test)]
#[path = "cancel/tests.rs"]
mod tests;
