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

//! Bind feedback once to the original statement. Publication evidence is
//! sampled only when physical cleanup is actually detached.
use crate::cancellation::StatementDecision;
use crate::reclaim::{DetachedQuery, QueryReclaimer, QueryWorkKind};
use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
use novarocks_coordination::{delivery::ClientFailure, feedback::*, logical_source::LogicalFuture};
use novarocks_coordination_types::QueryExecutionError;
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::time::Instant;

pub(super) type ReclaimerSlot = Arc<OnceLock<Arc<dyn QueryReclaimer>>>;

pub(super) struct StatementFeedback {
    decision: Arc<StatementDecision>,
    port: ReclaimerSlot,
}

impl StatementFeedback {
    pub(super) fn bind(
        decision: Option<&Arc<StatementDecision>>,
        port: &ReclaimerSlot,
    ) -> Option<Arc<dyn ExecutionStatement>> {
        Some(Arc::new(Self {
            decision: decision?.clone(),
            port: port.clone(),
        }))
    }
    fn query(&self, kind: CleanupKind) -> DetachedQuery {
        DetachedQuery {
            query_id: self.decision.query_id().clone(),
            kind: work_kind(kind),
            waited: self
                .decision
                .first()
                .map_or(Duration::ZERO, |first| first.at.elapsed()),
            effects: self.decision.facts(),
        }
    }
}

impl ClientFailure for StatementFeedback {
    fn fail(&self, error: QueryExecutionError) {
        ClientFailure::fail(self.decision.as_ref(), error);
    }
}

impl ExecutionStatement for StatementFeedback {
    fn associate_execution(&self, query: novarocks_execution_types::QueryId) {
        self.decision.associate_execution(query);
    }
    fn query_id(&self) -> &Arc<str> {
        self.decision.query_id()
    }
    fn report_failure(&self, error: QueryExecutionError) {
        let cause = match error.execution_failure() {
            Some(input) => QueryServiceError::from_execution_failure(input.clone()),
            None => QueryServiceError::new(QueryServiceErrorKind::Internal, error.message()),
        };
        self.decision.fail(cause);
    }
    fn shorten_cleanup(&self, at: Instant) {
        self.decision.shorten_cleanup(at);
    }
    fn cleanup_deadline(&self) -> Option<Instant> {
        self.decision.cleanup_deadline()
    }
    fn due(&self) -> LogicalFuture<'_, ()> {
        Box::pin(async {
            self.decision.due().await;
        })
    }
    fn recovery(&self) -> Option<&dyn ExecutionRecovery> {
        self.port.get().map(|_| self as &dyn ExecutionRecovery)
    }
}

impl ExecutionRecovery for StatementFeedback {
    fn continue_cleanup(&self, execution: DetachedExecution, work: RemainingExecutionWork) {
        self.port
            .get()
            .expect("installed statement reclaimer")
            .continue_cleanup(self.query(execution.kind), work);
    }
    fn retain(&self, execution: DetachedExecution, original: Box<dyn Send>) {
        self.port
            .get()
            .expect("installed statement reclaimer")
            .retain(self.query(execution.kind), original);
    }
}

fn work_kind(kind: CleanupKind) -> QueryWorkKind {
    match kind {
        CleanupKind::InternalCompute => QueryWorkKind::InternalCompute,
        CleanupKind::LogicalCleanup => QueryWorkKind::LogicalCleanup,
    }
}

/// Owners without a statement (including a lost source) report their original
/// execution identity. They cannot supply a publication decision.
pub(super) struct RoleRecovery(pub(super) Arc<dyn QueryReclaimer>);
fn unbound_query(execution: DetachedExecution) -> DetachedQuery {
    DetachedQuery {
        query_id: execution.query_id,
        kind: work_kind(execution.kind),
        waited: Duration::ZERO,
        effects: Default::default(),
    }
}
impl ExecutionRecovery for RoleRecovery {
    fn continue_cleanup(&self, execution: DetachedExecution, work: RemainingExecutionWork) {
        self.0.continue_cleanup(unbound_query(execution), work);
    }
    fn retain(&self, execution: DetachedExecution, original: Box<dyn Send>) {
        self.0.retain(unbound_query(execution), original);
    }
}
