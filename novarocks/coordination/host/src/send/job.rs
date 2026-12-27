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

//! One Apply job for a writer dispatch or an independently supervised close.

use super::{
    PreparedSendBatch,
    gate::SendGate,
    report::{Reporter, SendOutcome, SendReport, SendState},
    settlement::AcceptedReceipts,
};
use crate::intent::{AckPayload, OperationAcknowledgement};
use crate::{
    closing::{CleanupRequest, CloseRecord, ClosingRoster},
    intent::{OperationIntent, SentOperation},
};
use novarocks_coordination_types::OperationDispatchResult;
use novarocks_coordination_types::{AttemptActionId, MonotonicClock, MonotonicInstant};

use novarocks_execution_types::MaxWait;

use novarocks_statement_context::statement_error::StatementError;
use std::sync::Arc;
use tokio::time::Instant;

/// One selected backend. Only the adapter sees the physical call or its encoded request.
pub trait ApplyPort: Clone + Send + Sync + 'static {
    type Ready: Send;
    fn clock(&self) -> &dyn MonotonicClock;
    fn prepare(
        &self,
        batch: &PreparedSendBatch,
        deadline: Instant,
    ) -> impl Future<Output = Result<Self::Ready, PreparationFailure>> + Send;
    fn materializing(&self);
    fn submit(
        &self,
        ready: Self::Ready,
        intents: &[OperationIntent],
        remaining: impl Fn() -> Instant + Sync + Send,
        receipts: &mut AcceptedReceipts<'_>,
    ) -> impl Future<Output = Result<(), OperationDispatchResult>> + Send;
}

pub struct SendJob<E> {
    batch: PreparedSendBatch,
    env: E,
    gate: Arc<SendGate>,
    reports: Reporter,
    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    header: Option<Arc<HeaderPause>>,
}

pub enum PreparationFailure {
    WorkloadAdmission(StatementError),
    Channel { rejected: bool },
}

impl<E: ApplyPort> SendJob<E> {
    /// Registration precedes handoff to either runtime. Keep SendState with
    /// the actual job exit, not inside the future that may unwind.
    pub fn new(
        batch: PreparedSendBatch,
        roster: &mut ClosingRoster,
        env: E,
        enqueue: impl Fn(SendReport) + Send + Sync + 'static,
    ) -> (SendState, Self) {
        if let Some(node) = batch.header {
            roster.dispatch_header(node);
        }
        let close = batch
            .closing
            .map(|request| roster.bind_close(request, batch.deadline, batch.generation));
        Self::bind(batch, close, env, enqueue)
    }

    pub fn cleanup(
        request: CleanupRequest,
        generation: AttemptActionId,
        deadline: MonotonicInstant,
        record: Arc<CloseRecord>,
        env: E,
        enqueue: impl Fn(SendReport) + Send + Sync + 'static,
    ) -> (SendState, Self) {
        Self::bind(
            PreparedSendBatch::cleanup(request, generation, deadline),
            Some(record),
            env,
            enqueue,
        )
    }

    fn bind(
        batch: PreparedSendBatch,
        record: Option<Arc<CloseRecord>>,
        env: E,
        enqueue: impl Fn(SendReport) + Send + Sync + 'static,
    ) -> (SendState, Self) {
        let gate = Arc::new(SendGate::default());
        let state = SendState::new(&batch, gate.clone(), record.clone());
        let reports = Reporter::new(batch.generation, record, enqueue);
        (
            state,
            Self {
                batch,
                env,
                gate,
                reports,
                #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
                header: None,
            },
        )
    }

    // The writer still owns the body. Consume its only report synchronously
    // so dropping the queued body cannot enqueue a second withdrawal.
    pub fn cancel_before_launch(
        &mut self,
        mut state: SendState,
    ) -> novarocks_attempt::input::ExecutorFact {
        self.reports.begin();
        state.withdrawn(None, true)
    }

    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    pub fn with_pause(mut self, pause: Option<&Arc<HeaderPause>>) -> Self {
        self.header = pause.filter(|p| Some(p.node) == self.batch.header).cloned();
        self
    }
    pub async fn run(mut self) {
        #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
        if let Some(pause) = self.header.take() {
            assert!(pause.gate.set(self.gate.clone()).is_ok());
            pause.resume.notified().await;
        }
        self.reports.begin();
        let deadline = Instant::now()
            + self
                .reports
                .deadline(self.batch.deadline)
                .saturating_duration_since(self.env.clock().now());
        let Some(ready) = self
            .gate
            .wait(self.env.prepare(&self.batch, deadline))
            .await
        else {
            self.reports
                .result(SendOutcome::Withdrawn { unlaunched: false });
            return;
        };
        let ready = match ready {
            Ok(ready) => ready,
            Err(error) => {
                preparation_failed(&self.batch, &self.reports, error);
                return;
            }
        };
        let Self {
            batch,
            env,
            reports,
            ..
        } = self;
        reports.progress(SendOutcome::Started, env.clock().now());
        let operations = batch.operations.clone();
        let end = batch.deadline;
        env.materializing();
        let mut intents = match batch.materialize() {
            Ok(intents) => intents,
            Err(input) => {
                for &(operation, kind) in operations.iter() {
                    reports.result(SendOutcome::Operation {
                        acknowledgement: OperationAcknowledgement::local_refusal(
                            operation,
                            kind,
                            input.clone(),
                        ),
                        violation: false,
                    });
                }
                return;
            }
        };
        let remaining = || {
            deadline.min(
                Instant::now()
                    + reports
                        .deadline(end)
                        .saturating_duration_since(env.clock().now()),
            )
        };
        let mut receipts =
            AcceptedReceipts::new(intents.iter().map(SentOperation::from).collect(), &reports);
        let Some(wait) = remaining()
            .checked_duration_since(Instant::now())
            .and_then(|d| MaxWait::new(d).ok())
        else {
            receipts.uniform(OperationDispatchResult::DefinitelyUnsent);
            return;
        };
        for intent in &mut intents {
            intent.reduce_wait(wait);
        }
        match env.submit(ready, &intents, remaining, &mut receipts).await {
            Ok(()) => {}
            // The selected connection was lost before submission, as it can be
            // while waiting for readiness. Settle only this send.
            Err(OperationDispatchResult::DefinitelyUnsent) => {
                reports.result(SendOutcome::Withdrawn { unlaunched: false });
            }
            Err(dispatch) => receipts.uniform(dispatch),
        }
    }
}

pub fn preparation_failed(
    batch: &PreparedSendBatch,
    reports: &Reporter,
    failure: PreparationFailure,
) {
    let refusal = match failure {
        PreparationFailure::Channel { rejected } => {
            if !rejected {
                reports.result(SendOutcome::Withdrawn { unlaunched: false });
                return;
            }
            None
        }
        PreparationFailure::WorkloadAdmission(error)
            if matches!(
                error,
                StatementError::Cancelled(_)
                    | StatementError::Closed
                    | StatementError::NotReady
                    | StatementError::Released
                    | StatementError::Capacity(_)
            ) =>
        {
            Some(error)
        }
        PreparationFailure::WorkloadAdmission(error) => {
            tracing::error!(%error, "Apply admission failed internally");
            None
        }
    };
    for &(operation, kind) in batch.operations.iter() {
        let acknowledgement = match &refusal {
            Some(cause) => {
                OperationAcknowledgement::local_governance_refusal(operation, kind, cause.clone())
            }
            None => OperationAcknowledgement::from_dispatch_result(
                operation,
                kind,
                OperationDispatchResult::NonWorkerRejected,
                AckPayload::None,
            ),
        };
        reports.result(SendOutcome::Operation {
            acknowledgement,
            violation: false,
        });
    }
}

#[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
pub struct HeaderPause {
    node: novarocks_execution_types::NodeExecutionRef,
    gate: std::sync::OnceLock<Arc<SendGate>>,
    resume: tokio::sync::Notify,
}
#[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
impl HeaderPause {
    pub fn new(node: novarocks_execution_types::NodeExecutionRef) -> Self {
        Self {
            node,
            gate: Default::default(),
            resume: Default::default(),
        }
    }
    pub fn entered(&self) -> bool {
        self.gate.get().is_some()
    }
    pub fn withdrawn(&self) -> bool {
        self.gate.get().is_some_and(|gate| gate.withdrawn())
    }
    pub fn release(&self) {
        self.resume.notify_one();
    }
}
