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
    settlement::{AcceptedReceipts, send_operations_in},
};
#[cfg(test)]
use crate::rpc::transport::ApplyEvent;
use crate::{
    rpc::{
        apply_send_owner::{ActiveSend, ApplySendPort},
        task_transport::wire::{self, SentOperation},
        transport::{ChannelAcquisitionError, Client},
    },
    task_execution::{
        closing::{CleanupRequest, CloseRecord, ClosingRoster},
        intent::{AckPayload, OperationAcknowledgement},
        operation::OperationDispatchResult,
    },
};
use novarocks_coordination_types::{AttemptActionId, MonotonicClock, MonotonicInstant};
use novarocks_coordinator_rpc::apply::ReadyApply;
use novarocks_execution_types::MaxWait;
use novarocks_rpc_codec::TransportBudget;
use novarocks_workload_control::WorkError;
use std::sync::Arc;
use tokio::time::Instant;

#[derive(Clone)]
pub(crate) struct SendEnv {
    pub(crate) client: Client,
    pub(crate) apply: ApplySendPort,
    pub(crate) transport: TransportBudget,
    pub(crate) clock: Arc<dyn MonotonicClock>,
}

pub(crate) struct SendJob {
    batch: PreparedSendBatch,
    env: SendEnv,
    gate: Arc<SendGate>,
    reports: Reporter,
    #[cfg(all(test, novarocks_dev_controls))]
    header: Option<Arc<HeaderPause>>,
}

struct ReadyAction {
    call: ReadyApply,
    _active: Option<ActiveSend>,
}

pub(super) enum PreparationFailure {
    WorkloadAdmission(WorkError),
    Channel(ChannelAcquisitionError),
}

impl SendJob {
    /// Registration precedes handoff to either runtime. Keep SendState with
    /// the actual job exit, not inside the future that may unwind.
    pub(crate) fn new(
        batch: PreparedSendBatch,
        roster: &mut ClosingRoster,
        env: SendEnv,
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

    pub(in crate::task_execution) fn cleanup(
        request: CleanupRequest,
        generation: AttemptActionId,
        deadline: MonotonicInstant,
        record: Arc<CloseRecord>,
        env: SendEnv,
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
        env: SendEnv,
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
                #[cfg(all(test, novarocks_dev_controls))]
                header: None,
            },
        )
    }

    // The writer still owns the body. Consume its only report synchronously
    // so dropping the queued body cannot enqueue a second withdrawal.
    pub(crate) fn cancel_before_launch(
        &mut self,
        mut state: SendState,
    ) -> novarocks_attempt::input::ExecutorFact {
        self.reports.begin();
        state.withdrawn(None, true)
    }

    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn with_pause(mut self, pause: Option<&Arc<HeaderPause>>) -> Self {
        self.header = pause.filter(|p| Some(p.node) == self.batch.header).cloned();
        self
    }
    pub(crate) async fn run(mut self) {
        #[cfg(all(test, novarocks_dev_controls))]
        if let Some(pause) = self.header.take() {
            assert!(pause.gate.set(self.gate.clone()).is_ok());
            pause.resume.notified().await;
        }
        self.reports.begin();
        let deadline = Instant::now()
            + self
                .reports
                .deadline(self.batch.deadline)
                .saturating_duration_since(self.env.clock.now());
        let Some(ready) = self.gate.wait(self.prepare(deadline)).await else {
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
        reports.progress(SendOutcome::Started, env.clock.now());
        let operations = batch.operations.clone();
        let end = batch.deadline;
        #[cfg(test)]
        env.client.observe_apply(ApplyEvent::Materialize);
        let mut intents = match batch.materialize() {
            Ok(intents) => intents,
            Err(error) => {
                let input = error.preparation_input();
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
                        .saturating_duration_since(env.clock.now()),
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
        #[cfg(test)]
        env.client.observe_apply(ApplyEvent::Encode);
        let request = match wire::encode_apply_batch(&intents, env.transport) {
            Ok(request) => request,
            Err(error) => {
                tracing::warn!(%error, "Original Apply batch encoding failed");
                receipts.uniform(OperationDispatchResult::NonWorkerRejected);
                return;
            }
        };
        let deadline = remaining();
        let now = Instant::now();
        if now >= deadline {
            receipts.uniform(OperationDispatchResult::DefinitelyUnsent);
            return;
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = env.client.control_rpc()
            && let wire::EncodedMethodRequest::Ordinary(batch) = &request.request
        {
            let bytes = prost::Message::encoded_len(batch);
            for intent in &intents {
                observer.split_request(intent, bytes);
            }
        }
        match send_operations_in(
            #[cfg(any(test, novarocks_dev_controls))]
            &env.client,
            request.request,
            deadline.min(now + request.deadline),
            &mut receipts,
            env.clock.as_ref(),
            ready.call,
        )
        .await
        {
            Ok(()) => {}
            // The selected connection was lost before submission, as it can be
            // while waiting for readiness. Settle only this send.
            Err(OperationDispatchResult::DefinitelyUnsent) => {
                reports.result(SendOutcome::Withdrawn { unlaunched: false });
            }
            Err(dispatch) => receipts.uniform(dispatch),
        }
    }

    async fn prepare(&self, deadline: Instant) -> Result<ReadyAction, PreparationFailure> {
        let apply = self.env.apply.clone();
        #[cfg(novarocks_dev_controls)]
        let apply = match self.batch.create().zip(self.env.client.control_rpc()) {
            Some(((identity, operation), control))
                if control.close_create_gate(identity, operation) =>
            {
                let (owner, closed) = crate::rpc::apply_send_owner::ApplySendOwner::new();
                drop(owner);
                closed
            }
            _ => apply,
        };
        let active = if self.batch.control {
            None
        } else {
            Some(
                apply
                    .enter()
                    .map_err(PreparationFailure::WorkloadAdmission)?,
            )
        };
        let client = &self.env.client;
        let call = client.ready_apply(wire::apply_method(self.batch.control), deadline);
        #[cfg(test)]
        let call = {
            let mut call = Box::pin(call);
            std::future::poll_fn(move |cx| {
                let result = call.as_mut().poll(cx);
                if result.is_pending() {
                    client.observe_apply(ApplyEvent::Waiting);
                }
                result
            })
        };
        let call = call.await.map_err(PreparationFailure::Channel)?;
        #[cfg(test)]
        client.observe_apply(ApplyEvent::Ready);
        Ok(ReadyAction {
            call,
            _active: active,
        })
    }
}

pub(super) fn preparation_failed(
    batch: &PreparedSendBatch,
    reports: &Reporter,
    failure: PreparationFailure,
) {
    let refusal = match failure {
        PreparationFailure::Channel(error) => {
            tracing::warn!(%error, "Task operation channel acquisition failed before submission");
            if error.apply_rejection().is_none() {
                reports.result(SendOutcome::Withdrawn { unlaunched: false });
                return;
            }
            None
        }
        PreparationFailure::WorkloadAdmission(error)
            if matches!(
                error,
                WorkError::Cancelled(_)
                    | WorkError::Closed
                    | WorkError::NotReady
                    | WorkError::Released
                    | WorkError::Capacity(_)
                    | WorkError::CapacityWaitTimeout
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

#[cfg(all(test, novarocks_dev_controls))]
pub(crate) struct HeaderPause {
    node: novarocks_execution_types::NodeExecutionRef,
    gate: std::sync::OnceLock<Arc<SendGate>>,
    resume: tokio::sync::Notify,
}
#[cfg(all(test, novarocks_dev_controls))]
impl HeaderPause {
    pub(crate) fn new(node: novarocks_execution_types::NodeExecutionRef) -> Self {
        Self {
            node,
            gate: Default::default(),
            resume: Default::default(),
        }
    }
    pub(crate) fn entered(&self) -> bool {
        self.gate.get().is_some()
    }
    pub(crate) fn withdrawn(&self) -> bool {
        self.gate.get().is_some_and(|gate| gate.withdrawn())
    }
    pub(crate) fn release(&self) {
        self.resume.notify_one();
    }
}
