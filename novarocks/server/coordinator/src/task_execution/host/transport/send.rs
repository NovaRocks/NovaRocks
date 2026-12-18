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

//! One Source-bound original job. Only the Source's credentialed carrier
//! polls this factory and owns its one Join. This module never spawns F.
use super::{
    PreparedSendBatch,
    send_reports::SendReports,
    settlement::{AcceptedReceipts, PendingReceipt},
    source_ports::{BodyOutcome, TransportLeg},
};
use crate::{
    rpc::{
        apply_send_owner::ApplySendPort,
        task_transport::wire::{self, SentOperation},
        transport::Client,
    },
    task_execution::{
        host::failure_lifecycle::LifecycleStarts,
        intent::{OperationAcknowledgement, OperationIntent},
        operation::OperationDispatchResult,
    },
};
use novarocks_attempt::effect::EffectBody;
use novarocks_control_runtime::exit_work::{GatedOutcome, GatedWork};
use novarocks_control_runtime_core::identity::Generation;
use novarocks_coordination_types::MonotonicClock;
use novarocks_execution_types::MaxWait;
use std::sync::Arc;
use tokio::time::Instant;

pub(crate) struct BoundSend {
    pub(crate) scope_generation: Generation,
    pub(crate) transport: novarocks_rpc_codec::TransportBudget,
    pub(crate) resolved: PreparedSendBatch,
    pub(crate) client: Client,
    pub(crate) apply: ApplySendPort,
    pub(super) reports: SendReports,
    pub(crate) clock: Arc<dyn MonotonicClock>,
    pub(crate) lifecycle: Option<LifecycleStarts>,
}
pub(crate) struct SendJob {
    pub(crate) leg: TransportLeg,
    pub(crate) bound: Box<BoundSend>,
}

/// The failure supervisor uses its own custody and the same control method.
pub(crate) struct ApplySend {
    pub(super) operations: Vec<OperationIntent>,
    pub(super) keys: Arc<[super::SendKey]>,
    pub(super) transport: novarocks_rpc_codec::TransportBudget,
    pub(super) client: Client,
    pub(super) reports: SendReports,
    pub(super) clock: Arc<dyn MonotonicClock>,
    pub(super) lifecycle: Option<LifecycleStarts>,
    pub(super) generation: Generation,
    pub(super) deadline: Instant,
}
impl ApplySend {
    pub(super) async fn run(self, leg: TransportLeg) {
        let TransportLeg {
            exit,
            handoff,
            panic,
            result,
        } = leg;
        let generation = self.generation;
        let deadline = self.deadline;
        let client = self.client.clone();
        let running = GatedWork::new(exit, self, handoff, panic).run(
            generation,
            async move { client.ready_call(wire::apply_method(true), deadline).await },
            |send, ready| async move {
                let (call, acquired) = match ready {
                    Ok(value) => value,
                    Err(error) => {
                        let mut receipts = send.receipts();
                        // A failure-supervisor Abort is single-shot. Failure to
                        // obtain a channel cannot prove submission or remote closure.
                        tracing::warn!(%error, "failure Abort channel unavailable before submission");
                        receipts.uniform(OperationDispatchResult::NonWorkerRejected);
                        return BodyOutcome::ReceiptsRecorded;
                    }
                };
                send.dispatch(crate::rpc::task_transport::RpcCallSource { call, acquired })
                    .await
            },
        );
        result.body_finished(match running.await {
            Ok(GatedOutcome::Completed(outcome)) => outcome,
            Ok(GatedOutcome::NotStarted(reason)) => BodyOutcome::Unused(reason),
            Err(error) => BodyOutcome::RawFailure(Box::new(error)),
        });
    }
    fn receipts(&self) -> AcceptedReceipts {
        let pending = self
            .operations
            .iter()
            .zip(self.keys.iter())
            .map(|(intent, key)| PendingReceipt {
                key: *key,
                sent: SentOperation::of(intent),
            })
            .collect();
        AcceptedReceipts::new(pending, self.reports.clone())
    }
    async fn dispatch(mut self, call: crate::rpc::task_transport::RpcCallSource) -> BodyOutcome {
        let mut receipts = self.receipts();
        let Some(remaining) = self
            .deadline
            .checked_duration_since(Instant::now())
            .and_then(|duration| MaxWait::new(duration).ok())
        else {
            receipts.uniform(OperationDispatchResult::NonWorkerRejected);
            return BodyOutcome::ReceiptsRecorded;
        };
        for original in &mut self.operations {
            original.reduce_wait(remaining);
        }
        let request = match wire::encode_apply_batch(&self.operations, self.transport) {
            Ok(request) => request,
            Err(error) => {
                tracing::warn!(%error,"original Apply batch encoding failed");
                receipts.uniform(OperationDispatchResult::ApplyReplyContractViolation);
                return BodyOutcome::ReceiptsRecorded;
            }
        };
        let control = matches!(request.request, wire::EncodedMethodRequest::Control(_));
        let max = self
            .client
            .method_message_limits(wire::apply_method(control))
            .1;
        if request.items != self.operations.len()
            || request.request.response_max_bytes() != max as u64
        {
            receipts.uniform(OperationDispatchResult::ApplyReplyContractViolation);
            return BodyOutcome::ReceiptsRecorded;
        }
        let Ok(plan) =
            novarocks_rpc_codec::resource_preflight::OperationReplyDecodePlan::for_response(
                request.items,
                max,
            )
        else {
            receipts.uniform(OperationDispatchResult::ApplyReplyContractViolation);
            return BodyOutcome::ReceiptsRecorded;
        };
        let now = Instant::now();
        if now >= self.deadline {
            receipts.uniform(OperationDispatchResult::NonWorkerRejected);
            return BodyOutcome::ReceiptsRecorded;
        }
        let deadline = self.deadline.min(now + request.deadline);
        #[cfg(novarocks_dev_controls)]
        if let Some(observer) = self.client.control_rpc()
            && let wire::EncodedMethodRequest::Ordinary(batch) = &request.request
        {
            let bytes = prost::Message::encoded_len(batch);
            for intent in &self.operations {
                observer.split_request(intent, bytes);
            }
        }
        if let Err(dispatch) = super::execute::send_operations_in(
            &self.client,
            request.request,
            deadline,
            &mut receipts,
            self.clock.as_ref(),
            self.lifecycle.as_ref(),
            &mut Some(call),
            Some(plan),
        )
        .await
        {
            receipts.uniform(dispatch);
        }
        BodyOutcome::ReceiptsRecorded
    }
}

pub(crate) async fn run(job: SendJob) {
    let SendJob { leg, bound } = job;
    let TransportLeg {
        exit,
        handoff,
        panic,
        result,
    } = leg;
    let EffectBody::SendBatch { batch } = &bound.resolved.effect.protocol.body else {
        unreachable!("validated batch")
    };
    let client = bound.client.clone();
    let method = wire::apply_method(batch.control_progress);
    let deadline = Instant::now() + batch.deadline.saturating_duration_since(bound.clock.now());
    let input = PreparationInput {
        #[cfg(novarocks_dev_controls)]
        create: batch.operations.iter().find_map(|op| match op {
            novarocks_attempt::effect::OperationIntent::CreateTask { identity, .. } => {
                Some((*identity, op.operation_id()))
            }
            _ => None,
        }),
        method,
        client,
        apply: bound.apply.clone(),
        deadline,
    };
    let generation = bound.scope_generation;
    let running = GatedWork::new(exit, bound, handoff, panic).run(
        generation,
        prepare_input(input),
        |bound, ready| execute_prepared(*bound, deadline, ready),
    );
    result.body_finished(match running.await {
        Ok(GatedOutcome::Completed(outcome)) => outcome,
        Ok(GatedOutcome::NotStarted(reason)) => BodyOutcome::Unused(reason),
        Err(error) => BodyOutcome::RawFailure(Box::new(error)),
    });
}

struct ReadyAction {
    call: crate::rpc::task_transport::RpcCallSource,
    _active: Option<crate::rpc::apply_send_owner::ActiveSend>,
}
struct PreparationInput {
    #[cfg(novarocks_dev_controls)]
    create: Option<(
        novarocks_execution_types::TaskIdentity,
        novarocks_execution_types::TaskOperationId,
    )>,
    method: novarocks_rpc_codec::rpc::RpcMethod,
    client: Client,
    apply: ApplySendPort,
    deadline: Instant,
}
async fn prepare_input(
    input: PreparationInput,
) -> Result<ReadyAction, super::prepare::PreparationFailure> {
    let apply = input.apply;
    #[cfg(novarocks_dev_controls)]
    let apply = match input.create.zip(input.client.control_rpc()) {
        Some(((identity, operation), control))
            if control.close_create_gate(identity, operation) =>
        {
            // Close only this attempt's local send gate. The live role and
            // the control path must remain available to all participants.
            let (owner, closed) = crate::rpc::apply_send_owner::ApplySendOwner::new();
            drop(owner);
            closed
        }
        _ => apply,
    };

    let active = if input.method == wire::apply_method(true) {
        None
    } else {
        Some(
            apply
                .enter()
                .map_err(super::prepare::PreparationFailure::WorkloadAdmission)?,
        )
    };
    let (call, acquired) = input
        .client
        .ready_call(input.method, input.deadline)
        .await
        .map_err(super::prepare::PreparationFailure::Channel)?;
    Ok(ReadyAction {
        call: crate::rpc::task_transport::RpcCallSource { call, acquired },
        _active: active,
    })
}
async fn execute_prepared(
    bound: BoundSend,
    deadline: Instant,
    ready: Result<ReadyAction, super::prepare::PreparationFailure>,
) -> BodyOutcome {
    let effect = bound.resolved.effect.clone();
    let EffectBody::SendBatch { batch } = &effect.protocol.body else {
        unreachable!("validated batch")
    };
    let keys = bound.resolved.keys.clone();
    let ready = match ready {
        Ok(ready) => ready,
        Err(error) => {
            return bound
                .reports
                .preparation_failed(&batch.operations, &keys, error);
        }
    };
    let operations = match bound.resolved.materialize() {
        Ok(operations) => operations,
        Err(error) => {
            for (intent, key) in batch.operations.iter().zip(keys.iter()) {
                bound.reports.record_ack(
                    *key,
                    OperationAcknowledgement::local_refusal(
                        intent.operation_id(),
                        intent.kind(),
                        error.preparation_input(),
                    ),
                    false,
                );
            }
            return BodyOutcome::ReceiptsRecorded;
        }
    };
    let deadline =
        deadline.min(Instant::now() + batch.deadline.saturating_duration_since(bound.clock.now()));
    let send = ApplySend {
        operations,
        keys,
        transport: bound.transport,
        client: bound.client,
        reports: bound.reports,
        clock: bound.clock,
        lifecycle: bound.lifecycle,
        generation: bound.scope_generation,
        deadline,
    };
    send.dispatch(ready.call).await
}
