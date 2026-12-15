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
    capacity::{EncodingCustody, QueueCustody},
    prepare::PrepareSend,
    send_binding::ResolvedBatch,
    send_reports::SendReports,
    settlement::{AcceptedReceipts, PendingReceipt},
    source_ports::{BodyOutcome, TransportLeg},
};
use crate::{
    rpc::{
        apply_send_owner::ApplySendPort,
        task_transport::wire::{self, AckAddress, SentOperation},
        transport::Client,
        transport_capacity::RpcTransportCapacity,
    },
    task_execution::{
        host::custody::TransportJoinRegistration, host::failure_lifecycle::LifecycleStarts,
        intent::OperationAcknowledgement,
    },
};
use novarocks_control_runtime::{
    exit_work::{GatedOutcome, GatedWork, run_future},
    transaction::{RuntimeLedger, ScopeHandle},
};
use novarocks_control_runtime_core::identity::Generation;
use novarocks_coordination_types::MonotonicClock;
use novarocks_execution_types::OperationOutcome;
use novarocks_workload_control::joint_admission::{RpcAsyncActionAuthority, RpcAsyncActionQuote};
use std::{any::Any, sync::Arc};

/// Constructed only by the same admitted Source. Resolved operations borrow
/// its canonical original allocations, and queue holds the same split quota.
/// original_quote describes this actual factory/layout plus complete original
/// request/reply backing; it is not inferred from encoded byte estimates.
pub(crate) struct BoundSend {
    pub(crate) backend: novarocks_cluster_types::WorkerProcessId,
    pub(crate) scope_generation: Generation,
    pub(crate) ledger: RuntimeLedger,
    pub(crate) scope: ScopeHandle,
    pub(crate) layout: RpcTransportCapacity,
    pub(crate) transport: novarocks_rpc_codec::TransportBudget,
    pub(crate) queue: QueueCustody,
    pub(crate) resolved: ResolvedBatch,
    pub(crate) authority: RpcAsyncActionAuthority,
    pub(crate) original_quote: RpcAsyncActionQuote,
    pub(crate) encoding: novarocks_native_adapter::rpc_codec::UnaryEncodingPlan,
    pub(crate) client: Client,
    pub(crate) apply: ApplySendPort,
    pub(super) reports: SendReports,
    pub(crate) clock: Arc<dyn MonotonicClock>,
    pub(crate) lifecycle: Option<LifecycleStarts>,
    pub(super) deadline: Option<tokio::time::Instant>,
    pub(crate) original_captures: Box<dyn Any + Send>,
}
pub(crate) struct SendJob {
    pub(crate) leg: TransportLeg,
    pub(crate) registration: TransportJoinRegistration,
    pub(crate) bound: Box<BoundSend>,
}

/// The active operation owns the request, response and actual transport exit.
/// Only ordinary work has a queue window, encoding grant and Apply row.
pub(crate) struct ControlSend {
    pub(super) operations: Vec<crate::task_execution::intent::OperationIntent>,
    pub(super) keys: Arc<[super::queue_input::SendKey]>,
    pub(super) transport: novarocks_rpc_codec::TransportBudget,
    pub(super) client: Client,
    pub(super) reports: SendReports,
    pub(super) clock: Arc<dyn MonotonicClock>,
    pub(super) lifecycle: Option<LifecycleStarts>,
    pub(super) generation: Generation,
    pub(super) deadline: tokio::time::Instant,
}
enum ControlFailure {
    Encoding(String),
    Channel(crate::rpc::transport::ChannelAcquisitionError),
}
impl ControlSend {
    pub(super) async fn run(self, leg: TransportLeg) {
        let TransportLeg {
            exit,
            handoff,
            panic,
            result,
        } = leg;
        let generation = self.generation;
        let running = GatedWork::new(exit, (), handoff, panic).run(
            generation,
            self.prepare(),
            |(), (send, ready)| send.dispatch(ready),
        );
        result.body_finished(match running.await {
            Ok(GatedOutcome::Completed(outcome)) => outcome,
            Ok(GatedOutcome::NotStarted(reason)) => BodyOutcome::Unused(reason),
            Err(error) => BodyOutcome::RawFailure(Box::new(error)),
        });
    }

    async fn prepare(
        self,
    ) -> (
        Self,
        Result<
            (
                wire::EncodedMethodRequest,
                crate::rpc::task_transport::RpcCallSource,
            ),
            ControlFailure,
        >,
    ) {
        let prepared = async {
            let encoded = self
                .operations
                .iter()
                .map(|intent| wire::encode_operation(intent).map(|operation| (true, operation)))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| ControlFailure::Encoding(error.to_string()))?;
            let mut requests = wire::encode_method_batches(encoded, self.transport)
                .map_err(|error| ControlFailure::Encoding(error.to_string()))?;
            if requests.len() != 1
                || requests[0].request.response_max_bytes()
                    != self
                        .client
                        .method_message_limits(wire::apply_method(true))
                        .1 as u64
            {
                return Err(ControlFailure::Encoding(
                    "control batch does not match its frozen method".into(),
                ));
            }
            let request = requests.pop().expect("same control method run");
            let (call, acquired) = self
                .client
                .ready_call(self.operations[0].method(), self.deadline)
                .await
                .map_err(ControlFailure::Channel)?;
            Ok((
                request.request,
                crate::rpc::task_transport::RpcCallSource::Warm { call, acquired },
            ))
        }
        .await;
        (self, prepared)
    }

    async fn dispatch(
        self,
        ready: Result<
            (
                wire::EncodedMethodRequest,
                crate::rpc::task_transport::RpcCallSource,
            ),
            ControlFailure,
        >,
    ) -> BodyOutcome {
        let pending = self
            .operations
            .iter()
            .zip(self.keys.iter())
            .map(|(intent, key)| PendingReceipt {
                key: *key,
                sent: sent(intent),
            })
            .collect::<Vec<_>>();
        let (request, call) = match ready {
            Ok(ready) => ready,
            Err(ControlFailure::Encoding(detail)) => {
                tracing::warn!(%detail,"control operation cannot be encoded");
                for item in pending {
                    local_refusal(&self.reports, item, OperationOutcome::InvalidStateOrRequest);
                }
                return BodyOutcome::ReceiptsRecorded;
            }
            Err(ControlFailure::Channel(error)) => {
                let mut receipts = AcceptedReceipts::control(pending, self.reports);
                receipts.uniform(super::execute::classify_channel_error(&error));
                return BodyOutcome::ReceiptsRecorded;
            }
        };
        let mut receipts = AcceptedReceipts::control(pending, self.reports);
        if let Err(dispatch) = super::execute::send_operations_in(
            &self.client,
            request,
            self.deadline,
            &mut receipts,
            self.clock.as_ref(),
            self.lifecycle.as_ref(),
            &mut Some(call),
            &mut None,
            None,
        )
        .await
        {
            receipts.uniform(dispatch);
        }
        BodyOutcome::ReceiptsRecorded
    }
}
struct Captures {
    operations: Vec<crate::task_execution::intent::OperationIntent>,
    keys: Arc<[super::queue_input::SendKey]>,
    queue: QueueCustody,
    transport: novarocks_rpc_codec::TransportBudget,
    client: Client,
    reports: SendReports,
    clock: Arc<dyn MonotonicClock>,
    lifecycle: Option<LifecycleStarts>,
    deadline: Option<tokio::time::Instant>,
    _original: Box<dyn Any + Send>,
    panic: novarocks_control_runtime::exit_work::PanicSink,
}
fn sent(intent: &crate::task_execution::intent::OperationIntent) -> SentOperation {
    SentOperation {
        operation_id: intent.operation_id(),
        kind: intent.kind(),
        address: AckAddress::of(intent),
        lease_renewal: crate::rpc::task_transport::wire::is_lease_renewal(intent),
        establish_participation: match intent {
            crate::task_execution::intent::OperationIntent::EstablishParticipation(value) => {
                Some(value.participation())
            }
            _ => None,
        },
    }
}
fn local_refusal(reports: &SendReports, item: PendingReceipt, outcome: OperationOutcome) {
    reports.record_ack(
        item.key,
        OperationAcknowledgement::local_refusal(
            item.sent.operation_id,
            item.sent.kind,
            crate::task_execution::error::local_protocol_refusal(item.sent.kind, outcome),
        ),
    );
}
/// The factory itself is used for layout quotation, without constructing a
/// dummy F/request/capture. P10a adds its exact carrier input/return layouts.
pub(crate) fn future_layout() -> std::alloc::Layout {
    fn of<F: std::future::Future<Output = ()>>(_factory: fn(SendJob) -> F) -> std::alloc::Layout {
        std::alloc::Layout::new::<F>()
    }
    of(run)
}
pub(crate) fn run(job: SendJob) -> impl std::future::Future<Output = ()> {
    let SendJob {
        leg,
        registration,
        bound,
    } = job;
    let TransportLeg {
        exit,
        handoff,
        panic,
        result,
    } = leg;
    let BoundSend {
        backend,
        scope_generation,
        ledger,
        scope,
        layout,
        transport,
        queue,
        resolved,
        authority,
        original_quote,
        encoding,
        client,
        apply,
        reports,
        clock,
        lifecycle,
        deadline,
        original_captures,
    } = *bound;

    let first = resolved
        .operations
        .first()
        .expect("Source binds a nonempty exact original batch");
    let method = first.method();
    let request_end = tokio::time::Instant::now() + first.backend_run_key().1;
    let deadline = Some(deadline.map_or(request_end, |limit| limit.min(request_end)));
    assert_eq!(resolved.operations.len(), resolved.queued_inputs.len());
    assert_eq!(resolved.operations.len(), resolved.keys.len());
    let parent = queue.parent_reservation();
    assert!(queue.matches_send(&registration, &resolved.keys));
    let client_for_pre = client.clone();
    let pre = prepare_input(PreparationInput {
        #[cfg(novarocks_dev_controls)]
        create: resolved.operations.iter().find_map(|intent| match intent {
            crate::task_execution::intent::OperationIntent::CreateTask(request) => {
                Some((request.identity(), intent.operation_id()))
            }
            _ => None,
        }),
        authority,
        original_quote,
        ledger,
        scope,
        parent,
        scope_generation,
        layout,
        backend,
        encoding_bytes: encoding.protobuf_bytes(),
        method,
        client: client_for_pre,
        apply,
        inputs: resolved.queued_inputs,
        registration,
        keys: resolved.keys.clone(),
        deadline,
    });
    let captures = Captures {
        operations: resolved.operations,
        keys: resolved.keys,
        queue,
        transport,
        client,
        reports: reports.clone(),
        clock: clock.clone(),
        lifecycle,
        deadline,
        _original: original_captures,
        panic: panic.clone(),
    };
    let body: fn(
        Captures,
        Result<super::prepare::ReadyAction, super::prepare::PreparationFailure>,
    ) -> _ = execute_prepared;
    let running = GatedWork::new(exit, captures, handoff, panic).run(scope_generation, pre, body);
    async move {
        let outcome = match running.await {
            Ok(GatedOutcome::Completed(outcome)) => outcome,
            Ok(GatedOutcome::NotStarted(reason)) => BodyOutcome::Unused(reason),
            Err(error) => BodyOutcome::RawFailure(Box::new(error)),
        };
        // This moves the original job leg; it does NOT publish ActualExit or refund.
        // Source waits its actual unique Join and Backend physical-return boundary.
        result.body_finished(outcome);
    }
}

async fn encode_and_send(
    mut captures: Captures,
    mut ready: super::prepare::ReadyAction,
    mut encoding: EncodingCustody,
) -> BodyOutcome {
    let mut operations = Vec::with_capacity(captures.operations.len());
    let mut pending = Vec::with_capacity(captures.operations.len());
    for (intent, key) in captures.operations.iter().zip(captures.keys.iter()) {
        let item = PendingReceipt {
            key: *key,
            sent: sent(intent),
        };
        match wire::encode_operation(intent) {
            Ok(operation) => {
                operations.push((
                    intent.method()
                        == novarocks_rpc_codec::rpc::RpcMethod::ApplyTaskControlOperations,
                    operation,
                ));
                pending.push(item);
            }
            Err(detail) => {
                tracing::warn!(detail=%detail, kind=intent.kind().as_str(), "task operation cannot be encoded");
                local_refusal(
                    &captures.reports,
                    item,
                    OperationOutcome::InvalidStateOrRequest,
                );
            }
        }
    }
    if operations.is_empty() {
        return BodyOutcome::ReceiptsRecorded;
    }
    let mut requests = match wire::encode_method_batches(operations, captures.transport) {
        Ok(requests) => requests,
        Err(error) => {
            for item in pending {
                local_refusal(&captures.reports, item, OperationOutcome::ResourceExhausted);
            }
            return BodyOutcome::RawFailure(Box::new(error));
        }
    };
    if requests.len() != 1 {
        for item in pending {
            local_refusal(
                &captures.reports,
                item,
                OperationOutcome::InvalidStateOrRequest,
            );
        }
        return BodyOutcome::LocalFailure(novarocks_workload_control::WorkError::Conflict);
    }
    let request = requests.pop().expect("one same-method original run");
    let control = matches!(&request.request, wire::EncodedMethodRequest::Control(_));
    let method = wire::apply_method(control);
    let response_max = captures.client.method_message_limits(method).1;
    if request.request.response_max_bytes() != response_max as u64 {
        for item in pending {
            local_refusal(
                &captures.reports,
                item,
                OperationOutcome::InvalidStateOrRequest,
            );
        }
        return BodyOutcome::LocalFailure(novarocks_workload_control::WorkError::Conflict);
    }
    let actual = match &request.request {
        wire::EncodedMethodRequest::Ordinary(value) => prost::Message::encoded_len(value),
        wire::EncodedMethodRequest::Control(value) => prost::Message::encoded_len(value),
    };
    if let Err(error) = encoding.shrink_to(actual) {
        for item in pending {
            local_refusal(&captures.reports, item, OperationOutcome::ResourceExhausted);
        }
        return BodyOutcome::RawFailure(Box::new(error));
    }
    if let Err(error) = captures.queue.mark_in_flight() {
        for item in pending {
            local_refusal(&captures.reports, item, OperationOutcome::ResourceExhausted);
        }
        return BodyOutcome::RawFailure(Box::new(error));
    }
    let expires = tokio::time::Instant::now() + request.deadline;
    let expires = captures
        .deadline
        .map_or(expires, |limit| expires.min(limit));
    let publisher = ready
        .publisher
        .take()
        .expect("same accepted original reply publisher");
    let mut action_tail = Some(
        publisher
            .protocol_tail()
            .expect("same accepted original action source"),
    );
    let mut receipts = AcceptedReceipts::new(pending, publisher, captures.reports.clone());
    if receipts.dispatch_rejected() {
        receipts
            .uniform(crate::task_execution::operation::OperationDispatchResult::NonWorkerRejected);
        return BodyOutcome::ReceiptsRecorded;
    }
    let original_count = match &request.request {
        wire::EncodedMethodRequest::Ordinary(value) => value.operations.len(),
        wire::EncodedMethodRequest::Control(value) => value.operations.len(),
    };
    let reply_plan =
        novarocks_rpc_codec::resource_preflight::OperationReplyDecodePlan::for_response(
            original_count,
            response_max,
        )
        .expect("the same original reply layout was registered before admission");
    let result = super::execute::send_operations_in(
        &captures.client,
        request.request,
        expires,
        &mut receipts,
        captures.clock.as_ref(),
        captures.lifecycle.as_ref(),
        &mut ready.call,
        &mut action_tail,
        Some(reply_plan),
    )
    .await;
    if let Err(dispatch) = result {
        receipts.uniform(dispatch);
    }
    BodyOutcome::ReceiptsRecorded
}

struct PreparationInput {
    #[cfg(novarocks_dev_controls)]
    create: Option<(
        novarocks_execution_types::TaskIdentity,
        novarocks_execution_types::TaskOperationId,
    )>,
    authority: RpcAsyncActionAuthority,
    original_quote: RpcAsyncActionQuote,
    ledger: RuntimeLedger,
    scope: ScopeHandle,
    parent: novarocks_control_runtime_core::identity::ReservationId,
    scope_generation: Generation,
    layout: RpcTransportCapacity,
    backend: novarocks_cluster_types::WorkerProcessId,
    encoding_bytes: usize,
    method: novarocks_rpc_codec::rpc::RpcMethod,
    client: Client,
    apply: ApplySendPort,
    inputs: Vec<super::queue_input::SendInputLoan>,
    registration: TransportJoinRegistration,
    keys: Arc<[super::queue_input::SendKey]>,
    deadline: Option<tokio::time::Instant>,
}
async fn prepare_input(
    input: PreparationInput,
) -> Result<super::prepare::ReadyAction, super::prepare::PreparationFailure> {
    assert!(
        input
            .inputs
            .iter()
            .zip(input.keys.iter())
            .enumerate()
            .all(|(index, (loan, key))| loan.matches_send(&input.registration, index, *key)),
        "original send owns every exact loan"
    );
    #[cfg(novarocks_dev_controls)]
    if let Some((identity, operation)) = input.create
        && let Some(control) = input.client.control_rpc()
        && control.refuse_create(identity, operation)
    {
        return Err(super::prepare::PreparationFailure::WorkloadAdmission(
            novarocks_workload_control::WorkError::RpcAdmissionConflict,
        ));
    }
    let client = input.client.clone();
    let mut ready = match PrepareSend::new(
        &input.authority,
        input.original_quote,
        input.ledger,
        input.scope,
        input.parent,
        input.scope_generation,
        input.layout,
        input.backend,
        input.encoding_bytes,
        input.method,
        input.client,
        input.apply,
        input.inputs,
        input.registration,
    ) {
        Ok(preparation) => match input.deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, preparation)
                .await
                .map_err(|_| {
                    super::prepare::PreparationFailure::Governance(
                        novarocks_workload_control::WorkError::CapacityWaitTimeout,
                    )
                })?,
            None => preparation.await,
        },
        Err(error) => Err(error),
    }?;
    let deadline = input
        .deadline
        .expect("deadline fixed before selecting a channel");
    let channel = ready.call.take().expect("selected physical channel");
    ready.call = Some(
        super::execute::ready_source(&client, input.method, deadline, channel)
            .await
            .map_err(super::prepare::PreparationFailure::Channel)?,
    );
    // The dispatch author records any refusal on the same original backing.
    let _ = ready
        .publisher
        .as_ref()
        .expect("ordinary publisher")
        .freeze_dispatch(deadline)
        .await;
    Ok(ready)
}
async fn execute_prepared(
    captures: Captures,
    prepared: Result<super::prepare::ReadyAction, super::prepare::PreparationFailure>,
) -> BodyOutcome {
    let mut ready = match prepared {
        Ok(ready) => ready,
        Err(error) => {
            return captures.reports.preparation_failed(
                &captures.operations,
                &captures.keys,
                error,
            );
        }
    };
    let guard = match ready.row.take_encoding() {
        Ok(guard) => guard,
        Err(error) => return BodyOutcome::LocalFailure(error),
    };
    let encoding_job = match ready.bind_encoding(guard) {
        Ok(job) => job,
        Err(error) => return BodyOutcome::RawFailure(Box::new(error)),
    };
    let encoding = EncodingCustody::new(encoding_job.window, encoding_job.returned);
    let panic = captures.panic.clone();
    let child = encode_and_send(captures, ready, encoding);
    match run_future(encoding_job.exit, child, panic).await {
        Ok(outcome) => outcome,
        Err(error) => BodyOutcome::RawFailure(Box::new(error)),
    }
}
/// The same function-pointer B is forced in run(), so the generic RAII tuple
/// and body layouts describe the production objects rather than another closure.
pub(crate) fn backing_layouts() -> [std::alloc::Layout; 5] {
    fn gated<P, F>(
        _: fn(PreparationInput) -> P,
        body: fn(Captures, P::Output) -> F,
    ) -> [std::alloc::Layout; 4]
    where
        P: std::future::Future,
        F: std::future::Future,
    {
        GatedWork::<Captures>::backing_layouts::<P, F>(body)
    }
    fn encoded<F: std::future::Future>(
        _: fn(Captures, super::prepare::ReadyAction, EncodingCustody) -> F,
    ) -> std::alloc::Layout {
        std::alloc::Layout::new::<F>()
    }
    let layouts = gated(prepare_input, execute_prepared);
    [
        layouts[0],
        layouts[1],
        layouts[2],
        layouts[3],
        encoded(encode_and_send),
    ]
}
