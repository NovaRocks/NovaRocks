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

//! Original operation sink and acknowledgement intake.

use super::*;

#[derive(Debug)]
pub(super) struct TaskAckIntakeInner {
    pub(super) queue: Mutex<Vec<TaskOperationIntakeEvent>>,
    pub(super) wake: Arc<dyn StatusIntakeWake>,
}

/// Transport facts and receipts share one local order before reaching the
/// serial Participation owner. An acknowledgement cannot overtake its send fact.
#[derive(Debug)]
pub(crate) enum TaskOperationIntakeEvent {
    EstablishSendStarted {
        operation_id: TaskOperationId,
        participation: ParticipationRef,
    },
    Acknowledgement(Box<OperationAcknowledgement>),
}

/// The only handle the send path holds.
///
/// It can enqueue transport facts and settled acknowledgements and wake the
/// runner. It has no mutable Participation owner, task, stage, or lease; every fact
/// is interpreted on the serial runner.
#[derive(Clone, Debug)]
pub(crate) struct TaskAckIntakeHandle {
    pub(super) inner: Arc<TaskAckIntakeInner>,
}

impl TaskAckIntakeHandle {
    /// Enqueues one settled acknowledgement and wakes the runner.
    ///
    /// This queue is deliberately not capacity-bounded. Each ACK corresponds
    /// to a dispatch permit, and each Establish adds at most one send fact per
    /// exact transport attempt. Dropping either can stall a live owner.
    pub(crate) fn publish(&self, ack: OperationAcknowledgement) {
        self.inner
            .queue
            .lock()
            .expect("task acknowledgement queue")
            .push(TaskOperationIntakeEvent::Acknowledgement(Box::new(ack)));
        self.inner.wake.wake();
    }

    pub(crate) fn publish_establish_send_started(
        &self,
        operation_id: TaskOperationId,
        participation: ParticipationRef,
    ) {
        self.inner
            .queue
            .lock()
            .expect("task acknowledgement queue")
            .push(TaskOperationIntakeEvent::EstablishSendStarted {
                operation_id,
                participation,
            });
        self.inner.wake.wake();
    }
}

impl RpcTransportReadyWake for TaskAckIntakeHandle {
    fn wake(&self) {
        self.inner.wake.wake();
    }
}

/// The runner side of the acknowledgement intake.
#[derive(Debug)]
pub(crate) struct TaskAckIntake {
    pub(super) inner: Arc<TaskAckIntakeInner>,
}

impl TaskAckIntake {
    pub(crate) fn new(wake: Arc<dyn StatusIntakeWake>) -> Self {
        Self {
            inner: Arc::new(TaskAckIntakeInner {
                queue: Mutex::new(Vec::new()),
                wake,
            }),
        }
    }

    pub(crate) fn handle(&self) -> TaskAckIntakeHandle {
        TaskAckIntakeHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    pub(crate) fn queued(&self) -> usize {
        self.inner
            .queue
            .lock()
            .expect("task acknowledgement queue")
            .iter()
            .filter(|event| matches!(event, TaskOperationIntakeEvent::Acknowledgement(_)))
            .count()
    }

    /// Takes every transport fact in its local publication order.
    pub(crate) fn drain_events(&self) -> Vec<TaskOperationIntakeEvent> {
        std::mem::take(&mut *self.inner.queue.lock().expect("task acknowledgement queue"))
    }

    /// Test-only acknowledgement view of the intake.
    #[cfg(test)]
    pub(crate) fn drain(&self) -> Vec<OperationAcknowledgement> {
        self.drain_events()
            .into_iter()
            .filter_map(|event| match event {
                TaskOperationIntakeEvent::Acknowledgement(ack) => Some(*ack),
                TaskOperationIntakeEvent::EstablishSendStarted { .. } => None,
            })
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Transport classification
// ---------------------------------------------------------------------------

/// Classifies one unary RPC status by type.
///
/// Only a status that leaves the remote outcome genuinely unknown becomes a
/// transport-unknown dispatch result, the single category the protocol allows
/// the identical immutable request to be resent under.
/// Everything else is settled and fails closed, however transient its wording
/// looks: this never reads a status message.
/// One frozen backend process this attempt may address.
#[derive(Clone)]
pub(super) struct TaskBackendTarget {
    pub(super) client: Client,
}

/// Construction facts authored before any attempt operation can be sent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RpcTaskTransportCreationError {
    BudgetMismatch,
    NoBackends,
    DuplicateBackend { process: WorkerProcessId },
    Registration(crate::rpc::transport_supervisor::RpcTransportRegistrationError),
}

impl novarocks_execution_contract::failure::FailureProjection for RpcTaskTransportCreationError {
    fn failure_fact(&self) -> novarocks_execution_contract::failure::FailureFact {
        use novarocks_execution_contract::failure::{
            FailureClass, FailureFact, FailureReason, domain,
        };
        let code = match self {
            Self::BudgetMismatch => 101,
            Self::NoBackends => 102,
            Self::DuplicateBackend { .. } => 103,
            Self::Registration(error) => return error.failure_fact(),
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
impl RpcTaskTransportCreationError {
    pub(crate) fn safe_detail(&self) -> novarocks_execution_contract::SafeDetail {
        let message = match self {
            Self::BudgetMismatch => {
                "attempt task transport budget differs from the process supervisor"
            }
            Self::NoBackends => "task transport requires at least one frozen backend",
            Self::DuplicateBackend { .. } => "task transport repeats a backend process",
            Self::Registration(error) => return error.safe_detail(),
        };
        novarocks_execution_contract::SafeDetail::truncating(message)
    }
}
impl fmt::Display for RpcTaskTransportCreationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.safe_detail().as_str())
    }
}
impl std::error::Error for RpcTaskTransportCreationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Registration(error) => Some(error),
            _ => None,
        }
    }
}
impl From<crate::rpc::transport_supervisor::RpcTransportRegistrationError>
    for RpcTaskTransportCreationError
{
    fn from(error: crate::rpc::transport_supervisor::RpcTransportRegistrationError) -> Self {
        Self::Registration(error)
    }
}

pub(super) fn freeze_targets(
    backends: &[WorkerProcessDescriptor],
    data_runtime: &CoordinatorDataRuntime,
) -> Result<BTreeMap<WorkerProcessId, TaskBackendTarget>, RpcTaskTransportCreationError> {
    if backends.is_empty() {
        return Err(RpcTaskTransportCreationError::NoBackends);
    }
    let mut targets = BTreeMap::new();
    for descriptor in backends {
        let process_id = descriptor.process_id();
        let target = TaskBackendTarget {
            client: Client::for_backend(descriptor.clone(), data_runtime.clone()),
        };
        if targets.insert(process_id, target).is_some() {
            return Err(RpcTaskTransportCreationError::DuplicateBackend {
                process: process_id,
            });
        }
    }
    Ok(targets)
}

/// The RPC [`TaskOperationSink`].
///
/// The backend set is frozen at construction from one live snapshot, exactly
/// as the lifecycle transport freezes its participants. An operation addressed
/// to a process that is not in that set is not looked up elsewhere and not
/// retried: it fails the attempt, because a replaced process is a different
/// process.
#[cfg(test)]
pub(crate) struct RpcTaskOperationSink {
    pub(super) targets: BTreeMap<WorkerProcessId, TaskBackendTarget>,
    pub(super) transport: TransportBudget,
    pub(super) acks: TaskAckIntakeHandle,
    pub(super) data_runtime: CoordinatorDataRuntime,
    pub(super) supervisor: crate::rpc::transport_supervisor::RpcTransportSupervisor,
    pub(super) proposal_wait: proposal_wait::OriginalProposalWait,
    pub(super) transport_waiter: std::mem::ManuallyDrop<RpcTransportWaiter>,
    pub(super) authority: novarocks_workload_control::joint_admission::RpcAsyncActionAuthority,
}

// The original registration position cannot be returned while its shared
// notification F is still registered. No preparation owns an alias to this F.
#[cfg(test)]
impl Drop for RpcTaskOperationSink {
    fn drop(&mut self) {
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.proposal_wait.retire()));
        // SAFETY: this Drop is the only release/take author. ManuallyDrop
        // prevents field cleanup from releasing the registration on unwind.
        match result {
            Ok(()) => unsafe { std::mem::ManuallyDrop::drop(&mut self.transport_waiter) },
            Err(cause) => {
                let lease = unsafe { std::mem::ManuallyDrop::take(&mut self.transport_waiter) };
                std::panic::resume_unwind(Box::new(proposal_wait::OriginalWaitExitFailure::new(
                    cause, lease,
                )));
            }
        }
    }
}

#[cfg(test)]
impl fmt::Debug for RpcTaskOperationSink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RpcTaskOperationSink")
            .field("backends", &self.targets.len())
            .finish()
    }
}

#[cfg(test)]
impl RpcTaskOperationSink {
    pub(crate) fn new(
        backends: &[WorkerProcessDescriptor],
        transport: TransportBudget,
        acks: TaskAckIntakeHandle,
        data_runtime: CoordinatorDataRuntime,
        authority: novarocks_workload_control::joint_admission::RpcAsyncActionAuthority,
    ) -> Result<Self, RpcTaskTransportCreationError> {
        let supervisor = data_runtime.task_transport_supervisor().clone();
        if !supervisor.accepts_transport_budget(transport) {
            return Err(RpcTaskTransportCreationError::BudgetMismatch);
        }
        let transport_waiter = supervisor.register_waiter(Arc::new(acks.clone()))?;
        Ok(Self {
            targets: freeze_targets(backends, &data_runtime)?,
            transport,
            acks,
            data_runtime,
            supervisor,
            proposal_wait: proposal_wait::OriginalProposalWait::default(),
            transport_waiter: std::mem::ManuallyDrop::new(transport_waiter),
            authority,
        })
    }

    /// Settles one operation locally, without a wire round trip.
    pub(super) fn settle_locally(
        &self,
        operation_id: TaskOperationId,
        kind: OperationKind,
        lease_renewal: bool,
        outcome: OperationOutcome,
    ) {
        observe_dispatch_result(
            kind,
            lease_renewal,
            OperationDispatchResult::NonWorkerRejected,
        );
        self.acks.publish(OperationAcknowledgement::local_refusal(
            operation_id,
            kind,
            crate::task_execution::error::local_protocol_refusal(kind, outcome),
        ));
    }

    pub(super) fn settle_batch_locally(
        &self,
        batch: &DispatchBatch,
        outcome: OperationOutcome,
        reason: &str,
    ) {
        observe_refusal(reason, batch.operations().len());
        for intent in batch.operations() {
            self.settle_locally(
                intent.operation_id(),
                intent.kind(),
                is_lease_renewal(intent),
                outcome,
            );
        }
    }
}

#[cfg(test)]
impl TaskOperationSink for RpcTaskOperationSink {
    fn try_reserve_queue(
        &self,
        request: crate::task_execution::intent::TaskOperationQueueRequest,
        preparation: &mut crate::task_execution::intent::TaskOperationQueuePreparation,
    ) -> TaskOperationQueueAdmission {
        let sizing = (|| -> Result<(), novarocks_workload_control::WorkError> {
            use novarocks_workload_control::WorkError;
            let bytes = request.encoded_bytes().map_err(|error| match error {
                novarocks_task_codec::operation::wire_size::WireSizeError::Overflow => {
                    WorkError::ArithmeticOverflow
                }
                novarocks_task_codec::operation::wire_size::WireSizeError::NotCodecProduced => {
                    WorkError::Conflict
                }
            })?;
            let method = apply_method(request.requires_control_progress());
            let limit = crate::rpc::transport::apply_operations_max_bytes(
                self.transport.message_limits(),
                method,
            )
            .ok_or(WorkError::InvalidConfig("Apply request limit"))?;
            if bytes > limit {
                return Err(WorkError::Capacity("RPC operation message length"));
            }
            let windows =
                crate::task_execution::intent::RequestWindows::for_transport(self.transport)
                    .map_err(|_| WorkError::InvalidConfig("Request windows"))?;
            if request.queued_bytes()
                > windows.empty_queue_capacity(request.requires_control_progress())
            {
                return Err(WorkError::Capacity("RPC operation empty queue window"));
            }
            Ok(())
        })();
        if let Err(error) = sizing {
            return TaskOperationQueueAdmission::Rejected(error);
        }
        let result = self.reserve_paid_queue_in(request, preparation);
        if matches!(
            &result,
            TaskOperationQueueAdmission::Rejected(novarocks_workload_control::WorkError::Conflict)
        ) {
            tracing::warn!("RPC queued input source reported conflicting work facts");
        }
        result
    }

    fn try_submit(&self, mut batch: DispatchBatch) -> TaskOperationSubmit {
        let backend = batch.backend();
        let Some(target) = self.targets.get(&backend) else {
            // The batch addresses a process this attempt never froze, so no
            // endpoint could legally answer it.
            self.settle_batch_locally(
                &batch,
                OperationOutcome::IdentityMismatch,
                REFUSAL_UNKNOWN_BACKEND,
            );
            drop(batch.commit_queue_permits());
            return TaskOperationSubmit::Accepted;
        };
        if let Some(intent) = batch
            .operations()
            .iter()
            .find(|intent| intent.worker_process_id() != backend)
        {
            // One misaddressed item poisons the whole batch: the request is
            // per-backend, so an item for another process would be applied by
            // the wrong owner if it travelled with the rest.
            tracing::warn!(
                batch_backend = %backend,
                item_backend = %intent.worker_process_id(),
                "task operation batch mixes backend processes"
            );
            self.settle_batch_locally(
                &batch,
                OperationOutcome::IdentityMismatch,
                REFUSAL_PROCESS_MISMATCH,
            );
            drop(batch.commit_queue_permits());
            return TaskOperationSubmit::Accepted;
        }
        let input = match action_input::RpcApplyInputPlan::from_operations(
            batch.operations(),
            self.transport,
        ) {
            Ok(input) => input,
            Err(detail) => {
                tracing::warn!(detail, "Apply input exceeds its original batch bound");
                self.settle_batch_locally(
                    &batch,
                    OperationOutcome::ResourceExhausted,
                    REFUSAL_OVER_BUDGET,
                );
                drop(batch.commit_queue_permits());
                return TaskOperationSubmit::Accepted;
            }
        };
        let encoding_plan =
            match joint_action::original_run_encoding(batch.operations(), self.transport) {
                Ok(plan) => plan,
                Err(error) => return TaskOperationSubmit::AdmissionFailed { batch, error },
            };
        let target = target.clone();
        let joint_action = match self.admit_original_batch(&mut batch, &target.client) {
            Ok(Some(action)) => action,
            Ok(None) => return TaskOperationSubmit::Backpressured(batch),
            Err(joint_action::RpcAdmissionFailure::Governance(error)) => {
                if matches!(&error, novarocks_workload_control::WorkError::Conflict) {
                    tracing::warn!("Action source reported conflicting work facts");
                }
                return TaskOperationSubmit::AdmissionFailed { batch, error };
            }
            Err(joint_action::RpcAdmissionFailure::Unsent(reason)) => {
                return TaskOperationSubmit::Rejected { batch, reason };
            }
        };
        let joint_action::AcceptedBackendAction {
            slot: original_slot,
            publisher,
            notifications,
        } = joint_action;
        let mut operations = Vec::with_capacity(input.items());
        let mut sent = Vec::with_capacity(input.items());
        let mut unencodable = Vec::with_capacity(input.items());
        for intent in batch.operations() {
            let encoded = encode_operation(intent);
            match encoded {
                Ok(operation) => {
                    operations.push((is_small_control(intent), operation));
                    sent.push(SentOperation {
                        operation_id: intent.operation_id(),
                        kind: intent.kind(),
                        establish_participation: match intent {
                            OperationIntent::EstablishParticipation(request) => {
                                Some(request.participation())
                            }
                            _ => None,
                        },
                        lease_renewal: is_lease_renewal(intent),
                        address: AckAddress::of(intent),
                    });
                }
                Err(detail) => {
                    // Do not settle this item until the sendable part of the
                    // batch has passed process admission. On backpressure the
                    // dispatcher must receive the whole exact batch back.
                    unencodable.push((
                        intent.operation_id(),
                        intent.kind(),
                        is_lease_renewal(intent),
                        detail,
                    ));
                }
            }
        }
        if operations.is_empty() {
            settle_unencodable(self, unencodable);
            drop(original_slot);
            drop(batch.commit_queue_permits());
            return TaskOperationSubmit::Accepted;
        }

        let items = operations.len();
        // The receiver applies the same bound. Applying it here as well turns
        // an oversized batch into a local failure with an exact cause, instead
        // of a round trip rejected after crossing the wire and consuming the
        // operations' own deadlines.
        let requests = match encode_method_batches(operations, self.transport) {
            Ok(requests) => requests,
            Err(error) => {
                tracing::warn!(
                    items,
                    detail = %error,
                    "task operation batch exceeds its transport budget"
                );
                observe_refusal(REFUSAL_OVER_BUDGET, sent.len());
                for item in sent {
                    self.settle_locally(
                        item.operation_id,
                        item.kind,
                        item.lease_renewal,
                        OperationOutcome::ResourceExhausted,
                    );
                }
                settle_unencodable(self, unencodable);
                drop(original_slot);
                drop(batch.commit_queue_permits());
                return TaskOperationSubmit::Accepted;
            }
        };
        let encoded_bytes: usize = requests.iter().map(EncodedMethodBatch::encoded_len).sum();
        // A dispatcher batch is one exact method/deadline run. Recheck the
        // borrowed invoice before Tonic can allocate its encoding buffer;
        // malformed codec facts cannot turn an underestimated size into growth.
        if requests.len() != 1
            || novarocks_native_adapter::rpc_codec::UnaryEncodingPlan::for_original_operation(
                encoded_bytes,
            ) != Some(encoding_plan)
        {
            return TaskOperationSubmit::AdmissionFailed {
                batch,
                error: novarocks_workload_control::WorkError::Conflict,
            };
        }
        original_slot
            .shrink_encoding(encoded_bytes)
            .expect("original paid encoding source remains installed");
        settle_unencodable(self, unencodable);
        observe_batch(batch.lane(), items, encoded_bytes);
        let batch_requires_control = batch.operations()[0].requires_control_progress();
        let queue_permits = batch.commit_queue_permits();
        // All method runs inherit the same submit-time origin. A later run
        // cannot gain another full max-wait after earlier runs consumed time.
        let submitted_at = tokio::time::Instant::now();

        let client = target.client.clone();
        let acks = self.acks.clone();
        // A submission never blocks on a round trip: the batch leaves on the
        // role's runtime and its receipts come back through the intake, which
        // is what lets the coordinator keep one serial runner.
        let action_tail = publisher
            .protocol_tail()
            .expect("installed original Action tail");
        let mut physical = original_slot
            .take_rpc_physical()
            .expect("original physical source transfers once to final commit");
        let encoding_permit = physical
            .encoding
            .take()
            .expect("same original encoding reservation");
        let response_max = client
            .method_message_limits(apply_method(batch_requires_control))
            .1;
        let send = ApplySend {
            client,
            receipts: AcceptedOperationReceipts::new_canonical(acks, sent, publisher),
            physical: physical.call.take(),
            action_tail: Some(action_tail),
            reply_plan:
                novarocks_task_codec::resource_preflight::OperationReplyDecodePlan::for_response(
                    items,
                    response_max,
                )
                .expect("the same original reply layout was registered before admission"),
        };
        let reservations = ApplyReservations::new(queue_permits, encoding_permit);
        // The pure async constructor does not poll user code. Once committed,
        // this SAME slot owns F, its receipts and both original reservations,
        // including close races. Accepted reports ownership, not wire success.
        match original_slot.commit(reservations, apply_operations(send, requests, submitted_at)) {
            OriginalDisposition::Started => {}
            OriginalDisposition::ClosedAndRetiring => {
                tracing::debug!("Apply original retired after role close")
            }
            OriginalDisposition::SpawnUnjoinable => {
                tracing::error!("Apply spawn unwound without an original join handle")
            }
        }
        // The same original slot now owns the actual F and its physical
        // source. A callback unwind cannot drop the only accepted authority.
        for notification in notifications {
            notification.notify()
        }
        TaskOperationSubmit::Accepted
    }
}

#[cfg(test)]
pub(super) fn supervisor_lane(batch: &DispatchBatch) -> RpcTransportLane {
    if batch
        .operations()
        .iter()
        .any(OperationIntent::requires_control_progress)
    {
        RpcTransportLane::Control
    } else {
        RpcTransportLane::Ordinary
    }
}

#[cfg(test)]
pub(super) fn settle_unencodable(
    sink: &RpcTaskOperationSink,
    items: Vec<(TaskOperationId, OperationKind, bool, String)>,
) {
    for (operation_id, kind, lease_renewal, detail) in items {
        tracing::warn!(
            kind = kind.as_str(),
            detail,
            "task operation cannot be encoded"
        );
        observe_refusal(REFUSAL_UNENCODABLE, 1);
        sink.settle_locally(
            operation_id,
            kind,
            lease_renewal,
            OperationOutcome::InvalidStateOrRequest,
        );
    }
}
