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

//! RPC mutation projection over the one actual Worker Node. Every reply
//! comes from its original admitted R; no later snapshot reconstructs an ACK.

use crate::{
    static_package_admission::StaticPackageAdmission,
    task_protocol::{TaskOperationBatchApplier, host_rejection_status},
};
use novarocks_execution_types::{
    OperationOutcome, ReleaseOutcome, TaskOperationId, operation::OperationResult,
};
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::{
    operation::{
        DecodedOperation, encode_abort_cause_field, encode_create_task_ack,
        encode_node_execution_ack, encode_receipt, encode_release_ack,
    },
    status::encode_task_status,
};
use novarocks_worker::{
    WorkerAbortDelivery, WorkerCancelOutcome, WorkerControlDelivery, WorkerControlReplyBody,
    WorkerCreateDelivery, WorkerCreateReply, WorkerIngressResponsibility, WorkerMonotonicInstant,
    WorkerNodeExecutionDelivery, WorkerNodeExecutionReplyBody, WorkerRequestError,
    WorkerRequestRefusal, WorkerRequestResult, WorkerTaskControl, WorkerTaskDelivery,
};
use std::{
    fmt,
    sync::{Arc, Mutex},
    time::Instant,
};
use tonic::Status;

type Ack = proto::task_operation_verdict::Ack;
type Receipt = proto::TaskOperationReceipt;

/// The same actual Node is shared with Root reads and observation adapters.
/// This object owns no alternate runtime, request index or recovery policy.
pub struct WorkerNodeTaskIngress {
    control: WorkerTaskControl,
    wait_caps: novarocks_execution_types::OperationWaitCaps,
    static_package_admission: Arc<StaticPackageAdmission>,
    node_execution_host:
        Arc<novarocks_worker_execution::worker_task_execution::WorkerNodeExecutionHost>,
    #[cfg(novarocks_dev_controls)]
    test_controls:
        std::sync::OnceLock<Arc<novarocks_worker_execution::test_controls::RpcTestControls>>,
    #[cfg(novarocks_dev_controls)]
    test_update_host: std::sync::OnceLock<Arc<dyn novarocks_worker::TaskExecutionHost>>,
    #[cfg(novarocks_dev_controls)]
    worker_drain_process: std::sync::OnceLock<novarocks_cluster_types::WorkerProcessId>,
}
impl WorkerNodeTaskIngress {
    pub fn new(
        control: WorkerTaskControl,
        wait_caps: novarocks_execution_types::OperationWaitCaps,
        static_package_admission: Arc<StaticPackageAdmission>,
        node_execution_host: Arc<
            novarocks_worker_execution::worker_task_execution::WorkerNodeExecutionHost,
        >,
    ) -> Arc<Self> {
        Arc::new(Self {
            control,
            wait_caps,
            static_package_admission,
            node_execution_host,
            #[cfg(novarocks_dev_controls)]
            test_controls: std::sync::OnceLock::new(),
            #[cfg(novarocks_dev_controls)]
            test_update_host: std::sync::OnceLock::new(),
            #[cfg(novarocks_dev_controls)]
            worker_drain_process: std::sync::OnceLock::new(),
        })
    }
    #[cfg(novarocks_dev_controls)]
    pub fn install_test_controls(
        &self,
        controls: Arc<novarocks_worker_execution::test_controls::RpcTestControls>,
        execution: Arc<dyn novarocks_worker::TaskExecutionHost>,
        worker_drain_process: Option<novarocks_cluster_types::WorkerProcessId>,
    ) -> Result<(), String> {
        if let Some(process) = worker_drain_process {
            self.worker_drain_process
                .set(process)
                .map_err(|_| "BE ingress drain observation was already installed")?;
        }
        self.test_update_host
            .set(execution)
            .map_err(|_| "RPC node ingress test update host was already installed")?;
        self.test_controls
            .set(controls)
            .map_err(|_| "RPC node ingress test controls were already installed".into())
    }
    fn deadline(&self, original: Instant) -> WorkerMonotonicInstant {
        // Preserve the one original ingress deadline when moving between the
        // RPC and Worker clocks. Never grant a fresh per-poll wait.
        self.control
            .now()
            .saturating_add(original.saturating_duration_since(Instant::now()))
    }
}

#[tonic::async_trait]
impl TaskOperationBatchApplier for WorkerNodeTaskIngress {
    fn validate_ingress_ownership(
        &self,
        ownership: Option<&Arc<crate::rpc_ingress::RpcIngressOwnership>>,
    ) -> Result<(), Status> {
        ownership.map(|_| ()).ok_or_else(|| {
            Status::failed_precondition(
                "the actual Worker operation requires original RPC ingress ownership",
            )
        })
    }

    async fn apply_task_operation(
        &self,
        operation: DecodedOperation,
        deadline: Instant,
        ownership: Option<Arc<crate::rpc_ingress::RpcIngressOwnership>>,
    ) -> Result<Receipt, Status> {
        let ownership = ownership.ok_or_else(|| {
            Status::failed_precondition(
                "the actual Worker operation requires original RPC ingress ownership",
            )
        })?;
        let identity = operation.envelope().operation_id();
        #[cfg(novarocks_dev_controls)]
        let original_deadline = deadline;
        let deadline = self.deadline(deadline);
        match operation {
            DecodedOperation::CreateTask(decoded) => {
                #[cfg(novarocks_dev_controls)]
                if let Some(controls) = self.test_controls.get() {
                    // This same RPC retains its admitted ingress and decoded
                    // input until the exact creation hold actually releases.
                    crate::task_protocol_fault::wait_for_restart_after_creation_header_async(
                        controls,
                        decoded.request().node_execution(),
                        original_deadline,
                    )
                    .await?;
                    crate::task_protocol_fault::create_task_before_worker_hold_async(
                        controls,
                        decoded.request().identity(),
                        decoded.descriptor().topology().outbound().len(),
                        original_deadline,
                    )
                    .await?;
                }
                #[cfg(novarocks_dev_controls)]
                if Instant::now() >= original_deadline {
                    return Ok(crate::task_protocol::refusal(
                        identity,
                        OperationOutcome::OperationTimedOut,
                    ));
                }
                let (request, input, retained) = decoded.into_parts_with_retained_bytes();
                #[cfg(novarocks_dev_controls)]
                let task_identity = request.identity();
                #[cfg(novarocks_dev_controls)]
                let input = if let Some(controls) = self.test_controls.get()
                    && let Some(claim) = controls
                        .claim_unused_create_hold(task_identity, identity)
                        .map_err(Status::failed_precondition)?
                {
                    let live = self
                        .control
                        .live_task_execution_control_for_test(task_identity)
                        .ok_or_else(|| {
                            Status::failed_precondition(
                                "disposal hold requires the original live Task",
                            )
                        })?;
                    crate::task_protocol_fault::observe_unused_create(input, live, claim)
                } else {
                    input
                };
                match self
                    .control
                    .create(
                        Arc::new(request),
                        input,
                        retained,
                        deadline,
                        WorkerIngressResponsibility::from_admitted(ownership),
                    )
                    .await
                {
                    Ok(original) => {
                        #[cfg(novarocks_dev_controls)]
                        let original_outcome = if let Some(controls) = self.test_controls.get() {
                            check_operation(identity, original.operation())?;
                            if let WorkerCreateReply::NodeExecution(
                                WorkerNodeExecutionReplyBody::Create { outcome, receipt },
                            ) = original.reply()
                            {
                                if receipt.identity() != task_identity {
                                    return Err(Status::internal(
                                        "original Create acknowledgement names another Task",
                                    ));
                                }
                                // Claim only after this original Task R carries
                                // the committed Worker ownership decision. The
                                // hook drops transport ACK, never admission or
                                // the later Installed/physical-exit facts.
                                crate::task_protocol_fault::create_task_ack_dropped(
                                    controls,
                                    task_identity,
                                    *outcome,
                                )?;
                                Some(*outcome)
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        let encoded = encode_create(identity, original)?;
                        #[cfg(novarocks_dev_controls)]
                        if let (Some(controls), Some(outcome)) =
                            (self.test_controls.get(), original_outcome)
                        {
                            let mut encoded = encoded;
                            // Forge only the wire answer after original ownership
                            // and exact operation/Task identity were verified.
                            // Identity goes first: rejection removes its ACK.
                            crate::task_protocol_fault::create_task_receipt_foreign_task(
                                controls,
                                task_identity,
                                outcome,
                                &mut encoded,
                            )?;
                            crate::task_protocol_fault::create_task_rejected_after_apply(
                                controls,
                                task_identity,
                                outcome,
                                &mut encoded,
                            )?;
                            return Ok(encoded);
                        }
                        Ok(encoded)
                    }
                    Err(error) => request_error(identity, error),
                }
            }
            DecodedOperation::UpdateNodeExecution(decoded) => {
                let request = decoded.as_neutral();
                #[cfg(novarocks_dev_controls)]
                let node_execution = request.node_execution();
                #[cfg(novarocks_dev_controls)]
                let mut claim = match self.test_controls.get() {
                    Some(controls) => controls
                        .claim_node_execution_owner_panic(
                            node_execution,
                            request.envelope().operation_id(),
                        )
                        .map_err(Status::failed_precondition)?,
                    None => None,
                };
                #[cfg(novarocks_dev_controls)]
                let deadline = claim.as_ref().map_or(deadline, |claim| {
                    deadline.min(self.deadline(claim.cancellation().deadline()))
                });
                #[cfg(not(novarocks_dev_controls))]
                let result = self
                    .control
                    .advance_node_execution_domain(
                        request,
                        deadline,
                        WorkerIngressResponsibility::from_admitted(ownership),
                    )
                    .await;
                #[cfg(novarocks_dev_controls)]
                let result = self
                    .control
                    .advance_node_execution_domain_selected(
                        request,
                        deadline,
                        WorkerIngressResponsibility::from_admitted(ownership),
                        claim.is_some(),
                    )
                    .await;
                #[cfg(novarocks_dev_controls)]
                if let Ok(delivery) = &result {
                    check_operation(identity, delivery.operation())?;
                    if let Some(claim) = claim.as_mut() {
                        if delivery
                            .body()
                            .matches(WorkerRequestResult::Outcome(OperationOutcome::OwnerFailed))
                        {
                            claim.record_hit().map_err(Status::failed_precondition)?;
                        }
                    } else if delivery
                        .body()
                        .matches(WorkerRequestResult::Outcome(OperationOutcome::Accepted))
                        && let Some(controls) = self.test_controls.get()
                        && let Some(mut claim) = controls
                            .claim_node_execution_work_failure(node_execution, identity)
                            .map_err(Status::failed_precondition)?
                    {
                        self.control
                            .report_selected_work_failure(node_execution)
                            .map_err(Status::failed_precondition)?;
                        claim.record_hit().map_err(Status::failed_precondition)?;
                    }
                }
                match result {
                    Ok(original) => {
                        encode_node_execution(identity, original, ReplyKind::NodeExecution)
                    }
                    Err(error) => request_error(identity, error),
                }
            }
            DecodedOperation::CancelTask(request) => {
                match self.control.cancel(request, deadline).await {
                    Ok(original) => encode_cancel(identity, original),
                    Err(error) => request_error(identity, error),
                }
            }
            DecodedOperation::AbortNodeExecution(request) => {
                match self.control.abort(request, deadline).await {
                    Ok(WorkerAbortDelivery::Hosted(original)) => {
                        encode_node_execution(identity, original, ReplyKind::NodeExecution)
                    }
                    Ok(WorkerAbortDelivery::Directory(original)) => {
                        #[cfg(novarocks_dev_controls)]
                        if let WorkerControlReplyBody::NodeExecution(ack) = original.body()
                            && ack.outcome == OperationOutcome::Accepted
                            && let Some(controls) = self.test_controls.get()
                            && let Some(scope) = controls
                                .held_header(ack.receipt.node_execution())
                                .map_err(Status::failed_precondition)?
                        {
                            check_operation(identity, original.operation())?;
                            let execution = ack.receipt.node_execution().query_execution_id();
                            eprintln!(
                                "{} execution_id={}:{}:{} backend_index={} token={}",
                                novarocks_observation_markers::NODE_EXECUTION_EARLY_ABORT_ACCEPTED,
                                execution.query_id().high(),
                                execution.query_id().low(),
                                execution.attempt_id().get(),
                                scope.backend_index,
                                scope.token
                            );
                        }
                        encode_control(identity, original)
                    }
                    Err(error) => request_error(identity, error),
                }
            }
            DecodedOperation::ReleaseNodeExecution(request) => {
                #[cfg(novarocks_dev_controls)]
                let node_execution = request.node_execution();
                #[cfg(novarocks_dev_controls)]
                let mut claim = match self.test_controls.get() {
                    Some(controls) => controls
                        .claim_release_owner_panic(
                            node_execution,
                            request.envelope().operation_id(),
                        )
                        .map_err(Status::failed_precondition)?,
                    None => None,
                };
                #[cfg(novarocks_dev_controls)]
                let deadline = claim.as_ref().map_or(deadline, |claim| {
                    deadline.min(self.deadline(claim.cancellation().deadline()))
                });
                #[cfg(not(novarocks_dev_controls))]
                let result = self.control.release(request, deadline).await;
                #[cfg(novarocks_dev_controls)]
                let result = self
                    .control
                    .release_selected(request, deadline, claim.is_some())
                    .await;
                #[cfg(novarocks_dev_controls)]
                if let Ok(delivery) = &result {
                    check_operation(identity, delivery.operation())?;
                    if let Some(claim) = claim.as_mut()
                        && delivery
                            .body()
                            .matches(WorkerRequestResult::Outcome(OperationOutcome::OwnerFailed))
                    {
                        claim.record_hit().map_err(Status::failed_precondition)?;
                    }
                }
                match result {
                    Ok(original) => {
                        let receipt =
                            encode_node_execution(identity, original, ReplyKind::Release)?;
                        #[cfg(novarocks_dev_controls)]
                        if let Some(controls) = self.test_controls.get()
                            && matches!(receipt.result.as_ref(),Some(proto::task_operation_receipt::Result::Verdict(v))
                                if matches!(v.ack.as_ref(),Some(proto::task_operation_verdict::Ack::ReleaseNodeExecution(_))))
                        {
                            use novarocks_dev_controls::QueryLifecycleFaultKind;
                            use novarocks_observation_markers::{
                                NODE_EXECUTION_RELEASE_ACK_DROPPED, NODE_EXECUTION_RELEASE_ACK_HELD,
                            };
                            crate::task_protocol_fault::hold_node_execution(
                                controls,
                                node_execution,
                                QueryLifecycleFaultKind::NodeExecutionReleaseAckHold,
                                NODE_EXECUTION_RELEASE_ACK_HELD,
                            )
                            .await?;
                            if crate::task_protocol_fault::node_execution_fault(
                                controls,
                                node_execution,
                                QueryLifecycleFaultKind::NodeExecutionReleaseAckDrop,
                                NODE_EXECUTION_RELEASE_ACK_DROPPED,
                            )?
                            .is_some()
                            {
                                return Err(Status::deadline_exceeded(
                                    "runner dropped the acknowledged Release reply",
                                ));
                            }
                        }
                        Ok(receipt)
                    }
                    Err(error) => request_error(identity, error),
                }
            }
            DecodedOperation::UpdateTask(decoded) => {
                let request = decoded.into_request();
                let task = request.identity();
                let node_execution =
                    self.control.node_execution_for_task(task).ok_or_else(|| {
                        Status::failed_precondition(
                            "the Node does not hold this Task's NodeExecution",
                        )
                    })?;
                #[cfg(novarocks_dev_controls)]
                let terminal_nonempty = request.domains().iter().any(|domain| {
                    matches!(domain,
                        novarocks_execution_types::TaskDomainUpdate::SplitAssignment(intent)
                            if intent.no_more_splits() && intent.offer().range().is_some())
                });
                // Only an explicitly refined grant may pause actual input, and
                // it must reserve that input before the original Worker apply.
                #[cfg(novarocks_dev_controls)]
                let replay_target = self
                    .test_controls
                    .get()
                    .map(|controls| controls.reserve_task_update_replay_target(&request))
                    .transpose()
                    .map_err(Status::failed_precondition)?
                    .flatten();
                #[cfg(novarocks_dev_controls)]
                let mut replay_reservation = match &replay_target {
                    Some(target) => Some(
                        self.test_update_host
                            .get()
                            .ok_or_else(|| {
                                Status::failed_precondition(
                                    "RPC node ingress has no original test update host",
                                )
                            })?
                            .reserve_test_update_consumption(&request, target.cancellation())
                            .map_err(host_rejection_status)?,
                    ),
                    None => None,
                };
                match self
                    .control
                    .update_task(
                        node_execution,
                        request,
                        deadline,
                        WorkerIngressResponsibility::from_admitted(ownership),
                    )
                    .await
                {
                    Ok(original) => {
                        #[cfg(novarocks_dev_controls)]
                        if let Some(controls) = self.test_controls.get() {
                            // Retain the actual paid R while deciding whether
                            // this exact committed Worker answer is lost.
                            check_operation(identity, original.operation())?;
                            drop_task_update_ack(
                                controls,
                                task,
                                terminal_nonempty,
                                original.body(),
                                &mut replay_reservation,
                            )?;
                        }
                        encode_task_domain(identity, task, original)
                    }
                    Err(error) => request_error(identity, error),
                }
            }
        }
    }
    fn wait_caps(&self) -> novarocks_execution_types::OperationWaitCaps {
        self.wait_caps
    }
    async fn apply_creation_header(
        &self,
        header: novarocks_rpc_codec::operation::DecodedCreationHeader,
        deadline: Instant,
        ownership: Option<Arc<crate::rpc_ingress::RpcIngressOwnership>>,
    ) -> Result<Receipt, Status> {
        self.validate_ingress_ownership(ownership.as_ref())?;
        let identity = header.envelope().operation_id();
        let request = header
            .as_neutral()
            .ok_or_else(|| Status::internal("decoded creation header lacks a credential update"))?;
        let original_deadline = deadline;
        let deadline = self.deadline(deadline);
        let node_execution = request.node_execution();
        let query_deadline = request.query_deadline();
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = self.test_controls.get() {
            crate::task_protocol_fault::hold_node_execution(controls, node_execution,
                novarocks_dev_controls::QueryLifecycleFaultKind::NodeExecutionHeaderBeforeWorkerHold,
                novarocks_observation_markers::NODE_EXECUTION_HEADER_BEFORE_WORKER_HELD).await?;
            crate::task_protocol_fault::arm_restart_after_creation_header(
                controls,
                request.node_execution(),
            )?;
        }
        if Instant::now() >= original_deadline {
            return Ok(crate::task_protocol::refusal(
                identity,
                OperationOutcome::OperationTimedOut,
            ));
        }
        match self.control.establish(request, deadline).await {
            Ok(original) => {
                check_operation(identity, original.operation())?;
                if let (Some(query_deadline), WorkerControlReplyBody::NodeExecution(ack)) =
                    (query_deadline, original.body())
                    && ack.receipt.node_execution() == node_execution
                    && matches!(
                        ack.outcome,
                        OperationOutcome::Accepted | OperationOutcome::Idempotent
                    )
                {
                    self.node_execution_host
                        .shorten_query_deadline(node_execution, query_deadline);
                }
                #[cfg(novarocks_dev_controls)]
                if let Some(controls) = self.test_controls.get() {
                    if let WorkerControlReplyBody::NodeExecution(ack) = original.body() {
                        if ack.receipt.node_execution() != node_execution {
                            controls.disarm_restart(node_execution);
                            return Err(Status::internal(
                                "original creation header receipt has a foreign NodeExecution",
                            ));
                        }
                        // Keep this exact Worker's delivery through
                        // the asynchronous runner rendezvous.
                        let held_for_drain = self.worker_drain_process.get().filter(|_| {
                            ack.outcome == OperationOutcome::Accepted
                                && controls.restart_claim(node_execution).is_some()
                        });
                        let outcome = ack.outcome;
                        crate::task_protocol_fault::restart_after_creation_header_async(
                            controls,
                            node_execution,
                            outcome,
                            original_deadline,
                        )
                        .await?;
                        if let Some(process) = held_for_drain {
                            let encoded = encode_control(identity, original)?;
                            let execution = node_execution.query_execution_id();
                            eprintln!(
                                "{} process_id={process} execution_id={}:{}:{} operation_id={identity} outcome={outcome:?}",
                                novarocks_observation_markers::WORKER_DRAIN_HEADER_DELIVERY,
                                execution.query_id().high(),
                                execution.query_id().low(),
                                execution.attempt_id().get(),
                            );
                            return Ok(encoded);
                        }
                    } else {
                        controls.disarm_restart(node_execution);
                    }
                }
                encode_control(identity, original)
            }
            Err(error) => {
                #[cfg(novarocks_dev_controls)]
                if let Some(controls) = self.test_controls.get() {
                    controls.disarm_restart(node_execution);
                }
                #[cfg(novarocks_dev_controls)]
                if let Some(process) = self.worker_drain_process.get()
                    && let WorkerRequestError::HandoffRefused(refusal) = &error
                    && refusal.root_work_scope_closed()
                {
                    eprintln!(
                        "{} process_id={process} operation_id={identity} cause=scope-closed",
                        novarocks_observation_markers::WORKER_DRAIN_HEADER_REFUSED,
                    );
                }

                request_error(identity, error)
            }
        }
    }
    fn static_package_admission(&self) -> Option<&StaticPackageAdmission> {
        Some(&self.static_package_admission)
    }
}

#[derive(Clone, Copy)]
enum ReplyKind {
    Create,
    NodeExecution,
    Release,
}
fn check_operation(expected: TaskOperationId, actual: TaskOperationId) -> Result<(), Status> {
    if expected == actual {
        Ok(())
    } else {
        Err(Status::internal(
            "original Worker reply names another operation",
        ))
    }
}
fn verdict(
    operation: TaskOperationId,
    outcome: OperationOutcome,
    acknowledgement: Option<Ack>,
) -> Receipt {
    encode_receipt(
        operation,
        OperationResult::Verdict {
            outcome,
            detail: None,
            acknowledgement,
        },
    )
}
fn encode_result(
    operation: TaskOperationId,
    result: WorkerRequestResult,
) -> Result<Receipt, Status> {
    match result {
        WorkerRequestResult::Outcome(outcome) => Ok(verdict(operation, outcome, None)),
        // The admitted action can still complete. The wire's OperationTimedOut
        // promises no creation/partial state, so it cannot represent this fact.
        WorkerRequestResult::TimeoutWhileAccepted => Err(Status::deadline_exceeded(
            "original admitted Worker request exceeded its reply wait",
        )),
    }
}
fn encode_create(
    operation: TaskOperationId,
    original: WorkerCreateDelivery,
) -> Result<Receipt, Status> {
    check_operation(operation, original.operation())?;
    match original.reply() {
        WorkerCreateReply::NodeExecution(body) => {
            project_node_execution(operation, body, ReplyKind::Create)
        }
        WorkerCreateReply::Root(WorkerControlReplyBody::CreateNodeExecution(body)) => {
            project_node_execution(operation, body, ReplyKind::Create)
        }
        WorkerCreateReply::Root(WorkerControlReplyBody::Verdict(result)) => {
            encode_result(operation, *result)
        }
        WorkerCreateReply::MissingCatalogMetadata => Ok(encode_receipt(
            operation,
            OperationResult::Verdict {
                outcome: OperationOutcome::InvalidStateOrRequest,
                detail: Some(novarocks_execution_types::SafeDetail::truncating(
                    "Task descriptor requires its exact catalog handle subset",
                )),
                acknowledgement: None,
            },
        )),
        _ => Err(Status::internal(
            "original Create reply has another body shape",
        )),
    }
}
fn encode_control(
    operation: TaskOperationId,
    original: WorkerControlDelivery,
) -> Result<Receipt, Status> {
    check_operation(operation, original.operation())?;
    match original.body() {
        WorkerControlReplyBody::NodeExecution(ack) => {
            tracing::debug!(node_execution = ?ack.receipt.node_execution(), state = ?ack.receipt.state(), outcome = ?ack.outcome, "Worker returned original NodeExecution acknowledgement");
            let body = encode_node_execution_ack(&ack.receipt, ack.termination_cause).ok_or_else(
                || Status::internal("original NodeExecution acknowledgement has no wire state"),
            )?;
            Ok(verdict(
                operation,
                ack.outcome,
                Some(Ack::NodeExecution(body)),
            ))
        }
        WorkerControlReplyBody::Domain(refusal) => Ok(encode_receipt(
            operation,
            OperationResult::DomainFailure {
                outcome: refusal.outcome,
                failure: refusal.failure.clone(),
            },
        )),
        WorkerControlReplyBody::Verdict(result) => encode_result(operation, *result),
        _ => Err(Status::internal(
            "original Worker control reply has an unexpected body",
        )),
    }
}
fn encode_node_execution(
    operation: TaskOperationId,
    original: WorkerNodeExecutionDelivery,
    kind: ReplyKind,
) -> Result<Receipt, Status> {
    check_operation(operation, original.operation())?;
    project_node_execution(operation, original.body(), kind)
}
fn encode_cancel(
    operation: TaskOperationId,
    original: WorkerCancelOutcome,
) -> Result<Receipt, Status> {
    match original {
        WorkerCancelOutcome::Task(original) => encode_task(operation, original),
        WorkerCancelOutcome::NodeExecution(original) => {
            check_operation(operation, original.operation())?;
            project_cancel(operation, original.body())
        }
        WorkerCancelOutcome::Refused {
            operation: actual,
            reason,
        } => {
            check_operation(operation, actual)?;
            Ok(encode_receipt(
                operation,
                OperationResult::Verdict {
                    outcome: reason.outcome(),
                    detail: Some(novarocks_execution_types::SafeDetail::truncating(
                        reason.cancel_safe_detail(),
                    )),
                    acknowledgement: None,
                },
            ))
        }
    }
}
fn encode_task(
    operation: TaskOperationId,
    original: WorkerTaskDelivery,
) -> Result<Receipt, Status> {
    check_operation(operation, original.operation())?;
    project_cancel(operation, original.body())
}
fn project_cancel(
    operation: TaskOperationId,
    body: &WorkerNodeExecutionReplyBody,
) -> Result<Receipt, Status> {
    match body {
        WorkerNodeExecutionReplyBody::Task { outcome, status } => Ok(verdict(
            operation,
            *outcome,
            Some(Ack::CancelTask(encode_task_status(status))),
        )),
        WorkerNodeExecutionReplyBody::Verdict(result) => encode_result(operation, *result),
        WorkerNodeExecutionReplyBody::Domain(refusal) => Ok(encode_receipt(
            operation,
            OperationResult::DomainFailure {
                outcome: refusal.outcome,
                failure: refusal.failure.clone(),
            },
        )),
        _ => Err(Status::internal(
            "original Cancel reply has another body shape",
        )),
    }
}
fn project_node_execution(
    operation: TaskOperationId,
    original: &WorkerNodeExecutionReplyBody,
    kind: ReplyKind,
) -> Result<Receipt, Status> {
    let (outcome, ack) = match (kind, original) {
        (_, WorkerNodeExecutionReplyBody::Verdict(result)) => {
            return encode_result(operation, *result);
        }
        (_, WorkerNodeExecutionReplyBody::Domain(refusal)) => {
            return Ok(encode_receipt(
                operation,
                OperationResult::DomainFailure {
                    outcome: refusal.outcome,
                    failure: refusal.failure.clone(),
                },
            ));
        }
        (ReplyKind::Create, WorkerNodeExecutionReplyBody::Create { outcome, receipt }) => (
            *outcome,
            Ack::CreateTask(encode_create_task_ack(receipt).ok_or_else(|| {
                Status::internal("original Create acknowledgement has no wire state")
            })?),
        ),
        (ReplyKind::NodeExecution, WorkerNodeExecutionReplyBody::NodeExecution(ack))
        | (
            ReplyKind::NodeExecution,
            WorkerNodeExecutionReplyBody::NodeExecutionDomain {
                acknowledgement: ack,
                ..
            },
        ) => (
            ack.outcome,
            Ack::NodeExecution(
                encode_node_execution_ack(&ack.receipt, ack.termination_cause).ok_or_else(
                    || Status::internal("original NodeExecution acknowledgement has no wire state"),
                )?,
            ),
        ),
        (
            ReplyKind::Release,
            WorkerNodeExecutionReplyBody::Release {
                node_execution,
                release,
                state,
                termination_cause,
            },
        ) => {
            let mut ack =
                encode_release_ack(*node_execution, *release, *state).ok_or_else(|| {
                    Status::internal("original Release acknowledgement has no wire state")
                })?;
            ack.termination_cause = termination_cause.map(encode_abort_cause_field);
            let outcome = match release {
                ReleaseOutcome::Released => OperationOutcome::Accepted,
                ReleaseOutcome::AlreadyTerminal => OperationOutcome::NodeExecutionTerminalReceipt,
            };
            (outcome, Ack::ReleaseNodeExecution(ack))
        }
        _ => {
            return Err(Status::internal(
                "original Worker NodeExecution reply has another body shape",
            ));
        }
    };
    Ok(verdict(operation, outcome, Some(ack)))
}

/// Tonic's error source retains the same refused original, instead of
/// formatting away its ownership. Mutex adds no scheduling or new obligation.
struct RefusedHandoff(Mutex<WorkerRequestRefusal>);
impl fmt::Display for RefusedHandoff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "original Worker handoff refused at {}",
            self.0.lock().expect("original Worker refusal").stage()
        )
    }
}
impl fmt::Debug for RefusedHandoff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for RefusedHandoff {}
pub(crate) fn request_status(error: WorkerRequestError) -> Status {
    match error {
        WorkerRequestError::StartupIncomplete => {
            Status::failed_precondition("the Worker has not completed startup")
        }
        WorkerRequestError::OwnerFailed => {
            Status::internal("the original Worker request owner failed")
        }
        WorkerRequestError::ForeignProcess(actual) => {
            novarocks_rpc_transport::subscription::status_subscription_foreign_process(actual)
        }
        WorkerRequestError::HandoffRefused(original) => {
            tracing::warn!(stage = original.stage(), "Worker request handoff refused");
            let mut status = Status::internal("the original Worker handoff was refused");
            status.set_source(Arc::new(RefusedHandoff(Mutex::new(original))));
            status
        }
    }
}
fn request_error(operation: TaskOperationId, error: WorkerRequestError) -> Result<Receipt, Status> {
    match error {
        WorkerRequestError::OwnerFailed => {
            Ok(verdict(operation, OperationOutcome::OwnerFailed, None))
        }
        original => Err(request_status(original)),
    }
}

#[tonic::async_trait]
impl crate::task_protocol::TaskExecutionIngress for WorkerNodeTaskIngress {
    #[cfg(novarocks_dev_controls)]
    fn with_registry_lock_for_test(
        &self,
        _callback: &mut dyn FnMut() -> Result<(), Status>,
    ) -> Result<(), Status> {
        Err(Status::unimplemented(
            "the Node owner has no synchronous registry lock rendezvous",
        ))
    }
    async fn apply_task_operations(
        &self,
        _request: proto::ApplyTaskOperationsRequest,
    ) -> Result<proto::ApplyTaskOperationsResponse, Status> {
        Err(Status::failed_precondition(
            "original RPC ingress timing is required for Task operations",
        ))
    }
    async fn apply_task_operations_at(
        &self,
        request: proto::ApplyTaskOperationsRequest,
        timing: crate::task_protocol::TaskIngressTiming,
        ownership: Arc<crate::rpc_ingress::RpcIngressOwnership>,
    ) -> Result<proto::ApplyTaskOperationsResponse, Status> {
        #[cfg(novarocks_dev_controls)]
        let header = request
            .creation_header
            .as_ref()
            .and_then(|h| h.node_execution.as_ref())
            .and_then(|p| {
                novarocks_rpc_codec::identity::decode_node_execution_ref(
                    p,
                    novarocks_rpc_codec::FieldPath::root("original_header"),
                )
                .ok()
            });
        let response = crate::task_protocol::apply_task_operations_with_ownership_at(
            self,
            request,
            timing,
            Some(ownership),
        )
        .await?;
        #[cfg(novarocks_dev_controls)]
        if let (Some(controls), Some(node_execution)) = (self.test_controls.get(), header) {
            crate::task_protocol_fault::completed_first_batch(
                controls,
                self.control.worker_process_id(),
                node_execution,
                &response,
            )?;
        }
        Ok(response)
    }
    async fn apply_task_control_operations(
        &self,
        _request: proto::ApplyTaskControlOperationsRequest,
    ) -> Result<proto::ApplyTaskOperationsResponse, Status> {
        Err(Status::failed_precondition(
            "original RPC ingress timing is required for Task control operations",
        ))
    }
    async fn apply_task_control_operations_at(
        &self,
        request: proto::ApplyTaskControlOperationsRequest,
        timing: crate::task_protocol::TaskIngressTiming,
        ownership: Arc<crate::rpc_ingress::RpcIngressOwnership>,
    ) -> Result<proto::ApplyTaskOperationsResponse, Status> {
        crate::task_protocol::apply_task_control_operations_with_ownership_at(
            self,
            request,
            timing,
            Some(ownership),
        )
        .await
    }
    fn subscribe_task_status(
        &self,
        request: proto::SubscribeTaskStatusRequest,
        deadline: Instant,
        ownership: Arc<crate::rpc_ingress::RpcIngressOwnership>,
    ) -> Result<crate::task_protocol::TaskStatusEventStream, Status> {
        crate::worker_node_observation::subscribe_task_status(
            &self.control,
            request,
            deadline,
            Some(ownership),
            #[cfg(novarocks_dev_controls)]
            self.test_controls.get().cloned(),
        )
    }
    async fn fetch_task_dynamic_filters(
        &self,
        request: proto::FetchTaskDynamicFiltersRequest,
        deadline: Instant,
    ) -> Result<proto::FetchTaskDynamicFiltersResponse, Status> {
        use novarocks_rpc_codec::FieldPath;
        let request = novarocks_rpc_codec::operation::decode_fetch_dynamic_filters(
            &request,
            TaskOperationId::try_from_uuid(uuid::Uuid::now_v7())
                .expect("fresh UUIDv7 is a valid TaskOperationId"),
            FieldPath::root("fetch_task_dynamic_filters"),
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let node_execution = self
            .control
            .node_execution_for_task(request.identity())
            .ok_or_else(|| {
                Status::failed_precondition("the Node does not hold this Task's NodeExecution")
            })?;
        let original = self
            .control
            .get_dynamic_filters(node_execution, request, self.deadline(deadline))
            .await
            .map_err(request_status)?;
        check_operation(request.envelope().operation_id(), original.operation())?;
        match original.body() {
            // This is the actual Core's no-payload decision, not a default for
            // an unprojectable or missing versioned payload.
            WorkerNodeExecutionReplyBody::Verdict(WorkerRequestResult::Outcome(
                OperationOutcome::Idempotent,
            )) => crate::task_protocol::encode_dynamic_filter_read(request.identity(), None)
                .map_err(host_rejection_status),
            WorkerNodeExecutionReplyBody::ReadPayload { version, .. } => {
                let (selected, payload) = original.dynamic_filter_payload().ok_or_else(|| {
                    Status::internal("the original selected dynamic-filter loan is missing")
                })?;
                if selected != *version {
                    return Err(Status::internal(
                        "the original dynamic-filter loan version differs from its Core reply",
                    ));
                }
                // Codec getters run on this original RPC thread, outside the
                // NodeExecution/Task/store locks. `original` retains the same R pin.
                let domain = novarocks_rpc_codec::domain::encode_task_dynamic_filter_domain(
                    selected, payload,
                )
                .map_err(|error| Status::internal(error.to_string()))?;
                Ok(proto::FetchTaskDynamicFiltersResponse {
                    identity: Some(novarocks_rpc_codec::identity::encode_task_identity(
                        request.identity(),
                    )),
                    version: selected.get(),
                    domains: vec![domain],
                })
            }
            WorkerNodeExecutionReplyBody::Verdict(WorkerRequestResult::Outcome(_))
            | WorkerNodeExecutionReplyBody::Domain(_) => Err(Status::failed_precondition(
                "the original Worker refused the dynamic-filter read",
            )),
            WorkerNodeExecutionReplyBody::Verdict(WorkerRequestResult::TimeoutWhileAccepted) => {
                Err(Status::deadline_exceeded(
                    "the original dynamic-filter request timed out while accepted",
                ))
            }
            _ => Err(Status::internal(
                "the original dynamic-filter reply has an unexpected body",
            )),
        }
    }
    async fn get_final_node_execution_info(
        &self,
        request: proto::GetFinalNodeExecutionInfoRequest,
        timing: crate::task_protocol::TaskIngressTiming,
        max_bytes: usize,
    ) -> Result<proto::GetFinalNodeExecutionInfoResponse, Status> {
        use novarocks_rpc_codec::operation::{
            decode_final_node_execution_read, encode_final_node_execution_info,
        };
        #[cfg(novarocks_dev_controls)]
        use prost::Message;
        let request = decode_final_node_execution_read(
            &request,
            novarocks_rpc_codec::FieldPath::root("get_final_node_execution_info"),
        )
        .map_err(|err| Status::invalid_argument(err.to_string()))?;
        let node_execution = request.node_execution;
        let limit = max_bytes.min(request.response_max_bytes.get() as usize);
        let deadline = timing.operation_deadline(request.max_wait.get());
        #[cfg(novarocks_dev_controls)]
        if self.test_controls.get().is_some() {
            let execution = node_execution.query_execution_id();
            eprintln!(
                "{} backend={} execution_id={}:{}:{} event=started",
                novarocks_observation_markers::NODE_EXECUTION_FINAL_READ,
                node_execution.worker_process_id(),
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get()
            );
        }
        let response = match self
            .control
            .get_final_node_execution_info(node_execution, deadline)
            .await
        {
            Ok(evidence) => {
                let data =
                    novarocks_worker_execution::task_shared_facts::final_runtime_filter_telemetry(
                        &evidence,
                    )
                    .map_err(host_rejection_status)?;
                encode_final_node_execution_info(
                    node_execution,
                    data.as_ref().ok_or(OperationOutcome::NotReady),
                )
            }
            Err(reason) => encode_final_node_execution_info(node_execution, Err(reason)),
        };
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = self.test_controls.get() {
            crate::task_protocol_fault::hold_node_execution(
                controls,
                node_execution,
                novarocks_dev_controls::QueryLifecycleFaultKind::FinalNodeExecutionReadHold,
                novarocks_observation_markers::FINAL_NODE_EXECUTION_READ_HELD,
            )
            .await?;
            let execution = node_execution.query_execution_id();
            use proto::get_final_node_execution_info_response::Result as Reply;
            let event = match response.result.as_ref() {
                Some(Reply::Unavailable(reason))
                    if *reason == proto::TaskOperationOutcome::OperationTimedOut as i32
                        && response.encoded_len() <= limit =>
                {
                    "wait_timeout"
                }
                _ => "reply",
            };
            eprintln!(
                "{} backend={} execution_id={}:{}:{} event={event}",
                novarocks_observation_markers::NODE_EXECUTION_FINAL_READ,
                node_execution.worker_process_id(),
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get()
            );
        }
        fit_final_node_reply(node_execution, response, limit)
    }

    async fn get_final_task_info(
        &self,
        request: proto::GetFinalTaskInfoRequest,
        deadline: Instant,
    ) -> Result<proto::GetFinalTaskInfoResponse, Status> {
        use novarocks_rpc_codec::FieldPath;
        let request = novarocks_rpc_codec::operation::decode_get_final_task_info(
            &request,
            TaskOperationId::try_from_uuid(uuid::Uuid::now_v7())
                .expect("fresh UUIDv7 is a valid TaskOperationId"),
            FieldPath::root("get_final_task_info"),
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let node_execution = self
            .control
            .node_execution_for_task(request.identity())
            .ok_or_else(|| {
                Status::failed_precondition("the Node does not hold this Task's NodeExecution")
            })?;
        let original = self
            .control
            .get_final_task_info(node_execution, request, self.deadline(deadline))
            .await
            .map_err(request_status)?;
        check_operation(request.envelope().operation_id(), original.operation())?;
        let result = match original.body() {
            WorkerNodeExecutionReplyBody::FinalInfo(info) => {
                if info.key() != request.key() {
                    return Err(Status::internal(
                        "the original final-info reply has a different Task or stop version",
                    ));
                }
                proto::get_final_task_info_response::Result::Info(
                    novarocks_rpc_codec::status::encode_final_task_info(info),
                )
            }
            WorkerNodeExecutionReplyBody::Verdict(WorkerRequestResult::Outcome(outcome)) => {
                proto::get_final_task_info_response::Result::Unavailable(
                    novarocks_rpc_codec::operation::encode_operation_outcome(*outcome),
                )
            }
            WorkerNodeExecutionReplyBody::Domain(refusal) => {
                proto::get_final_task_info_response::Result::Unavailable(
                    novarocks_rpc_codec::operation::encode_operation_outcome(
                        refusal.outcome.outcome(),
                    ),
                )
            }
            WorkerNodeExecutionReplyBody::Verdict(WorkerRequestResult::TimeoutWhileAccepted) => {
                return Err(Status::deadline_exceeded(
                    "the original final-info request timed out while accepted",
                ));
            }
            _ => {
                return Err(Status::internal(
                    "the original final-info reply has an unexpected body",
                ));
            }
        };
        Ok(proto::GetFinalTaskInfoResponse {
            result: Some(result),
        })
    }
}

fn fit_final_node_reply(
    node_execution: novarocks_execution_types::NodeExecutionRef,
    response: proto::GetFinalNodeExecutionInfoResponse,
    limit: usize,
) -> Result<proto::GetFinalNodeExecutionInfoResponse, Status> {
    use novarocks_rpc_codec::operation::encode_final_node_execution_info;
    use prost::Message;
    if response.encoded_len() <= limit {
        return Ok(response);
    }
    let refusal = encode_final_node_execution_info(
        node_execution,
        Err(OperationOutcome::ReplyCapacityExceeded),
    );
    if refusal.encoded_len() <= limit {
        return Ok(refusal);
    }
    Err(Status::resource_exhausted(
        "diagnostic reply limit cannot hold a refusal",
    ))
}

fn encode_task_domain(
    operation: TaskOperationId,
    task: novarocks_execution_types::TaskIdentity,
    original: WorkerTaskDelivery,
) -> Result<Receipt, Status> {
    check_operation(operation, original.operation())?;
    match original.body() {
        WorkerNodeExecutionReplyBody::TaskDomain { outcome, receipts } => {
            let accepted_domains = receipts
                .iter()
                .map(novarocks_rpc_codec::operation::encode_task_domain_receipt)
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| {
                    Status::internal("the original Task domain receipt has no wire representation")
                })?;
            Ok(verdict(
                operation,
                *outcome,
                Some(Ack::UpdateTask(proto::UpdateTaskAck {
                    identity: Some(novarocks_rpc_codec::identity::encode_task_identity(task)),
                    accepted_domains,
                })),
            ))
        }
        WorkerNodeExecutionReplyBody::Verdict(result) => encode_result(operation, *result),
        WorkerNodeExecutionReplyBody::Domain(refusal) => Ok(encode_receipt(
            operation,
            OperationResult::DomainFailure {
                outcome: refusal.outcome,
                failure: refusal.failure.clone(),
            },
        )),
        _ => Err(Status::internal(
            "the original Task domain reply has an unexpected body",
        )),
    }
}

/// Fault selection follows the original Worker reply, never a reconstructed
/// status snapshot. A plain ACK loss grants no input-consumption authority.
#[cfg(novarocks_dev_controls)]
fn drop_task_update_ack(
    controls: &novarocks_worker_execution::test_controls::RpcTestControls,
    task: novarocks_execution_types::TaskIdentity,
    terminal_nonempty: bool,
    original: &WorkerNodeExecutionReplyBody,
    reservation: &mut Option<Box<dyn novarocks_worker::TestTaskUpdateConsumptionReservation>>,
) -> Result<(), Status> {
    let WorkerNodeExecutionReplyBody::TaskDomain { outcome, .. } = original else {
        return Ok(());
    };
    let result = crate::task_protocol_fault::task_update_terminal_ack_dropped(
        controls,
        task,
        *outcome,
        terminal_nonempty,
        || {
            // The emitter has just claimed the exact accepted fault. Check its
            // real refinement instead of treating activation as unconditional.
            let claim = controls.claimed_task_update_replay(task)?;
            match (claim.requires_replay_barrier(), reservation.as_mut()) {
                (false, None) => Ok(()),
                (true, Some(reservation)) => reservation.activate(),
                _ => Err("TaskUpdate ACK-drop claim does not match its input reservation".into()),
            }
        },
    );
    // Only this emitter's actual post-hit ACK loss transfers the pause to the
    // original Task. All other exits keep RAII rollback, including hit failure.
    if result
        .as_ref()
        .is_err_and(|status| status.code() == tonic::Code::DeadlineExceeded)
        && let Some(reservation) = reservation.as_mut()
    {
        reservation.acknowledgement_dropped();
    }
    result
}

#[cfg(all(test, novarocks_dev_controls))]
mod task_update_ack_tests {
    use super::*;
    use novarocks_dev_controls::QueryLifecycleFaultKind;
    use novarocks_worker_execution::test_controls::testkit::{
        bind_fixture, controlled, controlled_replay, task,
    };

    fn domain(outcome: OperationOutcome) -> WorkerNodeExecutionReplyBody {
        WorkerNodeExecutionReplyBody::TaskDomain {
            outcome,
            receipts: Arc::new(Vec::new()),
        }
    }

    #[test]
    fn only_the_original_accepted_terminal_domain_reply_consumes_the_fault() {
        let fixture = controlled("task-update-terminal-ack-drop");
        bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
        let identity = task(&fixture, 1);
        let mut reservation = None;
        for (terminal_nonempty, reply) in [
            (false, domain(OperationOutcome::Accepted)),
            (true, domain(OperationOutcome::Idempotent)),
            (true, domain(OperationOutcome::InvalidStateOrRequest)),
            (
                true,
                WorkerNodeExecutionReplyBody::Verdict(WorkerRequestResult::Outcome(
                    OperationOutcome::Accepted,
                )),
            ),
        ] {
            drop_task_update_ack(
                &fixture.controls,
                identity,
                terminal_nonempty,
                &reply,
                &mut reservation,
            )
            .unwrap();
            assert!(
                fixture
                    .controls
                    .claimed_task_update_replay(identity)
                    .is_err()
            );
        }
        let accepted = domain(OperationOutcome::Accepted);
        let error = drop_task_update_ack(
            &fixture.controls,
            identity,
            true,
            &accepted,
            &mut reservation,
        )
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert!(
            !fixture
                .controls
                .claimed_task_update_replay(identity)
                .unwrap()
                .requires_replay_barrier()
        );
        drop_task_update_ack(
            &fixture.controls,
            identity,
            true,
            &accepted,
            &mut reservation,
        )
        .unwrap();
        assert!(reservation.is_none());
    }

    #[test]
    fn a_refined_claim_cannot_succeed_without_its_original_input_reservation() {
        let fixture = controlled_replay(10_000);
        bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
        let error = drop_task_update_ack(
            &fixture.controls,
            task(&fixture, 1),
            true,
            &domain(OperationOutcome::Accepted),
            &mut None,
        )
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }
}

#[cfg(test)]
mod tests;
