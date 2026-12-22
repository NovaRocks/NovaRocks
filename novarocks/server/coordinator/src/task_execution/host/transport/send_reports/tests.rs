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

//! Keep the original send positions and passive receipts through actual retirement.

use super::*;
use crate::task_execution::host::custody::tests::WithdrawalInbox;
use novarocks_attempt::effect::OperationIntent;
use novarocks_control_runtime::transaction::RuntimeLedger;
use novarocks_control_runtime_core::{
    capacity::{ReservationResources, ResourceVector},
    identity::Generation,
    scope::{WorkAdmission, WorkKind},
};
use novarocks_execution_types::OperationKind;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use std::{num::NonZeroU64, time::Duration};

#[test]
fn retryable_channel_preparation_reports_the_original_abort_as_unsent() {
    use crate::rpc::transport::ChannelAcquisitionError;
    use novarocks_execution_types::{AbortCause, AbortNodeExecution};

    let ledger = RuntimeLedger::new(ResourceVector::default());
    let generation = Generation::new(1).unwrap();
    let scope = ledger.open_scope_next(None, generation).unwrap();
    let inbox = WithdrawalInbox::new(&scope);
    let (mut work, mut payer) = scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Settlement,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Settlement)
        .unwrap();
    work.start().unwrap();
    let node_execution = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(9, 13), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let effect = AttemptActionId::new(NonZeroU64::MIN);
    let key = SendKey {
        operation: novarocks_execution_types::testkit::task_operation_id(),
        generation: effect,
    };

    let intent = OperationIntent::AbortNodeExecution(AbortNodeExecution::new(
        key.operation,
        node_execution,
        AbortCause::QueryFailed,
    ));
    let actor = Arc::new(ActorSendReports::new(
        effect,
        SendReportRows {
            started: BackendProgressInput::new(inbox.reserve_standing(&work)),
            members: Box::new([SendMemberReport::new(
                inbox.reserve_backend_receipt(&work, key, intent.kind()),
                FailureRecords::default(),
            )]),
        },
    ));
    let reports = SendReports::Actor(actor.clone());
    assert!(matches!(
        reports.preparation_failed(
            &[intent],
            &[key],
            PreparationFailure::Channel(ChannelAcquisitionError::retryable_network(
                "original channel was unavailable",
            ))
        ),
        BodyOutcome::ReceiptsRecorded
    ));
    let (input, fact) = inbox.try_commit_next().unwrap();
    assert!(
        matches!(fact,ExecutorFact::Withdrawn{effect:actual,outcome:novarocks_attempt::input::WithdrawalOutcome::DefinitelyUnsent} if actual==effect)
    );
    assert!(inbox.try_commit_next().is_none());
    inbox
        .runtime()
        .retire_input(inbox.registration().actor(), input)
        .unwrap();
    work.body_exited().unwrap();
    work.captures_exited().unwrap();
    drop(reports);
    let mut retirement = SendReportRetirement::after_join(actor)
        .unwrap_or_else(|_| panic!("original reporting body has exited"));
    for _ in 0..2 {
        assert!(matches!(
            retirement.advance().unwrap(),
            SendReportRetirementStep::Advanced(None)
        ));
    }
    assert!(matches!(
        retirement.advance().unwrap(),
        SendReportRetirementStep::Retired
    ));
    payer.finish().unwrap();
    scope.close_external().unwrap();
    ledger.reap_scope_ready(scope.id(), 8).unwrap();
    inbox.finish();
}

#[test]
fn released_workload_admission_reports_the_original_stop() {
    assert_original_preparation_refusal(
        PreparationFailure::WorkloadAdmission(WorkError::Released),
        OperationDispatchResult::NonWorkerRejected,
        Some(WorkError::Released),
        true,
    );
}

#[test]
fn original_admission_refusals_have_one_receipt_and_no_duplicate_raw_failure() {
    for error in [
        WorkError::Closed,
        WorkError::NotReady,
        WorkError::Cancelled(novarocks_workload_control::CancellationReason::Requested),
        WorkError::CapacityWaitTimeout,
    ] {
        assert_original_preparation_refusal(
            PreparationFailure::WorkloadAdmission(error.clone()),
            OperationDispatchResult::NonWorkerRejected,
            Some(error),
            true,
        );
    }
    assert_original_preparation_refusal(
        PreparationFailure::WorkloadAdmission(WorkError::Conflict),
        OperationDispatchResult::NonWorkerRejected,
        None,
        false,
    );
}

fn assert_original_preparation_refusal(
    failure: PreparationFailure,
    expected_dispatch: OperationDispatchResult,
    expected_workload: Option<WorkError>,
    receipts_recorded: bool,
) {
    use novarocks_attempt::input::{LocalDispatchResult, OperationReplyResult};
    use novarocks_execution_types::{AbortCause, AbortNodeExecution, OperationEnvelope};

    let ledger = RuntimeLedger::new(ResourceVector::default());
    let generation = Generation::new(1).unwrap();
    let scope = ledger.open_scope_next(None, generation).unwrap();
    let inbox = WithdrawalInbox::new(&scope);
    let (mut work, mut payer) = scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Settlement,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Settlement)
        .unwrap();
    work.start().unwrap();
    let node_execution = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(9, 13), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let effect = AttemptActionId::new(NonZeroU64::MIN);
    let key = SendKey {
        operation: novarocks_execution_types::testkit::task_operation_id(),
        generation: effect,
    };
    let intent = if matches!(&failure, PreparationFailure::WorkloadAdmission(_)) {
        OperationIntent::CreationHeader {
            envelope: OperationEnvelope::with_default_wait(
                key.operation,
                OperationKind::CreationHeader,
            ),
            node_execution,
            material: novarocks_attempt::start::PayloadRef(NonZeroU64::MIN),
        }
    } else {
        OperationIntent::AbortNodeExecution(AbortNodeExecution::new(
            key.operation,
            node_execution,
            AbortCause::QueryFailed,
        ))
    };
    if let Some(expected) = &expected_workload {
        let single = Arc::new(SingleSendReply {
            reports: crate::task_execution::host::failure_lifecycle::CloseReports::new(
                node_execution,
                tokio::time::Instant::now() + std::time::Duration::from_secs(1),
            ),
            key,
            kind: intent.kind(),
            value: Mutex::new(None),
            outcome: Mutex::new(None),
        });
        let reports = SendReports::Single(Arc::clone(&single));
        assert!(matches!(
            reports.preparation_failed(
                std::slice::from_ref(&intent),
                &[key],
                PreparationFailure::WorkloadAdmission(expected.clone())
            ),
            BodyOutcome::ReceiptsRecorded
        ));
        let receipt = single.value.lock().unwrap().take().unwrap().0;
        assert_eq!(receipt.governance_failure(), Some(expected));
        assert_eq!(receipt.worker_outcome(), None);
    }
    let failures = FailureRecords::default();
    let report = SendMemberReport::new(
        inbox.reserve_backend_receipt(&work, key, intent.kind()),
        Arc::clone(&failures),
    );
    let original = Arc::new(ActorSendReports::new(
        effect,
        SendReportRows {
            started: BackendProgressInput::new(inbox.reserve_standing(&work)),
            members: Box::new([report]),
        },
    ));
    let reports = SendReports::Actor(Arc::clone(&original));
    match (
        receipts_recorded,
        reports.preparation_failed(&[intent], &[key], failure),
    ) {
        (true, BodyOutcome::ReceiptsRecorded) => {}
        (false, BodyOutcome::RawFailure(original)) => assert!(matches!(
            original.downcast_ref::<PreparationFailure>(),
            Some(PreparationFailure::WorkloadAdmission(WorkError::Conflict))
        )),
        _ => panic!("the original preparation outcome was misclassified"),
    }
    let (_, ExecutorFact::Operation(observed)) = inbox.try_commit_next().unwrap() else {
        panic!("expected the original operation result");
    };
    assert_eq!(observed.generation, key.generation);
    assert_eq!(observed.reply.operation_id(), key.operation);
    let OperationReplyResult::Local {
        result, failure, ..
    } = observed.reply.result
    else {
        panic!("local preparation cannot return a Worker receipt");
    };
    let expected_local = match expected_dispatch {
        OperationDispatchResult::TransportUnknown => LocalDispatchResult::TransportUnknown,
        OperationDispatchResult::NonWorkerRejected => LocalDispatchResult::NonWorkerRejected,
        _ => unreachable!("the preparation test uses a local dispatch result"),
    };
    assert_eq!(result, expected_local);
    match (&expected_workload, failure) {
        (Some(expected), Some(projected)) => {
            assert_eq!(
                projected.kind,
                novarocks_attempt::failure::HostFailureKind::Workload
            );
            assert_eq!(projected.original.0, NonZeroU64::MIN);
            assert!(matches!(
                failures.lock().unwrap().remove(&projected.original),
                Some(TaskExecutionError::Workload(original)) if &original == expected
            ));
        }
        (None, None) => {}
        _ => panic!("the original workload refusal was not preserved"),
    }
    assert!(failures.lock().unwrap().is_empty());
    assert!(inbox.try_commit_next().is_none());

    work.body_exited().unwrap();
    work.captures_exited().unwrap();
    drop(reports);
    let mut retirement = SendReportRetirement::after_join(original)
        .unwrap_or_else(|_| panic!("the original reporting body has exited"));
    assert!(matches!(
        retirement.advance().unwrap(),
        SendReportRetirementStep::Advanced(None)
    ));
    let SendReportRetirementStep::Advanced(Some(SendReportReturn::Receipt {
        key: returned,
        delivery_error: None,
        receipt,
        ..
    })) = retirement.advance().unwrap()
    else {
        panic!("expected the original receipt after actual exit");
    };
    assert_eq!(returned, key);
    assert_eq!(receipt.original.dispatch_result(), expected_dispatch);
    assert_eq!(
        receipt.original.governance_failure(),
        expected_workload.as_ref()
    );
    assert!(matches!(
        retirement.advance().unwrap(),
        SendReportRetirementStep::Retired
    ));
    payer.finish().unwrap();
    scope.close_external().unwrap();
    ledger.reap_scope_ready(scope.id(), 8).unwrap();
    inbox.finish();
    ledger.remove_scope(scope.id()).unwrap();
    assert!(ledger.is_empty());
}

#[test]
fn abort_report_preserves_the_raw_worker_receipt_before_input_retirement() {
    use novarocks_execution_types::{NodeExecutionReceipt, NodeExecutionState, OperationOutcome};
    let ledger = RuntimeLedger::new(ResourceVector::default());
    let generation = Generation::new(1).unwrap();
    let scope = ledger.open_scope_next(None, generation).unwrap();
    let inbox = WithdrawalInbox::new(&scope);
    let (mut work, mut payer) = scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Settlement,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Settlement)
        .unwrap();
    work.start().unwrap();
    let part = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(9, 13), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let key = SendKey {
        operation: novarocks_execution_types::testkit::task_operation_id(),
        generation: AttemptActionId::new(NonZeroU64::MIN),
    };
    let mut report = SendMemberReport::new(
        BackendReceiptInput::new(
            key,
            OperationKind::AbortNodeExecution,
            inbox.reserve_standing(&work),
        ),
        FailureRecords::default(),
    );
    report.retain_abort_receipt(part);
    let original = OperationAcknowledgement::worker_receipt(
        key.operation,
        OperationKind::AbortNodeExecution,
        OperationOutcome::Accepted,
        AckPayload::NodeExecution(NodeExecutionReceipt::new(
            part,
            NodeExecutionState::Aborting,
        )),
    );
    report.record(key, original.clone(), false);
    let input = report.receipt_delivery.take().unwrap().unwrap();
    let slot = report.abort_receipt.take().unwrap();
    assert_eq!(slot.original_for_test(), Some(&original));
    assert!(matches!(
        report
            .receipt
            .as_mut()
            .unwrap()
            .retire_ready_after_exit()
            .unwrap(),
        Poll::Pending
    ));
    assert!(matches!(
        inbox.commit(input),
        ExecutorFact::Operation(observation) if observation.generation == key.generation
    ));
    work.body_exited().unwrap();
    work.captures_exited().unwrap();
    let Poll::Ready(Some(retired)) = report
        .receipt
        .as_mut()
        .unwrap()
        .retire_ready_after_exit()
        .unwrap()
    else {
        panic!("original Abort report retired");
    };
    assert_eq!(retired.original, original);
    assert_eq!(slot.original_for_test(), Some(&original));
    payer.finish().unwrap();
    scope.close_external().unwrap();
    ledger.reap_scope_ready(scope.id(), 8).unwrap();
    inbox.finish();
    ledger.remove_scope(scope.id()).unwrap();
    assert!(ledger.is_empty());
}

#[test]
fn backend_report_positions_deliver_exact_progress_and_preserve_refused_ack() {
    let ledger = RuntimeLedger::new(ResourceVector::default());
    let generation = Generation::new(1).unwrap();
    let scope = ledger.open_scope_next(None, generation).unwrap();
    let inbox = WithdrawalInbox::new(&scope);
    let (mut work, mut capacity) = scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Business,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Business)
        .unwrap();
    work.start().unwrap();
    let effect = AttemptActionId::new(NonZeroU64::new(3).unwrap());
    let key = |id| SendKey {
        operation: novarocks_execution_types::testkit::task_operation_id(),
        generation: AttemptActionId::new(NonZeroU64::new(id).unwrap()),
    };
    let header = key(1);
    let cancel = key(2);
    let progress = || BackendProgressInput::new(inbox.reserve_standing(&work));
    let reports = Arc::new(ActorSendReports::new(
        effect,
        SendReportRows {
            started: progress(),
            members: Box::new([
                SendMemberReport::new(
                    BackendReceiptInput::new(
                        header,
                        OperationKind::CreationHeader,
                        inbox.reserve_standing(&work),
                    ),
                    FailureRecords::default(),
                ),
                SendMemberReport::new(
                    BackendReceiptInput::new(
                        cancel,
                        OperationKind::CancelTask,
                        inbox.reserve_standing(&work),
                    ),
                    FailureRecords::default(),
                ),
            ]),
        },
    ));
    let at = MonotonicInstant::from_origin(Duration::from_millis(3));
    reports.send_started(at);
    let started = reports
        .loan()
        .rows
        .as_ref()
        .unwrap()
        .started
        .delivery
        .as_ref()
        .unwrap()
        .as_ref()
        .copied()
        .unwrap();
    let original = OperationAcknowledgement::transport_unknown(
        header.operation,
        OperationKind::CreationHeader,
    );
    reports.record_ack(header, original.clone(), true);
    let acknowledged = reports.loan().rows.as_ref().unwrap().members[0]
        .receipt_delivery
        .as_ref()
        .unwrap()
        .as_ref()
        .copied()
        .unwrap();
    let refused =
        OperationAcknowledgement::transport_unknown(cancel.operation, OperationKind::CancelTask);
    reports.record_ack(
        SendKey {
            generation: header.generation,
            ..cancel
        },
        refused.clone(),
        false,
    );
    work.body_exited().unwrap();
    work.captures_exited().unwrap();
    use SendReportRetirementStep::{Advanced, Pending, Retired};
    let alias = reports.clone();
    let reports = SendReportRetirement::after_join(reports)
        .err()
        .expect("another holder retains the original report ledger");
    assert!(Arc::ptr_eq(&reports, &alias));
    drop(alias);
    let mut retirement = SendReportRetirement::after_join(reports)
        .unwrap_or_else(|_| panic!("same report ledger after producer exit"));
    assert!(matches!(retirement.advance().unwrap(), Pending));
    assert!(matches!(retirement.advance().unwrap(), Pending));
    assert!(matches!(
        retirement.advance().unwrap(),
        Advanced(Some(SendReportReturn::ReceiptRefused {
            key,
            error: BackendReceiptError::WrongSend,
            receipt,
        })) if key == cancel && receipt == refused
    ));
    assert!(matches!(inbox.commit(started),
        ExecutorFact::SendStarted { effect: id, started_at } if id == effect && started_at == at));
    assert!(matches!(retirement.advance().unwrap(), Advanced(None)));
    assert!(matches!(inbox.commit(acknowledged),
        ExecutorFact::Operation(observation) if observation.reply_contract_violation && observation.generation == header.generation
            && observation.reply.operation_id() == header.operation));
    assert!(matches!(
        retirement.advance().unwrap(),
        Advanced(Some(SendReportReturn::Receipt {
            key,
            delivery_error: None,
            receipt: RetiredBackendReceipt { original: receipt, unpublished: None },
            abort_receipt: None,
        })) if key == header && receipt == original
    ));
    assert!(matches!(retirement.advance().unwrap(), Retired));
    inbox.assert_no_result();
    capacity.finish().unwrap();
    scope.close_external().unwrap();
    ledger.reap_scope_ready(scope.id(), 128).unwrap();
    inbox.finish();
    ledger.remove_scope(scope.id()).unwrap();
    assert!(ledger.is_empty());
}

#[test]
fn dropping_an_apply_settles_only_the_generation_that_reached_the_channel_as_unknown() {
    use super::super::settlement::{AcceptedReceipts, PendingReceipt};
    use crate::rpc::task_transport::wire::{AckAddress, SentOperation};
    use novarocks_coordination_types::MonotonicClock;
    #[derive(Debug)]
    struct Clock;
    impl MonotonicClock for Clock {
        fn now(&self) -> MonotonicInstant {
            MonotonicInstant::ORIGIN
        }
    }

    let node_execution = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(9, 13), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    for submitted in [false, true] {
        let key = SendKey {
            operation: novarocks_execution_types::testkit::task_operation_id(),
            generation: AttemptActionId::new(NonZeroU64::MIN),
        };
        let kind = OperationKind::CancelTask;
        let reply = Arc::new(SingleSendReply {
            reports: crate::task_execution::host::failure_lifecycle::CloseReports::new(
                node_execution,
                tokio::time::Instant::now() + std::time::Duration::from_secs(1),
            ),
            key,
            kind,
            value: Mutex::new(None),
            outcome: Mutex::new(None),
        });
        let sent = SentOperation {
            operation_id: key.operation,
            kind,
            address: AckAddress::None,
        };
        let mut receipts = AcceptedReceipts::new(
            vec![PendingReceipt { key, sent }],
            SendReports::Single(reply.clone()),
        );
        if submitted {
            receipts.report_submission(&Clock);
        }
        drop(receipts);
        let ack = reply.value.lock().unwrap().take().unwrap().0;
        assert_eq!(ack.operation_id(), key.operation);
        assert_eq!(
            ack.dispatch_result(),
            if submitted {
                OperationDispatchResult::TransportUnknown
            } else {
                OperationDispatchResult::NonWorkerRejected
            }
        );
    }
}
