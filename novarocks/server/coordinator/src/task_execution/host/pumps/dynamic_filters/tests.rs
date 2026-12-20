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

use super::*;
use crate::{
    rpc::{
        data_runtime::CoordinatorDataRuntime, task_result_transport::TaskReadGrace,
        task_transport::tests::Loopback,
    },
    runtime_filter::install_encoder::CoordinatorRuntimeFilterFeedbackDeclaration,
};
use novarocks_attempt::failure::AttemptFailure;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::{
    completion::ReportSlot,
    exit_work::{PanicSink, run_future_in_generation},
    reported_work::ReportedWork,
    transaction::RuntimeLedger,
};
use novarocks_control_runtime_core::{
    capacity::{ReservationResources, ResourceVector},
    completion::ConsumerKind,
    identity::{ConsumerId, Generation},
    owned_storage::OwnedSlotNeed,
    scope::{WorkAdmission, WorkKind},
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use std::{num::NonZeroU64, time::Duration};

#[tokio::test]
async fn original_dynamic_read_still_settles_after_feedback_stop() {
    use novarocks_rpc_transport::ingress::IngressRejection;
    for rejection in [
        None,
        Some(IngressRejection::BodyLimit.status("wire refusal")),
        Some(tonic::Status::resource_exhausted("wire refusal")),
        Some(tonic::Status::unavailable("wire loss")),
    ] {
        assert_read_during_stop(false, rejection).await;
    }
    assert_read_during_stop(true, None).await;
}

async fn assert_read_during_stop(feedback_closed: bool, rejection: Option<tonic::Status>) {
    let mut peer = Loopback::start().await;
    let transient = rejection
        .as_ref()
        .is_some_and(|s| s.code() == tonic::Code::Unavailable);
    let expected = rejection
        .as_ref()
        .map_or("task wire test peer rejects FetchTaskDynamicFilters", |s| {
            s.message()
        })
        .to_owned();
    if let Some(status) = rejection {
        peer.reject_filter_read(status);
    }
    let process =
        WorkerProcessId::try_from_bytes([1, 1, 1, 1, 1, 1, 0x71, 1, 0x81, 1, 1, 1, 1, 1, 1, 1])
            .unwrap();
    let execution =
        QueryExecutionId::new(QueryId::new(212, 9), AttemptId::new(1).unwrap()).unwrap();
    let task = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        process,
    );
    let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let transport = RpcTaskResultTransport::new(
        Arc::from([peer.descriptor(process)]),
        runtime.clone(),
        TaskReadGrace::new(Duration::from_secs(1)),
    )
    .unwrap();
    let feedback = RuntimeFilterFeedbackState::new(
        execution,
        CoordinatorRuntimeFilterFeedbackDeclaration::default(),
    )
    .unwrap();
    let records = DynamicFilterRecords::new(
        Arc::new(transport),
        Arc::new(feedback),
        #[cfg(novarocks_dev_controls)]
        None,
    );

    let ledger = RuntimeLedger::new(ResourceVector::default());
    let generation = Generation::new(1).unwrap();
    let scope = ledger.open_scope_next(None, generation).unwrap();
    let (work, mut payer) = scope
        .reserve_next(
            generation,
            ReservationResources::new(
                ResourceVector::default(),
                OwnedSlotNeed {
                    work_headers: 1,
                    completions: 1,
                    captures: 1,
                    ..Default::default()
                },
            ),
            WorkKind::Settlement,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Settlement)
        .unwrap();
    let observer = ConsumerId::new(1).unwrap();
    let report = ReportSlot::reserve_next(
        &mut payer,
        generation,
        1,
        [(observer, ConsumerKind::Observer)],
    )
    .unwrap();
    let (custody, exit) =
        ExitCustody::from_admitted(ReportedWork::try_new(work, payer, report.clone()).unwrap());

    let request = AttemptRequestToken::new(NonZeroU64::MIN);
    let failure = HostFailureRef(NonZeroU64::MIN);
    // Core already issued the effect when orderly stop fences new work.
    // When the exact StopPump has also closed feedback, settle locally.
    scope.request_stop().unwrap();
    if feedback_closed {
        records.close_external();
    }
    records
        .register(DynamicReadRegistration {
            request,
            task,
            feedback: PayloadRef(NonZeroU64::MIN),
            failure,
            custody: custody.clone(),
        })
        .unwrap_or_else(|(error, _)| panic!("{error}"));
    let fact = run_future_in_generation(
        exit,
        records.run_admitted_read(
            request,
            task,
            novarocks_execution_types::testkit::task_operation_id(),
            None,
        ),
        PanicSink::new(),
        generation,
    )
    .await
    .unwrap()
    .unwrap();
    let ExecutorFact::DynamicFiltersRead {
        request: actual_request,
        task: actual_task,
        result,
    } = fact
    else {
        panic!("original dynamic read result");
    };
    assert_eq!((actual_request, actual_task), (request, task));
    assert_eq!(peer.filter_read_count(), usize::from(!feedback_closed));
    if transient {
        assert!(matches!(result,DynamicFilterRead::Unavailable(original) if original == failure));
        assert!(records.take_failure(failure).is_none());
    } else if feedback_closed {
        assert!(matches!(result, DynamicFilterRead::Unavailable(original) if original == failure));
        assert!(records.take_failure(failure).is_none());
        assert!(matches!(
            records.records.lock().unwrap().reads[&request].read_error.as_ref(),
            Some(DynamicFilterReadError::Unavailable(detail))
                if detail == "dynamic filter feedback stopped before the original read started"
        ));
    } else {
        assert!(
            matches!(result, DynamicFilterRead::Refused(AttemptFailure::Host(projected)) if projected.original == failure)
        );
        assert!(matches!(
            records.take_failure(failure),
            Some(TaskExecutionError::Schedule(detail)) if detail.contains(&expected)
        ));
    }
    report.consume(observer).unwrap();
    assert!(custody.try_retire().unwrap());
    records.resolve_result(request, false).unwrap();
    assert!(records.take_retired(true).is_some());
    ledger.reap_scope_ready(scope.id(), 8).unwrap();
    scope.close_external().unwrap();
    assert!(scope.join_ready().unwrap());
    drop(records);
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    runtime.drain_original_apply_until(deadline).await.unwrap();
    assert!(runtime.original_apply_joined());
    assert!(peer.settle().await);
}
