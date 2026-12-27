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

//! A foreign status never becomes a Task update or a retry on the real attempt.

use super::fixtures::{Backend, activated, drive, node, task, wire};
use novarocks_attempt::{
    effect::EffectBody,
    error::TaskExecutionError,
    failure::AttemptFailure,
    input::{
        AttemptInput, ExecutorFact, ObservationBatch, ObservationEvent, ObservationFailureKind,
    },
    port_output::{AttemptTerminal, AttemptToLogicalBody},
};
use novarocks_coordination_types::QueryFailureReason;
use novarocks_coordinator_rpc::subscription::SubscriptionError;
use novarocks_coordinator_rpc::wire::CoveredEventValidationError;
use novarocks_execution_types::{
    AttemptId, QueryExecutionId, TaskIdentity, TaskStatus, failure::FailureProjection,
};
use novarocks_rpc_codec::{
    TransportBudget,
    operation::{CoveredCatchUpComplete, CoveredStatusStreamFact},
};

#[tokio::test]
async fn foreign_task_status_is_the_original_terminal_failure() {
    for process in [true, false] {
        let node = node();
        let (mut core, effect, request) = activated(node);
        let expected = task(node);
        let (foreign, kind, validation) = if process {
            (
                TaskIdentity::new(
                    expected.query_execution_id(),
                    expected.stage_id(),
                    expected.task_id(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                ),
                ObservationFailureKind::ProcessMismatch,
                CoveredEventValidationError::ProcessMismatch,
            )
        } else {
            let execution = QueryExecutionId::new(
                expected.query_execution_id().query_id(),
                AttemptId::new(2).unwrap(),
            )
            .unwrap();
            (
                TaskIdentity::new(
                    execution,
                    expected.stage_id(),
                    expected.task_id(),
                    expected.worker_process_id(),
                ),
                ObservationFailureKind::QueryMismatch,
                CoveredEventValidationError::QueryMismatch,
            )
        };
        let mut b = Backend::start(node, TransportBudget::DEFAULT).await;
        b.peer.expect_covered_frames_then_close(vec![wire(
            CoveredStatusStreamFact::Status(TaskStatus::created(foreign)),
            Some(1),
        )]);
        let (row, original) = b.failed_open(effect, &request).await;
        let ObservationEvent::Failed(failure) = row.event else {
            panic!("foreign status must fail")
        };
        assert_eq!(failure.kind, kind);
        assert_eq!(failure.cause.original.0.get(), effect.get());
        assert!(
            matches!(original.cause_for_test::<SubscriptionError>(), SubscriptionError::Validate(actual) if *actual == validation)
        );
        assert_eq!(
            original.preparation_input().fact(),
            QueryFailureReason::PreparationProtocol.failure_fact()
        );
        let expected =
            AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::RpcTransport(failure.cause)));
        let (effects, failures) = drive(
            &mut core,
            AttemptInput::Executor(ExecutorFact::Observations(
                ObservationBatch::new(vec![row]).unwrap(),
            )),
        );
        assert_eq!(failures.as_slice(), std::slice::from_ref(&expected));
        let mut terminals = Vec::new();
        for effect in effects {
            match effect.body {
                EffectBody::Port(message) => {
                    if let AttemptToLogicalBody::AttemptTerminal(terminal) = message.body {
                        terminals.push(terminal);
                    }
                }
                EffectBody::OpenSubscription(_)
                | EffectBody::ObserveProcess { .. }
                | EffectBody::SendBatch { .. } => panic!("a foreign status cannot start recovery"),
                _ => {}
            }
        }
        assert_eq!(terminals, [AttemptTerminal::Failed(expected)]);
        assert!(core.selected_task_failure_for_test().is_none());
        b.finish().await;
    }
}

#[tokio::test]
async fn wrong_generation_and_malformed_wire_keep_distinct_original_causes() {
    let mut b = Backend::start(node(), TransportBudget::DEFAULT).await;
    b.peer.expect_covered_frames_then_close(vec![wire(
        CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
            generation: 2,
            initial_cut: 0,
        }),
        None,
    )]);
    b.peer
        .expect_covered_frames_then_close(vec![Default::default()]);
    for n in [1, 2] {
        let (row, error) = b.failed(n).await;
        let ObservationEvent::Failed(failure) = row.event else {
            panic!("expected protocol failure")
        };
        assert_eq!(failure.kind, ObservationFailureKind::ProtocolViolation);
        match (n, error.cause_for_test::<SubscriptionError>()) {
            (1, SubscriptionError::Validate(CoveredEventValidationError::Protocol(_)))
            | (2, SubscriptionError::Decode(_)) => {}
            _ => panic!("expected a typed codec or generation failure"),
        }
    }
    b.finish().await;
}
