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

//! Original fan-in uses the same fixed prepaid mailbox geometry.
use super::progress::{assert_actual_exit, completed, finish_with_history, until};
use crate::fixtures::{AttemptCase, AttemptScript, CoordinatorFixture, LogicalCase, LogicalScript};
use novarocks_coordination_types::{
    AttemptActionId, AttemptConvergenceClosure, AttemptIssueSettlement,
    AttemptNodeExecutionConvergence, ExecutionFailure, ExecutionFailureInput, ExecutionFailureSite,
    IdSeed, OperationIds, QueryFailureReason,
    logical_port::{AttemptTerminal, AttemptToLogicalBody},
};
use novarocks_execution_types::{
    NodeExecutionRef, OperationOutcome, SafeDetail, failure::FailureProjection,
};
use novarocks_logical_execution::effect::{BackendEffect, ConsumerEffect, LogicalEffectBody};
use novarocks_query::coordination::executor::GovernanceObligationState;
use std::{num::NonZeroU64, sync::Arc};

fn original_failure(node_execution: NodeExecutionRef, detail: &'static str) -> ExecutionFailure {
    ExecutionFailure::from_input(ExecutionFailureInput::new(
        QueryFailureReason::BackendLost.failure_fact(),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Backend {
            process: node_execution.worker_process_id(),
        },
    ))
}
fn remote_positive(roster: &[NodeExecutionRef], established: bool) -> AttemptToLogicalBody {
    AttemptToLogicalBody::ConvergenceProgress {
        local_exited: false,
        closure: Some(Arc::new(AttemptConvergenceClosure::Evidence(
            roster
                .iter()
                .copied()
                .map(|p| {
                    (
                        p,
                        if established {
                            AttemptNodeExecutionConvergence::ClosureAcknowledged
                        } else {
                            AttemptNodeExecutionConvergence::NeverEstablished
                        },
                    )
                })
                .collect(),
        ))),
        lifecycle_runtime_filters: None,
    }
}
async fn settle_script_attempt(
    fixture: &mut CoordinatorFixture,
    logical: &LogicalCase,
    attempt: &AttemptCase,
    roster: &[NodeExecutionRef],
    established: bool,
) {
    // The script models the remote Worker closure separately from the local
    // attempt lifetime. Neither this Evidence nor RunCompleted is local exit.
    let remote = attempt.script.enqueue(remote_positive(roster, established));
    logical.script.run.open();
    let remote_settled = until(fixture, logical, |actual| {
        let original = actual
            .governor
            .iter()
            .filter(|row| row.activation == attempt.activation)
            .collect::<Vec<_>>();
        attempt.script.published().contains(&remote)
            && !original.is_empty()
            && original
                .iter()
                .all(|row| row.state == GovernanceObligationState::Resolved)
            && actual.cleanup.iter().any(|effect| {
                matches!(effect,
                BackendEffect::FinishResources { activation } if *activation == attempt.activation)
            })
    })
    .await;
    assert!(!remote_settled.effects.iter().any(|effect| matches!(effect,
        LogicalEffectBody::AttemptLifecycleDiagnostic(diagnostic) if diagnostic.activation == attempt.activation)),
        "remote closure and the original Run completion must not manufacture the independent local exit");
    // This is an explicit fact from the approved AP backend model after its
    // scripted local work settles. It is not inferred from Scope closure or
    // from the Backend Run result; actual AP HostExit is checked after finish.
    let local = attempt
        .script
        .enqueue(AttemptToLogicalBody::ConvergenceProgress {
            local_exited: true,
            closure: None,
            lifecycle_runtime_filters: None,
        });
    until(fixture, logical, |actual| attempt.script.published().contains(&local)
        && actual.effects.iter().any(|effect| matches!(effect,
            LogicalEffectBody::AttemptLifecycleDiagnostic(diagnostic) if diagnostic.activation == attempt.activation))).await;
}

async fn establish_all(
    fixture: &mut CoordinatorFixture,
    logical: &LogicalCase,
    attempt: &AttemptCase,
    roster: &[NodeExecutionRef],
) {
    for (index, &node_execution) in roster.iter().enumerate() {
        let send = AttemptActionId::new(NonZeroU64::new(6000 + index as u64).unwrap());
        let operation_id = OperationIds::new(IdSeed::new(6000 + index as u128, 701)).issue();
        for settlement in [
            AttemptIssueSettlement::TransportOwned,
            AttemptIssueSettlement::Worker(OperationOutcome::Accepted),
        ] {
            let action = attempt
                .script
                .enqueue(AttemptToLogicalBody::HeaderDispatch {
                    send,
                    node_execution,
                    operation_id,
                    settlement,
                });
            until(fixture, logical, |actual| {
                attempt.script.published().contains(&action) && !actual.fact_occupied
            })
            .await;
            assert_eq!(
                attempt
                    .script
                    .published()
                    .iter()
                    .filter(|&&sent| sent == action)
                    .count(),
                1
            );
        }
    }
}

#[tokio::test]
async fn original_roster_confirms_every_header_before_success() {
    let mut fixture = CoordinatorFixture::new();
    let script = LogicalScript::default();
    let start = LogicalScript::start(8301, 3);
    let activation = start.first_attempt.activation;
    let logical = fixture.install_logical(start, script);
    let current = fixture
        .activate_attempt(
            &logical,
            logical.start.first_attempt.activation,
            AttemptScript::default(),
        )
        .await;
    let roster = &logical.start.first_attempt.node_executions;
    establish_all(&mut fixture, &logical, &current, roster).await;
    current
        .script
        .enqueue(AttemptToLogicalBody::AttemptTerminal(
            AttemptTerminal::Completed,
        ));
    logical.script.run.open();
    let actual = until(&mut fixture, &logical, completed).await;
    assert!(!actual.failed);
    assert_eq!(
        actual
            .effects
            .iter()
            .filter(|effect| matches!(
                effect,
                LogicalEffectBody::Consumer(ConsumerEffect::PublishCompletion)
            ))
            .count(),
        1
    );
    assert!(!actual.effects.iter().any(|effect| matches!(
        effect,
        LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(_))
    )));
    assert!(
        current
            .script
            .received()
            .iter()
            .all(|message| message.activation == activation)
    );
    settle_script_attempt(&mut fixture, &logical, &current, roster, true).await;
    let history = finish_with_history(&mut fixture).await;
    assert_actual_exit(&fixture, &logical, &current, &history);
}

#[tokio::test]
async fn fixed_logical_mailbox_capacity_is_independent_of_the_initial_node_execution_fan_in() {
    let mut fixture = CoordinatorFixture::new();
    let first_start = LogicalScript::start(8302, 1);
    let larger_start = LogicalScript::start(8303, 4);
    let first = fixture.install_logical(first_start, LogicalScript::default());
    let larger = fixture.install_logical(larger_start, LogicalScript::default());
    let first_attempt = fixture
        .activate_attempt(
            &first,
            first.start.first_attempt.activation,
            AttemptScript::default(),
        )
        .await;
    let larger_attempt = fixture
        .activate_attempt(
            &larger,
            larger.start.first_attempt.activation,
            AttemptScript::default(),
        )
        .await;
    assert_eq!(
        fixture.observe(&first).geometry_mailbox,
        fixture.observe(&larger).geometry_mailbox
    );
    for (logical, attempt) in [(&first, &first_attempt), (&larger, &larger_attempt)] {
        let roster = &logical.start.first_attempt.node_executions;
        let failure = original_failure(roster[0], "original fixture failure");
        let terminal = attempt
            .script
            .enqueue(AttemptToLogicalBody::AttemptTerminal(
                AttemptTerminal::Failed(failure.clone()),
            ));
        let accepted = until(&mut fixture, logical, |actual| {
            attempt.script.published().contains(&terminal)
                && actual.effects.iter().any(|effect| {
                    matches!(effect,
                LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(error))
                if error.execution_failure() == Some(failure.input()))
                })
        })
        .await;
        assert!(
            !accepted.failed,
            "an original business failure is not a Core infrastructure failure"
        );
        assert!(!accepted.effects.iter().any(|effect| matches!(
            effect,
            LogicalEffectBody::Consumer(ConsumerEffect::PublishCompletion)
        )));
        settle_script_attempt(&mut fixture, logical, attempt, roster, false).await;
    }
    let history = finish_with_history(&mut fixture).await;
    assert_actual_exit(&fixture, &first, &first_attempt, &history);
    assert_actual_exit(&fixture, &larger, &larger_attempt, &history);
}
