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

use super::*;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::ExecutionFailure;
use novarocks_coordination_types::{
    ExecutionFailureSite, IdSeed, OperationIds, QueryFailureReason,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};

fn execution(attempt: u64) -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(21, 22), AttemptId::new(attempt).unwrap()).unwrap()
}
fn activation(attempt: u64, actor: u64, generation: u64) -> AttemptActivationIdentity {
    AttemptActivationIdentity::from_parts(actor, execution(attempt), generation)
}
fn initial() -> AttemptActivationIdentity {
    activation(1, 17, 9)
}
fn state(output: LogicalOutputMode) -> LogicalExecutionState {
    LogicalExecutionState::new(initial(), output)
}
fn original(seed: u128, detail: &str) -> ExecutionFailureInput {
    let backend = WorkerProcessId::try_from_bytes(
        OperationIds::new(IdSeed::new(seed, 100)).issue().to_bytes(),
    )
    .unwrap();
    ExecutionFailureInput::new(
        QueryFailureReason::BackendLost.failure_fact(),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Backend { process: backend },
    )
}
fn failure() -> ExecutionFailure {
    ExecutionFailure::from_input(original(1, "original failed backend"))
}
#[test]
fn initial_attempt_requires_exact_running_capability_once() {
    let mut state = state(LogicalOutputMode::CompletionOnly);
    assert_eq!(
        state.mark_running(activation(1, 17, 1)),
        Err(ActorStateError::StaleActivation)
    );
    assert_eq!(
        state.mark_running(activation(1, 18, 9)),
        Err(ActorStateError::StaleActivation)
    );
    state.mark_running(initial()).unwrap();
    assert_eq!(
        state.mark_running(initial()),
        Err(ActorStateError::WrongPhase)
    );
    state
        .conclude(initial(), LogicalConclusion::Succeeded)
        .unwrap();
    assert_eq!(state.conclusion(), Some(LogicalConclusion::Succeeded));
    assert_eq!(state.check_invariants(), Ok(()));
}

#[test]
fn completion_only_execution_cannot_enter_result_delivery() {
    let mut state = state(LogicalOutputMode::CompletionOnly);
    state.mark_running(initial()).unwrap();
    assert_eq!(
        state.mark_output_visible(initial()),
        Err(ActorStateError::WrongPhase)
    );
    assert_eq!(
        state.commit_stream_success(initial()),
        Err(ActorStateError::WrongPhase)
    );
    state
        .conclude(initial(), LogicalConclusion::Succeeded)
        .unwrap();
}

#[test]
fn streamed_success_requires_the_visibility_owner_end_decision() {
    let mut state = state(LogicalOutputMode::ResultStream);
    state.mark_running(initial()).unwrap();
    assert_eq!(
        state.conclude(initial(), LogicalConclusion::Succeeded),
        Err(ActorStateError::SuccessRequiresEndOfStream)
    );
    state.commit_stream_success(initial()).unwrap();
    assert_eq!(state.conclusion(), Some(LogicalConclusion::Succeeded));
    assert!(
        !state.output_visible(),
        "empty success need not claim a visible data packet"
    );
}

#[test]
fn failure_wins_before_success_eos_authorization() {
    let mut state = state(LogicalOutputMode::ResultStream);
    state.mark_running(initial()).unwrap();
    state
        .conclude(initial(), LogicalConclusion::Failed)
        .unwrap();
    assert_eq!(
        state.commit_stream_success(initial()),
        Err(ActorStateError::AlreadyConcluded)
    );
    assert_eq!(state.conclusion(), Some(LogicalConclusion::Failed));
}

#[test]
fn committed_stream_success_is_not_a_provisional_eof_permit() {
    let mut state = state(LogicalOutputMode::ResultStream);
    state.mark_running(initial()).unwrap();
    state.commit_stream_success(initial()).unwrap();
    for late in [LogicalConclusion::Failed, LogicalConclusion::Cancelled] {
        assert_eq!(
            state.conclude(initial(), late),
            Err(ActorStateError::AlreadyConcluded)
        );
    }
    assert_eq!(state.conclusion(), Some(LogicalConclusion::Succeeded));
    assert_eq!(state.check_invariants(), Ok(()));
}

#[test]
fn success_and_attempt_identity_cannot_cross_actor_instances() {
    let mut state = state(LogicalOutputMode::ResultStream);
    state.mark_running(initial()).unwrap();
    let foreign = activation(1, 18, 9);
    assert_eq!(
        state.commit_stream_success(foreign),
        Err(ActorStateError::StaleActivation)
    );
    assert_eq!(
        state.record_original_attempt_failure(foreign, original(2, "foreign")),
        Err(ActorStateError::StaleActivation)
    );
    assert_eq!(state.conclusion(), None);
    assert!(state.accepted_failure().is_none());
}

#[test]
fn construction_failure_is_a_stable_statement_failure() {
    let mut state = state(LogicalOutputMode::ResultStream);
    let input = ExecutionFailureInput::new(
        QueryFailureReason::ResultProtocol.failure_fact(),
        SafeDetail::truncating("schema construction failed"),
        ExecutionFailureSite::Coordinator,
    );
    state
        .record_original_attempt_failure(initial(), input.clone())
        .unwrap();
    state
        .conclude(initial(), LogicalConclusion::Failed)
        .unwrap();
    assert_eq!(
        state.mark_running(initial()),
        Err(ActorStateError::AlreadyConcluded)
    );
    assert_eq!(state.accepted_failure(), Some(&input));
    assert_eq!(state.phase(), ExecutionPhase::Converging);
}

#[test]
fn original_author_can_refine_its_failure_before_conclusion() {
    let mut state = state(LogicalOutputMode::CompletionOnly);
    state.mark_running(initial()).unwrap();
    let earlier = original(2, "earlier accepted cause");
    let original = original(3, "same original author selected the authoritative cause");
    state
        .record_original_attempt_failure(initial(), earlier)
        .unwrap();
    state
        .record_original_attempt_failure(initial(), original.clone())
        .unwrap();
    assert_eq!(state.accepted_failure(), Some(&original));
}

#[test]
fn stale_failure_generation_cannot_replace_an_original_cause() {
    let mut state = state(LogicalOutputMode::CompletionOnly);
    let original = original(3, "same original cause");
    state
        .record_original_attempt_failure(initial(), original.clone())
        .unwrap();
    assert_eq!(
        state.record_original_attempt_failure(activation(1, 17, 8), failure().input().clone()),
        Err(ActorStateError::StaleActivation)
    );
    assert_eq!(state.accepted_failure(), Some(&original));
}

#[test]
fn internal_ready_closes_the_original_execution() {
    let mut state = state(LogicalOutputMode::InternalResultStream);
    state.mark_running(initial()).unwrap();
    assert!(!state.output_visible());
    state.accept_computation_ready(initial()).unwrap();
    assert!(state.output_visible());
    assert_eq!(
        state.conclusion(),
        Some(LogicalConclusion::ComputationReady)
    );
    assert_eq!(
        state.conclude(initial(), LogicalConclusion::Cancelled),
        Err(ActorStateError::AlreadyConcluded)
    );
}
