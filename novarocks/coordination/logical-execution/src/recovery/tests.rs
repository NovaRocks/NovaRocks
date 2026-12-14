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
use novarocks_coordination_types::{
    ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};

fn recoverable() -> RecoveryInput {
    RecoveryInput {
        mode: RecoveryMode::RestartAttemptBeforeVisibility,
        effect: ExecutionEffect::None,
        failure: AttemptFailureClass::RecoverableInfrastructure,
        output_visible: false,
        attempts_started: 1,
        max_attempts: 2,
        deadline_reached: false,
    }
}

#[test]
fn effect_free_failure_can_enter_replacement_before_visibility() {
    assert_eq!(
        evaluate_recovery(recoverable()),
        RecoveryDecision::BeginReplacement
    );
}

#[test]
fn visibility_and_external_effects_close_recovery_independently() {
    assert_eq!(
        evaluate_recovery(RecoveryInput {
            output_visible: true,
            ..recoverable()
        }),
        RecoveryDecision::Refuse(RecoveryRefusal::OutputVisible)
    );
    assert_eq!(
        evaluate_recovery(RecoveryInput {
            effect: ExecutionEffect::External,
            ..recoverable()
        }),
        RecoveryDecision::Refuse(RecoveryRefusal::ExternalEffect)
    );
}

#[test]
fn unsupported_capability_never_restarts_a_remote_attempt() {
    assert_eq!(
        evaluate_recovery(RecoveryInput {
            failure: AttemptFailureClass::Unsupported,
            ..recoverable()
        }),
        RecoveryDecision::Refuse(RecoveryRefusal::FailureClass)
    );
}

#[test]
fn execution_failure_never_restarts_a_remote_attempt() {
    assert_eq!(
        evaluate_recovery(RecoveryInput {
            failure: AttemptFailureClass::ExecutionFailure,
            ..recoverable()
        }),
        RecoveryDecision::Refuse(RecoveryRefusal::FailureClass)
    );
}

#[test]
fn local_resource_governance_never_restarts_a_remote_attempt() {
    assert_eq!(
        evaluate_recovery(RecoveryInput {
            failure: AttemptFailureClass::ResourceGovernance,
            ..recoverable()
        }),
        RecoveryDecision::Refuse(RecoveryRefusal::FailureClass)
    );
}

#[test]
fn failure_basis_precedes_visibility_budget_and_deadline_refusals() {
    assert_eq!(
        evaluate_recovery(RecoveryInput {
            failure: AttemptFailureClass::ExecutionFailure,
            output_visible: true,
            attempts_started: 2,
            deadline_reached: true,
            ..recoverable()
        }),
        RecoveryDecision::Refuse(RecoveryRefusal::FailureClass)
    );
    assert_eq!(
        evaluate_recovery(RecoveryInput {
            mode: RecoveryMode::NoRecovery,
            failure: AttemptFailureClass::ExecutionFailure,
            ..recoverable()
        }),
        RecoveryDecision::Refuse(RecoveryRefusal::Mode)
    );
}

#[test]
fn a_qualification_unknown_fact_does_not_become_backend_loss() {
    let input = ExecutionFailureInput::new(
        QueryFailureReason::ObservationLost.failure_fact(),
        SafeDetail::truncating("BackendLost is only diagnostic text"),
        ExecutionFailureSite::Coordinator,
    );
    assert_eq!(
        evaluate_recovery(RecoveryInput {
            failure: input.attempt_class(),
            ..recoverable()
        }),
        RecoveryDecision::Refuse(RecoveryRefusal::FailureClass)
    );
}
