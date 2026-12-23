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

use crate::authorization::part3_support::*;
use crate::support::*;
use novarocks_logical_execution::facts::CleanupPath;
use std::time::Duration;
#[test]
fn g9b3_1071_unissued_nonempty_roster_never_fabricates_original_local_exit() {
    let mut f = Fixture::new(LogicalOutputMode::CompletionOnly);
    // Hold the original activation result across cancellation.
    f.send(LogicalInput::Started);
    let register = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Governance(GovernanceEffect::RegisterObligation { .. })
        )
    });
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    f.ack(
        register.action,
        ActionResult::Governance(GovernanceFact::ObligationRegistered {
            activation: activation(1),
        }),
    );
    assert!(!f.core.facts().attempt().activated);
    assert!(!f.core.facts().attempt().all_node_executions_closed);
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
    )));

    // Cancellation did not recall the already issued activation. Only its
    // original refusal can establish that the dormant owner still applies.
    no_finish(&f);
    let activate = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
        )
    });
    f.ack(
        activate.action,
        ActionResult::Backend(BackendFact::Failed {
            execution: activation(1).execution(),
            failure: FailureReport {
                error: novarocks_logical_execution::failure::query_failure(
                    novarocks_coordination_types::QueryFailureReason::PreparationProtocol,
                    "activation refused after cancellation",
                ),
                original_attempt_failure: None,
            },
        }),
    );
    assert!(f.core.facts().attempt().all_node_executions_closed);
    let resolve = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { .. })
        )
    });
    f.ack(
        resolve.action,
        ActionResult::Governance(GovernanceFact::ObligationResolved {
            activation: activation(1),
        }),
    );
    let resources = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::FinishResources { .. })
        )
    });
    assert!(!f.core.facts().attempt().cleanup_complete);
    f.result(
        resources.action,
        ActionResult::Backend(BackendFact::DormantConverged {
            execution: activation(1).execution(),
        }),
    );
    assert!(!f.core.facts().attempt().cleanup_complete);
    assert!(!f.core.facts().protocol_join_ready());
    f.exit(resources.action);
    assert!(f.core.facts().attempt().cleanup_complete);
}

#[test]
fn unknown_remote_tracking_selects_abandon_and_never_fabricates_local_exit_in_either_action_order()
{
    for exit_first in [false, true] {
        let mut f = started();
        f.send(LogicalInput::Cancelled(
            novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
        ));
        no_finish(&f);
        f.now = MonotonicInstant::from_origin(Duration::from_millis(100));
        f.send(LogicalInput::Timer);
        assert!(f.core.facts().attempt().cleanup_path.is_none());
        f.port(AttemptToLogicalBody::ConvergenceProgress {
            local_exited: false,
            lifecycle_runtime_filters: None,
            closure: Some(RemoteClosure::TrackingEnded),
        });
        let attempt = f.core.facts().attempt();
        assert!(attempt.remote_tracking_ended);
        assert!(!attempt.all_node_executions_closed);
        assert!(!attempt.cleanup_complete);
        assert_eq!(
            attempt.cleanup_path,
            Some(CleanupPath::EndTrackingThenAbandon)
        );
        let ending = f.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Governance(GovernanceEffect::EndRemoteTracking { .. })
            )
        });
        if exit_first {
            f.exit(ending.action);
        }
        f.result(
            ending.action,
            ActionResult::Governance(GovernanceFact::RemoteTrackingEnded {
                activation: activation(1),
            }),
        );
        if !exit_first {
            assert!(!f.effects.iter().any(|e| matches!(
                e.body,
                LogicalEffectBody::Backend(BackendEffect::AbandonResources { .. })
            )));
            f.exit(ending.action);
        }
        let resources = f.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Backend(BackendEffect::AbandonResources { .. })
            )
        });
        assert!(!f.core.facts().attempt().all_node_executions_closed);
        assert_eq!(
            f.core.facts().attempt().cleanup_path,
            Some(CleanupPath::EndTrackingThenAbandon)
        );
        if exit_first {
            f.exit(resources.action);
        }
        f.result(
            resources.action,
            ActionResult::Backend(BackendFact::Applied),
        );
        f.port(AttemptToLogicalBody::ConvergenceProgress {
            local_exited: true,
            closure: None,
            lifecycle_runtime_filters: None,
        });
        if !exit_first {
            assert!(!f.core.facts().attempt().cleanup_complete);
            f.exit(resources.action);
        }
        assert!(f.core.facts().attempt().cleanup_complete);
        assert!(!f.effects.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Backend(BackendEffect::FinishResources { .. })
                | LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { .. })
        )));
        assert!(
            !f.core.facts().protocol_join_ready(),
            "the original backend run action is still held"
        );
        ack_housekeeping(&mut f);
    }
}

#[test]
fn original_activation_is_checked_before_unknown_closure_members_without_mutation() {
    let mut f = started();
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    let original = f.core.facts().attempt().all_node_executions_closed;
    let wrong_actor = AttemptActivationIdentity::from_parts(
        999,
        activation(1).execution(),
        activation(1).generation(),
    );
    struct Sink(Vec<LogicalEffect>);
    impl EffectSink for Sink {
        fn emit(&mut self, effect: LogicalEffect) {
            self.0.push(effect);
        }
    }
    for (activation, expected) in [
        (
            wrong_actor,
            novarocks_logical_execution::CoreFault::ForeignActivation,
        ),
        (
            AttemptActivationIdentity::from_parts(
                activation(1).actor().get(),
                novarocks_execution_types::QueryExecutionId::new(
                    novarocks_execution_types::QueryId::new(900, 901),
                    novarocks_execution_types::AttemptId::new(1).unwrap(),
                )
                .unwrap(),
                activation(1).generation(),
            ),
            novarocks_logical_execution::CoreFault::ForeignExecution,
        ),
    ] {
        let mut sink = Sink(Vec::new());
        assert_eq!(
            f.core.handle(
                f.now,
                LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                    activation,
                    body: AttemptToLogicalBody::ConvergenceProgress {
                        local_exited: false,
                        lifecycle_runtime_filters: None,
                        closure: Some(RemoteClosure::AllClosed),
                    },
                })),
                &mut sink
            ),
            Err(expected)
        );
        assert!(sink.0.is_empty());
        assert_eq!(
            f.core.facts().attempt().all_node_executions_closed,
            original
        );
    }
}

#[test]
fn coordinator_drain_stop_carries_the_same_core_authored_typed_cancellation() {
    use novarocks_logical_execution::cancel::{LogicalCancellationReason, cancellation_decision};
    let mut f = started();
    let expected =
        cancellation_decision(LogicalCancellationReason::CoordinatorDrainDeadlineExceeded);
    f.send(LogicalInput::Cancelled(
        LogicalCancellationReason::CoordinatorDrainDeadlineExceeded,
    ));
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(f.core.facts().failure(), Some(&expected.failure));
    {
        let stops: Vec<_> = f
            .effects
            .iter()
            .filter_map(|effect| match &effect.body {
                LogicalEffectBody::AttemptPort(message) => match &message.body {
                    LogicalToAttemptBody::Stop { reason, failure } => {
                        Some((message.activation, *reason, failure))
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect();
        assert_eq!(stops.len(), 1);
        assert_eq!(stops[0].0, activation(1));
        assert_eq!(
            stops[0].1,
            novarocks_coordination_types::AttemptStopReason::DrainDeadline
        );
        assert_eq!(
            stops[0].2.input(),
            expected.failure.execution_failure().unwrap()
        );
    }
    f.send(LogicalInput::Cancelled(
        LogicalCancellationReason::Requested,
    ));
    assert_eq!(f.core.facts().failure(), Some(&expected.failure));
    assert_eq!(f.effects.iter().filter(|effect|matches!(&effect.body,LogicalEffectBody::AttemptPort(message)if matches!(message.body,LogicalToAttemptBody::Stop{..}))).count(),1);
}

#[path = "part3/remaining.rs"]
mod remaining;
