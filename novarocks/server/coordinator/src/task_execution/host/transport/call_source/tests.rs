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

//! Exercise original fenced replies and the corresponding Join before report reuse.

use super::*;
use crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope;
use crate::task_execution::host::{
    custody::{TransportRetirements, TransportSourceEvent},
    port::{facts::FactRole, test_support::*},
};
use novarocks_attempt::effect::{AttemptEffect, EffectClass};
use novarocks_attempt::port_output::{AttemptToLogical, AttemptToLogicalBody};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_control_runtime::causal_input::CausalInputObligation;
use novarocks_control_runtime_core::mailbox::InputClass;
use novarocks_coordination_types::{IdSeed, OperationIds, logical_port::LogicalToAttempt};
use novarocks_execution_types::NodeExecutionRef;
use std::time::Duration;

#[tokio::test]
async fn retained_port_start_fence_preserves_original_reply_and_actual_join_retirement() {
    for (replied, owner_failed) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut f = std::mem::ManuallyDrop::new(Fixture::new());
        let mut ids = OperationIds::new(IdSeed::new(71, 1));
        let node_execution = NodeExecutionRef::new(
            activation().execution(),
            CoordinatorProcessId::try_from_bytes(ids.issue().to_bytes()).unwrap(),
            WorkerProcessId::try_from_bytes(ids.issue().to_bytes()).unwrap(),
        );
        let effect = AttemptEffectEnvelope::new(AttemptEffect {
            id: action(71),
            class: EffectClass::Settlement,
            body: EffectBody::Port(AttemptToLogical {
                activation: activation(),
                action: action(71),
                body: AttemptToLogicalBody::HeaderDispatch {
                    send: action(69),
                    node_execution,
                    operation_id: ids.issue(),
                    settlement:
                        novarocks_coordination_types::AttemptIssueSettlement::TransportOwned,
                },
            }),
        });
        let position = CausalInputObligation::reserve_admitted(
            &f.runtime,
            &f.attempt.registration,
            f.logical.registration.actor(),
            InputClass::Lifecycle,
            &f.attempt.work,
        )
        .unwrap();
        let mut calls = AttemptCallSource::new(
            &f.attempt.work,
            &f.attempt.payer,
            EPOCH,
            OBSERVER,
            AttemptCallOwner::LogicalPort(FactRole::Lifecycle),
            position,
        );
        let ticket = f.emit(false, CoordinatorEffect::Attempt(effect.clone()));
        if !owner_failed {
            f.attempt.scope.request_stop().unwrap();
        }
        let result = calls.prepay(&effect).unwrap().unwrap();
        let mut job = calls.bind(&ticket, result);
        let mut retirements = TransportRetirements::new(
            f.runtime.clone(),
            f.attempt.registration.clone(),
            tokio::runtime::Handle::current(),
            1,
        );
        retirements
            .track(effect, job.transport.take().unwrap())
            .unwrap_or_else(|_| panic!("same original retained Join"));
        let failure_position = if owner_failed {
            Some(
                f.runtime
                    .reserve_admitted_input_for(
                        &f.attempt.registration,
                        f.attempt.registration.actor(),
                        InputClass::Lifecycle,
                        &f.attempt.work,
                    )
                    .unwrap()
                    .into_standing_input()
                    .unwrap_or_else(|_| panic!("same original failure role")),
            )
        } else {
            None
        };
        if replied {
            let reply = LogicalToAttempt {
                activation: activation(),
                body: novarocks_coordination_types::LogicalToAttemptBody::SealRequest {
                    token: novarocks_coordination_types::AttemptRequestToken::new(
                        std::num::NonZeroU64::new(71).unwrap(),
                    ),
                },
            };
            let lp_effect = logical_effect(72, reply.clone(), &f.logical.payer);
            let lp = f.emit(true, lp_effect);
            // Queue the original failure first in the SAME Lifecycle
            // class, then commit the LP reply before any AP poll. This
            // exercises an actual queued reply surviving its owner fence.
            if let Some(original) = &failure_position {
                original
                    .fill(CoordinatorInput::LogicalInfrastructureFailed)
                    .unwrap();
            }
            job.result
                .fill_event_from_effect(
                    &f.runtime,
                    &lp,
                    None,
                    CoordinatorInput::Attempt(Box::new(AttemptInput::Port(reply.clone()))),
                )
                .unwrap();
            f.runtime.effect_completed(lp).unwrap();
        }
        f.runtime.effect_completed(ticket).unwrap();
        let proof = if owner_failed {
            if !replied {
                failure_position
                    .as_ref()
                    .unwrap()
                    .fill(CoordinatorInput::LogicalInfrastructureFailed)
                    .unwrap();
            }
            f.consume();
            Some(
                f.runtime
                    .failure_proof_for(&f.attempt.registration)
                    .unwrap(),
            )
        } else {
            f.attempt.scope.request_stop().unwrap();
            None
        };
        let mut cleanup = None;
        super::super::handoff_actor_transport(&tokio::runtime::Handle::current(), job)
            .unwrap_or_else(|_| panic!("same tracked original metadata job"));
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                f.consume();
                while let Some(turn) = f.runtime.claim_host_actor() {
                    let more = if turn.matches_registration(&f.attempt.registration) {
                        let progress = retirements.progress(&turn, 8, |_, event| match event {
                            TransportSourceEvent::Result(original) => {
                                if let Some(proof) = &proof {
                                    let original = calls
                                        .accept_after_owner_failure(original, proof)
                                        .unwrap_or_else(|_| {
                                            panic!("same actual failed-actor result")
                                        });
                                    let work = calls.reserve_disposal().unwrap();
                                    let header = work.work().retirement_observer();
                                    let disposal =
                                        crate::task_execution::host::custody::HostDisposal::start(
                                            &tokio::runtime::Handle::current(),
                                            work,
                                            OBSERVER,
                                            original,
                                            drop,
                                        )
                                        .unwrap_or_else(
                                            |_| panic!("same original failed result disposal"),
                                        );
                                    assert!(cleanup.replace((disposal, header)).is_none());
                                } else {
                                    calls
                                        .accept(original)
                                        .unwrap_or_else(|_| panic!("original unused call result"));
                                }
                            }
                            TransportSourceEvent::Retired => calls.transport_retired(action(71)),
                            _ => panic!("unused call has no transport failure or extra report"),
                        });
                        calls.retire_result().unwrap();
                        progress.more
                    } else {
                        false
                    };
                    turn.release(more).unwrap();
                }
                if let Some((original, header)) = &cleanup {
                    let wake = retirements.host_waker();
                    match original.poll_complete(&mut std::task::Context::from_waker(&wake)) {
                        std::task::Poll::Ready(Ok(())) => {
                            if calls.reap_disposal(header).unwrap() {
                                cleanup = None;
                            }
                        }
                        std::task::Poll::Ready(Err(error)) => {
                            panic!("original failed result disposal: {error:?}")
                        }
                        std::task::Poll::Pending => {}
                    }
                }
                if retirements.is_empty() && calls.is_quiescent() && cleanup.is_none() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let seen = f.attempt.seen.lock().unwrap();
        assert_eq!(
            seen.iter()
                .filter(|input| matches!(input,
            CoordinatorInput::Attempt(input) if matches!(input.as_ref(), AttemptInput::Port(_))))
                .count(),
            usize::from(replied && !owner_failed),
            "no fabricated reply or withdrawal"
        );
        drop(seen);
        if let Some(mut original) = failure_position {
            use novarocks_control_runtime::actor_turn::FailureSourceState;
            let actor = f.attempt.registration.actor();
            let FailureSourceState::ClosedPending(input) =
                f.runtime.failure_source_state(actor).unwrap()
            else {
                panic!("same original failure supervisor batch");
            };
            assert!(
                f.runtime
                    .committed_effects(actor, input)
                    .unwrap()
                    .is_empty()
            );
            f.runtime.retire_input(actor, input).unwrap();
            assert!(original.retire_ready_after_exit().unwrap());
            original.close_after_exit().unwrap();
            assert!(f.runtime.take_failure_payload(actor).unwrap().is_some());
        }
        calls.close_idle().unwrap();
        drop(calls.take_drained_owner().unwrap());
        assert!(calls.is_drained());
        std::mem::ManuallyDrop::into_inner(f).finish();
    }
}
