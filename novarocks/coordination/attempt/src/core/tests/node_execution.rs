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

//! An earlier physical dispatch is independent of newer transport ownership.

use super::*;
#[test]
fn delayed_start_keeps_original_source_bootstrap_and_duplicate_checks() {
    let mut core = Core::new(start(), crate::test_support::test_budget().price).unwrap();
    assert!(
        core.handle(
            core.now,
            claim(core.sources.observation),
            AttemptInput::StartProtocol
        )
        .is_err()
    );
    let step = core
        .handle(core.now, claim(core.sources.actor), AttemptInput::Bootstrap)
        .unwrap();
    assert!(step.effects.is_empty());
    let step = core
        .handle(
            core.now,
            claim(core.sources.actor),
            AttemptInput::StartProtocol,
        )
        .unwrap();
    assert_eq!(
        step.selection,
        InputSelection::Prefer(core.sources.publication)
    );
    assert!(
        core.handle(
            core.now,
            claim(core.sources.actor),
            AttemptInput::StartProtocol
        )
        .is_err()
    );
}
#[test]
fn admission_epochs_must_cover_every_original_process() {
    let mut input = start();
    input.plan.headers.pop_first();
    assert!(Core::new(input, crate::test_support::test_budget().price).is_err());
}
#[test]
fn older_header_confirmation_survives_newer_unsent_without_a_second_activation() {
    let mut input = start();
    input.plan.transport.ordinary_request_max_bytes = 261;
    let (mut core, step) = boot(input);
    let (first, batch) = batches(&step).next().unwrap();
    let header = batch.header().unwrap();
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(batch.backend)
        .unwrap();
    assert!(batch.items().is_empty());
    submit(&mut core, first, lost(header));
    let due = core.next_deadline().unwrap();
    let step2 = core
        .handle(due, claim(core.sources.actor), AttemptInput::Timer)
        .unwrap();
    let (second, replay) = batches(&step2).next().unwrap();
    assert_ne!(first, second);
    assert_eq!(
        replay.header().unwrap().operation_id(),
        header.operation_id()
    );
    let step3 = submit(&mut core, first, confirmed(header));
    assert!(step3.effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::HeaderDispatch{send,settlement:Settlement::Worker(OperationOutcome::Accepted),..} if send==first))));
    assert_eq!(
        step3
            .effects
            .iter()
            .filter(|e| matches!(e.body, EffectBody::OpenSubscription(_)))
            .count(),
        1
    );
    assert_eq!(batches(&step3).count(), 1);
    let step4 = core
        .handle(
            due,
            claim(core.sources.transport),
            AttemptInput::Executor(ExecutorFact::Withdrawn {
                effect: second,
                outcome: WithdrawalOutcome::DefinitelyUnsent,
            }),
        )
        .unwrap();
    assert!(
        core.execution
            .remote_node_execution(p)
            .unwrap()
            .acknowledged()
    );
    assert!(step4.effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::HeaderDispatch{send,settlement:Settlement::DefinitelyUnsent,..} if send==second))));
    assert!(!step4.effects.iter().any(|e| matches!(
        e.body,
        EffectBody::OpenSubscription(_) | EffectBody::SendBatch { .. }
    )));
    assert!(!core.retries.contains_key(&header.operation_id()));
}
#[test]
fn creation_replay_after_confirmed_replacement_does_not_reopen_counter_observation() {
    let (mut core, initial) = boot(start());
    let (send, batch) = batches(&initial).next().unwrap();
    let header = batch.header().unwrap();
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(batch.backend)
        .unwrap();
    let other = core
        .convergence
        .exact
        .iter()
        .find(|&&q| q != p)
        .unwrap()
        .worker_process_id();
    assert!(!batch.items().is_empty());
    submit(&mut core, send, lost(header));
    for op in batch.items() {
        submit(&mut core, send, lost(op));
    }
    assert!(
        !core
            .execution
            .remote_node_execution(p)
            .unwrap()
            .counts
            .is_empty()
    );
    let observation = MembershipObservation::ExactReplacement(other);
    let observed = core
        .handle(
            core.now,
            claim(core.sources.membership),
            AttemptInput::Membership(MembershipView {
                revision: 1,
                processes: [(p, observation)].into_iter().collect(),
            }),
        )
        .unwrap();
    let request = observed
        .effects
        .iter()
        .find_map(|e| match e.body {
            EffectBody::ObserveProcess {
                request,
                node_execution,
            } if node_execution == p => Some(request),
            _ => None,
        })
        .unwrap();
    core.handle(
        core.now,
        claim(core.sources.process),
        AttemptInput::Executor(ExecutorFact::ProcessSnapshot {
            request,
            node_execution: p,
            sampled_at: core.now,
            observation,
        }),
    )
    .unwrap();
    let remote_node_execution = core.execution.remote_node_execution(p).unwrap();
    assert!(remote_node_execution.observation_lost && remote_node_execution.counts.is_empty());
    let retry = core
        .handle(
            core.next_deadline().unwrap(),
            claim(core.sources.actor),
            AttemptInput::Timer,
        )
        .unwrap();
    let (_, replay) = batches(&retry).next().unwrap();
    assert_eq!(
        replay.header().unwrap().operation_id(),
        header.operation_id()
    );
    assert_eq!(replay.items().len(), batch.items().len());
    assert!(
        core.execution
            .remote_node_execution(p)
            .unwrap()
            .counts
            .is_empty()
    );
}

#[test]
fn replay_identity_refusal_rechecks_the_process_within_the_original_header_deadline() {
    let (mut core, initial) = boot(start());
    let (send, batch) = batches(&initial).next().unwrap();
    let header = batch.header().unwrap();
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(batch.backend)
        .unwrap();
    let other = core
        .convergence
        .exact
        .iter()
        .find(|&&q| q != p)
        .unwrap()
        .worker_process_id();
    submit(&mut core, send, lost(header));
    for op in batch.items() {
        submit(&mut core, send, lost(op));
    }
    let retry = core
        .handle(
            core.next_deadline().unwrap(),
            claim(core.sources.actor),
            AttemptInput::Timer,
        )
        .unwrap();
    let (retry_send, _) = batches(&retry).next().unwrap();
    let rejected = submit(
        &mut core,
        retry_send,
        worker(header, OperationOutcome::IdentityMismatch, AckPayload::None),
    );
    let sample = |core: &mut Core, step: AttemptStep, observation| {
        let request = step
            .effects
            .iter()
            .find_map(|e| match e.body {
                EffectBody::ObserveProcess {
                    request,
                    node_execution,
                } if node_execution == p && !core.convergence.requests.contains_key(&request) => {
                    Some(request)
                }
                _ => None,
            })
            .unwrap();
        core.handle(
            core.now,
            claim(core.sources.process),
            AttemptInput::Executor(ExecutorFact::ProcessSnapshot {
                request,
                node_execution: p,
                sampled_at: core.now,
                observation,
            }),
        )
        .unwrap();
    };
    sample(&mut core, rejected, MembershipObservation::ExactOriginal);
    assert!(core.terminal.terminal().is_none());
    assert_eq!(core.terminal.next_deadline(), Some(batch.deadline));
    let observation = MembershipObservation::ExactReplacement(other);
    let step = core
        .handle(
            core.now,
            claim(core.sources.membership),
            AttemptInput::Membership(MembershipView {
                revision: 1,
                processes: [(p, observation)].into_iter().collect(),
            }),
        )
        .unwrap();
    sample(&mut core, step, observation);
    assert!(matches!(
        core.terminal.terminal(),
        Some(AttemptTerminal::Failed(
            AttemptFailure::BackendReplaced { .. }
        ))
    ));
}

#[test]
fn original_establish_refusal_publishes_without_process_observation() {
    let (mut core, step) = boot(start());
    let (send, batch) = batches(&step).next().unwrap();
    let header = batch.header().unwrap();
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(batch.backend)
        .unwrap();
    let result = submit(
        &mut core,
        send,
        worker(header, OperationOutcome::OwnerFailed, AckPayload::None),
    );
    assert!(
        core.execution
            .remote_node_execution(p)
            .unwrap()
            .may_have_started()
    );
    assert!(
        !core
            .execution
            .remote_node_execution(p)
            .unwrap()
            .acknowledged()
    );
    assert!(result.round_result.unwrap().is_err());
    assert!(
        !result
            .effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::ObserveProcess { .. }))
    );
}

#[test]
fn original_create_unknown_keeps_the_same_tasks_admitted_split_out_of_dispatch() {
    let (mut core, step) = boot(start());
    let (first, batch) = batches(&step).next().unwrap();
    let header = batch.header().unwrap();
    let item = &batch.items()[0];
    submit(&mut core, first, lost(header));
    submit(&mut core, first, lost(item));
    let step = submit(&mut core, first, confirmed(header));
    let (retry, items) = batches(&step).next().unwrap();
    assert_ne!(retry, first);
    assert!(items.header().is_none());
    assert_eq!(items.items().len(), 1);
    assert_eq!(items.items()[0].operation_id(), item.operation_id());
    assert_eq!(items.deadline, batch.deadline);
}
#[test]
fn delayed_original_start_after_stop_never_reopens_business_or_replaces_its_failure() {
    use novarocks_coordination_types::{AttemptStopReason, LogicalToAttempt};
    let mut core = Core::new(start(), crate::test_support::test_budget().price).unwrap();
    let failure = crate::test_support::logical_failure("original stop");
    let msg = LogicalToAttempt {
        activation: core.activation,
        body: Command::Stop {
            reason: AttemptStopReason::LogicalExecutionFailed,
            failure: failure.clone(),
        },
    };
    let step = core
        .handle(core.now, claim(core.sources.owner), AttemptInput::Port(msg))
        .unwrap();
    assert!(step.stop_producing);
    let first = core
        .handle(
            core.now,
            claim(core.sources.actor),
            AttemptInput::StartProtocol,
        )
        .unwrap();
    assert!(first.stop_producing);
    assert_eq!(batches(&first).count(), 0);
    let step = core
        .handle(
            core.now,
            claim(core.sources.publication),
            AttemptInput::Executor(ExecutorFact::PublicationApplied {
                effect: first.effects[0].id,
                result: Ok(PublicationApplied::ProtocolBatch { published: true }),
            }),
        )
        .unwrap();
    assert!(step.stop_producing);
    assert_eq!(batches(&step).count(), 0);
    let Some(AttemptTerminal::Failed(actual)) = core.terminal.terminal() else {
        panic!("original stop missing")
    };
    assert_eq!(crate::test_support::passive_failure(actual), failure);
}

use novarocks_execution_types::{NodeExecutionReceipt, NodeExecutionState};
#[test]
fn definitive_older_abort_withdraws_pending_replay_without_reusing_grant() {
    let (mut core, initial) = boot(start());
    let (_, batch) = batches(&initial).next().unwrap();
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(batch.backend)
        .unwrap();
    let op = core.execution.issue_operation_id();
    let request = AbortNodeExecution::new(op, p, AbortCause::QueryFailed);
    let first = Action::new(id(900));
    let second = Action::new(id(901));
    core.actor_abort(first, request).unwrap();
    let flight = &core.dispatch.active[&op];
    let send = flight.generation;
    let item = flight.operation.clone();
    core.receive(send, op, Some(lost(&item))).unwrap();
    assert!(!core.execution.remote_node_execution(p).unwrap().closed());
    core.actor_abort(second, request).unwrap();
    let newer = core.dispatch.active[&op].generation;
    let success = worker(
        &item,
        OperationOutcome::Accepted,
        AckPayload::NodeExecution(
            NodeExecutionReceipt::new(p, NodeExecutionState::Aborting)
                .with_termination_cause(Some(request.cause())),
        ),
    );
    core.receive(send, op, Some(success)).unwrap();
    assert!(core.execution.remote_node_execution(p).unwrap().closed());
    assert!(
        core.effects
            .iter()
            .any(|e| matches!(e.body,EffectBody::Withdraw{effect} if effect==newer))
    );
    assert!(core.effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::AbortSettlement{abort_action,receipt_generation:Some(old),settlement:AbortIssueSettlement::Worker(_),..} if abort_action==first && old==send))));
    core.receive(newer, op, None).unwrap();
    assert!(core.execution.remote_node_execution(p).unwrap().closed());
    assert!(!core.convergence.local_exited);
}
#[test]
fn actor_abort_uses_measured_control_input_and_owner_failed_never_closes_node_execution() {
    let (mut core, _) = boot(start());
    let p = *core.headers.keys().next().unwrap();
    let op = core.execution.issue_operation_id();
    let request = AbortNodeExecution::new(op, p, AbortCause::QueryFailed);
    core.actor_abort(Action::new(id(902)), request).unwrap();
    let flight = &core.dispatch.active[&op];
    assert!(flight.operation.requires_control_progress());
    let failure = worker(
        &flight.operation,
        OperationOutcome::OwnerFailed,
        AckPayload::None,
    );
    core.receive(flight.generation, op, Some(failure)).unwrap();
    assert!(!core.execution.remote_node_execution(p).unwrap().closed());
    assert!(!core.convergence.resolved(p));
    assert!(core.effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::AbortSettlement{settlement:AbortIssueSettlement::FailedClosed,..}))));
}
#[test]
fn original_authorized_close_and_create_reply_permutations() {
    for unknown in [false, true] {
        let (mut core, initial) = boot(start());
        let (send, batch) = batches(&initial).next().unwrap();
        let header = batch.header().unwrap();
        let p = core
            .execution
            .graph()
            .node_execution_on_backend(batch.backend)
            .unwrap();
        if unknown {
            submit(&mut core, send, lost(header));
        } else {
            submit(&mut core, send, confirmed(header));
        }
        core.allow_normal_release();
        core.stop_business(true).unwrap();
        let close = core
            .effects
            .iter()
            .find_map(|e| match &e.body {
                EffectBody::SendBatch { batch: b } if b.backend == batch.backend => {
                    Some(&b.items()[0])
                }
                _ => None,
            })
            .unwrap();
        assert_eq!(
            close.kind(),
            if unknown {
                Kind::AbortNodeExecution
            } else {
                Kind::ReleaseNodeExecution
            }
        );
        assert!(!core.execution.remote_node_execution(p).unwrap().closed());
        assert!(
            core.effects
                .iter()
                .any(|e| matches!(e.body,EffectBody::Withdraw{effect} if effect==send))
        );
        assert!(core.retries.is_empty());
    }
}
#[test]
fn wrong_old_or_cached_process_reply_cannot_advance_another_original_row() {
    let (mut core, _) = boot(start());
    let p = core.convergence.exact[0];
    let other = core.convergence.exact[1];
    let req = Token::new(id(999));
    core.convergence.requests.insert(req, (p, core.now));
    let replaced = MembershipObservation::ExactReplacement(other.worker_process_id());
    assert!(core.process(req, other, core.now, replaced).is_err());
    assert!(core.process(req, p, Time::ORIGIN, replaced).is_err());
    assert!(!core.convergence.resolved(p));
    core.process(req, p, core.now, replaced).unwrap();
    assert!(core.convergence.resolved(p));
    assert!(!core.convergence.resolved(other));
    assert!(!core.convergence.local_exited);
}
#[test]
fn membership_accepts_only_its_frozen_source() {
    let (mut core, _) = boot(start());
    let view = MembershipView {
        revision: 1,
        processes: Default::default(),
    };
    assert!(
        core.handle(
            core.now,
            claim(core.sources.transport),
            AttemptInput::Membership(view.clone())
        )
        .is_err()
    );
    core.handle(
        core.now,
        claim(core.sources.membership),
        AttemptInput::Membership(view),
    )
    .unwrap();
}

#[test]
fn only_supervised_cleanup_takes_over_abort_even_with_an_existing_stop() {
    use novarocks_coordination_types::{AttemptStopReason, LogicalToAttempt};
    let (mut core, initial) = boot(start());
    let (first, batch) = batches(&initial).next().unwrap();
    submit(&mut core, first, confirmed(batch.header().unwrap()));
    let activation = core.activation;
    let original = AttemptStopReason::LogicalExecutionFailed;
    let stop = LogicalToAttempt {
        activation,
        body: Command::Stop {
            reason: original,
            failure: crate::test_support::logical_failure("original stop"),
        },
    };
    let step = core
        .handle(
            core.now,
            claim(core.sources.owner),
            AttemptInput::Port(stop),
        )
        .unwrap();
    assert!(batches(&step).next().is_none());
    let end = core.now.saturating_add(Duration::from_secs(2));
    for (mode, count) in [
        (Mode::Cleanup, 0),
        (Mode::LogicalOwnerFailed, core.headers.len()),
        (Mode::LogicalOwnerFailed, 0),
    ] {
        let msg = LogicalToAttempt {
            activation,
            body: Command::BeginConvergence {
                mode,
                remote_deadline: end,
                computation_ready: None,
                retain_diagnostics: false,
            },
        };
        let step = core
            .handle(core.now, claim(core.sources.owner), AttemptInput::Port(msg))
            .unwrap();
        assert_eq!(batches(&step).count(), count);
        assert!(
            batches(&step)
                .all(|(_, b)| b.items()[0].kind() == Kind::AbortNodeExecution && b.deadline <= end)
        );
        assert_eq!(core.terminal.stop_reason(), Some(original));
    }
}

#[test]
fn failed_activation_before_start_reports_absence_and_waits_for_real_exit() {
    use novarocks_coordination_types::{AttemptConvergenceClosure, LogicalToAttempt};
    let mut core = Core::new(start(), crate::test_support::test_budget().price).unwrap();
    let end = core.now.saturating_add(Duration::from_secs(1));
    let cleanup = LogicalToAttempt {
        activation: core.activation,
        body: Command::BeginConvergence {
            mode: Mode::LogicalOwnerFailed,
            remote_deadline: end,
            computation_ready: None,
            retain_diagnostics: false,
        },
    };
    let step = core
        .handle(
            core.now,
            claim(core.sources.owner),
            AttemptInput::Port(cleanup),
        )
        .unwrap();
    assert!(step.stop_producing && !core.started);
    assert!(batches(&step).next().is_none());
    assert!(
        step.effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::PrepareLocalConvergence))
    );
    assert!(
        step.effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::CloseObservations))
    );
    assert!(step.effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(&m.body,
        Output::ConvergenceProgress{local_exited:false,closure:Some(c),..} if matches!(c.as_ref(),
        AttemptConvergenceClosure::Evidence(rows) if rows.len()==core.headers.len()&&rows.iter().all(|(_,e)|*e==Evidence::NeverEstablished))))));
    assert!(core.next_deadline().is_none());
    let exit = core
        .handle(
            end,
            claim(core.sources.actor),
            AttemptInput::Executor(ExecutorFact::LocalConvergenceExited),
        )
        .unwrap();
    assert!(
        exit.effects
            .iter()
            .any(|e| matches!(&e.body,EffectBody::Port(m) if matches!(m.body,
        Output::ConvergenceProgress{local_exited:true,closure:None,..})))
    );
}

#[test]
fn a_permanent_abort_failure_is_neither_a_close_nor_permission_to_resend() {
    use crate::operation::IngressRejection as Reason;
    use LocalDispatchResult as D;
    for result in [
        D::NonWorkerRejected,
        D::UnclassifiedRejection,
        D::ApplyReplyContractViolation,
        D::IngressRejected(Reason::BodyLimit),
        D::IngressRejected(Reason::UnclassifiedCapacity),
    ] {
        let (mut core, _) = boot(start());
        let p = *core.headers.keys().next().unwrap();
        let op = core.execution.issue_operation_id();
        let request = AbortNodeExecution::new(op, p, AbortCause::QueryFailed);
        core.actor_abort(Action::new(id(902)), request).unwrap();
        let flight = &core.dispatch.active[&op];
        let mut failure = lost(&flight.operation);
        let OperationReplyResult::Local {
            result: dispatch, ..
        } = &mut failure.result
        else {
            unreachable!()
        };
        *dispatch = result;
        core.receive(flight.generation, op, Some(failure)).unwrap();
        assert!(!core.execution.remote_node_execution(p).unwrap().closed());
        assert!(!core.convergence.resolved(p));
        assert!(core.effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::AbortSettlement{settlement:AbortIssueSettlement::FailedClosed,..}))), "{result:?}");
    }
}
