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

//! Closure is selected once per node and can outlive business execution.

use super::{
    batched_inputs::{status, streams},
    fixtures::*,
    operation_settlement::{
        create_ack, local, observe, replay_header, report, sends, stand_down, success,
        withdrawable_source,
    },
};
use novarocks_attempt::{
    effect::*,
    input::*,
    port_output::{AttemptTerminal, AttemptToLogicalBody as Output},
};
use novarocks_coordination_types::{
    AttemptActionId as Action, AttemptConvergenceClosure as Closure,
    AttemptConvergenceMode as Mode, AttemptNodeExecutionConvergence as Evidence, LogicalToAttempt,
    LogicalToAttemptBody as Command, MonotonicInstant as Time,
    logical_port::{AttemptToLogicalBody as LogicalFact, RemoteClosure},
};
use novarocks_execution_types::{
    AbortCause, ExchangeDeliveryRequirement, NodeExecutionReceipt, NodeExecutionRef,
    NodeExecutionState as State, OperationKind as Kind, OperationOutcome as Verdict, TaskState,
    TaskStatus,
};
use std::time::Duration;

fn command(run: &mut Run, body: Command) -> Vec<AttemptEffect> {
    let step = run.turn(AttemptInput::Port(LogicalToAttempt {
        activation: run.activation,
        body,
    }));
    run.apply(step)
}

fn begin(run: &mut Run, mode: Mode, end: Time) -> Vec<AttemptEffect> {
    command(
        run,
        Command::BeginConvergence {
            mode,
            remote_deadline: end,
            computation_ready: None,
            retain_diagnostics: false,
        },
    )
}

fn closes(
    effects: &[AttemptEffect],
) -> impl Iterator<
    Item = (
        novarocks_coordination_types::AttemptActionId,
        &OperationIntent,
    ),
> {
    sends(effects).filter(|(_, op)| {
        matches!(
            op.kind(),
            Kind::AbortNodeExecution | Kind::ReleaseNodeExecution
        )
    })
}

fn apply(run: &mut Run, input: AttemptInput) -> Vec<AttemptEffect> {
    let step = run.turn(input);
    run.apply(step)
}
#[test]
fn a_task_failure_after_the_normal_command_aborts_every_open_node() {
    let (mut run, streams) = streams();
    let root = status(&run, &streams, 0, TaskState::Finished);
    apply(&mut run, root);
    let seal = command(&mut run, Command::SealRequest);
    assert!(seal.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::SealResult{result:Ok(_)}))));
    let end = run.now.saturating_add(Duration::from_secs(3));
    let mut effects = begin(&mut run, Mode::Normal, end);
    assert_eq!(closes(&effects).count(), 0);
    let failure = status(&run, &streams, 2, TaskState::Failed);
    effects.extend(apply(&mut run, failure));
    assert!(effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::AttemptTerminal(AttemptTerminal::Failed(_))))));
    run.now = run.now.saturating_add(Duration::from_millis(2999));
    effects.extend(apply(&mut run, AttemptInput::Timer));
    assert_eq!(
        closes(&effects)
            .map(|(_, op)| op.kind())
            .collect::<Vec<_>>(),
        vec![Kind::AbortNodeExecution; 3]
    );
}

#[test]
fn an_early_abort_counts_toward_headers_ready_before_strict_drain() {
    // The last Task still drains into the Root after the middle one finished.
    let input = start_graph(
        &[(1, 1), (2, 2), (3, 3), (4, 2)],
        &[
            (ExchangeDeliveryRequirement::MustDrain, &[1], &[0]),
            (ExchangeDeliveryRequirement::DemandDriven, &[2], &[1]),
            (ExchangeDeliveryRequirement::MustDrain, &[3], &[0]),
        ],
    );
    let mut run = Run::from_start(input);
    let mut effects = run.confirm(0);
    effects.extend(run.confirm(1));
    let streams: Vec<_> = effects
        .iter()
        .filter_map(|e| match &e.body {
            EffectBody::OpenSubscription(s) => Some(s.clone()),
            _ => None,
        })
        .collect();
    let (send, batch) = run.first[2].clone();
    for op in &batch.operations {
        effects.extend(run.send(send, lost(op)));
    }
    let root = observe(&run, &streams[0], 0, TaskState::Finished);
    effects.extend(apply(&mut run, root));
    effects.extend(command(&mut run, Command::SealRequest));
    let finished = observe(&run, &streams[1], 1, TaskState::Finished);
    effects.extend(apply(&mut run, finished));
    assert_eq!(
        closes(&effects)
            .map(|(_, op)| op.kind())
            .collect::<Vec<_>>(),
        [Kind::AbortNodeExecution]
    );
    assert!(effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(&m.body,Output::SealResult{result:Ok(())}))));
    let completed = |e: &AttemptEffect| matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::AttemptTerminal(AttemptTerminal::Completed)));
    assert!(!effects.iter().any(completed));
    let before = effects.len();
    let drained = observe(&run, &streams[1], 3, TaskState::Finished);
    effects.extend(apply(&mut run, drained));
    assert!(effects.iter().any(completed), "{effects:?}");
    assert_eq!(
        effects[..before]
            .iter()
            .filter(
                |e| matches!(&e.body,EffectBody::Port(m) if matches!(m.body,Output::HeadersReady))
            )
            .count(),
        1
    );
}

fn node(op: &OperationIntent) -> NodeExecutionRef {
    match op {
        OperationIntent::AbortNodeExecution(r) => r.node_execution(),
        OperationIntent::ReleaseNodeExecution(r) => r.node_execution(),
        OperationIntent::CreationHeader { node_execution, .. } => *node_execution,
        _ => unreachable!(),
    }
}

fn ack(op: &OperationIntent, state: State) -> OperationReply {
    let (outcome, cause) = match state {
        State::Gone => (Verdict::Gone, None),
        State::Releasing if op.kind() == Kind::ReleaseNodeExecution => (Verdict::Accepted, None),
        State::Aborting if op.kind() == Kind::AbortNodeExecution => {
            (Verdict::Accepted, Some(AbortCause::QueryFailed))
        }
        State::Aborting => (
            Verdict::NodeExecutionTerminalReceipt,
            Some(AbortCause::QueryFailed),
        ),
        _ => (Verdict::NodeExecutionTerminalReceipt, None),
    };
    worker(
        op,
        outcome,
        AckPayload::NodeExecution(
            NodeExecutionReceipt::new(node(op), state).with_termination_cause(cause),
        ),
    )
}

fn closure(effects: &[AttemptEffect]) -> Option<&Closure> {
    let mut results=effects.iter().filter_map(|e|{
        if let EffectBody::Port(m)=&e.body && let Output::ConvergenceProgress{closure:Some(details),..}=&m.body{
            let expected=match details.as_ref(){
                Closure::Evidence(_)=>RemoteClosure::AllClosed,
                Closure::RemoteTrackingEnded{..}=>RemoteClosure::TrackingEnded,
            };
            let projected=novarocks_attempt::port_projection::project_attempt_message(m,&mut |_|panic!("closure has no host failure")).unwrap();
            assert!(matches!(projected.body, LogicalFact::ConvergenceProgress{closure:Some(actual),..} if actual==expected));
            return Some(details.as_ref());
        }
        None
    });
    let result = results.next();
    assert!(results.next().is_none());
    result
}

fn after(run: &Run, ms: u64) -> Time {
    run.now.saturating_add(Duration::from_millis(ms))
}

fn tick(run: &mut Run, ms: u64) -> Vec<AttemptEffect> {
    run.now = after(run, ms);
    apply(run, AttemptInput::Timer)
}

fn teardown(run: &mut Run, ms: u64) -> Vec<AttemptEffect> {
    let end = after(run, ms);
    begin(run, Mode::Cleanup, end)
}

fn issued(effects: &[AttemptEffect]) -> Vec<(Action, OperationIntent)> {
    closes(effects).map(|(id, op)| (id, op.clone())).collect()
}

fn closing(release: bool) -> (Run, Vec<AttemptEffect>) {
    if !release {
        let mut run = Run::start();
        let effects = teardown(&mut run, 3000);
        return (run, effects);
    }
    let (mut run, streams) = streams();
    for i in 0..3 {
        let input = status(&run, &streams, i, TaskState::Finished);
        apply(&mut run, input);
    }
    command(&mut run, Command::SealRequest);
    let end = after(&run, 3000);
    let effects = begin(&mut run, Mode::Normal, end);
    assert_eq!(
        closes(&effects)
            .map(|(_, op)| op.kind())
            .collect::<Vec<_>>(),
        [Kind::ReleaseNodeExecution; 3]
    );
    (run, effects)
}

#[test]
fn only_a_possibly_delivered_header_needs_a_close() {
    let mut run = Run::start();
    let (unsent, batch) = run.first[0].clone();
    apply(
        &mut run,
        AttemptInput::Executor(ExecutorFact::Withdrawn {
            effect: unsent,
            outcome: WithdrawalOutcome::DefinitelyUnsent,
        }),
    );
    run.confirm(1);
    let mut effects = teardown(&mut run, 1000);
    let targets = issued(&effects);
    assert_eq!(targets.len(), 2);
    for (id, op) in targets {
        assert_ne!(op.worker_process_id(), batch.backend);
        assert_eq!(op.kind(), Kind::AbortNodeExecution);
        effects.extend(run.send(id, ack(&op, State::Aborting)));
    }
    assert!(
        matches!(closure(&effects),Some(Closure::Evidence(rows)) if rows.contains(&(node(batch.header().unwrap()),Evidence::NeverEstablished)))
    );
}

#[test]
fn a_replayed_close_keeps_its_operation_and_waits_for_its_backoff() {
    for release in [false, true] {
        for refusal in [None, Some(Verdict::OperationTimedOut)] {
            let (mut run, mut effects) = closing(release);
            let targets = issued(&effects);
            let (mut send, op) = targets[0].clone();
            for (id, other) in &targets[1..] {
                effects.extend(run.send(*id, ack(other, State::Gone)));
            }
            for (wait, reply) in [
                (100, lost(&op)),
                (200, lost(&op)),
                (
                    400,
                    refusal.map_or_else(
                        || local(&op, LocalDispatchResult::DefinitelyUnsent),
                        |v| worker(&op, v, AckPayload::None),
                    ),
                ),
            ] {
                let report = run.send(send, reply);
                assert_eq!(closes(&report).count(), 0);
                assert_eq!(closes(&tick(&mut run, wait - 1)).count(), 0);
                let retry = tick(&mut run, 1);
                let [(next, again)] = issued(&retry)
                    .try_into()
                    .unwrap_or_else(|_| panic!("{retry:?}"));
                assert_ne!(send, next);
                assert_eq!(again.operation_id(), op.operation_id());
                assert_eq!(again.kind(), op.kind());
                assert_eq!(node(&again), node(&op));
                if let (
                    OperationIntent::AbortNodeExecution(a),
                    OperationIntent::AbortNodeExecution(b),
                ) = (&op, &again)
                {
                    assert_eq!(a.cause(), b.cause());
                }
                send = next;
            }
            effects.extend(run.send(send, ack(&op, State::Gone)));
            effects.extend(tick(&mut run, 3001));
            assert!(matches!(closure(&effects),Some(Closure::Evidence(rows)) if rows.len()==3));
            assert_eq!(closes(&effects).count(), 3);
        }
    }
}

#[test]
fn every_closing_state_confirms_the_node_without_a_status_stream() {
    for state in [
        State::Aborting,
        State::Releasing,
        State::TerminalRetained,
        State::Gone,
    ] {
        let (mut run, mut effects) = closing(false);
        for (id, op) in issued(&effects) {
            effects.extend(run.send(id, ack(&op, state)));
        }
        assert!(
            matches!(closure(&effects),Some(Closure::Evidence(rows)) if rows.len()==3 && rows.iter().all(|(_,fact)|*fact==Evidence::ClosureAcknowledged))
        );
    }
}

#[test]
fn siblings_retry_independently_under_one_cutoff() {
    let (mut run, effects) = closing(false);
    let attempts = issued(&effects);
    let lose = |run: &mut Run, i: usize| run.send(attempts[i].0, lost(&attempts[i].1));
    lose(&mut run, 0);
    tick(&mut run, 50);
    lose(&mut run, 1);
    let (send, op) = &attempts[2];
    run.send(*send, ack(op, State::Gone));
    for (_, original) in &attempts[..2] {
        let retry = tick(&mut run, 50);
        assert_eq!(
            closes(&retry)
                .map(|(_, op)| op.operation_id())
                .collect::<Vec<_>>(),
            [original.operation_id()]
        );
        assert!(retry.iter().any(|e|matches!(&e.body,EffectBody::SendBatch{batch} if batch.deadline==Time::from_origin(Duration::from_secs(5)))));
    }
}

#[test]
fn a_shorter_cutoff_applies_to_sent_and_waiting_closes() {
    let (mut run, effects) = closing(false);
    let targets = issued(&effects);
    run.send(targets[0].0, lost(&targets[0].1));
    for ms in [70, 4000] {
        let step = teardown(&mut run, ms);
        assert_eq!(closes(&step).count(), 0);
        assert!(closure(&step).is_none());
    }
    assert!(closure(&tick(&mut run, 69)).is_none());
    let expired = tick(&mut run, 1);
    assert!(
        matches!(closure(&expired),Some(Closure::RemoteTrackingEnded{resolved,..}) if resolved.is_empty())
    );
    for (id, _) in &targets[1..] {
        assert!(
            expired
                .iter()
                .any(|e| matches!(e.body,EffectBody::Withdraw{effect} if effect==*id))
        );
    }
    assert_eq!(closes(&tick(&mut run, 100)).count(), 0);
}

#[test]
fn tracking_ends_only_at_the_cutoff() {
    let (mut run, mut effects) = closing(false);
    let targets = issued(&effects);
    for (id, op) in &targets[1..] {
        effects.extend(run.send(*id, ack(op, State::Gone)));
    }
    effects.extend(tick(&mut run, 2999));
    assert!(closure(&effects).is_none());
    effects.extend(tick(&mut run, 1));
    effects.extend(tick(&mut run, 1));
    assert!(
        matches!(closure(&effects),Some(Closure::RemoteTrackingEnded{exact_node_executions,resolved}) if exact_node_executions.len()==3 && resolved.len()==2 && !resolved.contains_key(&node(&targets[0].1)))
    );
}

#[test]
fn a_mismatched_reply_changes_nothing_and_siblings_still_settle() {
    let (mut run, mut effects) = closing(false);
    let targets = issued(&effects);
    let (id, op) = &targets[0];
    let invalid = run.turn(report(targets[1].0, ack(op, State::Gone)));
    assert!(invalid.diagnostic_failure.is_some());
    let wrong = worker(
        op,
        Verdict::Gone,
        AckPayload::NodeExecution(NodeExecutionReceipt::new(node(&targets[1].1), State::Gone)),
    );
    let invalid = run.turn(report(*id, wrong));
    assert!(invalid.diagnostic_failure.is_some());
    for (send, other) in &targets[1..] {
        effects.extend(run.send(*send, ack(other, State::Gone)));
    }
    effects.extend(tick(&mut run, 3000));
    assert!(
        matches!(closure(&effects),Some(Closure::RemoteTrackingEnded{resolved,..}) if resolved.len()==2 && !resolved.contains_key(&node(op)))
    );
}

#[test]
fn a_refused_close_is_not_resent_and_a_replaced_process_still_closes_the_node() {
    let (mut run, mut effects) = closing(false);
    let targets = issued(&effects);
    let (id, op) = &targets[0];
    let p = node(op);
    effects.extend(run.send(
        *id,
        worker(op, Verdict::InvalidStateOrRequest, AckPayload::None),
    ));
    for (send, other) in &targets[1..] {
        effects.extend(run.send(*send, ack(other, State::Gone)));
    }
    effects.extend(tick(&mut run, 1000));
    assert_eq!(closes(&effects).count(), 3);
    assert!(closure(&effects).is_none());
    let request = effects
        .iter()
        .find_map(|e| match e.body {
            EffectBody::ObserveProcess {
                node_execution,
                request,
            } if node_execution == p => Some(request),
            _ => None,
        })
        .unwrap();
    let input = AttemptInput::Executor(ExecutorFact::ProcessSnapshot {
        request,
        node_execution: p,
        sampled_at: run.now,
        observation: MembershipObservation::ExactReplacement(targets[1].1.worker_process_id()),
    });
    effects.extend(apply(&mut run, input));
    assert!(
        matches!(closure(&effects),Some(Closure::Evidence(rows)) if rows.contains(&(p,Evidence::WorkerProcessReplaced)))
    );
}

fn early() -> (Run, Action, OperationIntent) {
    let (mut run, stream) = withdrawable_source(false);
    let effects = stand_down(&mut run, &stream);
    let [(send, op)] = issued(&effects).try_into().unwrap();
    assert_eq!(op.kind(), Kind::AbortNodeExecution);
    assert_eq!(op.worker_process_id(), run.first[2].1.backend);
    assert!(closure(&effects).is_none());
    (run, send, op)
}

fn close_peers(run: &mut Run, ms: u64) -> Vec<AttemptEffect> {
    let mut effects = teardown(run, ms);
    let peers = issued(&effects);
    assert_eq!(peers.len(), 2);
    for (id, op) in peers {
        assert_ne!(op.worker_process_id(), run.first[2].1.backend);
        effects.extend(run.send(id, ack(&op, State::Aborting)));
    }
    effects
}

#[test]
fn an_early_abort_and_the_converge_command_share_one_operation() {
    for waiting in [true, false] {
        let (mut run, send, op) = early();
        if waiting {
            run.send(send, lost(&op));
        }
        let mut effects = close_peers(&mut run, 500);
        if !waiting {
            run.send(send, lost(&op));
        }
        assert!(closure(&effects).is_none());
        let retry = tick(&mut run, 100);
        let [(id, again)] = issued(&retry).try_into().unwrap();
        assert_ne!(id, send);
        assert_eq!(again.operation_id(), op.operation_id());
        assert_eq!(node(&again), node(&op));
        assert_eq!(again.kind(), Kind::AbortNodeExecution);
        effects.extend(run.send(id, ack(&again, State::Aborting)));
        assert!(matches!(closure(&effects), Some(Closure::Evidence(_))));
    }
}

#[test]
fn a_refused_close_is_not_replaced_when_the_cutoff_shrinks() {
    for release in [false, true] {
        let (mut run, effects) = closing(release);
        for (id, op) in issued(&effects) {
            run.send(
                id,
                worker(&op, Verdict::InvalidStateOrRequest, AckPayload::None),
            );
        }
        let mut later = teardown(&mut run, 500);
        later.extend(tick(&mut run, 499));
        assert!(closure(&later).is_none());
        later.extend(tick(&mut run, 1));
        assert!(
            matches!(closure(&later),Some(Closure::RemoteTrackingEnded{resolved,..}) if resolved.is_empty())
        );
        assert_eq!(closes(&later).count(), 0);
    }
    let (mut run, send, op) = early();
    run.send(
        send,
        worker(&op, Verdict::InvalidStateOrRequest, AckPayload::None),
    );
    let mut later = close_peers(&mut run, 1000);
    later.extend(teardown(&mut run, 500));
    assert!(closure(&later).is_none());
    later.extend(tick(&mut run, 500));
    assert!(
        matches!(closure(&later),Some(Closure::RemoteTrackingEnded{resolved,..}) if !resolved.contains_key(&node(&op)))
    );
    assert_eq!(closes(&later).count(), 2);
}

#[test]
fn an_expired_early_abort_stays_stopped_while_a_sibling_runs() {
    for timely in [false, true] {
        let (mut run, send, op) = early();
        let end = run.first[2].1.deadline;
        run.now = end.saturating_add(Duration::from_millis(2));
        let expired = run.turn(AttemptInput::Timer);
        assert!(!expired.stop_producing, "{expired:?}");
        let mut effects = run.apply(expired);
        assert!(
            effects
                .iter()
                .any(|e| matches!(e.body,EffectBody::Withdraw{effect} if effect==send))
        );
        // The host classifies handoff time before the core processes it.
        let input = if timely {
            report(send, ack(&op, State::Aborting))
        } else {
            AttemptInput::Executor(ExecutorFact::LateClosure {
                generation: send,
                operation_id: op.operation_id(),
            })
        };
        let step = run.turn(input);
        assert!(step.diagnostic_failure.is_none(), "{step:?}");
        effects.extend(success(&mut run, step));
        assert!(closure(&effects).is_none());
        effects.extend(close_peers(&mut run, 5000));
        effects.extend(teardown(&mut run, 1000));
        effects.extend(tick(&mut run, 999));
        if timely {
            assert!(matches!(closure(&effects), Some(Closure::Evidence(_))));
        } else {
            assert!(closure(&effects).is_none());
            effects.extend(tick(&mut run, 1));
            assert!(
                matches!(closure(&effects),Some(Closure::RemoteTrackingEnded{resolved,..}) if !resolved.contains_key(&node(&op)))
            );
        }
        assert_eq!(closes(&effects).count(), 2);
    }
}

#[test]
fn an_early_abort_can_overtake_its_in_flight_creation() {
    for prior_unknown in [false, true] {
        for abort_first in [false, true] {
            for created in [false, true] {
                let (mut run, stream) = super::operation_settlement::source_with_peer(Some(
                    ExchangeDeliveryRequirement::DemandDriven,
                ));
                let (mut send, mut batch) = run.first[2].clone();
                if prior_unknown {
                    for op in &batch.operations {
                        run.send(send, lost(op));
                    }
                    (send, batch) = replay_header(&mut run, batch.header().unwrap());
                }
                assert_eq!(batch.items().len(), 2);
                let early = stand_down(&mut run, &stream);
                let [(id, abort)] = issued(&early).try_into().unwrap();
                let mut effects = Vec::new();
                if abort_first {
                    effects.extend(run.send(id, ack(&abort, State::Aborting)));
                }
                for op in &batch.operations {
                    let reply = match op {
                        OperationIntent::CreationHeader { .. } if created => confirmed(op),
                        OperationIntent::CreationHeader { .. } => {
                            worker(op, Verdict::NodeExecutionTerminalReceipt, AckPayload::None)
                        }
                        OperationIntent::CreateTask { identity, .. } if created => {
                            create_ack(op, TaskStatus::created(*identity))
                        }
                        OperationIntent::CreateTask { .. } => {
                            worker(op, Verdict::NodeExecutionNotEstablished, AckPayload::None)
                        }
                        _ => unreachable!(),
                    };
                    let step = run.turn(report(send, reply));
                    assert!(!step.stop_producing, "{step:?}");
                    effects.extend(success(&mut run, step));
                }
                effects.extend(tick(&mut run, 1000));
                assert!(!effects.iter().any(|e|matches!(&e.body,EffectBody::SendBatch{batch} if batch.backend==abort.worker_process_id()) || matches!(&e.body,EffectBody::OpenSubscription(s) if s.node_execution==node(&abort))));
                effects.extend(close_peers(&mut run, 1000));
                if !abort_first {
                    assert!(closure(&effects).is_none());
                    effects.extend(run.send(id, ack(&abort, State::Aborting)));
                }
                assert!(
                    matches!(closure(&effects),Some(Closure::Evidence(rows)) if rows.contains(&(node(&abort),Evidence::ClosureAcknowledged)))
                );
            }
        }
    }
}

#[test]
fn an_unsent_header_needs_no_early_abort_when_demand_ends() {
    let (mut run, stream) = withdrawable_source(false);
    let (send, batch) = run.first[2].clone();
    let mut effects = apply(
        &mut run,
        AttemptInput::Executor(ExecutorFact::Withdrawn {
            effect: send,
            outcome: WithdrawalOutcome::DefinitelyUnsent,
        }),
    );
    effects.extend(stand_down(&mut run, &stream));
    assert!(closes(&effects).next().is_none());
    assert!(effects.iter().any(
        |e| matches!(&e.body,EffectBody::Port(msg) if matches!(msg.body, Output::HeadersReady))
    ));
    effects.extend(close_peers(&mut run, 1000));
    assert!(
        matches!(closure(&effects),Some(Closure::Evidence(rows)) if rows.contains(&(node(batch.header().unwrap()),Evidence::NeverEstablished)))
    );
}

#[test]
fn a_refusal_cannot_borrow_the_exception_from_another_send() {
    let (mut run, _, send, create) = super::operation_settlement::creating();
    let refused = |op| worker(op, Verdict::NodeExecutionNotEstablished, AckPayload::None);
    let step = run.turn(report(send, refused(&create)));
    assert!(matches!(step.round_result, Some(Err(_))), "{step:?}");

    let (mut run, stream) = withdrawable_source(false);
    let (original, batch) = run.first[2].clone();
    for op in &batch.operations {
        run.send(original, lost(op));
    }
    let (retry, replay) = replay_header(&mut run, batch.header().unwrap());
    stand_down(&mut run, &stream);
    run.send(
        retry,
        worker(
            replay.header().unwrap(),
            Verdict::NodeExecutionTerminalReceipt,
            AckPayload::None,
        ),
    );
    let stale = run.turn(report(original, refused(&batch.items()[0])));
    assert!(
        matches!(stale.round_result,Some(Err(novarocks_attempt::failure::AttemptFailure::TaskProtocol(ref e))) if matches!(e.as_ref(),novarocks_attempt::error::TaskExecutionError::UnknownOperation)),
        "{stale:?}"
    );
}

#[test]
fn early_abort_does_not_authorize_other_refusals() {
    for outcome in [
        Verdict::IdentityMismatch,
        Verdict::OwnerFailed,
        Verdict::DomainConflict,
    ] {
        for header in [true, false] {
            let (mut run, _, _) = early();
            let (send, batch) = run.first[2].clone();
            let op = if header {
                batch.header().unwrap()
            } else {
                run.send(
                    send,
                    worker(
                        batch.header().unwrap(),
                        Verdict::NodeExecutionTerminalReceipt,
                        AckPayload::None,
                    ),
                );
                &batch.items()[0]
            };
            let step = run.turn(report(send, worker(op, outcome, AckPayload::None)));
            assert!(matches!(step.round_result, Some(Err(_))), "{step:?}");
        }
    }
    let (mut run, _, _) = early();
    let (send, batch) = run.first[2].clone();
    let mut input = report(
        send,
        worker(
            batch.header().unwrap(),
            Verdict::NodeExecutionTerminalReceipt,
            AckPayload::None,
        ),
    );
    let AttemptInput::Executor(ExecutorFact::Operation(ref mut observation)) = input else {
        unreachable!()
    };
    observation.reply_contract_violation = true;
    let step = run.turn(input);
    assert!(matches!(step.round_result, Some(Err(_))), "{step:?}");

    let (mut run, _, _) = early();
    let (send, batch) = run.first[2].clone();
    run.send(send, confirmed(batch.header().unwrap()));
    let step = run.turn(report(
        send,
        worker(
            &batch.items()[0],
            Verdict::NodeExecutionNotEstablished,
            AckPayload::None,
        ),
    ));
    assert!(matches!(step.round_result, Some(Err(_))), "{step:?}");
}

#[test]
fn headers_ready_is_reported_once_and_before_completion() {
    for withdrawn in [true, false] {
        let mut input = start();
        for edge in input.plan.graph.edges.values_mut() {
            edge.delivery = ExchangeDeliveryRequirement::DemandDriven;
        }
        let mut run = Run::from_start(input);
        let mut effects = run.confirm(0);
        let root = effects
            .iter()
            .find_map(|e| match &e.body {
                EffectBody::OpenSubscription(s) => Some(s.clone()),
                _ => None,
            })
            .unwrap();
        if !withdrawn {
            effects.extend(run.confirm(1));
            effects.extend(run.confirm(2));
        }
        let finished = observe(&run, &root, 0, TaskState::Finished);
        effects.extend(apply(&mut run, finished));
        effects.extend(command(&mut run, Command::SealRequest));
        if withdrawn {
            effects.extend(run.confirm(1));
            effects.extend(run.confirm(2));
        }
        let events: Vec<_> = effects
            .iter()
            .filter_map(|e| match &e.body {
                EffectBody::Port(m) => match m.body {
                    Output::HeadersReady => Some("ready"),
                    Output::AttemptTerminal(AttemptTerminal::Completed) => Some("completed"),
                    _ => None,
                },
                _ => None,
            })
            .collect();
        assert_eq!(events, ["ready", "completed"]);
    }
}
