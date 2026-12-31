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

use super::node_support::*;
use novarocks_worker_decisions::{
    node_execution::{NodeExecutionAbortOrigin, NodeExecutionClose},
    observation::SubscriptionId,
};

fn open(generation: u64) -> Input {
    Input::SubscriptionOpened {
        generation,
        id: SubscriptionId(generation),
    }
}
fn end(generation: u64) -> Input {
    Input::SubscriptionEnded {
        id: SubscriptionId(generation),
    }
}

#[test]
fn only_the_latest_stream_can_start_an_unobserved_interval() {
    let mut m = Model::active();
    for (now, event) in [
        (2, open(1)),
        (29, open(2)),
        (30, end(1)),
        (71, open(1)),
        (91, end(1)),
    ] {
        m.now = at(now);
        m.send(event);
        assert_eq!(m.core.abandonment_deadline(at(1)), None);
    }
    assert_eq!(m.core.current_subscription(), Some((2, SubscriptionId(2))));
    for (now, event) in [(101, end(2)), (102, end(1)), (103, end(2)), (104, open(2))] {
        m.now = at(now);
        m.send(event);
        assert_eq!(m.core.abandonment_deadline(at(99)), Some(at(131)));
    }
    m.due(131, 99, true);
    assert_eq!(
        m.core.close(),
        Some(NodeExecutionClose::Abort(
            NodeExecutionAbortOrigin::LocalAbandonment
        ))
    );
    assert_eq!(m.core.retention_origin().unwrap().expires_at(), at(251));
}

#[test]
fn a_queued_access_extends_abandonment_from_arrival_and_never_from_dequeue() {
    for (latest, deadline) in [(63, 93), (90, 120)] {
        let mut m = Model::active();
        assert_eq!(m.core.next_due(at(latest)), Some(at(deadline)));
        m.due(deadline - 1, latest, true);
        assert!(m.core.close().is_none());
        let effects = m.due(deadline, latest, true);
        assert!(matches!(
            effects.first(),
            Some(Effect::CloseExternalAdmission { .. })
        ));
        assert_eq!(
            m.core.close().unwrap().abort_cause(),
            Some(AbortCause::Abandoned)
        );
    }
}

#[test]
fn a_recovery_in_the_marked_batch_wins_before_abandonment_even_on_a_late_timer() {
    let mut m = Model::active();
    assert!(!m.core.abandonment_reached(at(92), at(63)));
    m.due(94, 63, false);
    assert!(m.core.close().is_none());
    assert!(m.core.abandonment_reached(at(94), at(63)));
    let subscribe = m.command(Command::Subscribe {
        generation: 1,
        resume_revision: 0,
    });
    assert!(matches!(subscribe.first(), Some(Effect::Subscribe { .. })));
    m.send(open(1));
    m.due(95, 63, true);
    assert!(m.core.close().is_none());
    assert_eq!(m.core.abandonment_deadline(at(63)), None);
    expect(
        &m.command(Command::Subscribe {
            generation: 1,
            resume_revision: 0,
        }),
        OperationOutcome::InvalidStateOrRequest,
    );
}

#[test]
fn a_conflicting_update_counts_as_access_and_release_at_the_deadline_wins() {
    use novarocks_worker_decisions::domain::NodeExecutionDomainInput;
    let mut m = Model::active();
    m.now = at(29);
    let conflict = m.command(Command::UpdateNodeExecution {
        payload: PayloadId(1),
        update: NodeExecutionDomainInput::Catalog {
            version: DomainVersion::FIRST,
            fingerprint: ContentFingerprint::from_bytes([8; 16]),
        },
    });
    assert!(matches!(reply(&conflict).body.as_ref(), Body::Domain(_)));
    m.due(30, 29, true);
    assert_eq!(m.core.abandonment_deadline(at(29)), Some(at(59)));
    m.now = at(59);
    let released = m.command(release());
    expect(&released, OperationOutcome::Accepted);
    m.due(59, 29, true);
    assert_eq!(m.core.close(), Some(NodeExecutionClose::Release));
}

#[test]
fn close_fences_external_admission_before_stopping_every_unresolved_task() {
    let mut m = Model::running();
    m.command(create(2));
    let effects = m.command(release());
    assert!(matches!(
        effects.first(),
        Some(Effect::CloseExternalAdmission {
            close: NodeExecutionClose::Release,
            ..
        })
    ));
    assert_eq!(
        effects
            .iter()
            .filter(|e| matches!(e, Effect::StopTask { .. }))
            .count(),
        2
    );
    assert_eq!(
        effects
            .iter()
            .filter(|e| matches!(e, Effect::SealRoot { .. }))
            .count(),
        1
    );
    assert!(matches!(effects.last(), Some(Effect::Reply(_))));
    assert_eq!(m.state(1), TaskState::Canceling);
    assert_eq!(m.state(2), TaskState::Canceling);
    m.now = at(50);
    let Body::NodeExecution(original) = reply(&effects).body.as_ref() else {
        panic!("release receipt")
    };
    for wire in [81, 82] {
        let late = m.rpc(wire, 500, abort());
        expect(&late, OperationOutcome::NodeExecutionTerminalReceipt);
        assert_eq!(late.len(), 1);
        assert_eq!(reply(&late).request.operation, operation(wire));
        let Body::NodeExecution(replayed) = reply(&late).body.as_ref() else {
            panic!("terminal receipt")
        };
        assert_eq!(replayed.receipt, original.receipt);
    }
    assert_eq!(m.core.retention_origin().unwrap().expires_at(), at(120));
    assert_eq!(m.core.close(), Some(NodeExecutionClose::Release));
}

#[test]
fn the_first_close_fixes_its_own_retention_and_replays_never_extend_it() {
    let close = |release: bool, seconds| {
        let retention = retention(seconds);
        if release {
            Command::Release { retention }
        } else {
            Command::Abort {
                cause: AbortCause::QueryFailed,
                retention,
            }
        }
    };
    for released in [false, true] {
        let mut m = Model::active();
        m.now = at(3);
        let first = m.rpc(81, 500, close(released, 15));
        expect(&first, OperationOutcome::Accepted);
        let decision = m.core.close();
        assert_eq!(m.core.retention_origin().unwrap().expires_at(), at(18));
        // The first answer may be lost. The same request reads the decision.
        m.now = at(10);
        for kind in [released, !released] {
            let replay = m.rpc(81, 500, close(kind, 90));
            expect(&replay, OperationOutcome::NodeExecutionTerminalReceipt);
            let Body::NodeExecution(ack) = reply(&replay).body.as_ref() else {
                panic!("terminal receipt")
            };
            assert_eq!(
                ack.receipt.termination_cause(),
                (!released).then_some(AbortCause::QueryFailed)
            );
            assert_eq!(m.core.close(), decision);
            assert_eq!(m.core.next_due(at(10)), Some(at(18)));
        }
        assert!(matches!(m.due(18, 10, true).as_slice(), [Effect::Expired]));
        expect(&m.command(close(released, 90)), OperationOutcome::Gone);
    }
}

#[test]
fn expiry_fences_reads_before_slow_execution_and_host_cleanup_return() {
    let mut m = Model::active();
    m.command(create(1));
    m.command(abort());
    assert!(matches!(
        m.due(120, 119, true).as_slice(),
        [Effect::Expired]
    ));
    assert_eq!(m.core.state(), NodeExecutionState::Gone);
    for request in [create(2), cancel(), release()] {
        expect(&m.command(request), OperationOutcome::Gone);
    }
    let join = m.send(exited(1));
    assert!(matches!(join.last(), Some(Effect::ReleaseHost)));
    assert!(matches!(
        m.send(Input::HostReleased).as_slice(),
        [Effect::Remove]
    ));
    assert!(m.due(130, 129, true).is_empty());
}

#[test]
fn real_host_release_can_precede_retention_expiry_or_shutdown_of_both_listeners() {
    for shutdown in [false, true] {
        let mut m = Model::active();
        let effects = m.command(abort());
        assert!(matches!(effects.last(), Some(Effect::ReleaseHost)));
        assert!(m.send(Input::HostReleased).is_empty());
        let terminal = m.command(release());
        assert!(
            matches!(reply(&terminal).body.as_ref(), Body::NodeExecution(ack)
            if ack.receipt.state() == NodeExecutionState::TerminalRetained && ack.receipt.termination_cause() == Some(AbortCause::QueryFailed))
        );
        let finish = if shutdown {
            m.send(Input::IngressClosed)
        } else {
            m.due(120, 119, false)
        };
        assert!(matches!(finish.last(), Some(Effect::Remove)));
    }
}

#[test]
fn drain_rejects_new_work_and_keeps_prior_takeover_and_first_close() {
    let mut m = Model::active();
    m.command(create(1));
    m.send(Input::Drain);
    expect(
        &m.command(create(2)),
        OperationOutcome::NodeExecutionTerminalReceipt,
    );
    expect(&m.command(create(1)), OperationOutcome::Idempotent);
    expect(
        &m.rpc(
            2,
            120,
            Command::ReplayHeader {
                semantics: semantics(),
                same_material: true,
            },
        ),
        OperationOutcome::Gone,
    );
    assert!(m.send(Input::Drain).is_empty());
    assert_eq!(m.state(1), TaskState::Aborting);
    let mut released = Model::active();
    released.command(release());
    released.send(Input::Drain);
    assert_eq!(released.core.close(), Some(NodeExecutionClose::Release));
}

#[test]
fn abort_during_materialization_still_requires_the_decision_and_the_real_join() {
    let mut m = Model::establishing();
    m.send(Input::OwnerFenced);
    let material = m.send(materialized());
    assert!(
        matches!(material.as_slice(), [Effect::HeaderDecided { decision }] if decision.outcome == Ok(OperationOutcome::NodeExecutionTerminalReceipt))
    );
    assert!(matches!(
        m.send(Input::MaterializationExited).as_slice(),
        [Effect::ReleaseHost]
    ));
}
