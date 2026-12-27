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

//! A stream may reopen only after the original join, from the last applied prefix.

use super::{
    fixtures::{Output as Port, Script, Terminal},
    *,
};
use crate::task_execution::clock::ManualClock;
use novarocks_attempt::{
    effect::EffectBody,
    input::{ObservationEvent, ObservationFact},
};
use novarocks_attempt::{
    error::{NodeExecutionObservationFailure as Loss, TaskExecutionError},
    failure::AttemptFailure,
};
use novarocks_coordination::subscription::failure::OriginalSubscriptionFailure;
use novarocks_coordination::subscription::read_record::{FrameContent, SubscriptionEvent};
use novarocks_coordination_types::QueryFailureReason;
use novarocks_execution_types::failure::FailureProjection;
use novarocks_execution_types::{TaskState, TaskStatusVersion};
use std::{task::Poll, time::Duration};

#[test]
fn reconnect_uses_the_applied_bookmark_and_does_not_skip_uncovered_revisions() {
    let mut script = Script::new(crate::task_execution::tests::start());
    let root = script.root;
    let key = script.stream(root);
    let initial = script
        .effects
        .iter()
        .find(|e| matches!(&e.body, EffectBody::OpenSubscription(_)))
        .unwrap()
        .id;
    let generation = key.generation.get();
    let mut frame = script.status(root, TaskState::Running, 2);
    script.frame(frame.clone());
    for fact in [
        ObservationFact::CatchUpComplete {
            generation,
            initial_cut: 5,
        },
        ObservationFact::Bookmark {
            generation,
            sequence: 1,
            covered_prefix: 5,
            source_cut: 7,
        },
    ] {
        frame.event = ObservationEvent::Fact {
            source_revision: None,
            fact,
        };
        script.frame(frame.clone());
    }
    script.drive();
    let (tx, rx) = std::sync::mpsc::channel();
    let reception = Reception::new(Arc::new(ManualClock::new()), move |e| tx.send(e).unwrap());
    reception.open_for_test(key);
    assert!(matches!(
        rx.try_recv().unwrap(),
        SubscriptionEvent::Progress(_)
    ));
    let mut event = script.status(root, TaskState::Running, 6).event;
    let ObservationEvent::Fact {
        source_revision, ..
    } = &mut event
    else {
        unreachable!()
    };
    *source_revision = Some(6);
    assert!(reception.poll_for_test(key, || Poll::Ready(())).is_ready());
    let mut wait = reception.fill_for_test(key, event).unwrap();
    assert!(matches!(rx.try_recv().unwrap(),SubscriptionEvent::Position(k) if k==key));
    let SubscriptionEvent::Content(content) = rx.try_recv().unwrap() else {
        panic!("missing frame")
    };
    let FrameContent::Observation {
        observation,
        permit: Some(permit),
        ..
    } = *content
    else {
        panic!("missing read permit")
    };
    script.frame(observation);
    script.drive();
    assert!(script.ports.iter().any(|p|matches!(p,Port::RootStatus(root) if root.status.version()==TaskStatusVersion::new(6).unwrap())));
    permit.release();
    wait.try_recv().unwrap();
    frame.event = ObservationEvent::Closed;
    script.frame(frame);
    script.drive();
    assert_eq!(script.stream(root), key);
    script.fact(ExecutorFact::SubscriptionExited {
        effect: initial,
        node_execution: key.node_execution,
        generation: key.generation,
    });
    script.drive();
    if script.stream(root) == key {
        script.now = script.core.next_deadline().unwrap();
        script.drive();
    }
    let requests: Vec<_> = script
        .effects
        .iter()
        .filter_map(|e| match &e.body {
            EffectBody::OpenSubscription(r) => Some((r.generation.get(), r.resume)),
            _ => None,
        })
        .collect();
    assert_eq!(
        requests,
        [(generation, 0), (generation + 1, 5)],
        "{:?}",
        script.ports
    );
    let latest = script.status(root, TaskState::Running, 7);
    script.frame(latest.clone());
    script.frame(latest);
    script.drive();
    assert!(script.terminal().is_none());
    assert_eq!(script.ports.iter().filter(|p|matches!(p,Port::RootStatus(root) if root.status.version()==TaskStatusVersion::new(7).unwrap())).count(),1);
    script.frame(script.status(root, TaskState::Finished, 7));
    script.drive();
    assert!(matches!(script.terminal(), Some(Terminal::Failed(_))));
}

fn open_effect(script: &Script) -> AttemptActionId {
    let key = script.stream(script.root);
    script.effects.iter().rev().find(|e|matches!(&e.body,EffectBody::OpenSubscription(r) if r.node_execution==key.node_execution && r.generation==key.generation)).unwrap().id
}
fn reconnect(script: &mut Script, elapsed: u64) {
    let key = script.stream(script.root);
    script.fact(ExecutorFact::SubscriptionExited {
        effect: open_effect(script),
        node_execution: key.node_execution,
        generation: key.generation,
    });
    script.drive();
    script.now = script.now.saturating_add(Duration::from_secs(elapsed));
    script.drive();
    assert!(
        script.stream(script.root).generation > key.generation,
        "{:?}",
        script.ports
    );
}
fn observe(
    script: &mut Script,
    failures: &mut Failures,
    event: ObservationEvent,
    original: Option<&OriginalSubscriptionFailure>,
) {
    let mut frame = script.status(script.root, TaskState::Running, 2);
    let node = frame.node_execution;
    frame.event = event;
    let before = script.core.subscription_failure(node);
    script.frame(frame);
    let after = script.core.subscription_failure(node);
    failures.subscription_change(before, after, original);
    script.drive();
}
fn reset_for_test(
    effect: novarocks_coordination_types::AttemptActionId,
    key: novarocks_coordination::subscription::read_record::StreamKey,
) -> (OriginalSubscriptionFailure, ObservationEvent) {
    use novarocks_coordinator_rpc::subscription::{SubscriptionFailure, SubscriptionStatus};
    let status = tonic::Status::from_error(Box::new(std::io::Error::from(
        std::io::ErrorKind::ConnectionReset,
    )));
    let original = OriginalSubscriptionFailure::new(
        effect,
        key,
        novarocks_coordinator_rpc::subscription::SubscriptionError::Rpc(SubscriptionFailure::Read(
            SubscriptionStatus::from_status_for_test(status),
        )),
    );
    let event = ObservationEvent::Failed(original.projection());
    (original, event)
}
fn reset(script: &mut Script, failures: &mut Failures) {
    let (original, event) = reset_for_test(open_effect(script), script.stream(script.root));
    observe(script, failures, event, Some(&original));
    assert_eq!(failures.originals.len(), 1);
    assert_eq!(
        failures.originals[&original.reference()].fact(),
        QueryFailureReason::BackendLost.failure_fact()
    );
}
fn recovered(script: &mut Script, failures: &mut Failures) {
    let generation = script.stream(script.root).generation.get();
    observe(
        script,
        failures,
        ObservationEvent::Fact {
            source_revision: None,
            fact: ObservationFact::CatchUpComplete {
                generation,
                initial_cut: 0,
            },
        },
        None,
    );
    assert!(failures.originals.is_empty());
}

#[test]
fn twenty_recoveries_do_not_accumulate_per_generation_causes() {
    let mut script = Script::single();
    let mut failures = Failures::default();
    for _ in 0..20 {
        reset(&mut script, &mut failures);
        reconnect(&mut script, 1);
        reset(&mut script, &mut failures);
        reconnect(&mut script, 1);
        recovered(&mut script, &mut failures);
        assert!(script.terminal().is_none());
    }
}

#[test]
fn eof_after_recovery_does_not_reuse_a_previous_connection_reset() {
    let mut script = Script::single();
    let mut failures = Failures::default();
    reset(&mut script, &mut failures);
    reconnect(&mut script, 1);
    recovered(&mut script, &mut failures);
    for _ in 0..2 {
        observe(&mut script, &mut failures, ObservationEvent::Closed, None);
        reconnect(&mut script, 10);
    }
    observe(&mut script, &mut failures, ObservationEvent::Closed, None);
    let Some(Terminal::Failed(failure @ AttemptFailure::TaskProtocol(error))) = script.terminal()
    else {
        panic!("expected stream failure: {:?}", script.ports)
    };
    assert!(matches!(
        error.as_ref(),
        TaskExecutionError::NodeExecutionUnobservable {
            state: Loss::Transport("eof"),
            ..
        }
    ));
    let projected = novarocks_attempt::port_projection::project_failure(failure, &mut |id| {
        failures.originals.get(&id).cloned()
    })
    .unwrap();
    assert_eq!(
        projected.input().fact(),
        QueryFailureReason::ObservationLost.failure_fact()
    );
    assert!(failures.originals.is_empty());
}

#[test]
fn exhaustion_projects_the_last_connection_reset_after_the_node_stops() {
    let mut script = Script::single();
    let mut failures = Failures::default();
    for _ in 0..2 {
        reset(&mut script, &mut failures);
        reconnect(&mut script, 10);
    }
    let last = open_effect(&script);
    reset(&mut script, &mut failures);
    let Some(Terminal::Failed(failure)) = script.terminal() else {
        panic!("expected stream failure: {:?}", script.ports)
    };
    let projected = novarocks_attempt::port_projection::project_failure(failure, &mut |id| {
        assert_eq!(id.0.get(), last.get());
        failures.originals.get(&id).cloned()
    })
    .unwrap();
    assert_eq!(
        projected.input().fact(),
        QueryFailureReason::BackendLost.failure_fact()
    );
}
