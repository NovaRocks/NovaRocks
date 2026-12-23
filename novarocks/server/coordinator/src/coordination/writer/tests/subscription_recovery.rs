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

use super::{fixtures::Script, *};
use novarocks_attempt::{
    effect::EffectBody,
    input::{ObservationEvent, ObservationFact},
};
use novarocks_execution_types::TaskState;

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
    assert!(script.terminal().is_none());
}
