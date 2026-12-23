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

//! A receipt can arrive after the batch is marked and before a later sample of now.

use super::*;
use crate::task_execution::{
    clock::ManualClock,
    send::tests::{action, closing_ack, roster},
};
use novarocks_execution_types::testkit::task_operation_id;
use std::time::Duration;

#[test]
fn only_the_timely_generation_survives_expiry_and_shutdown_shortening() {
    for original in [100, 200] {
        for early in [true, false] {
            for late in [100, 101] {
                let clock = Arc::new(ManualClock::new());
                let script = fixtures::Script::single();
                let target = script.stream(script.root).node_execution;
                let operation = task_operation_id();
                let mut roster = roster(target, clock.clone());
                let mut inbox = Inbox::default();
                let deadline = |n| MonotonicInstant::from_origin(Duration::from_millis(n));
                let mut states = BTreeMap::new();
                inbox.mark_batch();
                let mut previous = 0;
                for (n, at) in [(1, 99), (2, late)] {
                    if n == 1 && !early {
                        continue;
                    }
                    clock.advance(Duration::from_millis(at - previous));
                    previous = at;
                    let sender = inbox.sender.clone();
                    let (state, deliver) = closing_ack(
                        target,
                        operation,
                        action(n),
                        deadline(original),
                        &mut roster,
                        move |r| sender.emit(Message::Send(r)),
                    );
                    states.insert(action(n), state);
                    deliver();
                }
                assert!(inbox.next_in_batch().is_none());
                clock.advance(Duration::from_millis(102 - late));
                if original > 100 {
                    roster.tighten(deadline(100));
                }
                assert!(roster.collect_due(clock.now()));
                inbox.mark_batch();
                let mut failures = SendFailures::default();
                while let Some(Message::Send(report)) = inbox.next_in_batch() {
                    let id = report.generation;
                    let fact = states
                        .remove(&id)
                        .unwrap()
                        .settle(report, &mut failures)
                        .unwrap();
                    if id == action(1) {
                        assert!(matches!(fact, ExecutorFact::Operation(_)));
                    } else {
                        assert!(
                            matches!(fact, ExecutorFact::LateClosure{generation,..} if generation==id)
                        );
                    }
                }
                assert!(states.is_empty());
                assert!(!roster.collect_due(clock.now()));
                assert_eq!(
                    roster.abort_receipt(target, operation, action(1)).is_some(),
                    early
                );
                assert!(roster.abort_receipt(target, operation, action(2)).is_none());
                assert_eq!(roster.transfer().is_empty(), early);
            }
        }
    }
}
