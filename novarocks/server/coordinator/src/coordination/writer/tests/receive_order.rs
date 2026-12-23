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

//! Delay the writer through the end of both network polls and reverse decode order.

use super::super::super::message::Received;
use super::{
    fixtures::{Output, Script},
    *,
};
use crate::task_execution::{
    clock::ManualClock,
    subscription::read_record::{FrameContent, SubscriptionEvent},
};
use novarocks_execution_types::TaskState;
use std::task::Poll;

#[test]
fn last_poll_places_deferred_control_before_the_next_reader_can_reserve() {
    for terminal in [false, true] {
        for ready in [false, true] {
            let mut script = Script::chain(false);
            script.frame(script.status(script.root, TaskState::Finished, 4));
            script.drive();
            let mut inbox = Inbox::default();
            let sender = inbox.sender.clone();
            let reception = Reception::new(Arc::new(ManualClock::new()), move |event| {
                sender.emit(Message::Subscription(event))
            });
            let a = script.stream(script.siblings[0]);
            let b = *script.streams.values().find(|key| **key != a).unwrap();
            reception.open_for_test(a);
            reception.open_for_test(b);
            let request = if terminal {
                script.control()
            } else {
                script.seal()
            };
            let result = reception.poll_for_test(a, || {
                reception.root_control(request);
                if ready {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            });
            assert_eq!(result.is_ready(), ready);
            assert!(reception.poll_for_test(b, || Poll::Ready(())).is_ready());
            let task = script
                .siblings
                .iter()
                .copied()
                .find(|task| script.stream(*task) == b)
                .unwrap();
            let _later = reception.fill_for_test(b, script.aborted(task).event);
            let _first =
                ready.then(|| reception.fill_for_test(a, script.aborted(script.siblings[0]).event));
            inbox.mark_batch();
            let mut at = 0;
            let mut controls = Vec::new();
            while let Some(Message::Subscription(event)) = inbox.next_in_batch() {
                match event {
                    SubscriptionEvent::Position(key) => inbox.position(key),
                    SubscriptionEvent::Content(frame) => inbox.fill(frame),
                    SubscriptionEvent::RootControl(request) => inbox.control(request),
                    SubscriptionEvent::Progress(_) => continue,
                }
                while let Some(value) = inbox.next_received() {
                    match value {
                        Received::Frame(frame) => {
                            let FrameContent::Observation { observation, .. } = *frame else {
                                panic!("expected a task frame")
                            };
                            script.frame(observation);
                            at += 1;
                        }
                        Received::Control(request) => {
                            controls.push(at);
                            script.apply(AttemptInput::Port(*request));
                        }
                    }
                }
            }
            assert_eq!(controls, [usize::from(ready)]);
            assert_eq!(at, 1 + usize::from(ready));
            script.drive();
            if terminal {
                assert!(
                    script
                        .ports
                        .iter()
                        .any(|p| matches!(p, Output::TerminalControlResult { .. }))
                );
            } else {
                assert_eq!(script.sealed(), Some(!ready), "{:?}", script.ports);
            }
        }
    }
}

#[test]
fn waiting_for_content_does_not_hold_up_cancellation_or_extend_the_batch() {
    let script = Script::single();
    let mut inbox = Inbox::default();
    let stream = script.stream(script.root);
    inbox.position(stream);
    inbox.control(script.seal());
    let (reply, _) = tokio::sync::oneshot::channel();
    inbox.sender.emit(Message::Statement(
        LogicalInput::Cancelled(
            novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
        ),
        reply,
    ));
    inbox.mark_batch();
    inbox.sender.emit(Message::CounterClosed);
    assert!(inbox.next_received().is_none());
    assert!(matches!(
        inbox.next_in_batch(),
        Some(Message::Statement(LogicalInput::Cancelled(_), _))
    ));
    assert!(inbox.next_in_batch().is_none());
    inbox.mark_batch();
    assert!(matches!(
        inbox.next_in_batch(),
        Some(Message::CounterClosed)
    ));
}
