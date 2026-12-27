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

//! A timed-out read uses the same ordered inbox as frames and seal requests.

use super::super::super::message::Received;
use super::{fixtures::Script, *};
use crate::task_execution::clock::ManualClock;
use novarocks_attempt::input::{ObservationEvent, ObservationFailureKind};
use novarocks_coordination::subscription::read_record::{FrameContent, SubscriptionEvent};
use std::task::Poll;

#[test]
fn silence_and_seal_are_applied_in_reception_order() {
    for silence_first in [false, true] {
        let script = Script::single();
        let key = script.stream(script.root);
        let mut inbox = Inbox::default();
        let sender = inbox.sender.clone();
        let reception = Reception::new(Arc::new(ManualClock::new()), move |event| {
            sender.emit(Message::Subscription(event))
        });
        reception.open_for_test(key);
        if !silence_first {
            reception.root_control(script.seal());
        }
        assert!(
            reception
                .poll_for_test(key, || {
                    if silence_first {
                        reception.root_control(script.seal());
                    }
                    Poll::Ready(())
                })
                .is_ready()
        );
        reception.silence_for_test(key);
        let mut order = Vec::new();
        inbox.mark_batch();
        while let Some(Message::Subscription(event)) = inbox.next_in_batch() {
            match event {
                SubscriptionEvent::Position(key) => inbox.position(key),
                SubscriptionEvent::Content(frame) => inbox.fill(frame),
                SubscriptionEvent::RootControl(request) => inbox.control(request),
                SubscriptionEvent::Progress(_) => continue,
            }
            while let Some(received) = inbox.next_received() {
                match received {
                    Received::Frame(frame) => {
                        let FrameContent::Observation {
                            observation,
                            original: Some(_),
                            permit: None,
                        } = *frame
                        else {
                            panic!("expected silence")
                        };
                        let ObservationEvent::Failed(failure) = observation.event else {
                            panic!("expected failure")
                        };
                        assert_eq!(
                            failure.kind,
                            ObservationFailureKind::RecoverableTransport {
                                observed_connection_loss: false
                            }
                        );
                        order.push("silence");
                    }
                    Received::Control(request) => {
                        assert_eq!(request.activation, script.activation);
                        assert!(matches!(
                            request.body,
                            novarocks_coordination_types::LogicalToAttemptBody::SealRequest
                        ));
                        order.push("seal");
                    }
                }
            }
        }
        assert_eq!(
            order,
            if silence_first {
                ["silence", "seal"]
            } else {
                ["seal", "silence"]
            }
        );
    }
}
