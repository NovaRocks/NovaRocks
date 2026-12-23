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

//! A paused stream resumes its original liveness budget after an intervening confirmation.

use super::super::{Inbox, Message, Reception};
use crate::task_execution::{
    clock::ManualClock,
    subscription::read_record::{FrameContent, SubscriptionEvent},
};
use novarocks_attempt::{
    ids::IdSeed,
    observation::controller::{CoveredSubscription, SubscriptionDirective, SubscriptionStatus},
};
use novarocks_coordination_types::{AttemptRequestToken, MonotonicClock};
use novarocks_execution_types::TaskState;
use std::{num::NonZeroU64, sync::Arc, task::Poll, time::Duration};

#[test]
fn a_pause_confirmation_and_then_silence_spend_only_the_original_five_seconds() {
    let script = super::fixtures::Script::single();
    let key = script.stream(script.root);
    let clock = Arc::new(ManualClock::new());
    let mut inbox = Inbox::default();
    let sender = inbox.sender.clone();
    let stream = Reception::new(clock.clone(), move |event| {
        sender.emit(Message::Subscription(event))
    });
    let mut policy = CoveredSubscription::new(key.node_execution, IdSeed::new(7, 1), 1).unwrap();
    policy.activate();
    policy.drive(clock.now(), key.generation, None).unwrap();
    stream.open_for_test(key);
    inbox.mark_batch();
    let Some(Message::Subscription(SubscriptionEvent::Progress(phase))) = inbox.next_in_batch()
    else {
        panic!("open")
    };
    policy.observe_phase(phase).unwrap();
    clock.advance(Duration::from_millis(4900));
    assert!(stream.poll_for_test(key, || Poll::Ready(())).is_ready());
    let mut wait = stream
        .fill_for_test(key, script.status(script.root, TaskState::Running, 3).event)
        .unwrap();
    clock.advance(Duration::from_secs(50));
    let token = |n| AttemptRequestToken::new(NonZeroU64::new(n).unwrap());
    let confirm = |policy: &mut CoveredSubscription, n| {
        assert!(matches!(
            policy
                .drive(clock.now(), key.generation, Some(token(n)))
                .unwrap(),
            Some(SubscriptionDirective::Confirm(_))
        ));
        policy
            .observe_read_state(stream.confirm(key, token(n)).unwrap())
            .unwrap();
    };
    confirm(&mut policy, 1);
    assert_eq!(policy.status(), SubscriptionStatus::Live);
    inbox.mark_batch();
    assert!(matches!(
        inbox.next_in_batch(),
        Some(Message::Subscription(SubscriptionEvent::Position(_)))
    ));
    let Some(Message::Subscription(SubscriptionEvent::Content(frame))) = inbox.next_in_batch()
    else {
        panic!("expected content")
    };
    let FrameContent::Observation {
        observation,
        permit: Some(permit),
        ..
    } = *frame
    else {
        panic!("expected paused status")
    };
    policy.observe(observation).unwrap();
    policy.observe_read_progress(stream.resume(key)).unwrap();
    permit.release();
    wait.try_recv().unwrap();
    assert_eq!(
        policy.next_deadline(clock.now()),
        Some(clock.now().saturating_add(Duration::from_millis(100)))
    );
    clock.advance(Duration::from_millis(100));
    confirm(&mut policy, 2);
    assert_eq!(policy.status(), SubscriptionStatus::BudgetExhausted);
}
