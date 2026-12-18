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

//! Check ordered terminal decisions and real retirement progress.

#[cfg(novarocks_dev_controls)]
mod strict_tail;
mod terminal_priority;

use super::RetirementScan;
use novarocks_control_runtime_core::{identity::ActorId, scheduler::ReadyQueue};

#[test]
fn staggered_retirement_passes_park_and_preserve_notifications() {
    let actor = ActorId::new(1).unwrap();
    let mut queue = ReadyQueue::new();
    queue.register(actor).unwrap();
    let mut short = RetirementScan::default();
    let mut long = RetirementScan::default();
    queue.notify(actor).unwrap();

    // Each pass visits only one blocked position per turn. The longer
    // pass starts two turns later, as if its first original arrived late.
    let mut visits = [0, 0];
    for turn in 0..11 {
        assert_eq!(queue.claim_with_notification(), Some((actor, turn == 0)));
        if turn == 0 {
            short.request();
        }
        if turn == 2 {
            long.request();
        }
        visits[0] += short.take_visits(3, 1);
        visits[1] += long.take_visits(9, 1);
        queue
            .release(actor, short.has_work(3) || long.has_work(9))
            .unwrap();
    }
    assert_eq!(visits, [3, 9]);
    assert!(queue.claim_with_notification().is_none());

    // A real mark racing a continuation must request another pass over
    // the earlier blocked positions, even though the actor is runnable.
    queue.notify(actor).unwrap();
    for turn in 0..6 {
        let (_, notified) = queue.claim_with_notification().unwrap();
        assert_eq!(notified, turn < 2);
        if notified {
            short.request();
        }
        assert_eq!(short.take_visits(3, 1), 1);
        if turn == 0 {
            queue.notify(actor).unwrap();
        }
        queue.release(actor, short.has_work(3)).unwrap();
    }
    assert!(queue.claim_with_notification().is_none());
}
