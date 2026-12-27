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

use super::*;
use std::{
    sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    task::Wake,
    thread,
};

#[test]
fn supervision_can_only_win_an_uncommitted_slot() {
    let (writer, wait) = ReplySlot::pair();
    let supervisor = writer.clone();
    assert_eq!(writer.commit("original"), Ok(()));
    assert_eq!(supervisor.commit("failed"), Err("failed"));
    assert_eq!(futures::executor::block_on(wait), "original");
    assert_eq!(supervisor.commit("failed"), Err("failed"));

    let (writer, wait) = ReplySlot::pair();
    let supervisor = writer.clone();
    assert_eq!(supervisor.commit("failed"), Ok(()));
    assert_eq!(writer.commit("late"), Err("late"));
    assert_eq!(futures::executor::block_on(wait), "failed");
}

#[test]
fn abandoned_wait_rejects_late_commit_but_preserves_an_earlier_one_for_cleanup() {
    let (writer, wait) = ReplySlot::pair();
    drop(wait);
    assert_eq!(writer.commit("late"), Err("late"));

    let (writer, wait) = ReplySlot::pair();
    let (send, received) = std::sync::mpsc::channel();
    let waiter = wait.dispose_on_drop(move |reply| send.send(reply).unwrap());
    assert_eq!(writer.commit("published"), Ok(()));
    drop(waiter);
    assert_eq!(received.recv().unwrap(), "published");
    assert_eq!(writer.commit("later"), Err("later"));
}

#[test]
fn timeout_racing_commit_has_one_disposal_owner() {
    let cleaned = Arc::new(AtomicUsize::new(0));
    let race = Barrier::new(2);
    thread::scope(|scope| {
        let (send, receive) = std::sync::mpsc::channel();
        let race = &race;
        scope.spawn(move || {
            for wait in receive {
                race.wait();
                drop(wait);
            }
        });
        for _ in 0..128 {
            let (writer, waiter) = ReplySlot::pair();
            let supervisor = writer.clone();
            let observed = cleaned.clone();
            let waiter = waiter.dispose_on_drop(move |value| {
                assert_eq!(value, 1);
                observed.fetch_add(1, Ordering::Relaxed);
            });
            send.send(waiter).unwrap();
            race.wait();
            if let Err(value) = writer.commit(1) {
                assert_eq!(value, 1);
                cleaned.fetch_add(1, Ordering::Relaxed);
            }
            assert_eq!(supervisor.commit(2), Err(2));
        }
    });
    assert_eq!(cleaned.load(Ordering::Relaxed), 128);
}

struct ObserveWake(ReplySlot<u64>, AtomicUsize);
impl Wake for ObserveWake {
    fn wake(self: Arc<Self>) {
        assert!(self.0.0.try_lock().is_ok());
        self.1.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn latest_waiter_is_woken_outside_the_slot_lock() {
    let (writer, mut wait) = ReplySlot::pair();
    let first = Arc::new(ObserveWake(writer.clone(), AtomicUsize::new(0)));
    let second = Arc::new(ObserveWake(writer.clone(), AtomicUsize::new(0)));
    for observer in [&first, &second] {
        let wake = Waker::from(observer.clone());
        assert!(
            Pin::new(&mut wait)
                .poll(&mut Context::from_waker(&wake))
                .is_pending()
        );
    }
    writer.commit(7).unwrap();
    assert_eq!(first.1.load(Ordering::Relaxed), 0);
    assert_eq!(second.1.load(Ordering::Relaxed), 1);
    assert_eq!(futures::executor::block_on(wait), 7);
}
