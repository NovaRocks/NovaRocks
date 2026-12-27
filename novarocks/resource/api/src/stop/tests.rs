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

//! Observe private waiter registrations, signal lifetime and lock ownership.

use super::*;

use std::sync::atomic::AtomicUsize;
use std::sync::{Barrier, Weak};
use std::task::Wake;

type Wait = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

#[derive(Default)]
struct CountWake(AtomicUsize);

impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn poll(wait: &mut Wait, wake: &Waker) -> Poll<()> {
    wait.as_mut().poll(&mut Context::from_waker(wake))
}

fn registrations(owner: &StopSource) -> usize {
    owner.signal.waiters.lock().unwrap().len()
}

#[test]
fn manual_poll_wakes_all_live_waiters_and_keeps_stop_sticky() {
    let owner = StopSource::new();
    let mut waits: Vec<_> = (0..8).map(|_| owner.view().stopped()).collect();
    let counters: Vec<_> = (0..8).map(|_| Arc::new(CountWake::default())).collect();
    for (wait, counter) in waits.iter_mut().zip(&counters) {
        assert!(poll(wait, &Waker::from(counter.clone())).is_pending());
    }
    assert_eq!(registrations(&owner), 8);
    owner.request_stop();
    owner.request_stop();
    assert_eq!(registrations(&owner), 0);
    for (wait, counter) in waits.iter_mut().zip(&counters) {
        assert_eq!(counter.0.load(Ordering::Relaxed), 1);
        assert!(poll(wait, Waker::noop()).is_ready());
    }
    assert!(poll(&mut owner.view().stopped(), Waker::noop()).is_ready());
}

#[test]
fn unpolled_future_never_registers_and_prior_stop_completes_it() {
    let owner = StopSource::new();
    let mut wait = owner.view().stopped();
    assert_eq!(registrations(&owner), 0);
    owner.request_stop();
    assert!(poll(&mut wait, Waker::noop()).is_ready());
    assert_eq!(registrations(&owner), 0);
}

#[test]
fn repeat_poll_updates_one_registration_and_drop_releases_waker() {
    let owner = StopSource::new();
    let mut wait = owner.view().stopped();
    let first = Arc::new(CountWake::default());
    let first_weak = Arc::downgrade(&first);
    let first_waker = Waker::from(first.clone());
    assert!(poll(&mut wait, &first_waker).is_pending());
    drop(first_waker);
    drop(first);
    assert!(first_weak.upgrade().is_some());
    let second = Arc::new(CountWake::default());
    let second_weak = Arc::downgrade(&second);
    let second_waker = Waker::from(second.clone());
    for _ in 0..16 {
        assert!(poll(&mut wait, &second_waker).is_pending());
        assert_eq!(registrations(&owner), 1);
    }
    assert!(first_weak.upgrade().is_none());
    drop(second_waker);
    drop(second);
    assert!(second_weak.upgrade().is_some());
    drop(wait);
    assert_eq!(registrations(&owner), 0);
    assert!(second_weak.upgrade().is_none());
}

#[test]
fn owner_drop_does_not_manufacture_stop_or_retain_child_history() {
    let owner = StopSource::new();
    let parent_signal = Arc::downgrade(&owner.signal);
    let child = owner.child();
    let child_signal = Arc::downgrade(&child.signal);
    let mut wait = child.view().stopped();
    assert!(poll(&mut wait, Waker::noop()).is_pending());
    drop(owner);
    drop(child);
    assert!(parent_signal.upgrade().is_some());
    assert!(child_signal.upgrade().is_some());
    assert!(poll(&mut wait, Waker::noop()).is_pending());
    drop(wait);
    assert!(parent_signal.upgrade().is_none());
    assert!(child_signal.upgrade().is_none());
}

#[test]
fn any_of_subscribes_to_both_and_unregisters_other_on_completion() {
    for stop_first in [true, false] {
        let first = StopSource::new();
        let second = StopSource::new();
        let view = StopToken::any_of(first.view(), [second.view()]);
        let mut wait = view.stopped();
        let counter = Arc::new(CountWake::default());
        assert!(poll(&mut wait, &Waker::from(counter.clone())).is_pending());
        assert_eq!(registrations(&first), 1);
        assert_eq!(registrations(&second), 1);
        let (stopped, untouched) = if stop_first {
            (&first, &second)
        } else {
            (&second, &first)
        };
        stopped.request_stop();
        assert_eq!(counter.0.load(Ordering::Relaxed), 1);
        assert!(poll(&mut wait, Waker::noop()).is_ready());
        drop(wait);
        assert_eq!(registrations(untouched), 0);
        assert!(!untouched.is_stopped());
    }
}

struct ReentrantWake {
    owner: StopSource,
    other_wait: Mutex<Option<Wait>>,
    calls: AtomicUsize,
}

impl Wake for ReentrantWake {
    fn wake(self: Arc<Self>) {
        let this = self;
        // Fail immediately instead of hanging if a future implementation
        // accidentally invokes arbitrary callbacks under its mutex.
        assert!(this.owner.signal.waiters.try_lock().is_ok());
        assert!(this.owner.is_stopped());
        this.owner.request_stop();
        assert!(poll(&mut this.owner.view().stopped(), Waker::noop()).is_ready());
        drop(this.other_wait.lock().unwrap().take());
        this.calls.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn wake_can_reenter_stop_poll_and_unregister_without_signal_lock() {
    let owner = StopSource::new();
    let other_owner = StopSource::new();
    let mut other = other_owner.view().stopped();
    assert!(poll(&mut other, Waker::noop()).is_pending());
    let callback = Arc::new(ReentrantWake {
        owner: owner.clone(),
        other_wait: Mutex::new(Some(other)),
        calls: AtomicUsize::new(0),
    });
    let mut wait = owner.view().stopped();
    assert!(poll(&mut wait, &Waker::from(callback.clone())).is_pending());
    owner.request_stop();
    assert_eq!(callback.calls.load(Ordering::Relaxed), 1);
    assert_eq!(registrations(&other_owner), 0);
    assert!(poll(&mut wait, Waker::noop()).is_ready());
}

struct DropChecksLock(Weak<StopSignal>);

impl Wake for DropChecksLock {
    fn wake(self: Arc<Self>) {
        panic!("replacing or removing a waker must not wake it");
    }
}

impl Drop for DropChecksLock {
    fn drop(&mut self) {
        if let Some(signal) = self.0.upgrade() {
            assert!(signal.waiters.try_lock().is_ok());
        }
    }
}

#[test]
fn replacing_and_unregistering_wakers_drops_payload_outside_lock() {
    let owner = StopSource::new();
    let mut wait = owner.view().stopped();
    for _ in 0..2 {
        let tracked = Waker::from(Arc::new(DropChecksLock(Arc::downgrade(&owner.signal))));
        assert!(poll(&mut wait, &tracked).is_pending());
        drop(tracked);
    }
    drop(wait);
    assert_eq!(registrations(&owner), 0);
}

#[test]
fn racing_registration_and_stop_has_no_lost_wakeup() {
    for _ in 0..128 {
        let owner = StopSource::new();
        let view = owner.view();
        let barrier = Arc::new(Barrier::new(2));
        let thread_barrier = barrier.clone();
        let counter = Arc::new(CountWake::default());
        let thread_counter = counter.clone();
        #[expect(
            clippy::disallowed_methods,
            reason = "The test joins the registration thread before checking its waker."
        )]
        let thread = std::thread::spawn(move || {
            let mut wait = view.stopped();
            thread_barrier.wait();
            let first = poll(&mut wait, &Waker::from(thread_counter));
            (wait, first)
        });
        barrier.wait();
        owner.request_stop();
        let (mut wait, first) = thread.join().unwrap();
        if first.is_pending() {
            assert_eq!(counter.0.load(Ordering::Relaxed), 1);
            assert!(poll(&mut wait, Waker::noop()).is_ready());
        }
        // A completed Future must not be polled again. A fresh observer
        // proves that the stop remains visible after either race outcome.
        assert!(poll(&mut owner.view().stopped(), Waker::noop()).is_ready());
        assert_eq!(registrations(&owner), 0);
    }
}

#[test]
fn detached_waiters_are_taken_once_and_late_poll_observes_stop() {
    let owner = StopSource::new();
    let counter = Arc::new(CountWake::default());
    let waker = Waker::from(counter.clone());
    let mut waits: Vec<_> = (0..2).map(|_| owner.view().stopped()).collect();
    for wait in &mut waits {
        assert!(poll(wait, &waker).is_pending());
    }
    let pending = owner.take_stop_waiters();
    assert_eq!(pending.len(), 2);
    assert_eq!(owner.take_stop_waiters().len(), 0);
    assert!(poll(&mut owner.view().stopped(), &waker).is_ready());
    assert_eq!(counter.0.load(Ordering::Relaxed), 0);
    pending.for_each(Waker::wake);
    assert_eq!(counter.0.load(Ordering::Relaxed), 2);
}
