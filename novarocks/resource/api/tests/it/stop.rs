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

use novarocks_resource_api::stop::{StopSource, StopToken};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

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

#[test]
fn arbitrary_parent_depth_stops_only_descendants() {
    let root = StopSource::new();
    let sibling = root.child();
    let mut owners = vec![root.clone()];
    for _ in 0..64 {
        owners.push(owners.last().unwrap().child());
    }
    let mut waits: Vec<_> = owners.iter().map(|owner| owner.view().stopped()).collect();
    let counters: Vec<_> = owners
        .iter()
        .map(|_| Arc::new(CountWake::default()))
        .collect();
    for (wait, counter) in waits.iter_mut().zip(&counters) {
        assert!(poll(wait, &Waker::from(counter.clone())).is_pending());
    }
    owners[32].request_stop();
    for (index, counter) in counters.iter().enumerate() {
        assert_eq!(counter.0.load(Ordering::Relaxed), usize::from(index >= 32));
    }
    for (index, ((owner, wait), counter)) in
        owners.iter().zip(&mut waits).zip(&counters).enumerate()
    {
        assert_eq!(owner.is_stopped(), index >= 32);
        // Keep the original observer registered for the later root stop.
        assert_eq!(
            poll(wait, &Waker::from(counter.clone())).is_ready(),
            index >= 32
        );
    }
    assert!(!sibling.is_stopped());
    root.request_stop();
    assert!(sibling.is_stopped());
    for wait in waits.iter_mut().take(32) {
        assert!(poll(wait, Waker::noop()).is_ready());
    }
    for counter in &counters {
        assert_eq!(counter.0.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn parent_stops_children_and_prior_stop_wakes_new_waiters() {
    let task = StopSource::new();
    let source = task.child();
    let operation = source.child();
    let mut first = operation.view().stopped();
    task.request_stop();
    assert!(poll(&mut first, Waker::noop()).is_ready());
    assert!(poll(&mut operation.view().stopped(), Waker::noop()).is_ready());
    assert!(operation.is_stopped());
    assert!(source.is_stopped());
}

#[test]
fn child_stop_does_not_stop_parent_or_sibling() {
    let task = StopSource::new();
    let source = task.child();
    let sibling = task.child();
    let operation = source.child();
    let mut waiter_a = operation.view().stopped();
    let mut waiter_b = operation.view().stopped();
    source.request_stop();
    assert!(poll(&mut waiter_a, Waker::noop()).is_ready());
    assert!(poll(&mut waiter_b, Waker::noop()).is_ready());
    assert!(!task.is_stopped());
    assert!(!sibling.is_stopped());
}

#[test]
fn combined_view_wakes_from_either_authority_even_before_subscription() {
    let request = StopSource::new();
    let fence = StopSource::new();
    let combined = StopToken::any_of(request.view(), [fence.view()]);
    assert!(!combined.is_stopped());
    fence.request_stop();
    assert!(poll(&mut combined.stopped(), Waker::noop()).is_ready());
    assert!(combined.is_stopped());
    assert!(!request.is_stopped());

    let later = StopToken::any_of(request.view(), [StopSource::new().view()]);
    let mut waiter = later.stopped();
    request.request_stop();
    assert!(poll(&mut waiter, Waker::noop()).is_ready());
}
