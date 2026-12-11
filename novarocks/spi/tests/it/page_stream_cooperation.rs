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

use novarocks_spi::connector::read_stack::testkit::ConnectorTurnTestControl;
use novarocks_spi::connector::read_stack::testkit::ConnectorTurnTestControl;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn an_expired_point_self_wakes_once_and_then_resumes() {
    let (mut host, turn) = ConnectorTurnTestControl::new();
    let observation = host.observation();
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut context = Context::from_waker(&waker);
    host.begin(Instant::now());

    let mut point = turn.cooperate();
    assert_eq!(Pin::new(&mut point).poll(&mut context), Poll::Pending);
    assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(observation.yields(), 1);
    assert_eq!(Pin::new(&mut point).poll(&mut context), Poll::Ready(()));
    assert_eq!(Pin::new(&mut point).poll(&mut context), Poll::Ready(()));
    assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(observation.yields(), 1);
}

#[test]
fn cloned_stream_cooperation_points_use_the_hosts_next_turn_and_same_counter() {
    let (mut host, turn) = ConnectorTurnTestControl::new();
    let next_split = turn.clone();
    let observation = host.observation();
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut context = Context::from_waker(&waker);

    host.begin(Instant::now());
    assert_eq!(
        Pin::new(&mut turn.cooperate()).poll(&mut context),
        Poll::Pending
    );
    assert_eq!(
        Pin::new(&mut next_split.cooperate()).poll(&mut context),
        Poll::Pending
    );
    assert_eq!(observation.yields(), 2);

    host.begin(Instant::now() + Duration::from_secs(3600));
    assert_eq!(
        Pin::new(&mut turn.cooperate()).poll(&mut context),
        Poll::Ready(())
    );
    assert!(next_split.cooperate().into_optional_wait().is_none());
    assert_eq!(wakes.0.load(Ordering::Relaxed), 2);
    assert_eq!(observation.yields(), 2);
}

#[test]
fn file_wait_preserves_the_original_cooperation_decision() {
    let (mut host, turn) = ConnectorTurnTestControl::new();
    let observation = host.observation();
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut context = Context::from_waker(&waker);

    host.begin(Instant::now());
    let mut wait = turn.cooperate().into_optional_wait().unwrap();
    assert_eq!(observation.yields(), 0);

    // A file operation polls the same point even if the host renewed its turn
    // after the file reader obtained the optional wait.
    host.begin(Instant::now() + Duration::from_secs(3600));
    assert_eq!(wait.as_mut().poll(&mut context), Poll::Pending);
    assert_eq!(wait.as_mut().poll(&mut context), Poll::Ready(()));
    assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
    assert_eq!(observation.yields(), 1);
}
