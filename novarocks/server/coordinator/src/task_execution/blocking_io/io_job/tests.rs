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

//! What a caller still holds when a call is refused, abandoned or panics.

use super::super::{
    ConnectorBlockingIoResponsibility,
    tests::{admitted, original_executors},
};
use super::*;
use novarocks_failure_types::FailureProjection;
use novarocks_query::execution_error::QueryFailureReason;
use std::{
    sync::mpsc,
    thread::{ThreadId, current},
    time::{Duration, Instant},
};

const LIMIT: Duration = Duration::from_secs(5);

fn waiting<T: Send + 'static>(job: &mut ConnectorIoJob<T>) -> bool {
    job.poll_finish(&mut Context::from_waker(std::task::Waker::noop()))
        .is_pending()
}

#[tokio::test]
async fn a_refused_thread_leaves_the_input_with_its_caller() {
    let mut owner = ConnectorBlockingIoSupervisor::new(tokio::runtime::Handle::current());
    let io = owner.clone();
    let observation = owner.observation();
    io.executor_for_test()
        .fail_next_thread_spawn_for_test(std::io::Error::from_raw_os_error(35));
    let mut input = Some(7_u8);
    let Err(error) = io.start(&mut input, |input| input) else {
        panic!("the thread was refused");
    };
    assert_eq!(input, Some(7));
    assert_eq!(
        error.failure_fact(),
        QueryFailureReason::ExecutorThreadSpawnFailed.failure_fact()
    );
    assert!(error.to_string().contains("connector_io"));
    let mut cause: &dyn std::error::Error = &error;
    let spawn = loop {
        if let Some(spawn) = cause.downcast_ref::<std::io::Error>() {
            break spawn;
        }
        cause = cause.source().expect("the operating system error is kept");
    };
    assert_eq!(spawn.raw_os_error(), Some(35));
    let seen = observation.snapshot();
    assert_eq!((seen.spawn_failures, seen.threads), (1, 0));

    let mut job = io.start(&mut input, |input| input + 1).unwrap();
    assert_eq!(input, None);
    assert_eq!(job.finish().await.unwrap(), 8);
    owner.shutdown_until(Instant::now() + LIMIT).await.unwrap();
    assert_eq!(observation.snapshot().threads, 0);
    let mut input = Some(7);
    let Err(error) = io.start(&mut input, |input| input) else {
        panic!("a closed executor takes no call");
    };
    assert_eq!(input, Some(7));
    assert_eq!(
        error.failure_fact(),
        QueryFailureReason::ExecutorSourceContract.failure_fact()
    );
}

#[tokio::test]
async fn a_blocked_call_does_not_hold_up_another() {
    let (mut executors, io) = original_executors(tokio::runtime::Handle::current());
    let (finished, other) = mpsc::channel::<ThreadId>();
    let mut blocked = io
        .start(&mut Some(other), |other| {
            assert!(current().name().unwrap().starts_with("connector-io-"));
            (current().id(), other.recv_timeout(LIMIT).unwrap())
        })
        .unwrap();
    assert!(waiting(&mut blocked));
    io.start(&mut Some(finished), |finished| {
        finished.send(current().id()).unwrap();
    })
    .unwrap()
    .finish()
    .await
    .unwrap();
    let (blocked, other) = blocked.finish().await.unwrap();
    assert_ne!(blocked, other);
    executors.shutdown().await;
}

struct SlowDrop {
    entered: mpsc::Sender<ThreadId>,
    release: mpsc::Receiver<()>,
}

impl Drop for SlowDrop {
    fn drop(&mut self) {
        let _ = self.entered.send(current().id());
        let _ = self.release.recv_timeout(LIMIT);
    }
}

#[tokio::test]
async fn an_input_dies_on_the_call_thread_and_keeps_its_window_until_then() {
    let (mut executors, io) = original_executors(tokio::runtime::Handle::current());
    let (control, root, window) = admitted();
    let responsibility =
        ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
            .unwrap();
    let (entered, destructor) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let slow = SlowDrop {
        entered,
        release: released,
    };
    let mut job = io.start(&mut Some((slow, responsibility)), drop).unwrap();
    root.owner.complete();
    root.business.release();
    drop(window);
    assert_ne!(destructor.recv_timeout(LIMIT).unwrap(), current().id());
    assert_eq!(
        control.snapshot().result_windows.held_positions,
        [0, 0, 1, 0]
    );
    assert!(waiting(&mut job));
    release.send(()).unwrap();
    job.finish().await.unwrap();
    assert!(control.snapshot().scopes.is_empty());
    control.close_admission();
    assert!(control.shutdown().is_ok());
    executors.shutdown().await;
}

#[tokio::test]
async fn an_abandoned_wait_is_resumed_with_the_same_result() {
    let (mut executors, io) = original_executors(tokio::runtime::Handle::current());
    let (release, released) = mpsc::channel::<()>();
    let mut job = io
        .start(&mut Some(released), |released| {
            released.recv().unwrap();
            7_u8
        })
        .unwrap();
    {
        let mut abandoned = Box::pin(job.finish());
        let polled = futures::poll!(abandoned.as_mut());
        assert!(polled.is_pending());
    }
    assert!(waiting(&mut job));
    release.send(()).unwrap();
    assert_eq!(job.finish().await.unwrap(), 7);
    executors.shutdown().await;
}

#[tokio::test]
async fn a_panicking_call_reports_its_cause_and_has_released_its_input() {
    let (mut executors, io) = original_executors(tokio::runtime::Handle::current());
    let input = std::sync::Arc::new(());
    let held = std::sync::Arc::downgrade(&input);
    let mut job = io
        .start(&mut Some(input), |_input| -> u8 {
            panic!("connector call")
        })
        .unwrap();
    let failure = job.finish().await.unwrap_err();
    assert!(failure.is_unexpected());
    assert!(held.upgrade().is_none());
    executors.shutdown().await;
}
