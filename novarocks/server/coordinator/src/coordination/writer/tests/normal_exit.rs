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

//! Real joins, node closure and registry progress are distinct observations.

use super::*;
use crate::task_execution::{
    activation::release::{ReleaseInputs, ResourceExit},
    send::tests::action,
};
use futures::task::AtomicWaker;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    task::{Wake, Waker},
};
use tokio::sync::Mutex;

#[derive(Default)]
struct Count(AtomicUsize);
impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn registry_probe_wakes_once_on_each_transition_to_ready() {
    let mut ready = false;
    let progress = AtomicWaker::new();
    let calls = Arc::new(Count::default());
    for (state, count) in [(false, 0), (true, 1), (true, 1), (false, 1), (true, 2)] {
        progress.register(&Waker::from(calls.clone()));
        run::notify_ready(&mut ready, state, &progress);
        assert_eq!(calls.0.load(Ordering::SeqCst), count);
    }
}

#[tokio::test]
async fn a_pending_statement_job_does_not_hold_local_release_after_the_last_attempt_join() {
    let mut jobs = Jobs::default();
    let logical = fixtures::Logical::new(false);
    jobs.statement
        .insert(logical.action, Running::new(StatementJob::Backend));
    let id = action(1);
    let mut job = Running::new(AttemptJob::Profile);
    job.reported = true;
    jobs.attempt.insert(id, job);
    assert!(!jobs.attempt_exited());
    jobs.attempt.remove(&id);
    jobs.disposals = 1;
    assert!(!jobs.attempt_exited());
    jobs.disposals = 0;
    assert!(jobs.attempt_exited());
    let mut release = Release::default();
    let exit = ResourceExit::new();
    let wait = exit.wait();
    tokio::pin!(wait);
    assert!(release.begin());
    let report = tokio::spawn(ReleaseInputs::run(
        Arc::new(Mutex::new(ReleaseInputs::default())),
        None,
    ))
    .await
    .unwrap();
    assert!(futures::poll!(wait.as_mut()).is_pending());
    release.joined(&exit, report.health);
    assert!(futures::poll!(wait.as_mut()).is_pending());
    release.nodes_settled(&exit);
    wait.await.unwrap();
    assert!(!release.begin());
    assert_eq!(jobs.statement.len(), 1);
}
