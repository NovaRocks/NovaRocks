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

use novarocks_workload_control::{
    ResultWindowClass, WorkClass, WorkRequest, WorkloadConfig, WorkloadControl,
};
use std::{sync::Arc, time::Duration};

pub(crate) fn fixture() -> (
    WorkloadControl,
    novarocks_workload_control::ResultCapacityHandle,
) {
    let (control, capacity) = fixture_before_ready();
    control.mark_ready().unwrap();
    (control, capacity)
}
pub(crate) fn fixture_before_ready() -> (
    WorkloadControl,
    novarocks_workload_control::ResultCapacityHandle,
) {
    let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
        .unwrap()
        .owner;
    let capacity = control.result_handles();
    (control, capacity)
}
pub(crate) fn finish(control: WorkloadControl, root: novarocks_workload_control::RootWork) {
    root.owner.complete();
    root.business.release();
    control.close_admission();
    assert!(
        control.shutdown().is_ok(),
        "all original child scopes drained"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_scan_receiving_cell_holds_child_through_original_close_job() {
    use crate::task_execution::blocking_io::{
        ConnectorBlockingIoResponsibility, ConnectorBlockingIoSupervisor,
    };
    let (control, capacity) = fixture();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = root.owner.scope();
    let grant = capacity
        .try_acquire(&scope, ResultWindowClass::Client)
        .unwrap();
    let alias = grant.retain_alias();
    let mut admission = ConnectorBlockingIoResponsibility::request(&scope, &alias).unwrap();
    let responsibility = admission.take().unwrap();
    let child_id = responsibility.scope().unwrap().id();
    let backing = responsibility.retain_backing();
    let (release, blocked) = std::sync::mpsc::channel();
    let entered = Arc::new(tokio::sync::Notify::new());
    let probe = Arc::clone(&entered);
    let mut supervisor = ConnectorBlockingIoSupervisor::new(tokio::runtime::Handle::current());
    let mut job = supervisor.prepare_split_source_close(
        vec![responsibility.join_pin()],
        (probe, blocked),
        |input, _| {
            input.0.notify_one();
            input.1.recv().unwrap();
            Some(())
        },
    );
    std::future::poll_fn(|cx| {
        let _ = job.poll_progress(cx);
        std::task::Poll::Ready(())
    })
    .await;
    entered.notified().await;
    drop(responsibility);
    assert!(
        control.snapshot().scopes.iter().any(|s| s.id == child_id),
        "source close has not actually exited"
    );
    release.send(()).unwrap();
    let mut outcome = None;
    tokio::time::timeout(Duration::from_secs(3), job.finish_in(&mut outcome))
        .await
        .unwrap();
    assert!(matches!(outcome, Some(Ok(()))));
    drop(job);
    drop(backing);
    assert!(
        !control.snapshot().scopes.iter().any(|s| s.id == child_id),
        "actual original close and final backing are the exit cut"
    );
    drop((admission, alias, grant, capacity, scope));
    supervisor
        .shutdown_until(std::time::Instant::now() + std::time::Duration::from_secs(5))
        .await
        .unwrap();
    finish(control, root);
}
