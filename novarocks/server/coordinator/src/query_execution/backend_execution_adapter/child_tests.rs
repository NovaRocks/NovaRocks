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

pub(crate) use novarocks_query::blocking_io::tests::{finish, fixture};
use novarocks_query_results::ResultWindowClass;
use std::{sync::Arc, time::Duration};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_scan_receiving_cell_holds_window_through_original_close_job() {
    use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;
    let (control, capacity) = fixture();
    let (root, grant) = control.test_window(ResultWindowClass::Client);
    let scope = root.statement.clone();

    let alias = grant.retain_alias();
    let mut admission = ConnectorBlockingIoResponsibility::request(&scope, &alias).unwrap();
    let responsibility = admission.take().unwrap();
    assert!(scope.same_statement(&responsibility.scope().unwrap()));
    let backing = responsibility.retain_backing();
    let (release, blocked) = std::sync::mpsc::channel();
    let entered = Arc::new(tokio::sync::Notify::new());
    let probe = Arc::clone(&entered);
    let mut supervisor = ConnectorBlockingIoSupervisor::new(tokio::runtime::Handle::current());
    let mut job = supervisor
        .start(
            &mut Some((responsibility, blocked)),
            move |(responsibility, blocked)| {
                probe.notify_one();
                blocked.recv().unwrap();
                drop(responsibility);
            },
        )
        .unwrap();
    entered.notified().await;
    drop((admission, alias, grant));
    assert_eq!(capacity.snapshot().held_positions, [1, 0, 0, 0]);
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), job.finish())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(capacity.snapshot().held_positions, [1, 0, 0, 0]);
    drop(backing);
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    supervisor
        .shutdown_until(std::time::Instant::now() + std::time::Duration::from_secs(5))
        .await
        .unwrap();
    finish(control, root);
}

use novarocks_query::preparation::connector_io::ConnectorBlockingIoResponsibility;
