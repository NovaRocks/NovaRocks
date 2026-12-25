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

//! From the first fetch to the close, and what a cancellation waits for.

use super::split_bench::{Bench, Layout};
use super::*;
use crate::{
    fixtures::{
        recipe::ReadCloseGate,
        splits::{ScriptedSource, Splits, Turn},
    },
    query_execution::split_assignment::source::OwnedSource,
    rpc::data_runtime::CoordinatorDataRuntime,
    runtime_filter::feedback::RuntimeFilterFeedbackState,
    task_execution::blocking_io::{ConnectorBlockingIoResponsibility, tests::admitted},
};
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attempt_without_scans_starts_no_job() {
    let mut bench = Bench::open(&[(1, &[])], &Splits::new(8), Vec::new());
    bench.install_all();
    bench.until_closed().await;
    assert!(bench.started.is_empty());
    assert!(bench.failure().is_none());
    bench.shutdown().await;
}

/// The statement's own resources stay with the source while the connector is
/// inside either call, however long ago the query was cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_during_a_fetch_joins_it_and_then_closes_the_source_once() {
    let splits = Splits::new(8);
    let layout = Layout::new(&[(1, &[7])]);
    let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let (control, root, window) = admitted();
    let work =
        ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
            .unwrap();
    let fetch = Arc::new(ReadCloseGate::default());
    let close = Arc::new(ReadCloseGate::default());
    let _release = (fetch.release_guard(), close.release_guard());
    let mut source = ScriptedSource::new([
        Turn::Hold(fetch.clone()),
        Turn::Batch(vec![splits.split(100, 1)]),
    ]);
    source.close_gate = Some(close.clone());
    let log = source.log();
    let scan = layout.scan(0, 7);
    let feedback = RuntimeFilterFeedbackState::new(layout.execution(), Default::default()).unwrap();
    let source = OwnedSource::new(
        scan,
        Box::new(source),
        splits.encoder(),
        Arc::new(feedback),
        Vec::new(),
        Some(work),
    );
    let plan = layout.plan(vec![source], Duration::ZERO, &data);
    let mut bench = Bench::new(layout, data, plan);
    bench.install_all();
    bench.until(|_| fetch.entered()).await;

    bench.cancel();
    root.owner.complete();
    root.business.release();
    drop(window);
    for _ in 0..3 {
        bench.step();
    }
    assert_eq!(log.counts(), (1, 0, 0));
    assert_eq!(control.snapshot().root_responsibilities, 1);

    fetch.release();
    bench.until(|_| close.entered()).await;
    bench.step();
    // The fetch job closes its own source, so its scan has only that job.
    assert_eq!((bench.jobs.split.len(), bench.close_jobs(scan)), (1, 0));
    assert_eq!(log.counts(), (1, 1, 0));
    let held = control.snapshot();
    assert_eq!(held.root_responsibilities, 1);
    assert_eq!(held.result_windows.held_positions, [0, 0, 1, 0]);

    close.release();
    bench.until_closed().await;
    assert_eq!(log.counts(), (1, 1, 1));
    assert!(bench.published().unwrap().is_some());
    assert!(bench.sent.is_empty() && bench.causes.is_empty());
    assert!(control.snapshot().scopes.is_empty());
    control.close_admission();
    assert!(control.shutdown().is_ok());
    bench.shutdown().await;
}
