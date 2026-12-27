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

use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

use novarocks_connector_api::connector::read_stack::{
    ConnectorReadDynamicFilterSnapshot, ConnectorReadSplit, ConnectorSplitBatch,
    ConnectorSplitSource,
};
use novarocks_connector_types::ConnectorError;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

use super::*;
use novarocks_coordination::split::ScanNodeKey;
use novarocks_query::filter::feedback::RuntimeFilterFeedbackState;
use novarocks_query::preparation::artifact::FragmentId;
use novarocks_query::preparation::scan_source::OwnedSource;
use std::{collections::BTreeMap, sync::Arc};

use crate::fixtures::{
    recipe::HoldGate,
    splits::{CloseResult, PRIVATE_TEXT, ScriptedSource, SourceLog, Splits},
};
use novarocks_query::preparation::connector_io::ConnectorBlockingIoResponsibility;

/// An opened source with the statement's own resources, or with none.
fn round_source(
    source: impl ConnectorSplitSource + 'static,
    work: Option<ConnectorBlockingIoResponsibility>,
) -> OwnedSource {
    let execution =
        QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
    let feedback = RuntimeFilterFeedbackState::new(execution, Default::default()).unwrap();
    OwnedSource::new(
        ScanNodeKey::new(FragmentId::from(1u32), 7),
        Box::new(source),
        Splits::new(8).encoder(),
        Arc::new(feedback),
        Vec::new(),
        work,
    )
}

/// Its close call stays inside the connector until the gate opens.
fn held_source() -> (ScriptedSource, Arc<SourceLog>, Arc<HoldGate>) {
    let gate = Arc::<HoldGate>::default();
    let mut source = ScriptedSource::new([]);
    source.close_gate = Some(Arc::clone(&gate));
    let log = source.log();
    (source, log, gate)
}

#[test]
fn borrowed_initialization_close_keeps_original_receipt_until_actual_source_exit() {
    use crate::task_execution::blocking_io::tests::{admitted, until};
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (mut executors, supervisor) =
        crate::task_execution::blocking_io::tests::original_executors(runtime.handle().clone());
    let (control, root, window) = admitted();
    let responsibility =
        ConnectorBlockingIoResponsibility::admit(&root.statement.clone(), &window.retain_alias())
            .unwrap();
    let (source, log, gate) = held_source();
    // Release on assertion unwind too: the real worker must never leave
    // this fixture's runtime shutdown waiting for an abandoned test gate.
    let _release = gate.release_guard();
    let mut opened = OpenRoundSplitSources::with_capacity(1, supervisor);
    opened.push(round_source(source, Some(responsibility)));
    let mut closing = SourceClosing::default();
    runtime.block_on(async {
        let wait = closing.run(|| opened.start_close());
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());
    });
    until(|| gate.entered());
    runtime.block_on(async {
        let wait = closing.run(|| opened.start_close());
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());
    });
    assert!(closing.is_running());
    root.statement.settle();

    drop(window);
    assert_eq!(control.results.snapshot().held_positions, [0, 0, 1, 0]);
    assert_eq!(log.drops.load(Ordering::SeqCst), 0);
    gate.release();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(2), closing.run(|| opened.start_close()))
            .await
            .expect("the same source-close job finishes")
            .unwrap();
    });
    assert_eq!(log.counts(), (0, 1, 1));
    drop(opened);
    until(|| control.results.snapshot().held_positions == [0; 4]);
    control.admission.close();
    control.assert_idle();
    runtime.block_on(executors.shutdown());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn borrowed_plan_close_returns_the_original_connector_error() {
    let (mut executors, supervisor) = crate::task_execution::blocking_io::tests::original_executors(
        tokio::runtime::Handle::current(),
    );
    let mut source = ScriptedSource::new([]);
    source.close = CloseResult::Fail;
    let log = source.log();
    let mut plan = RoundSplitAssignmentPlan::new(
        BTreeMap::new(),
        vec![round_source(source, None)],
        Duration::ZERO,
        supervisor,
    );
    let mut closing = SourceClosing::default();
    let health = tokio::time::timeout(Duration::from_secs(2), closing.run(|| plan.start_close()))
        .await
        .expect("the close finishes")
        .expect_err("a connector close error is reported");
    let error = health.cause().downcast_ref::<ConnectorError>().unwrap();
    assert_eq!(
        error.kind(),
        novarocks_connector_types::ConnectorErrorKind::ResourceExhausted
    );
    assert_eq!(error.message(), PRIVATE_TEXT);
    let again = closing.run(|| plan.start_close()).await.unwrap_err();
    assert!(std::ptr::eq(
        error,
        again.cause().downcast_ref::<ConnectorError>().unwrap()
    ));
    assert_eq!(log.counts(), (0, 1, 1));
    assert!(!plan.has_sources());
    executors.shutdown().await;
}

#[test]
fn typed_close_cause_survives_its_real_source_drop_panic() {
    use crate::task_execution::blocking_io::tests::{admitted, until};
    use novarocks_connector_types::ConnectorErrorKind;
    use novarocks_execution_types::failure::{FailureFact, FailureProjection};
    use std::sync::atomic::AtomicUsize;

    #[derive(Debug)]
    struct OriginalCloseCause(Arc<AtomicUsize>);
    impl std::fmt::Display for OriginalCloseCause {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("original close cause")
        }
    }
    impl std::error::Error for OriginalCloseCause {}
    impl FailureProjection for OriginalCloseCause {
        fn failure_fact(&self) -> FailureFact {
            ConnectorError::new(ConnectorErrorKind::Unavailable, "fixture domain fact")
                .failure_fact()
        }
    }
    impl Drop for OriginalCloseCause {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct SecondaryDropPanic(Arc<AtomicUsize>);
    impl Drop for SecondaryDropPanic {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct ErrorThenDropPanic {
        cause: Option<OriginalCloseCause>,
        closes: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
        panic_drops: Arc<AtomicUsize>,
    }
    impl ConnectorSplitSource for ErrorThenDropPanic {
        fn next_batch(
            &mut self,
            _: usize,
            _: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            unreachable!("cleanup fixture never enumerates")
        }
        fn is_finished(&self) -> bool {
            false
        }
        fn close(&mut self) -> Result<(), ConnectorError> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Err(ConnectorError::from_domain(
                ConnectorErrorKind::Unavailable,
                self.cause
                    .take()
                    .expect("one actual returned primary cause"),
            ))
        }
    }
    impl Drop for ErrorThenDropPanic {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
            std::panic::panic_any(SecondaryDropPanic(Arc::clone(&self.panic_drops)));
        }
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (mut executors, supervisor) =
        crate::task_execution::blocking_io::tests::original_executors(runtime.handle().clone());
    let (control, root, window) = admitted();
    let responsibility =
        ConnectorBlockingIoResponsibility::admit(&root.statement.clone(), &window.retain_alias())
            .unwrap();
    let cause_drops = Arc::new(AtomicUsize::new(0));
    let source_drops = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let panic_drops = Arc::new(AtomicUsize::new(0));
    let mut sources = OpenRoundSplitSources::with_capacity(1, supervisor);
    sources.push(round_source(
        ErrorThenDropPanic {
            cause: Some(OriginalCloseCause(Arc::clone(&cause_drops))),
            closes: Arc::clone(&closes),
            drops: Arc::clone(&source_drops),
            panic_drops: Arc::clone(&panic_drops),
        },
        Some(responsibility),
    ));
    let mut closing = SourceClosing::default();
    let health = runtime
        .block_on(async {
            tokio::time::timeout(
                Duration::from_secs(2),
                closing.run(|| sources.start_close()),
            )
            .await
            .expect("the close finishes")
        })
        .expect_err("the connector error outranks the later drop panic");
    let error = health.cause().downcast_ref::<ConnectorError>().unwrap();
    assert_eq!(error.kind(), ConnectorErrorKind::Unavailable);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert_eq!(source_drops.load(Ordering::SeqCst), 1);
    assert_eq!(panic_drops.load(Ordering::SeqCst), 1);
    assert_eq!(cause_drops.load(Ordering::SeqCst), 0);
    root.statement.settle();

    drop(window);
    drop(health);
    drop(closing);
    assert_eq!(cause_drops.load(Ordering::SeqCst), 1);
    drop(sources);
    until(|| control.results.snapshot().held_positions == [0; 4]);
    control.admission.close();
    control.assert_idle();
    runtime.block_on(executors.shutdown());
}

#[test]
fn unclaimed_open_preserves_work_and_window_while_original_close_is_held() {
    use crate::task_execution::blocking_io::tests::{admitted, until};
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (mut executors, supervisor) =
        crate::task_execution::blocking_io::tests::original_executors(runtime.handle().clone());
    let (control, root, window) = admitted();
    let responsibility =
        ConnectorBlockingIoResponsibility::admit(&root.statement.clone(), &window.retain_alias())
            .unwrap();
    let (source, log, gate) = held_source();
    let _release = gate.release_guard();
    let (opened, open) = mpsc::channel();
    let mut input = Some((source, responsibility));
    let mut job = supervisor
        .start(&mut input, move |(source, responsibility)| {
            let source = round_source(source, Some(responsibility));
            opened.send(()).expect("original open returned");
            source
        })
        .unwrap();
    open.recv_timeout(Duration::from_secs(2)).unwrap();
    root.statement.settle();

    drop(window);
    let late = runtime.block_on(job.finish()).unwrap();
    let mut retiring = OpenRoundSplitSources::with_capacity(1, supervisor);
    retiring.push(late);
    let mut closing = SourceClosing::default();
    runtime.block_on(async {
        let wait = closing.run(|| retiring.start_close());
        tokio::pin!(wait);
        assert!(futures::poll!(wait.as_mut()).is_pending());
    });
    until(|| gate.entered());
    let held = control.results.snapshot();
    let still_live = log.drops.load(Ordering::SeqCst) == 0;
    gate.release();
    runtime
        .block_on(closing.run(|| retiring.start_close()))
        .unwrap();
    drop(retiring);
    drop(job);
    until(|| control.results.snapshot().held_positions == [0; 4]);
    assert_eq!(held.held_positions, [0, 0, 1, 0]);
    assert!(still_live);
    assert_eq!(log.counts(), (0, 1, 1));
    control.admission.close();
    control.assert_idle();
    runtime.block_on(executors.shutdown());
}

#[test]
fn a_panicking_batch_close_still_closes_the_remaining_original_sources() {
    use crate::task_execution::blocking_io::tests::{admitted, until};
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (mut executors, supervisor) =
        crate::task_execution::blocking_io::tests::original_executors(runtime.handle().clone());
    let (control, root, window) = admitted();
    let mut logs = Vec::new();
    let mut opened = OpenRoundSplitSources::with_capacity(2, supervisor);
    for close in [CloseResult::Panic, CloseResult::Closed] {
        let responsibility = ConnectorBlockingIoResponsibility::admit(
            &root.statement.clone(),
            &window.retain_alias(),
        )
        .unwrap();
        let mut source = ScriptedSource::new([]);
        source.close = close;
        logs.push(source.log());
        opened.push(round_source(source, Some(responsibility)));
    }
    root.statement.settle();

    drop(window);
    let mut closing = SourceClosing::default();
    let outcome = runtime.block_on(closing.run(|| opened.start_close()));
    assert!(outcome.is_err());
    for log in logs {
        assert_eq!(log.counts(), (0, 1, 1));
    }
    drop(opened);
    until(|| control.results.snapshot().held_positions == [0; 4]);
    control.admission.close();
    control.assert_idle();
    runtime.block_on(executors.shutdown());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partially_opened_sources_close_while_another_call_is_held() {
    let (mut executors, supervisor) = crate::task_execution::blocking_io::tests::original_executors(
        tokio::runtime::Handle::current(),
    );
    let (release, released) = mpsc::channel::<()>();
    let (started, ordinary_started) = mpsc::channel();
    let mut ordinary = supervisor
        .start(&mut Some((started, released)), |(started, released)| {
            started.send(()).expect("publish ordinary start");
            released.recv().expect("release ordinary call");
        })
        .unwrap();
    ordinary_started
        .recv_timeout(Duration::from_secs(2))
        .expect("ordinary call must start");

    let source = ScriptedSource::new([]);
    let log = source.log();
    let mut opened = OpenRoundSplitSources::with_capacity(1, supervisor);
    opened.push(round_source(source, None));
    SourceClosing::default()
        .run(|| opened.start_close())
        .await
        .unwrap();
    drop(opened);
    // Cleanup made progress while the other call was held.
    assert_eq!(log.counts(), (0, 1, 1));

    release.send(()).expect("release ordinary call");
    ordinary.finish().await.unwrap();
    drop(ordinary);
    executors.shutdown().await;
}
