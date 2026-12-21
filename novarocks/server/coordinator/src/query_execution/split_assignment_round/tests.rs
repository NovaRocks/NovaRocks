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

mod close;
mod scope;

use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

use novarocks_connector_api::connector::read_stack::{
    ConnectorReadDynamicFilterSnapshot, ConnectorReadSplit, ConnectorSplitBatch,
    ConnectorSplitSource,
};
use novarocks_connector_types::ConnectorError;
use novarocks_execution_types::{AttemptId, QueryId};

use super::*;

use crate::query_execution::connector_domain::TaskSplitAssignments;
use crate::query_execution::split_assignment::{
    AcceptedPlanNode, TaskUpdateOutcome, TaskUpdateTicket, TaskUpdateTransportError,
};

type CapturedSplitUpdateRequest = (usize, usize, bool, u64, i32);

#[derive(Default)]
struct AcknowledgedSplitUpdates {
    requests: Mutex<Vec<CapturedSplitUpdateRequest>>,
    closed_queue: Option<(usize, i32)>,
}
impl TaskUpdateTransport for AcknowledgedSplitUpdates {
    fn progress(
        &self,
        target: &AssignmentTarget,
        node: i32,
    ) -> Option<crate::query_execution::split_assignment::TargetProgress> {
        let mut progress = crate::query_execution::split_assignment::installed_test_progress(node)?;
        if self.closed_queue == Some((target.worker_index, node)) {
            Arc::make_mut(&mut progress.queues)[0].closed = true;
        }
        Some(progress)
    }
    fn begin(
        &self,
        _: QueryExecutionId,
        target: &AssignmentTarget,
        request: &TaskSplitAssignments,
    ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
        assert_eq!(request.assignments().len(), 1);
        let a = &request.assignments()[0];
        let mut requests = self.requests.lock().unwrap();
        requests.push((
            target.worker_index,
            a.splits().len(),
            a.no_more_splits(),
            a.splits().last().map_or(0, |split| split.sequence_id),
            a.plan_node_id(),
        ));
        Ok(TaskUpdateTicket((requests.len() - 1) as u64))
    }
    fn poll(
        &self,
        ticket: TaskUpdateTicket,
        _: &RoundSplitAssignmentStop,
    ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
        let (_, _, eos, sequence, node) = self.requests.lock().unwrap()[ticket.0 as usize];
        Some(Ok(TaskUpdateOutcome::Accepted(vec![AcceptedPlanNode {
            plan_node_id: node,
            accepted_through_sequence: sequence,
            no_more_splits: eos,
            queued_splits: 0,
        }])))
    }
}

struct CloseSignalSource {
    closed: Option<mpsc::Sender<()>>,
}

impl ConnectorSplitSource for CloseSignalSource {
    fn next_batch(
        &mut self,
        _max_size: usize,
        _dynamic_filter: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
        panic!("source-owner cleanup test must not enumerate")
    }

    fn is_finished(&self) -> bool {
        false
    }

    fn close(&mut self) -> Result<(), ConnectorError> {
        if let Some(closed) = self.closed.take() {
            closed.send(()).expect("publish source close");
        }
        Ok(())
    }
}

struct CleanupTestEncoder;

impl novarocks_connector_api::connector::ConnectorReadWireEncoder for CleanupTestEncoder {
    fn owner(&self) -> &str {
        "split-cleanup-test"
    }

    fn encode_relation_payload(
        &self,
        _relation: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
    ) -> Result<
        novarocks_connector_types::ConnectorReadRelationPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("cleanup test must not encode a relation")
    }

    fn encode_column_payload(
        &self,
        _column: &novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("cleanup test must not encode a column")
    }

    fn encode_transaction_payload(
        &self,
        _transaction: &novarocks_connector_api::connector::read_stack::ConnectorReadTransactionHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("cleanup test must not encode a transaction")
    }

    fn encode_split_payload(
        &self,
        _split: &ConnectorReadSplit,
    ) -> Result<
        novarocks_connector_types::ConnectorReadSplitPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("cleanup test must not encode a split")
    }
}

struct FailureObservationSource {
    release_close: Option<mpsc::Receiver<()>>,
    fail_close: bool,
    enumerations: Arc<std::sync::atomic::AtomicUsize>,
    closes: Arc<std::sync::atomic::AtomicUsize>,
}

impl ConnectorSplitSource for FailureObservationSource {
    fn next_batch(
        &mut self,
        _: usize,
        _: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
        self.enumerations.fetch_add(1, Ordering::SeqCst);
        Err(ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
            "BackendLost is only opaque connector text, not process evidence",
        ))
    }

    fn is_finished(&self) -> bool {
        false
    }

    fn close(&mut self) -> Result<(), ConnectorError> {
        self.closes.fetch_add(1, Ordering::SeqCst);
        if let Some(released) = self.release_close.take() {
            released.recv().expect("release the original source close");
        }
        if self.fail_close {
            return Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                "original connector close diagnostics must remain private",
            ));
        }
        Ok(())
    }
}

/// Installs a real source in the normal split-pump owner. With a close
/// gate the test stops inputs before enumeration; without one the original
/// enumeration fails and the original close still runs successfully.
pub(crate) fn failure_observation_plan(
    execution: QueryExecutionId,
    supervisor: ConnectorBlockingIoSupervisor,
    release_close: Option<mpsc::Receiver<()>>,
) -> (
    RoundSplitAssignmentPlan,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    let fail_close = release_close.is_some();
    failure_observation_plan_with_close(execution, supervisor, release_close, fail_close)
}

pub(crate) fn failure_observation_plan_with_close(
    execution: QueryExecutionId,
    supervisor: ConnectorBlockingIoSupervisor,
    release_close: Option<mpsc::Receiver<()>>,
    fail_close: bool,
) -> (
    RoundSplitAssignmentPlan,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    let enumerations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let source = RoundSplitSource {
        scan: ScanNodeKey::new(FragmentId::from(1u32), 7),
        source: SupervisedSplitSource::fixture(Box::new(FailureObservationSource {
            release_close,
            fail_close,
            enumerations: Arc::clone(&enumerations),
            closes: Arc::clone(&closes),
        })),
        encoder: Arc::new(CleanupTestEncoder),
        feedback: Arc::new(
            crate::runtime_filter::feedback::RuntimeFilterFeedbackState::new(
                execution,
                Default::default(),
            )
            .unwrap(),
        ),
        feedback_bindings: Vec::new(),
        initial_wait_initialized: false,
        initial_wait_deadline: None,
        _backing: None,
    };
    (
        RoundSplitAssignmentPlan::new(
            BTreeMap::new(),
            vec![source],
            TaskUpdateRetryPolicy::default(),
            Duration::ZERO,
            supervisor,
        ),
        enumerations,
        closes,
    )
}

fn cleanup_test_source(closed: mpsc::Sender<()>) -> RoundSplitSource {
    let execution_id = QueryExecutionId::new(
        QueryId::new(17, 19),
        AttemptId::new(1).expect("nonzero attempt"),
    )
    .expect("valid execution id");
    RoundSplitSource {
        scan: ScanNodeKey::new(FragmentId::from(1u32), 7),
        source: SupervisedSplitSource::fixture(Box::new(CloseSignalSource {
            closed: Some(closed),
        })),
        encoder: Arc::new(CleanupTestEncoder),
        feedback: Arc::new(
            crate::runtime_filter::feedback::RuntimeFilterFeedbackState::new(
                execution_id,
                Default::default(),
            )
            .expect("empty feedback declaration"),
        ),
        feedback_bindings: Vec::new(),
        initial_wait_initialized: false,
        initial_wait_deadline: None,
        _backing: None,
    }
}

struct ObservedSource {
    closes: Arc<std::sync::atomic::AtomicUsize>,
    drops: Arc<std::sync::atomic::AtomicUsize>,
    started: Option<mpsc::Sender<()>>,
    release: Option<mpsc::Receiver<()>>,
    panic_close: bool,
    panic_profile: bool,
}

impl ConnectorSplitSource for ObservedSource {
    fn profile_snapshot(&self) -> SplitSourceProfile {
        assert!(!self.panic_profile, "injected connector profile panic");
        SplitSourceProfile::default()
    }
    fn next_batch(
        &mut self,
        _: usize,
        _: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
        unreachable!("cleanup test does not enumerate")
    }
    fn is_finished(&self) -> bool {
        false
    }
    fn close(&mut self) -> Result<(), ConnectorError> {
        self.closes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(started) = self.started.take() {
            assert!(
                std::thread::current()
                    .name()
                    .unwrap()
                    .starts_with("connector-io-")
            );
            started.send(()).expect("close entered");
        }
        if let Some(release) = self.release.take() {
            release
                .recv_timeout(Duration::from_secs(5))
                .expect("release original close");
        }
        assert!(!self.panic_close, "injected original close panic");
        Ok(())
    }
}
impl Drop for ObservedSource {
    fn drop(&mut self) {
        self.drops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

fn owned_round_source<S: ConnectorSplitSource + 'static>(
    source: S,
    responsibility: ConnectorBlockingIoResponsibility,
    _supervisor: ConnectorBlockingIoSupervisor,
) -> RoundSplitSource {
    let execution =
        QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
    let backing = responsibility.retain_backing();
    RoundSplitSource {
        scan: ScanNodeKey::new(FragmentId::from(1u32), 7),
        source: SupervisedSplitSource::new(Box::new(source), 7, responsibility),
        encoder: Arc::new(CleanupTestEncoder),
        feedback: Arc::new(
            crate::runtime_filter::feedback::RuntimeFilterFeedbackState::new(
                execution,
                Default::default(),
            )
            .unwrap(),
        ),
        feedback_bindings: Vec::new(),
        initial_wait_initialized: false,
        initial_wait_deadline: None,
        _backing: Some(backing),
    }
}

#[test]
fn borrowed_initialization_close_keeps_original_receipt_until_actual_source_exit() {
    use crate::task_execution::blocking_io::tests::{admitted, until};
    use std::future::Future;
    // Release on assertion unwind too: the real worker must never leave
    // this fixture's runtime shutdown waiting for an abandoned test gate.
    struct Release(Option<mpsc::Sender<()>>);
    impl Drop for Release {
        fn drop(&mut self) {
            if let Some(release) = self.0.take() {
                let _ = release.send(());
            }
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
        ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
            .unwrap();
    let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (started, entered) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let mut release = Release(Some(release));
    let mut opened = OpenRoundSplitSources::with_capacity(1, supervisor.clone());
    opened.push(owned_round_source(
        ObservedSource {
            closes: Arc::clone(&closes),
            drops: Arc::clone(&drops),
            started: Some(started),
            release: Some(released),
            panic_close: false,
            panic_profile: false,
        },
        responsibility,
        supervisor.clone(),
    ));
    let mut job = None;
    opened.close_in(&mut job);
    runtime.block_on(std::future::poll_fn(|cx| {
        let _ = job.as_mut().unwrap().poll_progress(cx);
        std::task::Poll::Ready(())
    }));
    entered.recv_timeout(Duration::from_secs(2)).unwrap();
    let mut outcome = None;
    runtime.block_on(async {
        let wait = job.as_mut().unwrap().finish_in(&mut outcome);
        tokio::pin!(wait);
        std::future::poll_fn(|cx| {
            assert!(wait.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    });
    assert!(job.is_some() && outcome.is_none());
    root.owner.complete();
    root.business.release();
    drop(window);
    assert_eq!(
        control.snapshot().result_windows.held_positions,
        [0, 0, 1, 0]
    );
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    release.0.take().unwrap().send(()).unwrap();
    runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(2),
            job.as_mut().unwrap().finish_in(&mut outcome),
        )
        .await
        .expect("the same source-close job really joins");
    });
    assert!(matches!(outcome, Some(Ok(()))));
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    drop(job);
    drop(outcome);
    drop(opened);
    until(|| control.snapshot().scopes.is_empty());
    control.close_admission();
    assert!(control.shutdown().is_ok());
    runtime.block_on(executors.shutdown());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn borrowed_plan_close_returns_the_original_connector_error() {
    let (mut executors, supervisor) = crate::task_execution::blocking_io::tests::original_executors(
        tokio::runtime::Handle::current(),
    );
    let execution =
        QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
    let (release, released) = mpsc::channel();
    let (mut plan, _, closes) = failure_observation_plan(execution, supervisor, Some(released));
    let mut job = None;
    plan.close_in(&mut job);
    release.send(()).unwrap();
    let mut outcome = None;
    tokio::time::timeout(
        Duration::from_secs(2),
        job.as_mut().unwrap().finish_in(&mut outcome),
    )
    .await
    .expect("original close join returns its typed cause");
    assert!(matches!(outcome, Some(Ok(()))));
    let error = job
        .as_ref()
        .unwrap()
        .source_close_failure()
        .expect("original typed close error");
    assert_eq!(
        error.kind(),
        novarocks_connector_types::ConnectorErrorKind::ResourceExhausted
    );
    assert_eq!(
        error.message(),
        "original connector close diagnostics must remain private"
    );
    let health = crate::query_execution::attempt_initialization::check_source_close(
        job.as_ref().unwrap(),
        outcome.as_ref().unwrap(),
    )
    .expect_err("a typed connector close error cannot become successful convergence");
    let original = health.cause().downcast_ref::<ConnectorError>().unwrap();
    assert!(
        std::ptr::eq(original, error.as_ref()),
        "health aliases the original typed cause"
    );
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert!(plan.sources.is_empty());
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
        ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
            .unwrap();
    let cause_drops = Arc::new(AtomicUsize::new(0));
    let source_drops = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let panic_drops = Arc::new(AtomicUsize::new(0));
    let mut sources = OpenRoundSplitSources::with_capacity(1, supervisor.clone());
    sources.push(owned_round_source(
        ErrorThenDropPanic {
            cause: Some(OriginalCloseCause(Arc::clone(&cause_drops))),
            closes: Arc::clone(&closes),
            drops: Arc::clone(&source_drops),
            panic_drops: Arc::clone(&panic_drops),
        },
        responsibility,
        supervisor,
    ));
    let mut job = None;
    sources.close_in(&mut job);
    let mut outcome = None;
    runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(2),
            job.as_mut().unwrap().finish_in(&mut outcome),
        )
        .await
        .expect("the actual source Drop panic is joined");
        assert!(job.as_ref().unwrap().actual_exit_observed());
    });
    assert!(
        matches!(outcome, Some(Err(_))),
        "secondary raw worker cause remains in original outcome"
    );
    let mut completed_unit = None;
    assert!(
        job.as_mut()
            .unwrap()
            .take_completed_value_in(&mut completed_unit)
    );
    assert_eq!(completed_unit, Some(()));
    let primary = job
        .as_ref()
        .unwrap()
        .source_close_failure()
        .expect("primary survived source Drop panic");
    let health = crate::query_execution::attempt_initialization::check_source_close(
        job.as_ref().unwrap(),
        outcome.as_ref().unwrap(),
    )
    .expect_err("same primary source cannot become successful convergence");
    let actual = health.cause().downcast_ref::<ConnectorError>().unwrap();
    assert!(std::ptr::eq(actual, primary.as_ref()));
    assert_eq!(primary.kind(), ConnectorErrorKind::Unavailable);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert_eq!(source_drops.load(Ordering::SeqCst), 1);
    assert_eq!(cause_drops.load(Ordering::SeqCst), 0);
    assert_eq!(panic_drops.load(Ordering::SeqCst), 0);
    root.owner.complete();
    root.business.release();
    drop(window);
    assert_eq!(
        control.snapshot().result_windows.held_positions,
        [0, 0, 1, 0]
    );
    // Explicit disposition of this same fixture owner, not an exit
    // receipt: primary and secondary remain distinct until actual Drop.
    drop(health);
    drop(primary);
    drop(outcome);
    assert_eq!(
        cause_drops.load(Ordering::SeqCst),
        0,
        "original job still anchors primary"
    );
    assert_eq!(panic_drops.load(Ordering::SeqCst), 0);
    drop(job);
    assert_eq!(panic_drops.load(Ordering::SeqCst), 1);
    drop(sources);
    assert_eq!(cause_drops.load(Ordering::SeqCst), 1);
    until(|| control.snapshot().scopes.is_empty());
    control.close_admission();
    assert!(control.shutdown().is_ok());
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
        ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
            .unwrap();
    let pin = responsibility.join_pin();
    let backing = responsibility.retain_backing();
    let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (started, entered) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let source = ObservedSource {
        closes: Arc::clone(&closes),
        drops: Arc::clone(&drops),
        started: Some(started),
        release: Some(released),
        panic_close: false,
        panic_profile: false,
    };
    let (opened, open) = mpsc::channel();
    struct OpenOriginalSource {
        source: Option<ObservedSource>,
        responsibility: Option<ConnectorBlockingIoResponsibility>,
        backing: Option<ConnectorBlockingIoBacking>,
        opened: mpsc::Sender<()>,
    }
    fn open_original_source(
        input: &mut OpenOriginalSource,
        _: &crate::task_execution::blocking_io::ConnectorSourceCloseResult<'_>,
    ) -> Option<OpenedRoundSplitSource> {
        let outcome = OpenedRoundSplitSource {
            scan: ScanNodeKey::new(FragmentId::from(1u32), 7),
            source: Some(SupervisedSplitSource::new(
                Box::new(input.source.take().unwrap()),
                7,
                input.responsibility.take().unwrap(),
            )),
            encoder: Some(Arc::new(CleanupTestEncoder)),
            feedback_bindings: Vec::new(),
            backing: input.backing.take(),
        };
        input.opened.send(()).expect("original open returned");
        Some(outcome)
    }
    let mut job = supervisor.prepare_split_enumeration(
        vec![pin],
        OpenOriginalSource {
            source: Some(source),
            responsibility: Some(responsibility),
            backing: Some(backing),
            opened,
        },
        open_original_source,
    );
    runtime.block_on(std::future::poll_fn(|cx| {
        let _ = job.poll_progress(cx);
        std::task::Poll::Ready(())
    }));
    open.recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    root.owner.complete();
    root.business.release();
    drop(window);
    let mut late = None;
    runtime.block_on(job.finish_in(&mut late));
    let execution =
        QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
    let feedback = Arc::new(
        crate::runtime_filter::feedback::RuntimeFilterFeedbackState::new(
            execution,
            Default::default(),
        )
        .unwrap(),
    );
    let mut retiring = OpenRoundSplitSources::with_capacity(1, supervisor.clone());
    retiring.push(late.take().unwrap().unwrap().into_round_source(feedback));
    let mut close_job = None;
    retiring.close_in(&mut close_job);
    runtime.block_on(std::future::poll_fn(|cx| {
        let _ = close_job.as_mut().unwrap().poll_progress(cx);
        std::task::Poll::Ready(())
    }));
    entered
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    let held = control.snapshot();
    let still_live = drops.load(std::sync::atomic::Ordering::SeqCst) == 0;
    release.send(()).unwrap();
    let mut closed = None;
    runtime.block_on(close_job.as_mut().unwrap().finish_in(&mut closed));
    assert!(matches!(closed, Some(Ok(()))));
    drop(close_job);
    drop(retiring);
    drop(job);
    until(|| control.snapshot().scopes.is_empty());
    assert_eq!(held.root_responsibilities, 1);
    assert_eq!(held.result_windows.held_positions, [0, 0, 1, 0]);
    assert!(still_live);
    assert_eq!(closes.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
    control.close_admission();
    assert!(control.shutdown().is_ok());
    runtime.block_on(executors.shutdown());
}

fn source_batch_cleanup(panic_close: bool, panic_profile: bool) {
    use crate::task_execution::blocking_io::tests::{admitted, until};
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (mut executors, supervisor) =
        crate::task_execution::blocking_io::tests::original_executors(runtime.handle().clone());
    let (control, root, window) = admitted();
    let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut opened = OpenRoundSplitSources::with_capacity(2, supervisor.clone());
    for first in [true, false] {
        let responsibility =
            ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
                .unwrap();
        opened.push(owned_round_source(
            ObservedSource {
                closes: Arc::clone(&closes),
                drops: Arc::clone(&drops),
                started: None,
                release: None,
                panic_close: first && panic_close,
                panic_profile,
            },
            responsibility,
            supervisor.clone(),
        ));
    }
    root.owner.complete();
    root.business.release();
    drop(window);
    let mut job = None;
    opened.close_in(&mut job);
    let mut outcome = None;
    runtime.block_on(job.as_mut().unwrap().finish_in(&mut outcome));
    assert!(job.as_ref().unwrap().actual_exit_observed());
    assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 2);
    if panic_close {
        assert!(outcome.as_ref().unwrap().is_err());
        let mut completed = None;
        assert!(
            job.as_mut()
                .unwrap()
                .take_completed_value_in(&mut completed)
        );
        assert_eq!(completed, Some(()));
    } else {
        assert!(matches!(outcome, Some(Ok(()))));
    }
    drop(outcome);
    drop(job);
    drop(opened);
    until(|| control.snapshot().scopes.is_empty());
    assert_eq!(closes.load(std::sync::atomic::Ordering::SeqCst), 2);
    control.close_admission();
    assert!(control.shutdown().is_ok());
    runtime.block_on(executors.shutdown());
}

#[test]
fn a_panicking_batch_close_still_closes_the_remaining_original_sources() {
    source_batch_cleanup(true, false);
}

#[test]
fn protected_close_does_not_depend_on_connector_profile() {
    source_batch_cleanup(false, true);
}

#[tokio::test]
async fn a_round_with_no_connector_scan_starts_no_worker() {
    let plan = RoundSplitAssignmentPlan::new(
        BTreeMap::new(),
        Vec::new(),
        TaskUpdateRetryPolicy::default(),
        std::time::Duration::ZERO,
        ConnectorBlockingIoSupervisor::new(tokio::runtime::Handle::current()),
    );
    assert_eq!(plan.scans().count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partially_opened_sources_close_while_another_call_is_held() {
    let (mut executors, supervisor) = crate::task_execution::blocking_io::tests::original_executors(
        tokio::runtime::Handle::current(),
    );
    let (release, released) = mpsc::channel();
    let (started, ordinary_started) = mpsc::channel();
    let mut ordinary =
        supervisor.prepare_split_enumeration(Vec::new(), (started, released), |input, _| {
            input.0.send(()).expect("publish ordinary start");
            input.1.recv().expect("release ordinary call");
            Some(())
        });
    std::future::poll_fn(|cx| {
        let _ = ordinary.poll_progress(cx);
        std::task::Poll::Ready(())
    })
    .await;
    ordinary_started
        .recv_timeout(Duration::from_secs(2))
        .expect("ordinary call must start");

    let (closed, observe_close) = mpsc::channel();
    let mut opened = OpenRoundSplitSources::with_capacity(1, supervisor);
    opened.push(cleanup_test_source(closed));
    let mut close_job = None;
    opened.close_in(&mut close_job);
    let mut close_outcome = None;
    close_job
        .as_mut()
        .unwrap()
        .finish_in(&mut close_outcome)
        .await;
    assert!(matches!(close_outcome, Some(Ok(()))));
    drop(close_job);
    drop(opened);

    observe_close
        .recv_timeout(Duration::from_secs(2))
        .expect("cleanup must progress while another call is held");
    release.send(()).expect("release ordinary call");
    let mut ordinary_outcome = None;
    ordinary.finish_in(&mut ordinary_outcome).await;
    assert!(matches!(ordinary_outcome, Some(Ok(()))));
    drop(ordinary);
    executors.shutdown().await;
}

#[test]
fn ordinary_finish_refuses_an_unfinished_pump() {
    let stop = RoundSplitAssignmentStop::default();
    let guard = SplitAssignmentSourceGuard {
        stop: stop.clone(),
        failure: Arc::new(Mutex::new(None)),
        outcome: Arc::new(Mutex::new(None)),
        wake: Arc::new(crate::wake::CountingWake::default()),
    };

    let profile = guard.profile_source().current();
    drop(guard);
    assert!(matches!(profile, SplitAssignmentProfileRead::Pending));
    assert!(
        stop.is_stopped(),
        "consuming the guard signals residual stop"
    );
}

#[test]
fn a_failed_deliverer_is_readable_while_the_round_is_still_turning() {
    // What this catches: a delivery failure that is only visible to
    // `finish`, which runs after the round loop. A deliverer that stopped
    // will never feed the tasks it had left, so that loop never reaches
    // its own exit -- the query runs out its statement deadline and
    // reports what it was waiting on instead of why nobody was sending.
    // A normal stop must stay silent, because a round whose sources all
    // went terminal legitimately stops delivering long before its scans
    // finish.
    let failed = SplitAssignmentSourceGuard {
        stop: RoundSplitAssignmentStop::default(),
        failure: Arc::new(Mutex::new(Some(
            SplitAssignmentSchedulerError::NoAdmittedTask {
                scan: ScanNodeKey::new(FragmentId::from(1u32), 4),
            },
        ))),
        outcome: Arc::new(Mutex::new(Some(Err(
            SplitAssignmentSchedulerError::NoAdmittedTask {
                scan: ScanNodeKey::new(FragmentId::from(1u32), 4),
            },
        )))),
        wake: Arc::new(crate::wake::CountingWake::default()),
    };
    let detail = failed
        .failure()
        .expect("a failed deliverer reports its own cause")
        .to_string();
    assert!(detail.contains("no admitted task"), "{detail}");
    // Reaped, not consumed: the same verdict is still the round's own
    // result afterwards.
    assert!(failed.failure().is_some());
    assert_eq!(failed.failure_source().failure(), failed.failure());
    let profile = failed.profile_source().current();
    let original = failed.failure_source().failure().unwrap();
    let published = failed
        .published_close_failure_for_test()
        .expect("the joined verdict is still the round's result");
    drop(failed);
    assert!(matches!(profile, SplitAssignmentProfileRead::Failed));
    assert_eq!(published, original);

    let healthy = SplitAssignmentSourceGuard {
        stop: RoundSplitAssignmentStop::default(),
        failure: Arc::new(Mutex::new(None)),
        outcome: Arc::new(Mutex::new(Some(Ok(SplitSourceProfile::default())))),
        wake: Arc::new(crate::wake::CountingWake::default()),
    };
    assert!(
        healthy.failure().is_none(),
        "a deliverer that ran out of sources has not failed"
    );
    assert!(healthy.failure_source().failure().is_none());
    let profile = healthy.profile_source().current();
    drop(healthy);
    assert!(matches!(profile, SplitAssignmentProfileRead::Available(_)));
}

struct NoCloseTaskUpdates;
impl TaskUpdateTransport for NoCloseTaskUpdates {
    fn progress(
        &self,
        _: &crate::query_execution::split_assignment::AssignmentTarget,
        node: i32,
    ) -> Option<crate::query_execution::split_assignment::TargetProgress> {
        crate::query_execution::split_assignment::installed_test_progress(node)
    }
    fn begin(
        &self,
        _: QueryExecutionId,
        _: &AssignmentTarget,
        _: &crate::query_execution::connector_domain::TaskSplitAssignments,
    ) -> Result<
        crate::query_execution::split_assignment::TaskUpdateTicket,
        crate::query_execution::split_assignment::TaskUpdateTransportError,
    > {
        unreachable!("a closing pump must never send a normal TaskUpdate")
    }
    fn poll(
        &self,
        _: crate::query_execution::split_assignment::TaskUpdateTicket,
        _: &RoundSplitAssignmentStop,
    ) -> Option<
        Result<
            crate::query_execution::split_assignment::TaskUpdateOutcome,
            crate::query_execution::split_assignment::TaskUpdateTransportError,
        >,
    > {
        unreachable!("a closing pump must never poll normal delivery")
    }
}
/// Some is ONLY a real Ok from the original close method. Retain an Err
/// exactly once and return None; polling may continue, but it is not a
/// successful turn or a Task verdict.
fn progress_original_close(
    pump: &mut SplitAssignmentPump,
    original: &mut Option<TaskExecutionError>,
) -> Option<usize> {
    match pump.close_turn() {
        Ok(moved) => Some(moved),
        Err(error) => {
            assert!(
                original.replace(error).is_none(),
                "one original close error handoff"
            );
            None
        }
    }
}

struct DropPanicSource {
    inner: ObservedSource,
}
impl ConnectorSplitSource for DropPanicSource {
    fn profile_snapshot(&self) -> SplitSourceProfile {
        self.inner.profile_snapshot()
    }
    fn next_batch(
        &mut self,
        max: usize,
        filter: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
        self.inner.next_batch(max, filter)
    }
    fn is_finished(&self) -> bool {
        false
    }
    fn close(&mut self) -> Result<(), ConnectorError> {
        self.inner.close()
    }
}
impl Drop for DropPanicSource {
    fn drop(&mut self) {
        panic!("original split source destruction did not exit normally");
    }
}

#[test]
fn a_source_drop_panic_retains_original_backing_and_reports_health_once() {
    use crate::task_execution::blocking_io::ConnectorBlockingIoError;
    use crate::task_execution::blocking_io::tests::{admitted, until};
    use crate::wake::CountingWake;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut data_runtime = CoordinatorDataRuntime::new(runtime.handle().clone());
    let supervisor = data_runtime.connector_blocking_io().clone();
    let (control, root, window) = admitted();
    let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let responsibility =
        ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
            .unwrap();
    let source = owned_round_source(
        DropPanicSource {
            inner: ObservedSource {
                closes: Arc::clone(&closes),
                drops: Arc::clone(&drops),
                started: None,
                release: None,
                panic_close: false,
                panic_profile: false,
            },
        },
        responsibility,
        supervisor.clone(),
    );
    let identity = crate::task_execution::tests::split_component_chain_graph().root_identity();
    let mut component = None;
    let plan = RoundSplitAssignmentPlan::new(
        BTreeMap::new(),
        vec![source],
        TaskUpdateRetryPolicy::default(),
        Duration::ZERO,
        supervisor.clone(),
    );
    let guard = SplitAssignmentSourceGuard::install(
        &mut component,
        identity.query_execution_id(),
        plan,
        Arc::new(NoCloseTaskUpdates),
        data_runtime.clone(),
        Arc::new(CountingWake::default()),
    )
    .unwrap();
    let pump = component.as_mut().unwrap();
    let mut close_errors = None;
    pump.begin_close();
    // Start the original close; an immediate Err stays in close_errors.
    let _ = progress_original_close(pump, &mut close_errors);
    until(|| {
        // None retains the actual error, never pretends this poll succeeded.
        let _ = progress_original_close(pump, &mut close_errors);
        guard.is_finished()
    });
    let advanced = progress_original_close(pump, &mut close_errors);
    let local_closed = pump.is_closed();
    let health = pump
        .take_close_unresolved()
        .expect("the genuine original job panic has a health observation");
    let repeated = pump.take_close_unresolved();
    root.owner.complete();
    root.business.release();
    drop(window);
    let retained = control.snapshot();
    let computational_failure = guard.failure_source().failure();
    let captured = health
        .cause
        .downcast_ref::<ConnectorBlockingIoError>()
        .expect("the health cause is the original protected job error")
        .clone();
    let owner_name = health.owner;
    let result = guard.profile_source().current();
    drop(guard);
    drop(health);
    let _ = pump;
    drop(component);
    // Fixture teardown is explicit protected retirement of its known
    // static payload, not production permission to finish an unknown T.
    drop(close_errors);
    drop(captured);
    until(|| control.snapshot().scopes.is_empty());
    control.close_admission();
    let shutdown = control.shutdown();
    assert!(
        advanced.is_some(),
        "after the first error handoff the real close call is Ok"
    );
    assert!(!local_closed);
    assert_eq!(owner_name, "split_assignment");
    assert!(repeated.is_none());
    assert!(matches!(result, SplitAssignmentProfileRead::Failed));
    assert!(
        computational_failure.is_none(),
        "the original health cause is not a computation verdict"
    );
    assert_eq!(retained.root_responsibilities, 1);
    assert_eq!(retained.result_windows.held_positions, [0, 0, 1, 0]);
    assert_eq!(
        (closes.load(Ordering::SeqCst), drops.load(Ordering::SeqCst)),
        (1, 1)
    );
    assert!(shutdown.is_ok());
    runtime
        .block_on(data_runtime.shutdown_connector_io_until(Instant::now() + Duration::from_secs(5)))
        .unwrap();
}

struct EnumeratingGateSource {
    inner: ObservedSource,
    started: Option<mpsc::Sender<()>>,
    release: mpsc::Receiver<()>,
}
impl ConnectorSplitSource for EnumeratingGateSource {
    fn profile_snapshot(&self) -> SplitSourceProfile {
        self.inner.profile_snapshot()
    }
    fn next_batch(
        &mut self,
        _: usize,
        _: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
        assert!(
            std::thread::current()
                .name()
                .unwrap()
                .starts_with("connector-io-")
        );
        self.started
            .take()
            .unwrap()
            .send(())
            .expect("enumeration entered");
        self.release
            .recv_timeout(Duration::from_secs(5))
            .expect("release actual enumeration");
        Ok(ConnectorSplitBatch::empty())
    }
    fn is_finished(&self) -> bool {
        false
    }
    fn close(&mut self) -> Result<(), ConnectorError> {
        self.inner.close()
    }
}

#[tokio::test]
async fn split_spawn_refusal_returns_the_unstarted_source_for_original_assignment_close() {
    use crate::task_execution::blocking_io::tests::{admitted, until};
    use crate::wake::CountingWake;
    use novarocks_failure_types::FailureProjection;
    use novarocks_query::execution_error::QueryFailureReason;

    let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let supervisor = runtime.connector_blocking_io().clone();
    supervisor
        .executor_for_test()
        .fail_next_thread_spawn_for_test(std::io::Error::from_raw_os_error(35));
    let (control, root, window) = admitted();
    let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let responsibility =
        ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
            .unwrap();
    let mut source = owned_round_source(
        ObservedSource {
            closes: closes.clone(),
            drops: drops.clone(),
            started: None,
            release: None,
            panic_close: false,
            panic_profile: false,
        },
        responsibility,
        supervisor.clone(),
    );
    source.initial_wait_initialized = true;
    let tasks = BTreeMap::from([(
        source.scan,
        vec![AssignmentTarget {
            worker_index: 0,
            task_key: novarocks_cluster_types::UniqueId::new(17, 19),
        }],
    )]);
    let plan = RoundSplitAssignmentPlan::new(
        tasks,
        vec![source],
        TaskUpdateRetryPolicy::default(),
        Duration::ZERO,
        supervisor,
    );
    let identity = crate::task_execution::tests::split_component_chain_graph().root_identity();
    let mut component = None;
    let guard = SplitAssignmentSourceGuard::install(
        &mut component,
        identity.query_execution_id(),
        plan,
        Arc::new(NoCloseTaskUpdates),
        runtime.clone(),
        Arc::new(CountingWake::default()),
    )
    .unwrap();
    let pump = component.as_mut().unwrap();
    until(|| {
        pump.advance().unwrap();
        guard.is_finished()
    });
    let original = guard.failure_source().failure().unwrap();
    let typed = original.execution_failure().unwrap();
    assert_eq!(
        typed.fact(),
        QueryFailureReason::ExecutorThreadSpawnFailed.failure_fact()
    );
    assert!(pump.is_closed());
    assert!(pump.take_close_unresolved().is_none());
    assert_eq!(
        (closes.load(Ordering::SeqCst), drops.load(Ordering::SeqCst)),
        (1, 1)
    );
    drop(original);
    drop(guard);
    drop(component);
    root.owner.complete();
    root.business.release();
    drop(window);
    until(|| control.snapshot().scopes.is_empty());
    control.close_admission();
    assert!(control.shutdown().is_ok());
    runtime
        .shutdown_connector_io_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
}

#[test]
fn closing_waits_for_the_original_enumeration_before_its_gated_source_close() {
    use crate::task_execution::blocking_io::tests::{admitted, until};
    use crate::wake::CountingWake;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut data_runtime = CoordinatorDataRuntime::new(runtime.handle().clone());
    let supervisor = data_runtime.connector_blocking_io().clone();
    let (control, root, window) = admitted();
    let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (enum_started, enum_entered) = mpsc::channel();
    let (enum_release, enum_released) = mpsc::channel();
    let (close_started, close_entered) = mpsc::channel();
    let (close_release, close_released) = mpsc::channel();
    let responsibility =
        ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
            .unwrap();
    let mut source = owned_round_source(
        EnumeratingGateSource {
            inner: ObservedSource {
                closes: Arc::clone(&closes),
                drops: Arc::clone(&drops),
                started: Some(close_started),
                release: Some(close_released),
                panic_close: false,
                panic_profile: false,
            },
            started: Some(enum_started),
            release: enum_released,
        },
        responsibility,
        supervisor.clone(),
    );
    source.initial_wait_initialized = true;
    let scan = source.scan;
    let identity = crate::task_execution::tests::split_component_chain_graph().root_identity();
    let mut component = None;
    let tasks = BTreeMap::from([(
        scan,
        vec![AssignmentTarget {
            worker_index: 0,
            task_key: novarocks_cluster_types::UniqueId::new(17, 19),
        }],
    )]);
    let plan = RoundSplitAssignmentPlan::new(
        tasks,
        vec![source],
        TaskUpdateRetryPolicy::default(),
        Duration::ZERO,
        supervisor.clone(),
    );
    let guard = SplitAssignmentSourceGuard::install(
        &mut component,
        identity.query_execution_id(),
        plan,
        Arc::new(NoCloseTaskUpdates),
        data_runtime.clone(),
        Arc::new(CountingWake::default()),
    )
    .unwrap();
    let pump = component.as_mut().unwrap();
    let mut close_errors = None;
    let first_turn = pump.advance();
    let publish_turn = pump.advance();
    enum_entered
        .recv_timeout(Duration::from_secs(2))
        .expect("the original enumeration entered");
    guard.request_stop();
    let close_turn = progress_original_close(pump, &mut close_errors);
    root.owner.complete();
    root.business.release();
    drop(window);
    let waiting_enum = control.snapshot();
    let falsely_closed = pump.is_closed() || guard.is_finished();
    let prematurely_closed_source = closes.load(Ordering::SeqCst);
    let released_enum = enum_release.send(());
    // This loop advances only the closing turn; it cannot enumerate again.
    let stop = Instant::now() + Duration::from_secs(2);
    let mut saw_close = false;
    while Instant::now() < stop {
        let _ = progress_original_close(pump, &mut close_errors);
        if close_entered.try_recv().is_ok() {
            saw_close = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let waiting_close = control.snapshot();
    let closed_before_release = pump.is_closed() || guard.is_finished();
    let released_close = close_release.send(());
    until(|| {
        // None retains the actual error, never pretends this poll succeeded.
        let _ = progress_original_close(pump, &mut close_errors);
        guard.is_finished()
    });
    let joined = progress_original_close(pump, &mut close_errors);
    let closed = pump.is_closed();
    let outcome = guard.profile_source().current();
    drop(guard);
    let _ = pump;
    drop(component);
    until(|| control.snapshot().scopes.is_empty());
    control.close_admission();
    let shutdown = control.shutdown();
    assert!(first_turn.is_ok() && publish_turn.is_ok());
    assert!(
        close_turn.is_some(),
        "held enumeration has no close error yet"
    );
    assert!(
        joined.is_some(),
        "the original returned close call is actually Ok"
    );
    assert!(
        close_errors.is_none(),
        "gated successful close produces no hidden error"
    );
    assert!(released_enum.is_ok() && released_close.is_ok());
    assert!(!falsely_closed && !closed_before_release);
    assert_eq!(prematurely_closed_source, 0);
    assert!(saw_close && closed && matches!(outcome, SplitAssignmentProfileRead::Available(_)));
    assert_eq!(waiting_enum.root_responsibilities, 1);
    assert_eq!(waiting_close.root_responsibilities, 1);
    assert_eq!(waiting_close.result_windows.held_positions, [0, 0, 1, 0]);
    assert_eq!(
        (closes.load(Ordering::SeqCst), drops.load(Ordering::SeqCst)),
        (1, 1)
    );
    assert!(shutdown.is_ok());
    runtime
        .block_on(data_runtime.shutdown_connector_io_until(Instant::now() + Duration::from_secs(5)))
        .unwrap();
}
