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

//! An execution that ends before it has a writer sends nothing to a Worker and
//! waits for nobody.

use super::*;
use crate::{
    fixtures::recipe::empty_description,
    query_execution::{
        lifecycle_diagnostics::CoordinatorLifecycleDiagnostics,
        logical_binding::LogicalAttemptBindingCell,
    },
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination::AttemptSchedule;
use novarocks_coordination::members::{FrozenMember, Members};
use novarocks_query::cancellation::deadlines::{CancellationView, StatementContext};
use novarocks_query::preparation::artifact::TaskManifestBinding;
use novarocks_query::{
    api::{
        AttemptActivationFuture, AttemptConvergenceFuture, AttemptPreparationError,
        AttemptPreparationPort, AttemptPreparationWork, DormantAttemptOwner, LogicalActorExitPhase,
        LogicalRuntimeComposition, QueryExecutionErrorKind, QueryExecutionFuture,
        QueryExecutionRequest,
    },
    coordination::LogicalExecutionExitObserver,
};
use novarocks_query_admission::CancellationReason;
use std::sync::{Mutex, Weak, atomic::AtomicUsize, mpsc};

type Step = Box<dyn FnOnce() + Send>;

/// Runs `step` on the placement thread, after everything was bound.
struct Placement {
    calls: Arc<AtomicUsize>,
    step: Option<Step>,
    material: Option<Arc<()>>,
}
impl std::fmt::Debug for Placement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Placement")
    }
}
impl AttemptPreparationPort for Placement {
    fn prepare_in(
        &mut self,
        work: &mut AttemptPreparationWork,
    ) -> Result<(), AttemptPreparationError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut owner: Option<Box<dyn DormantAttemptOwner>> = Some(Box::new(Placed {
            eligible: [novarocks_cluster_types::testkit::worker_process_id()],
            step: self.step.take(),
            _material: self.material.take().unwrap(),
        }));
        work.bind_in(
            &mut Some(RecipeRoot::EmptyClientRows.scheduling()),
            &mut owner,
        )
        .map_err(Into::into)
    }
}

struct Placed {
    eligible: [WorkerProcessId; 1],
    step: Option<Step>,
    _material: Arc<()>,
}
impl std::fmt::Debug for Placed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Placed")
    }
}
impl DormantAttemptOwner for Placed {
    fn eligible_backends(&self) -> &[WorkerProcessId] {
        &self.eligible
    }
    fn bind_schedule(&mut self, _: &AttemptSchedule) -> Result<(), AttemptPreparationError> {
        self.step.take().unwrap()();
        Ok(())
    }
    fn activate<'a>(
        &'a mut self,
        _: novarocks_coordination_types::AttemptActivationIdentity,
        _: &'a AttemptSchedule,
        _: CancellationView,
    ) -> AttemptActivationFuture<'a> {
        panic!("an execution without a writer must not activate")
    }
    fn converge<'a>(&'a mut self, _: CancellationView) -> AttemptConvergenceFuture<'a> {
        panic!("an execution without a writer has nothing to converge")
    }
}

struct Uninstalled {
    cancel: StatementContext,
    ready: QueryExecutionFuture,
    exit: LogicalExecutionExitObserver,

    scope: StatementContext,
    window: ResultWindowGrant,
    calls: Arc<AtomicUsize>,
    material: Weak<()>,
}

impl Rig {
    fn place(&self, step: impl FnOnce() + Send + 'static) -> Uninstalled {
        let b = self.bootstrap.as_ref().unwrap();
        let (root, window) = b.workload.test_window(ResultWindowClass::Client);
        let scope = root.statement.clone();
        let cancel = root.statement.clone();

        let material = Arc::new(());
        let calls = Arc::new(AtomicUsize::new(0));
        let cell =
            LogicalAttemptBindingCell::new(Arc::new(CoordinatorLifecycleDiagnostics::default()));
        let request = QueryExecutionRequest::bind(
            empty_description(true).0,
            Placement {
                calls: calls.clone(),
                step: Some(Box::new(step)),
                material: Some(material.clone()),
            },
        )
        .with_result_capacity(
            QueryResultCapacityBinding::try_new(&scope, window.retain_alias()).unwrap(),
        )
        .unwrap()
        .with_logical_runtime(LogicalRuntimeComposition::new(
            Arc::new(cell.writer_installer(&self.process)),
            cell.clone(),
            None,
        ));
        let mut input = Some(
            b.client
                .prepare_observed_start(request, None)
                .unwrap_or_else(|(error, _, _)| panic!("start input: {error}")),
        );
        let mut owner = Some(root.statement);
        let (mut ready, mut exit) = (None, None);
        b.client
            .start_observed_in(&mut input, &mut owner, &mut ready, &mut exit)
            .unwrap();
        Uninstalled {
            cancel,
            ready: ready.unwrap(),
            exit: exit.unwrap(),

            scope,
            window,
            calls,
            material: Arc::downgrade(&material),
        }
    }

    fn assert_nothing_sent(&self) {
        assert_eq!(self.peer.control_requests(), 0);
        assert!(self.peer.applied_requests().is_empty());
    }

    async fn left_the_table(&self) {
        within(async {
            while !self.process.running.remaining().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, future).await.expect("in time")
}

impl Uninstalled {
    /// The statement gets its answer, the observer its exit, and the original
    /// work is released.
    async fn finish(self) -> (QueryExecutionError, Weak<()>) {
        let (error, material, scope) = self.answer().await;
        assert!(!scope.place().is_granted());
        (error, material)
    }

    /// The external end of the statement. A running job still counts as its work.
    async fn answer(self) -> (QueryExecutionError, Weak<()>, StatementContext) {
        let Self {
            ready,
            mut exit,

            scope,
            window,
            material,
            ..
        } = self;
        let error = match within(ready).await {
            Ok(_) => panic!("this execution has no writer"),
            Err(error) => error,
        };
        let receipt = within(poll_fn(|cx| exit.poll_exit(cx))).await.unwrap();
        assert_eq!(
            receipt.view().actor_phase(),
            LogicalActorExitPhase::Unreserved
        );
        drop((receipt, exit, window));

        scope.settle();
        (error, material, scope)
    }
}

async fn released(material: &Weak<()>) {
    within(async {
        while material.strong_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test]
async fn cancellation_before_the_job_starts_never_places() {
    let rig = Rig::new().await;
    let case = rig.place(|| panic!("a cancelled execution must not place"));
    // The current-thread runtime has not polled the accepted task yet.
    case.cancel.cancel(CancellationReason::Requested);
    let calls = case.calls.clone();
    let (error, material) = case.finish().await;
    assert_eq!(error.kind(), QueryExecutionErrorKind::Cancelled);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    released(&material).await;
    rig.left_the_table().await;
    rig.assert_nothing_sent();
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_cancelled_statement_ends_before_its_running_job_and_a_sibling_completes() {
    let mut rig = Rig::new().await;
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, hold) = mpsc::channel::<()>();
    let case = rig.place(move || {
        entered.send(()).unwrap();
        hold.recv().unwrap();
    });
    within(running).await.unwrap();
    let (executions, tracking) = rig.process.running.snapshot();
    assert_eq!(executions, 1);
    assert_eq!(tracking.active, 0);
    assert_eq!(
        (tracking.settled_with_evidence, tracking.ended_unknown),
        (0, 0)
    );

    let mut sibling = rig.start(None).await;
    rig.worker(&sibling);
    sibling.outcome(&[]).await.unwrap();
    rig.finish(sibling, Retired::ByWriter).await;
    let sent = rig.peer.applied_requests().len();
    let before = rig.process.running.snapshot().1;

    case.cancel.cancel(CancellationReason::Requested);
    let (error, material, scope) = case.answer().await;
    assert_eq!(error.kind(), QueryExecutionErrorKind::Cancelled);
    rig.left_the_table().await;
    let (executions, after) = rig.process.running.snapshot();
    assert_eq!(executions, 0);
    assert_eq!(before, after);
    assert_eq!(
        material.strong_count(),
        1,
        "the job still runs with its materials"
    );
    release.send(()).unwrap();
    released(&material).await;
    assert!(!scope.place().is_granted());
    assert_eq!(rig.peer.applied_requests().len(), sent);
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_job_panic_fails_only_its_own_execution() {
    let mut rig = Rig::new().await;
    let case = rig.place(|| panic!("injected placement panic"));
    let (error, material) = case.finish().await;
    assert_eq!(error.kind(), QueryExecutionErrorKind::Failed);
    assert!(error.execution_failure().is_some());
    released(&material).await;
    rig.left_the_table().await;
    rig.assert_nothing_sent();

    let mut sibling = rig.start(None).await;
    rig.worker(&sibling);
    sibling.outcome(&[]).await.unwrap();
    rig.finish(sibling, Retired::ByWriter).await;
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cancellation_or_shutdown_after_placement_never_installs() {
    for shutdown in [false, true] {
        let rig = Rig::new().await;
        let cancel = Arc::new(Mutex::new(None::<StatementContext>));
        let (armed, wait) = mpsc::channel::<()>();
        let case = rig.place({
            let (cancel, running) = (cancel.clone(), rig.process.running.clone());
            move || {
                // The last act of a job that then returns a complete placement.
                wait.recv().unwrap();
                if shutdown {
                    running.stop_accepting();
                } else {
                    let cancel = cancel.lock().unwrap().take().unwrap();
                    cancel.cancel(CancellationReason::Requested);
                }
            }
        });
        *cancel.lock().unwrap() = Some(case.cancel.clone());
        armed.send(()).unwrap();
        let (error, material) = case.finish().await;
        assert_eq!(error.kind(), QueryExecutionErrorKind::Cancelled);
        released(&material).await;
        rig.left_the_table().await;
        rig.assert_nothing_sent();
        rig.drain(false).await;
    }
}

#[cfg(novarocks_dev_controls)]
async fn original_registration_during_initialization(expire: bool) {
    use crate::query_execution::attempt_initialization::tests::during_source_open;
    use novarocks_attempt::input::MembershipObservation;
    use novarocks_cluster_types::{InstallationNodeId, NodeVersion, testkit::worker_process_id};
    use novarocks_coordination::{WorkerTopologyPort, topology::CoordinatorNodeManager};
    use novarocks_execution_types::{
        AttemptId, QueryExecutionId, QueryId, RuntimeEndpoint, WorkerProcessDescriptor,
    };

    let service = Arc::new(CoordinatorNodeManager::new_transient_for_test(2));
    let descriptor = |data| {
        WorkerProcessDescriptor::try_new(
            worker_process_id(),
            RuntimeEndpoint::new("127.0.0.1", data).unwrap(),
            RuntimeEndpoint::new("127.0.0.1", 9011).unwrap(),
            "topology-test",
            "test-build",
            NodeVersion::try_new("novarocks-00000071").unwrap(),
            Some(InstallationNodeId::try_new("worker-9011").unwrap()),
        )
        .unwrap()
    };
    let first = descriptor(9010);
    let second = descriptor(9020);
    let third = descriptor(9030);
    service.observe_backend_for_test(&first);
    let execution = QueryExecutionId::new(QueryId::new(1, 7), AttemptId::new(1).unwrap()).unwrap();
    let snapshot = service.snapshot().unwrap();
    // The SQL fixture owns a synchronous completion runtime. Build the plan
    // away from the executor driving the in-flight source.
    let manifest = tokio::task::spawn_blocking(move || {
        TaskManifestBinding::place_snapshot_for_test(execution, snapshot)
    })
    .await
    .unwrap();
    assert_eq!(manifest.root().worker_process_id(), first.process_id());

    during_source_open(execution, || {
        if expire {
            service.expire_for_test(Instant::now() + Duration::from_secs(30));
            assert!(service.snapshot().unwrap().targets().is_empty());
            service.observe_backend_for_test(&first);
        }
        service.observe_backend_for_test(&second);
        service.observe_backend_for_test(&third);
    })
    .await;

    let [node] = manifest.node_executions() else {
        panic!("expected one placement")
    };
    let member = FrozenMember::from_placement(node);
    assert_eq!(
        member.node_execution.worker_process_id(),
        first.process_id()
    );
    assert_eq!(
        service.snapshot().unwrap().targets()[0].descriptor(),
        &third
    );
    let (_, initial) = Members::subscribe(service, Arc::from([member]));
    let expected = if expire {
        MembershipObservation::Unobserved
    } else {
        MembershipObservation::ExactReplacement(second.process_id())
    };
    assert_eq!(initial.processes[&node.node_execution()], expected);
}

#[cfg(novarocks_dev_controls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activation_observes_the_first_replacement_during_source_open() {
    original_registration_during_initialization(false).await;
}

#[cfg(novarocks_dev_controls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activation_ignores_replacement_in_a_new_registration_of_the_same_process() {
    original_registration_during_initialization(true).await;
}
