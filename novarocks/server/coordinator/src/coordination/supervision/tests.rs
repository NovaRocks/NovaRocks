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

//! The original query registry and a real loopback worker run on every attempt.

use super::probe::Fault;
use crate::{
    coordination::install::Process,
    fixtures::recipe::{
        ActualLogicalCase, OriginalRecipeContext, OriginalRecipeOperands,
        PreparedOriginalRecipeProcess, RecipeObservation, RecipeRoot, count_description,
        install_writer_recipe, prepare_original_recipe_process_with_budgets,
        split::OriginalSplitObservation,
    },
    fixtures::statement::Details,
    query_execution::internal_consumer::profile::{
        ProfileComputationOutput, profile_computation_consumer,
    },
    rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback},
    task_execution::profile_diagnostics::ProfileDiagnosticObserver,
};
use novarocks_query::{
    admitted_query_context::QueryResultCapacityBinding,
    api::{QueryExecutionError, logical_runtime::LogicalExit},
    query_control::StatementDetailMissingReason,
};
use novarocks_workload_control::{
    BusinessPermit, ResultWindowClass, ResultWindowGrant, WorkClass, WorkRequest, WorkScope,
};
use std::{
    future::poll_fn,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

mod activation_failure;
mod closing_retry;
mod deadlines;
mod isolation;
mod job_panic;
mod placement;
mod split_takeover;
#[cfg(novarocks_dev_controls)]
mod stream;
mod supervisor_failure;
mod writer_failure;

const WAIT: Duration = Duration::from_secs(8);

/// How the original execution is expected to leave.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Retired {
    /// The writer settled everything and returned.
    ByWriter,
    /// The writer failed and the supervisor finished the cleanup.
    BySupervisor,
    /// The exit of an original cannot be proven, so the reaper keeps it.
    Unproven,
}

pub(crate) struct Case {
    cancel: novarocks_workload_control::WorkCancellationRequester,
    pub(crate) logical: ActualLogicalCase,
    business: BusinessPermit,
    scope: WorkScope,
    window: ResultWindowGrant,
    output: Option<ProfileComputationOutput>,
}

fn retain(original: impl std::any::Any + Send) {
    static UNKNOWN: std::sync::OnceLock<std::sync::Mutex<Vec<Box<dyn std::any::Any + Send>>>> =
        std::sync::OnceLock::new();
    UNKNOWN
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .push(Box::new(original));
}

pub(crate) struct Rig {
    #[cfg(novarocks_dev_controls)]
    control: novarocks_query::session_control::QueryControlService,
    bootstrap: Option<Box<PreparedOriginalRecipeProcess>>,
    process: Arc<Process>,
    data: CoordinatorDataRuntime,
    pub(crate) peer: Loopback,
}
impl Drop for Rig {
    fn drop(&mut self) {
        if let Some(owner) = self.bootstrap.take() {
            // A failed assertion is not a shutdown receipt.
            retain(owner);
        }
    }
}
impl Rig {
    pub(crate) async fn new() -> Self {
        let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let peer = Loopback::start().await;
        Self::from_parts(data, peer)
    }

    pub(crate) fn from_parts(data: CoordinatorDataRuntime, peer: Loopback) -> Self {
        let mut bootstrap = prepare_original_recipe_process_with_budgets(
            &data,
            peer.descriptor(novarocks_cluster_types::testkit::worker_process_id()),
            None,
            Duration::from_secs(5),
        );
        let process = bootstrap.process.clone();
        let control = novarocks_query::session_control::QueryControlService::new(Arc::new(
            novarocks_query::query_control::QueryApplicationControl::with_client_query_history(
                novarocks_cluster_types::testkit::coordinator_process_id(),
                Default::default(),
            ),
        ))
        .with_reclaimer(process.reaper.clone());
        bootstrap
            .supervisor
            .install_statement_control(control.clone())
            .unwrap();
        Self {
            #[cfg(novarocks_dev_controls)]
            control,
            data,
            bootstrap: Some(Box::new(bootstrap)),
            process,
            peer,
        }
    }

    pub(crate) async fn start(&mut self, split: Option<Arc<OriginalSplitObservation>>) -> Case {
        self.start_with(split, false, ResultWindowClass::Internal)
            .await
    }

    async fn start_with(
        &mut self,
        split: Option<Arc<OriginalSplitObservation>>,
        diagnostics: bool,
        class: ResultWindowClass,
    ) -> Case {
        self.configured_case(split, diagnostics, class, None, |_| ())
            .await
    }

    /// A client query whose worker serves an empty result.
    pub(crate) async fn client_query(&mut self) -> Case {
        let case = self
            .start_with(None, false, ResultWindowClass::Client)
            .await;
        self.peer.enable_single_root_lifecycle(
            case.root(),
            novarocks_result_types::RootOutputKind::ClientRows,
        );
        case
    }

    /// A statement that keeps query details, optionally with an EXPLAIN reader.
    pub(crate) async fn start_observed(
        &mut self,
        split: Option<Arc<OriginalSplitObservation>>,
        diagnostics: bool,
    ) -> (Case, Details) {
        let details = Details::open();
        let case = self
            .configured_case(
                split,
                diagnostics,
                ResultWindowClass::Internal,
                None,
                |probe| *probe.statement.lock().unwrap() = Some(details.projection()),
            )
            .await;
        (case, details)
    }

    pub(crate) async fn status_query(
        &mut self,
        peer: &Loopback,
        scans: Box<[novarocks_execution_types::PlanNodeId]>,
    ) -> Case {
        self.configured_case(
            None,
            false,
            ResultWindowClass::Internal,
            Some((peer, scans)),
            |_| (),
        )
        .await
    }

    async fn configured_case(
        &mut self,
        split: Option<Arc<OriginalSplitObservation>>,
        diagnostics: bool,
        class: ResultWindowClass,
        stream: Option<(&Loopback, Box<[novarocks_execution_types::PlanNodeId]>)>,
        configure: impl FnOnce(&RecipeObservation),
    ) -> Case {
        let b = self.bootstrap.as_mut().unwrap();
        let original = b
            .workload
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let cancel = original.owner.cancellation_requester();
        let scope = original.owner.scope();
        let window = b.capacity.try_acquire(&scope, class).unwrap();
        let binding = QueryResultCapacityBinding::try_new(&scope, window.retain_alias()).unwrap();
        let context = OriginalRecipeContext {
            fixture: &mut b.fixture,
            process: &b.process,
            data: &self.data,
            clock: &b.clock,
            descriptor: stream.as_ref().map_or_else(
                || b.descriptor.clone(),
                |(peer, _)| peer.descriptor(novarocks_cluster_types::testkit::worker_process_id()),
            ),
            client: b.client.clone(),
        };
        let (logical, output) = if class == ResultWindowClass::Client {
            let logical = crate::fixtures::recipe::install_client_recipe(
                None,
                context,
                original.owner,
                binding,
            );
            (logical, None)
        } else {
            let (description, plan) = count_description();
            let (consumer, offers, output) =
                profile_computation_consumer(&description, plan).unwrap();
            install_writer_recipe(
                context,
                OriginalRecipeOperands {
                    owner: original.owner,
                    binding,
                    description,
                    plan,
                    root: RecipeRoot::EmptyCountOnly,
                    consumer,
                    offers,
                    output: Some(output),
                },
                split,
                diagnostics,
            )
        };
        if let Some((_, scans)) = stream {
            logical.probe.scans.set(scans).unwrap();
        }
        configure(&logical.probe);
        tokio::time::timeout(WAIT, logical.probe.wait_activated())
            .await
            .expect("real activation");
        let case = Case {
            cancel,
            logical,
            business: original.business,
            scope,
            window,
            output,
        };
        #[cfg(novarocks_dev_controls)]
        assert!(
            b.supervisor
                .memory_registry()
                .contains_execution(case.slot().activation.execution())
        );
        case
    }

    pub(crate) fn worker(&self, c: &Case) {
        let root = c.logical.probe.root.lock().unwrap().unwrap();
        self.peer
            .enable_single_root_lifecycle(root, novarocks_result_types::RootOutputKind::CountOnly);
    }
    pub(crate) async fn finish(&mut self, c: Case, expected: Retired) {
        let unproven = expected == Retired::Unproven;
        let id = c.slot().activation.execution();
        let Case {
            cancel: _,
            mut logical,
            business,
            scope,
            window,
            output,
        } = c;
        // A test may already have observed the exit itself.
        let mut exit = logical.exit.take();
        if !unproven && let Some(exit) = exit.as_mut() {
            let actual = crate::fixtures::drive_until_with_original_clock(
                poll_fn(|cx| exit.poll_exit(cx)),
                Instant::now() + WAIT,
                Some(self.bootstrap.as_ref().unwrap().clock.as_ref()),
            )
            .await
            .unwrap_or_else(|| {
                panic!(
                    "query exit pending, control_requests={} running={:?} retained={}",
                    self.peer.control_requests(),
                    self.process.running.remaining(),
                    self.process.reaper.retained_count()
                )
            });
            let receipt = actual.expect("original exit receipt");
            let view = receipt.view();
            let writer = view.runtime_actor_result().expect("joined execution");
            assert_eq!(
                matches!(writer, LogicalExit::OwnerFailed(_)),
                expected == Retired::BySupervisor,
                "expected {expected:?}, exited with {writer:?}"
            );
        }
        drop((logical, window, output));
        // An unproven exit can still have to reach the cleanup deadline.
        self.drive(async {
            loop {
                #[cfg(novarocks_dev_controls)]
                let registered = self
                    .bootstrap
                    .as_ref()
                    .unwrap()
                    .supervisor
                    .memory_registry()
                    .contains_execution(id);
                #[cfg(not(novarocks_dev_controls))]
                let registered = false;
                if !registered && !self.process.running.remaining().contains(&id) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        if unproven {
            // Cleanup that reached its deadline finishes in the reaper, which
            // then keeps the original.
            self.drive(async {
                while self.process.reaper.retained_count() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            let exit = exit.as_mut().unwrap();
            assert!(futures::poll!(poll_fn(|cx| exit.poll_exit(cx))).is_pending());
        }
        drop(exit);
        business.release();
        if !unproven {
            tokio::time::timeout(WAIT, scope.wait_released())
                .await
                .expect("scope retired");
        }
    }
    /// Drives one future together with the original clock.
    pub(crate) async fn drive<F: Future>(&self, future: F) -> F::Output {
        crate::fixtures::drive_until_with_original_clock(
            future,
            Instant::now() + WAIT,
            Some(self.bootstrap.as_ref().unwrap().clock.as_ref()),
        )
        .await
        .expect("in time")
    }
    pub(crate) async fn drain(mut self, unproven: bool) {
        let b = self.bootstrap.as_mut().unwrap();
        let end = Instant::now() + WAIT;
        assert!(self.process.running.shutdown_until(end).await.is_empty());
        b.supervisor.shutdown_until(end).await.unwrap();
        b.fixture.finish().await;
        self.data.drain_original_apply_until(end).await.unwrap();
        self.data.drain_rpc_outgoing_until(end).await.unwrap();
        self.data.shutdown_connector_io_until(end).await.unwrap();
        assert!(self.peer.settle().await);
        b.workload.close_admission();
        if !unproven {
            let owner = *self.bootstrap.take().unwrap();
            if let Err(error) = owner.workload.shutdown() {
                let (error, original) = error.into_parts();
                retain(original);
                panic!("original workload did not drain: {error:?}");
            }
        }
    }
}

impl Rig {
    async fn client_interruption(mut self, fault: Fault) {
        use novarocks_coordination::delivery::ResultDelivery;
        let mut c = self.client_query().await;
        let slot = c.slot().slot.clone();
        slot.probe.arm(&[fault]);
        c.launch();
        let (mut rows, handle) = c.client_rows().await;
        let exit = c.logical.exit.as_mut().unwrap();
        let cause = tokio::time::timeout(
            WAIT,
            poll_fn(|cx| match exit.poll_owner_failure(cx) {
                Some(cause) => std::task::Poll::Ready(cause),
                None => std::task::Poll::Pending,
            }),
        )
        .await
        .expect("statement received original owner failure");
        assert_eq!(slot.probe.fired(), [fault]);
        let result = tokio::time::timeout(WAIT, rows.next()).await.unwrap();
        if fault == Fault::BeforeEnd {
            assert_eq!(result.err().unwrap(), cause);
        } else {
            let Some(ResultDelivery::End(delivery)) = result.unwrap() else {
                panic!("the original End must survive")
            };
            assert_eq!(delivery.root_output_rows(), Some(0));
            delivery.complete();
        }
        assert!(rows.next().await.unwrap().is_none());
        drop((rows, handle));
        self.finish(c, Retired::BySupervisor).await;
        self.drain(false).await;
    }
}

impl Case {
    pub(crate) fn cancel(&self) {
        assert_eq!(
            self.cancel
                .request_with_outcome(novarocks_workload_control::CancellationReason::Requested)
                .unwrap(),
            novarocks_workload_control::WorkCancellationRequestOutcome::Requested
        );
    }
    pub(crate) fn root(&self) -> novarocks_execution_types::TaskIdentity {
        self.logical.probe.root.lock().unwrap().unwrap()
    }
    /// The client's own stream, with its schema already accepted.
    pub(crate) async fn client_rows(
        &mut self,
    ) -> (
        novarocks_coordination::delivery::QueryResultStream,
        novarocks_query::api::ExecutionOutputObligation,
    ) {
        let mut handle = tokio::time::timeout(WAIT, self.logical.ready.take().unwrap())
            .await
            .unwrap()
            .unwrap();
        let Some(novarocks_coordination::delivery::ExecutionOutput::Rows(mut rows)) =
            handle.take_output()
        else {
            panic!("expected a client stream")
        };
        rows.begin_schema().unwrap().complete();
        (rows, handle)
    }

    /// Watch the snapshot after the execution has left the test's hands.
    pub(crate) fn snapshot(&self) -> ProfileDiagnosticObserver {
        let observer = self.logical.probe.profile_observer.lock().unwrap();
        observer
            .as_ref()
            .expect("requested snapshot")
            .clone_for_fixture()
    }
    pub(crate) fn launch(&self) {
        self.logical.probe.release_activation();
    }
    pub(crate) async fn response(&mut self) -> Result<(), QueryExecutionError> {
        self.logical.ready.take().unwrap().await.map(drop)
    }
    pub(crate) fn slot(&self) -> &crate::coordination::install::Binding {
        self.logical.binding.writer_binding().unwrap()
    }
    async fn outcome(&mut self, faults: &[Fault]) -> Result<(), QueryExecutionError> {
        let slot = self.slot().slot.clone();
        eprintln!("waiting for query outcome after {faults:?}");
        slot.probe.arm(faults);
        self.logical.probe.release_activation();
        let ready = tokio::time::timeout(WAIT, self.logical.ready.take().unwrap())
            .await
            .expect("original response");
        let result = ready.map(drop);
        tokio::time::timeout(WAIT, async {
            while slot.probe.fired().len() < faults.len() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("armed interruption reached");
        assert_eq!(slot.probe.fired(), faults);
        result
    }
}

pub(in crate::coordination) fn interrupt_job(
    writer: &super::Writer,
    mut job: super::Request,
) -> super::Request {
    use super::{AttemptJob, JobKey, Work};
    let fault = match job.key {
        JobKey::Diagnostics => Fault::Diagnostic,
        JobKey::Split(_) => Fault::Split,
        JobKey::Attempt(id) => match writer.jobs.attempt[&id].kind {
            AttemptJob::Reader(_) => Fault::Reader,
            _ => return job,
        },
        _ => return job,
    };
    if writer.slot.probe.take(fault) {
        let work = job.work;
        let wait = if fault == Fault::Split {
            writer.slot.probe.before_split_panic.lock().take()
        } else {
            None
        };
        job.work = Work::Future(Box::pin(async move {
            if let Some(wait) = wait {
                wait.await.expect("test released the Split job");
            }
            drop(work);
            panic!("attempt job failed at {fault:?}")
        }));
    }
    job
}
