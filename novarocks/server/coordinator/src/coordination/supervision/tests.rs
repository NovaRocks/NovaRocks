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
        PreparedOriginalRecipeProcess, RecipeRoot, count_description, install_writer_recipe,
        prepare_original_recipe_process_with_budgets, split::OriginalSplitObservation,
    },
    query_execution::internal_consumer::profile::{
        ProfileComputationOutput, profile_computation_consumer,
    },
    rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback},
};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_query::{
    admitted_query_context::QueryResultCapacityBinding, api::QueryExecutionError,
};
use novarocks_workload_control::{
    BusinessPermit, ResultWindowClass, ResultWindowGrant, WorkClass, WorkRequest, WorkScope,
};
use std::{
    future::poll_fn,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

mod closing_retry;
mod deadlines;
mod isolation;
mod job_panic;
mod supervisor_failure;
mod writer_failure;

const WAIT: Duration = Duration::from_secs(8);

struct Case {
    logical: ActualLogicalCase,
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

struct Rig {
    bootstrap: Option<Box<PreparedOriginalRecipeProcess>>,
    process: Arc<Process>,
    data: CoordinatorDataRuntime,
    peer: Loopback,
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
    async fn new() -> Self {
        let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let peer = Loopback::start().await;
        let mut bootstrap = prepare_original_recipe_process_with_budgets(
            &data,
            peer.descriptor(novarocks_cluster_types::testkit::worker_process_id()),
            novarocks_control_runtime::history::HistoryCapture::new(4096),
            None,
            Duration::from_secs(1),
            Duration::from_secs(5),
        );
        let process = Arc::new(Process {
            running: Default::default(),
            coordination: CoordinationExecutor::for_test(tokio::runtime::Handle::current()),
            reaper: bootstrap.process.reclaimer.clone(),
            clock: bootstrap.clock.clone(),
        });
        bootstrap
            .supervisor
            .install_statement_control(
                novarocks_query::session_control::QueryControlService::new(Arc::new(
                    novarocks_query::query_control::QueryApplicationControl::default(),
                ))
                .with_reclaimer(process.reaper.clone()),
            )
            .unwrap();
        Self {
            data,
            bootstrap: Some(Box::new(bootstrap)),
            process,
            peer,
        }
    }

    async fn start(&mut self, split: Option<Arc<OriginalSplitObservation>>) -> Case {
        self.start_with(split, false, ResultWindowClass::Internal)
            .await
    }

    async fn start_with(
        &mut self,
        split: Option<Arc<OriginalSplitObservation>>,
        diagnostics: bool,
        class: ResultWindowClass,
    ) -> Case {
        let b = self.bootstrap.as_mut().unwrap();
        let original = b
            .workload
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = original.owner.scope();
        let window = b.capacity.try_acquire(&scope, class).unwrap();
        let binding = QueryResultCapacityBinding::try_new(&scope, window.retain_alias()).unwrap();
        let context = OriginalRecipeContext {
            fixture: &mut b.fixture,
            process: &b.process,
            data: &self.data,
            clock: &b.clock,
            handle: b.handle.clone(),
            descriptor: b.descriptor.clone(),
            client: b.client.clone(),
        };
        let (logical, output) = if class == ResultWindowClass::Client {
            let logical = crate::fixtures::recipe::install_client_recipe(
                context,
                original.owner,
                binding,
                &self.process,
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
                &self.process,
                split,
                diagnostics,
            )
        };
        tokio::time::timeout(WAIT, logical.probe.wait_activated())
            .await
            .expect("real activation");
        let case = Case {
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

    fn worker(&self, c: &Case) {
        let root = c.logical.probe.root.lock().unwrap().unwrap();
        self.peer
            .enable_single_root_lifecycle(root, novarocks_result_types::RootOutputKind::CountOnly);
    }
    async fn finish(&mut self, c: Case, unproven: bool) {
        let id = c.slot().activation.execution();
        let Case {
            mut logical,
            business,
            scope,
            window,
            output,
        } = c;
        let mut exit = logical.exit.take().unwrap();
        if !unproven {
            let actual = tokio::time::timeout(WAIT, poll_fn(|cx| exit.poll_exit(cx)))
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "query exit pending, running={:?} retained={}",
                        self.process.running.remaining(),
                        self.process.reaper.retained_count()
                    )
                });
            assert!(actual.is_ok());
        }
        drop((logical, window, output));
        tokio::time::timeout(WAIT, async {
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
        .await
        .expect("original entry retired before shutdown");
        if unproven {
            assert!(self.process.reaper.retained_count() > 0);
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
    async fn drain(mut self, unproven: bool) {
        let b = self.bootstrap.as_mut().unwrap();
        let end = Instant::now() + WAIT;
        assert!(self.process.running.shutdown_until(end).await.is_empty());
        b.supervisor.shutdown_until(end).await.unwrap();
        b.process.close_original_host_registration_for_fixture();
        b.fixture.finish().await;
        self.data.drain_original_apply_until(end).await.unwrap();
        self.data.drain_rpc_outgoing_until(end).await.unwrap();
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
        use novarocks_query::api::{ExecutionOutput, ResultDelivery};
        let mut c = self
            .start_with(None, false, ResultWindowClass::Client)
            .await;
        let root = c.logical.probe.root.lock().unwrap().unwrap();
        self.peer
            .enable_single_root_lifecycle(root, novarocks_result_types::RootOutputKind::ClientRows);
        let slot = c.slot().slot.clone();
        slot.probe.arm(&[fault]);
        let exit = c.logical.exit.as_mut().unwrap();
        c.logical.probe.release_activation();
        let mut handle = tokio::time::timeout(WAIT, c.logical.ready.take().unwrap())
            .await
            .unwrap()
            .unwrap();
        let Some(ExecutionOutput::Rows(mut rows)) = handle.take_output() else {
            panic!("expected a client stream")
        };
        rows.begin_schema().unwrap().complete();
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
        self.finish(c, false).await;
        self.drain(false).await;
    }
}

impl Case {
    fn slot(&self) -> &crate::coordination::install::Binding {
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
    let JobKey::Attempt(id) = job.key else {
        return job;
    };
    let fault = match writer.jobs.attempt[&id].kind {
        AttemptJob::Reader(_) => Fault::Reader,
        AttemptJob::Split(_) => Fault::Split,
        AttemptJob::NodeInfo(..) | AttemptJob::TaskInfo(..) => Fault::Diagnostic,
        _ => return job,
    };
    if writer.slot.probe.take(fault) {
        let work = job.work;
        job.work = Work::Future(Box::pin(async move {
            drop(work);
            panic!("attempt job failed at {fault:?}")
        }));
    }
    job
}
