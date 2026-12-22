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

//! The same owned internal stage across actual Relay/consumer work and its Join.
//! Finite protocol peer; no Worker execution, Backend M5 or extra Root is claimed.
//! The existing Statistics/CountOnly description exercises the common P1 owner;
//! Read/Client/Scalar carrier and class assertions remain separate QA tests.
use crate::control_runtime::installed_subscription_tests::drive_until;
use crate::fixtures::recipe::{
    ActualLogicalCase, OriginalRecipeContext, OriginalRecipeOperands,
    PreparedOriginalRecipeProcess, ReadCloseGate, RecipeRoot, count_description,
    install_writer_recipe, prepare_original_recipe_process_with_budgets,
};
use crate::query_execution::internal_consumer::attempt_handoff::{
    AttemptHandoffClaimPort, attempt_handoff_mailbox,
};
use crate::rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback};
use novarocks_coordination_types::ExecutionFailureSite;
use novarocks_execution_types::{
    SafeDetail,
    failure::{FailureClass, FailureFact, FailureReason},
};
use novarocks_query::{
    admitted_query_context::QueryResultCapacityBinding,
    api::{
        ComputationReadyToken, ExecutionOutputObligation, InternalComputationConsumer,
        InternalConsumerActivation, InternalConsumerFuture, InternalResultDelivery,
        QueryExecutionError, StatementBackendHealthFailure,
    },
    execution_error::ExecutionFailureInput,
};
use novarocks_workload_control::{
    RootWork, WorkClass, WorkOwner, WorkRequest, WorkRetirementObserver,
};
use std::{
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

const BYTES: usize = 8 * 1024 * 1024;
#[derive(Debug, Default)]
struct CountSignals {
    accepted: AtomicBool,
    frame_dropped: AtomicBool,
    ready: Mutex<Option<ComputationReadyToken>>,
    plan: Mutex<Option<novarocks_query::api::PlanSeal>>,
    returned: Mutex<Option<Result<(), QueryExecutionError>>>,
    release: tokio::sync::Notify,
}
struct ConsumerFrame(Arc<CountSignals>);
impl Drop for ConsumerFrame {
    fn drop(&mut self) {
        self.0.frame_dropped.store(true, Ordering::SeqCst);
    }
}
#[derive(Debug)]
struct HeldCountConsumer {
    signals: Arc<CountSignals>,
    domain_error: Option<QueryExecutionError>,
}
impl InternalComputationConsumer for HeldCountConsumer {
    fn begin_local_close(&self) {}
    fn poll_local_closed(
        &self,
        _: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        // This same original CountOnly consumer issues no local CPU jobs.
        Poll::Ready(Ok(()))
    }
    fn consume(&self, original: InternalConsumerActivation) -> InternalConsumerFuture {
        let signals = self.signals.clone();
        let error = self.domain_error.clone();
        Box::pin(async move {
            let _frame = ConsumerFrame(signals.clone());
            let (mut stream, source) = original.into_parts();
            let InternalResultDelivery::End(end) = stream.next().await?.expect("actual Root End")
            else {
                panic!("CountOnly cannot deliver a data segment");
            };
            let decoded = end.complete().await?;
            let activation = source.activation();
            assert!(
                signals
                    .plan
                    .lock()
                    .unwrap()
                    .replace(source.plan())
                    .is_none()
            );
            let accepted = source.accept(decoded).await?;
            assert_eq!(accepted.activation(), activation);
            assert!(signals.ready.lock().unwrap().replace(accepted).is_none());
            signals.accepted.store(true, Ordering::SeqCst);
            signals.release.notified().await;
            let result = error.map_or(Ok(()), Err);
            assert!(
                signals
                    .returned
                    .lock()
                    .unwrap()
                    .replace(result.clone())
                    .is_none()
            );
            result
        })
    }
}
struct ReleaseConsumer(Arc<CountSignals>);
impl Drop for ReleaseConsumer {
    fn drop(&mut self) {
        self.0.release.notify_one();
    }
}
// The process, recipe, consumer and Backend work remain separate original owners.
#[derive(Default)]
struct P1Custody {
    root: Option<RootWork>,
    first_stage: Option<WorkOwner>,
    first_retired: Option<WorkRetirementObserver>,
}
#[derive(Default)]
struct CaseState {
    custody: P1Custody,
    binding: Option<QueryResultCapacityBinding>,
    logical: Option<ActualLogicalCase>,
    claims: Option<AttemptHandoffClaimPort>,
    next_stage: Option<WorkOwner>,
    receiving: Option<ExecutionOutputObligation>,
}
struct OriginalRun {
    data: CoordinatorDataRuntime,
    peer: Option<Loopback>,
    bootstrap: Option<PreparedOriginalRecipeProcess>,
    state: CaseState,
}
struct Retained(Option<Box<OriginalRun>>);
impl Drop for Retained {
    fn drop(&mut self) {
        if let Some(original) = self.0.take() {
            static UNKNOWN: OnceLock<Mutex<Vec<Box<dyn std::any::Any + Send>>>> = OnceLock::new();
            UNKNOWN
                .get_or_init(Default::default)
                .lock()
                .unwrap()
                .push(original);
        }
    }
}
fn start_originals(run: &mut OriginalRun, streamed: bool) {
    let bootstrap = run.bootstrap.as_mut().unwrap();
    let c = &mut run.state;
    c.custody.root = Some(
        bootstrap
            .workload
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap(),
    );
    let scope = c.custody.root.as_ref().unwrap().owner.scope();
    let stage = scope.child_inherited().unwrap();
    c.custody.first_retired = Some(stage.retirement_observer().unwrap());
    c.binding = Some(if streamed {
        let window =
            novarocks_workload_control::ResultWindowAlias::from_root_scope(&scope).unwrap();
        QueryResultCapacityBinding::streamed(&scope, &stage, &window).unwrap()
    } else {
        QueryResultCapacityBinding::from_internal_computation(&scope, &stage).unwrap()
    });
    c.custody.first_stage = Some(stage);
}
fn original_domain_error() -> QueryExecutionError {
    // Preserve the original supervisor fixture's typed fact/site/detail.
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        FailureFact::new(
            FailureClass::Unexpected,
            FailureReason::new(std::num::NonZeroU16::MAX, std::num::NonZeroU16::MIN),
        ),
        SafeDetail::truncating("ordinary fixture domain error after accepted Ready"),
        ExecutionFailureSite::Coordinator,
    ))
}
async fn run(domain_error: bool, streamed: bool) {
    // Establish stable custody immediately after DataRuntime returns, then
    // put each returned original in that SAME guard before the next step.
    let mut retained = Retained(Some(Box::new(OriginalRun {
        data: CoordinatorDataRuntime::new(tokio::runtime::Handle::current()),
        peer: None,
        bootstrap: None,
        state: CaseState::default(),
    })));
    retained.0.as_mut().unwrap().peer = Some(Loopback::start().await);
    {
        let run = retained.0.as_mut().unwrap();
        let descriptor = run
            .peer
            .as_ref()
            .unwrap()
            .descriptor(novarocks_cluster_types::testkit::worker_process_id());
        run.bootstrap = Some(prepare_original_recipe_process_with_budgets(
            &run.data,
            descriptor,
            novarocks_control_runtime::history::HistoryCapture::new(65_536),
            None,
            Duration::from_secs(1),
            Duration::from_secs(10),
        ));
        start_originals(run, streamed);
    }
    let OriginalRun {
        data,
        peer,
        bootstrap,
        state: c,
    } = retained.0.as_mut().unwrap().as_mut();
    let bootstrap = bootstrap.as_mut().unwrap();
    let scope = c.custody.root.as_ref().unwrap().owner.scope();
    let binding = c.binding.as_ref().unwrap();
    let tail = binding.try_clone().unwrap();
    let held_activity = streamed.then(|| tail.begin_result_activity().unwrap());
    let signals = Arc::new(CountSignals::default());
    let _release_consumer = ReleaseConsumer(signals.clone());
    let original_error = domain_error.then(original_domain_error);
    let consumer: Arc<dyn InternalComputationConsumer> = Arc::new(HeldCountConsumer {
        signals: signals.clone(),
        domain_error: original_error.clone(),
    });
    let (offers, claims) = attempt_handoff_mailbox();
    c.claims = Some(claims);
    let (description, plan) = count_description();
    let process = Arc::new(crate::coordination::install::Process {
        coordination: novarocks_coordination_runtime::CoordinationExecutor::for_test(
            tokio::runtime::Handle::current(),
        ),
        reaper: bootstrap.process.reclaimer.clone(),
        clock: bootstrap.clock.clone(),
        running: Default::default(),
    });
    let (logical, ()) = install_writer_recipe(
        OriginalRecipeContext {
            fixture: &mut bootstrap.fixture,
            process: &bootstrap.process,
            data,
            clock: &bootstrap.clock,
            handle: bootstrap.handle.clone(),
            descriptor: bootstrap.descriptor.clone(),
            client: bootstrap.client.clone(),
        },
        OriginalRecipeOperands {
            owner: c.custody.first_stage.take().unwrap(),
            binding: binding.clone(),
            description,
            plan,
            root: RecipeRoot::EmptyCountOnly,
            consumer,
            offers,
            output: (),
        },
        &process,
        None,
        false,
    );
    // Shared installation transferred the SAME first owner through its own
    // original contract; stabilize returned pieces before any new assertion.
    c.logical = Some(logical);
    let gate = Arc::new(ReadCloseGate::default());
    let _release_read = gate.release_guard();
    *c.logical
        .as_ref()
        .unwrap()
        .probe
        .read_close_gate
        .lock()
        .unwrap() = Some(gate.clone());
    let logical = c.logical.as_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(5), logical.probe.wait_activated())
        .await
        .expect("writer prepared original attempt");
    let installed = logical.binding.writer_binding().unwrap().slot.clone();
    let root = logical.probe.root.lock().unwrap().unwrap();
    let activation = logical.probe.activation.lock().unwrap().unwrap();
    peer.as_ref()
        .unwrap()
        .enable_single_root_lifecycle(root, novarocks_result_types::RootOutputKind::CountOnly);
    logical.probe.release_activation();
    // Poll only a borrow of the same original response future. On a failed
    // wait it stays in the WholeRun guard; diagnostics do not cancel it.
    let ready_result = {
        let ready = c.logical.as_mut().unwrap().ready.as_mut().unwrap();
        drive_until(
            &bootstrap.process,
            ready.as_mut(),
            Instant::now() + Duration::from_secs(5),
        )
        .await
    };
    if ready_result.is_none() {
        let logical = c.logical.as_ref().unwrap();
        eprintln!(
            "original Ready wait expired: consumer_plan={:?}, consumer_ready={:?}, consumer_accepted={}, consumer_frame_dropped={}, consumer_returned={:?}, peer_root_progress={:?}, peer_first_reply_waiting={}, read_close_entered={}, read_close_calls={}, actual_ap_exit={}, positions={:?}, original_failure={}",
            *signals.plan.lock().unwrap(),
            *signals.ready.lock().unwrap(),
            signals.accepted.load(Ordering::SeqCst),
            signals.frame_dropped.load(Ordering::SeqCst),
            *signals.returned.lock().unwrap(),
            peer.as_ref().unwrap().single_root_result_progress(),
            peer.as_ref().unwrap().single_root_first_reply_waiting(),
            gate.entered(),
            gate.calls(),
            futures::poll!(Box::pin(installed.exit.wait())).is_ready(),
            scope
                .result_capacity()
                .map(|capacity| capacity.snapshot().held_positions),
            logical.binding.original_failure_for_fixture(),
        );
    }
    c.receiving = Some(ready_result.unwrap().unwrap());
    drop(c.logical.as_mut().unwrap().ready.take());
    assert!(
        c.receiving.as_mut().unwrap().take_output().is_none(),
        "CountOnly has no Rows output"
    );
    // Baseline observes the SAME consumer's completed accept before proposing
    // the next Root domain stage; publication of Ready does not poll that F.
    let accepted_observed = drive_until(
        &bootstrap.process,
        async {
            while !signals.accepted.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        },
        Instant::now() + Duration::from_secs(5),
    )
    .await;
    assert!(
        accepted_observed.is_some(),
        "the original consumer must observe its accepted Ready"
    );
    let token = *c.receiving.as_ref().unwrap().ready_token().unwrap();
    assert_eq!(token.activation(), activation);
    assert_eq!(token.root(), root);
    assert_eq!(*signals.plan.lock().unwrap(), Some(plan));
    assert_eq!(token.end().output_rows, 0);
    assert_eq!(*signals.ready.lock().unwrap(), Some(token));
    assert!(signals.accepted.load(Ordering::SeqCst));
    assert!(
        !signals.frame_dropped.load(Ordering::SeqCst),
        "Ready cannot retire the actual original consumer F"
    );
    // A second computation may start while the first consumer still owns
    // its accepted result and its real exit is pending.
    assert!(!signals.frame_dropped.load(Ordering::SeqCst));
    c.next_stage = Some(scope.child_inherited().unwrap());
    let next = QueryResultCapacityBinding::from_internal_computation(
        &scope,
        c.next_stage.as_ref().unwrap(),
    )
    .unwrap();
    let next_activity = next.begin_result_activity().unwrap();
    if streamed {
        drive_until(
            &bootstrap.process,
            async {
                while let Ok(lease) = tail.begin_result_activity() {
                    drop(lease);
                    tokio::task::yield_now().await;
                }
            },
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("the original relay sealed its producer");
        assert!(!signals.frame_dropped.load(Ordering::SeqCst));
    }
    signals.release.notify_one();
    drive_until(
        &bootstrap.process,
        async {
            while !signals.frame_dropped.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        },
        Instant::now() + Duration::from_secs(5),
    )
    .await
    .expect("the first computation exits independently");
    assert!(signals.frame_dropped.load(Ordering::SeqCst));
    assert_eq!(
        *signals.returned.lock().unwrap(),
        Some(original_error.clone().map_or(Ok(()), Err))
    );
    let entered = drive_until(
        &bootstrap.process,
        async {
            while !gate.entered() {
                tokio::task::yield_now().await;
            }
        },
        Instant::now() + Duration::from_secs(5),
    )
    .await;
    assert!(entered.is_some());
    assert_eq!(gate.calls(), 1);
    assert!(!futures::poll!(Box::pin(installed.exit.wait())).is_ready());
    let logical = c.logical.as_mut().unwrap();
    assert!(
        futures::poll!(std::future::poll_fn(|cx| logical
            .exit
            .as_mut()
            .unwrap()
            .poll_exit(cx)))
        .is_pending(),
        "actual Cleanup remains independently held after SAME internal stage progressed"
    );
    assert_eq!(
        c.receiving.as_ref().unwrap().ready_token(),
        Some(&token),
        "late ordinary domain verdict cannot rewrite accepted Ready"
    );
    drop(
        tail.try_window_alias()
            .unwrap()
            .track_payload_bytes(u64::try_from(BYTES).unwrap())
            .unwrap(),
    );
    gate.release();
    if streamed {
        assert!(
            futures::poll!(std::future::poll_fn(|cx| c
                .logical
                .as_mut()
                .unwrap()
                .exit
                .as_mut()
                .unwrap()
                .poll_exit(cx)))
            .is_pending()
        );
    }
    drop(held_activity);
    drop(c.receiving.take());
    let mut exit = c.logical.as_mut().unwrap().exit.take().unwrap();
    let actual = drive_until(
        &bootstrap.process,
        std::future::poll_fn(|cx| exit.poll_exit(cx)),
        Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(
        actual.is_ok(),
        "ordinary domain refusal is not unproven physical exit"
    );
    assert!(futures::poll!(Box::pin(installed.exit.wait())).is_ready());
    drop((actual, exit, installed, tail));
    assert!(process.running.remaining().is_empty());
    drop((c.logical.take(), c.claims.take(), c.binding.take()));
    let shutdown = drive_until(
        &bootstrap.process,
        bootstrap
            .supervisor
            .shutdown_until(Instant::now() + Duration::from_secs(5)),
        Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(shutdown.is_ok());
    bootstrap
        .process
        .close_original_host_registration_for_fixture();
    bootstrap.fixture.finish().await;
    let cleanup_deadline = Instant::now() + Duration::from_secs(5);
    drop((next_activity, next));
    c.next_stage.take().unwrap().complete();
    // Actual exit can be visible before the first stage's final backing reset.
    // Observe that exact reset while the original payload and Root stay held.
    let first_retired = c.custody.first_retired.as_ref().unwrap();
    drive_until(
        &bootstrap.process,
        std::future::poll_fn(|_| {
            if first_retired.is_reclaimed().unwrap() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }),
        cleanup_deadline,
    )
    .await
    .expect("the original first stage must be reclaimed before payload and Root release");
    let root = c.custody.root.take().unwrap();
    root.business.release();
    root.owner.complete();
    tokio::time::timeout_at(cleanup_deadline.into(), scope.wait_released())
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    data.drain_original_apply_until(deadline).await.unwrap();
    data.drain_rpc_outgoing_until(deadline).await.unwrap();
    assert!(peer.as_mut().unwrap().settle().await);
    assert!(bootstrap.process.original_registries_empty_for_fixture());
    drop(scope);
    let OriginalRun { bootstrap, .. } = *retained.0.take().unwrap();
    let PreparedOriginalRecipeProcess { workload, .. } = bootstrap.unwrap();
    workload.close_admission();
    if let Err(failure) = workload.shutdown() {
        let (error, same_owner) = failure.into_parts();
        // Every original child/source above has actual exit; retain only the
        // unresolved original Control on a failed final disposition.
        static FINAL_UNKNOWN: OnceLock<Mutex<Vec<novarocks_workload_control::WorkloadControl>>> =
            OnceLock::new();
        FINAL_UNKNOWN
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .push(same_owner);
        panic!("the same original P1 Control did not drain: {error:?}");
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn count_only_ready_allows_another_stage_before_consumer_and_pump_exit() {
    run(false, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn count_only_late_domain_error_releases_only_the_exited_consumer() {
    run(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn streamed_producer_waits_for_the_last_consumer_activity_after_ready() {
    run(false, true).await;
}
