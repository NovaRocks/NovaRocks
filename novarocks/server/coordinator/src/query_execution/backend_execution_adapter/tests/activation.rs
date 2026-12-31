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

//! Exercise the actual activation job with two admitted Roots. These tests
//! need the private handoff so they can hold a dispatcher thread or stop the
//! receiver immediately before installation, independently of the writer.
use super::super::child_tests;
use super::{CancellationReason, governed_cancellation};
use novarocks_coordinator_rpc::creation_header::RpcActivationEncoding;
use novarocks_query::preparation::activation::ActivationProbe;
type ActivationWork =
    novarocks_query::preparation::activation::ActivationWork<RpcActivationEncoding>;
type ComputedActivation = novarocks_query::preparation::activation::ComputedActivation<
    novarocks_proto::novarocks::RuntimeFilterContribution,
>;

use crate::{
    fixtures::{
        recipe::HoldGate,
        splits::{FILTER, ScriptedSource, Splits, awaited_feedback, owned_source},
    },
    query_execution::{
        attempt_initialization::AttemptReady, split_assignment_round::RoundSplitAssignmentPlan,
    },
    rpc::data_runtime::CoordinatorDataRuntime,
    task_execution::{
        creation::tests::{deployment_freezes_on_this_thread, pause_next_price},
        tests::activation_manifest,
    },
};
use futures::FutureExt;
use novarocks_attempt::ids::IdSeed;
use novarocks_coordination::activation::{AttemptActivationInputs, AttemptPlanPolicy};
use novarocks_coordination::split::ScanNodeKey;
use novarocks_coordination_types::{
    AttemptActivationIdentity, AttemptCompletionPolicy, AttemptLifecyclePolicy, MonotonicInstant,
};
use novarocks_execution_types::{
    AttemptId, CatalogManagementMode, OperationEnvelope, OperationKind, OperationWaitCaps,
    QueryExecutionId, QueryId, failure::FailureProjection,
};
use novarocks_query::preparation::artifact::{ScheduleBoundDistributedQuery, TaskManifestBinding};
use novarocks_query::preparation::contract::ResolvedQueryOptions;
use novarocks_query::{
    api::AttemptActivationFailure, cpu::DispatchExecutorOwner, execution_error::QueryFailureReason,
};
use novarocks_rpc_codec::TransportBudget;
use prost::Message;
use std::{
    num::NonZeroU64,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
    thread::ThreadId,
    time::{Duration, Instant},
};
use tokio::sync::Notify;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pause {
    Published,
    Mapping,
    Graph,
    Price,
    Install,
}

pub(in crate::query_execution::backend_execution_adapter) struct Probe {
    at: Pause,
    gate: Arc<HoldGate>,
    events: Mutex<Vec<(Pause, ThreadId)>>,
    received: Notify,
    resume: Notify,
}

impl Probe {
    fn new(at: Pause) -> Arc<Self> {
        Arc::new(Self {
            at,
            gate: Arc::default(),
            events: Mutex::default(),
            received: Notify::new(),
            resume: Notify::new(),
        })
    }

    fn visit(&self, phase: Pause) {
        self.events
            .lock()
            .unwrap()
            .push((phase, std::thread::current().id()));
        if self.at == phase {
            self.gate.wait();
        }
    }
}
impl ActivationProbe for Probe {
    fn published(&self) {
        self.visit(Pause::Published);
    }

    fn mapping(&self) {
        self.visit(Pause::Mapping);
    }

    fn graph(&self) {
        self.visit(Pause::Graph);
        if self.at == Pause::Price {
            pause_next_price(self.gate.clone());
        }
    }

    fn before_install(&self) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            if self.at == Pause::Install {
                self.received.notify_one();
                self.resume.notified().await;
            }
        })
    }
}
impl Probe {
    async fn entered(&self) {
        if self.at == Pause::Install {
            self.received.notified().await;
        } else {
            while !self.gate.entered() {
                tokio::task::yield_now().await;
            }
        }
    }
}

fn work(
    query: i64,
    probe: Option<Arc<Probe>>,
) -> (ActivationWork, Arc<RuntimeFilterFeedbackState>) {
    let execution =
        QueryExecutionId::new(QueryId::new(1, query), AttemptId::new(1).unwrap()).unwrap();
    let manifest = Arc::new(activation_manifest(execution));
    // The empty deployment must replace this channel only after success.
    let feedback = awaited_feedback(
        execution,
        ScanNodeKey::new(2, 17),
        manifest.root().worker_process_id(),
    );
    let work = ActivationWork {
        query_credentials: Default::default(),
        encoding: RpcActivationEncoding,
        scheduled: ScheduleBoundDistributedQuery::protocol_fixture(&manifest),
        catalog_mode: CatalogManagementMode::Static,
        manifest,
        options: Arc::new(ResolvedQueryOptions::from_upstream(Some(
            novarocks_execution_types::query_options::QueryOptions {
                task_concurrency: Some(1),
                ..Default::default()
            },
        ))),
        identity: novarocks_connector_types::testkit::statement_operation_identity(),
        descriptors: Vec::new(),
        writer: None,
        limits: novarocks_coordinator_rpc::pricing::transport_limits(TransportBudget::DEFAULT),
        creation: &crate::task_execution::creation::CREATION,
        price_header: novarocks_coordinator_rpc::pricing::price_header,
        wait_caps: OperationWaitCaps::DEFAULT,
        query_deadline: None,
        timing: novarocks_execution_types::testkit::node_execution_timing(),
        statement_detail_nodes: None,
        probe: probe.map(|probe| probe as Arc<dyn ActivationProbe>),
    };
    (work, feedback)
}

fn original_pending(feedback: &RuntimeFilterFeedbackState) -> bool {
    feedback.initial_split_feedback_wait(ScanNodeKey::new(2, 17), [FILTER])
        == InitialSplitFeedbackWait::Pending
}

fn assert_failure(
    result: Result<(ComputedActivation, bool), AttemptActivationFailure>,
    expected: QueryFailureReason,
) {
    let failure = result.err().expect("activation must not install");
    let input = failure
        .failure()
        .unwrap()
        .error()
        .execution_failure()
        .unwrap();
    assert_eq!(input.fact(), expected.failure_fact());
}

fn check_projection(mut computed: ComputedActivation, manifest: &TaskManifestBinding) {
    let before = deployment_freezes_on_this_thread();
    let mut next = NonZeroU64::MIN;
    let projection = AttemptManifestProjection::from_prepared_manifest(
        computed
            .inputs
            .prepare_publications(computed.prices)
            .unwrap(),
        &mut computed.creation_header_preparation,
        AttemptActivationInputs {
            identity: AttemptActivationIdentity::from_parts(1, manifest.execution(), 1),
            ids: IdSeed::new(1, 100),
            initial_now: MonotonicInstant::ORIGIN,
            lifecycle: AttemptLifecyclePolicy {
                completion: AttemptCompletionPolicy::AcceptedRootSuccessSeal,
                retain_diagnostics: false,
                observe_task_summaries: false,
            },
            observe_dev_root: false,
            observe_lifecycle_diagnostics: false,
        },
        AttemptPlanPolicy {
            retry: Default::default(),
            wait_caps: OperationWaitCaps::DEFAULT,
            statement_deadline: None,
            max_error_duration: Duration::from_secs(30),
        },
        None,
        &mut next,
    )
    .unwrap();
    let graph = &projection.start.plan.graph;
    assert_eq!(graph.root, manifest.root());
    assert_eq!(graph.tasks.len(), 5);
    assert_eq!(projection.start.plan.headers.len(), 2);
    assert_eq!(next.get(), 8);
    assert_eq!(before, deployment_freezes_on_this_thread());
    use crate::task_execution::{send::tests::boot, tests::start};
    use novarocks_attempt::effect::EffectBody;
    let mut refused = start();
    refused.activation.identity = projection.start.activation.identity;
    refused.plan = projection.start.plan.clone();
    refused.plan.transport.ordinary_request_max_bytes =
        refused.plan.transport.ordinary_response_limit_field_bytes
            + graph
                .tasks
                .values()
                .map(|t| t.creation.size.request)
                .max()
                .unwrap()
            - 1;
    let step = boot(refused).1;
    assert!(step.stop_producing);
    assert!(
        !step
            .effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::SendBatch { .. }))
    );
    assert_eq!(before, deployment_freezes_on_this_thread());
    let mut admitted = start();
    admitted.activation.identity = projection.start.activation.identity;
    admitted.plan = projection.start.plan.clone();
    let step = boot(admitted).1;
    assert!(
        step.effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::SendBatch { .. }))
    );
    let mut creations = projection.creations;
    for (index, task) in graph.tasks.values().enumerate() {
        let identity = task.identity;
        assert_eq!(identity, manifest.tasks()[index].identity());
        assert_eq!(task.creation.resource.0.get(), index as u64 + 1);
        let original = creations.remove(&task.creation.resource).unwrap();
        let parts = original.seed.freeze(original.deployment_bytes).unwrap();
        let envelope = OperationEnvelope::with_default_wait(
            novarocks_execution_types::testkit::task_operation_id(),
            OperationKind::CreateTask,
        );
        let wire = novarocks_rpc_codec::operation::encode_create_task(
            envelope,
            parts.fragment().content(),
            parts.deployment(),
        );
        assert_eq!(
            task.creation.size.request,
            novarocks_rpc_codec::operation::wire_size::batch_item(wire.encoded_len()).unwrap()
        );
        let raw =
            novarocks_proto::novarocks::TaskDescriptor::decode(parts.deployment().bytes().clone())
                .unwrap();
        let descriptor = novarocks_rpc_codec::descriptor::decode_task_descriptor(
            &raw,
            novarocks_rpc_codec::FieldPath::root("deployment"),
        )
        .unwrap();
        assert_eq!(descriptor.identity(), identity);
        let topology = descriptor.topology();
        if index < 2 {
            assert!(
                topology.outbound()[0]
                    .destinations()
                    .iter()
                    .map(|slot| slot.task())
                    .eq(manifest.tasks()[2..4].iter().map(|row| row.identity()))
            );
        } else if index < 4 {
            assert!(
                topology.inbound()[0]
                    .sources()
                    .iter()
                    .map(|slot| slot.task())
                    .eq(manifest.tasks()[..2].iter().map(|row| row.identity()))
            );
        }
    }
    assert!(creations.is_empty());
    assert_eq!(deployment_freezes_on_this_thread() - before, 5);
}

async fn interrupted(at: Pause, expires: bool) {
    let mut owner = DispatchExecutorOwner::new();
    let dispatcher = owner.executor();
    let (control, _) = child_tests::fixture();
    let deadline = expires.then(|| tokio::time::Instant::now() + Duration::from_secs(30));
    let (root, _) = control.test_admit(None, deadline);
    let other = control.test_query();
    let first = root.statement.cancellation();
    let second = other.statement.cancellation();
    let probe = Probe::new(at);
    let release = probe.gate.release_guard();
    let (mut pending, feedback) = work(11, Some(probe.clone()));
    pending.query_deadline = deadline.map(tokio::time::Instant::into_std);
    let mut data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let source = ScriptedSource::new([]);
    let log = source.log();
    let execution = pending.manifest.execution();
    let plan = RoundSplitAssignmentPlan::new(
        Default::default(),
        vec![owned_source(
            execution,
            ScanNodeKey::new(2, 17),
            Box::new(source),
            Splits::new(8).encoder(),
        )],
        Duration::ZERO,
        data.connector_blocking_io().clone(),
    );
    let mut ready = AttemptReady::with_open_sources(execution, plan, feedback.clone());
    let (allowed, installed) = work(12, None);
    let manifest = allowed.manifest.clone();
    let observations = AssertUnwindSafe(async {
        let original = pending.dispatch(&dispatcher, &first, &feedback);
        tokio::pin!(original);
        tokio::select! {
            _ = probe.entered() => {},
            _ = &mut original => panic!("activation ended before {at:?}"),
        }
        assert!(original_pending(&feedback));
        let (computed, dynamic) = allowed
            .dispatch(&dispatcher, &second, &installed)
            .await
            .unwrap();
        assert!(!dynamic && !original_pending(&installed));
        check_projection(computed, &manifest);
        if expires {
            tokio::time::advance(Duration::from_secs(30)).await;
            control.expire_deadlines();
        } else {
            root.statement
                .cancel(CancellationReason::ClientDisconnected);
        }
        probe.resume.notify_one();
        let result = original.await;
        assert_failure(
            result,
            if expires {
                QueryFailureReason::DeadlineExceeded
            } else {
                QueryFailureReason::Cancelled
            },
        );
        assert!(original_pending(&feedback));
        if at != Pause::Install {
            assert!(owner.observation().snapshot().running_jobs > 0);
        }
    })
    .catch_unwind();
    let result = if expires {
        // While the dispatcher is on a real thread, prevent virtual time
        // from skipping over the deadline before our explicit advance.
        let end = Instant::now() + Duration::from_secs(60);
        tokio::pin!(observations);
        loop {
            tokio::select! {
                done = &mut observations => break Some(done),
                () = tokio::task::yield_now() => if Instant::now() >= end {break None},
            }
        }
    } else {
        tokio::time::timeout(Duration::from_secs(60), observations)
            .await
            .ok()
    };
    if expires {
        tokio::time::resume();
    }
    // The same source must close before the held worker is allowed to exit.
    let closed = ready.close_unstarted().await;
    installed.close();
    drop(release);
    owner
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    closed.unwrap();
    drop(ready);
    // The resumed runtime retains the elapsed virtual time. RPC drains use its clock.
    let end = tokio::time::Instant::now().into_std() + Duration::from_secs(5);
    data.drain_original_apply_until(end).await.unwrap();
    data.drain_original_rpc_until(end).await.unwrap();
    data.shutdown_connector_io_until(end).await.unwrap();
    assert_eq!(log.counts(), (0, 1, 1));
    drop((first, second));
    other.statement.settle();
    child_tests::finish(control, root);
    if let Err(panic) = result.expect("activation stalled") {
        std::panic::resume_unwind(panic);
    }
    let events = probe.events.lock().unwrap();
    assert!(events.iter().all(|(_, id)| *id == events[0].1));
    assert_ne!(events[0].1, std::thread::current().id());
    assert_eq!(events.len(), if at == Pause::Published { 1 } else { 3 });
    assert_eq!(owner.observation().snapshot().running_jobs, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_activation_completes_while_a_dispatch_job_is_held() {
    for at in [
        Pause::Published,
        Pause::Mapping,
        Pause::Graph,
        Pause::Price,
        Pause::Install,
    ] {
        interrupted(at, false).await;
    }
}

#[tokio::test(start_paused = true)]
async fn original_deadline_expires_during_activation() {
    interrupted(Pause::Price, true).await;
}

#[tokio::test]
async fn cancellation_before_submission_and_dispatch_refusals_preserve_the_original_failure() {
    for expected in [
        QueryFailureReason::Cancelled,
        QueryFailureReason::DispatchExecutorClosed,
        QueryFailureReason::ExecutorThreadSpawnFailed,
    ] {
        let mut owner = DispatchExecutorOwner::new();
        let dispatcher = owner.executor();
        let (control, root, cancellation) = governed_cancellation();
        let (input, feedback) = work(13, None);
        match expected {
            QueryFailureReason::Cancelled => {
                root.statement.cancel(CancellationReason::Requested);
            }
            QueryFailureReason::DispatchExecutorClosed => owner.request_shutdown_for_process_exit(),
            QueryFailureReason::ExecutorThreadSpawnFailed => dispatcher
                .submitter()
                .fail_next_thread_spawn_for_test(std::io::Error::other("dispatch unavailable")),
            _ => unreachable!(),
        }
        let result = input.dispatch(&dispatcher, &cancellation, &feedback).await;
        let counters = owner.observation().snapshot();
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
        drop(cancellation);
        child_tests::finish(control, root);
        assert_failure(result, expected);
        assert_eq!(counters.threads, 0);
        assert_eq!(
            counters.spawn_failures,
            u64::from(expected == QueryFailureReason::ExecutorThreadSpawnFailed)
        );
        assert!(original_pending(&feedback));
        feedback.close();
    }
}
use novarocks_coordination::split::supply::InitialSplitFeedbackWait;

use novarocks_query::filter::feedback::RuntimeFilterFeedbackState;

use novarocks_query::preparation::manifest_projection::AttemptManifestProjection;
