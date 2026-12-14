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

//! The production launcher, original RPC failure, cancellation and actual source exit.
//! Finite RPC peers supply explicit external facts, not BE execution/M5.
#[path = "production_profile/authorized_establish.rs"]
mod authorized_establish;
#[path = "production_profile/distributed.rs"]
mod distributed;
use super::*;
use crate::fixtures::recipe::{
    OriginalRecipeProcessPolicy, PreparedOriginalRecipeProcess, ReadCloseGate,
    prepare_original_recipe_process_with_policy,
};
use crate::query::statement_computation::StatementStageAdmission;
use crate::query_execution::{
    backend_execution_adapter::{
        CoordinatorBackendLogicalExecutionLauncher, CoordinatorBackendLogicalExecutionRuntime,
        original_install_fixture::OriginalInstallProbe,
    },
    contract::ResolvedQueryOptions,
    lifecycle_diagnostics::CoordinatorLifecycleDiagnostics,
    logical_execution::{
        ComputationDiagnostics, LogicalExecutionLauncher, OriginalComputationStart,
        PreparedLogicalComputation,
    },
    maintenance::io_admission::MetadataIoAdmission,
};
use crate::rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::{AttemptFailureClass, MonotonicClock};
use novarocks_execution_types::QueryProcessNamespace;
use novarocks_execution_types::failure::FailureProjection;
use novarocks_execution_types::{
    AdmissionEpochCapability, CatalogManagementMode, CatalogManifest, CatalogManifestCommitment,
    CatalogManifestProgress, CatalogManifestReader, RuntimeEndpoint, WorkerProcessDescriptor,
    failure::FailureEvidence,
};
use novarocks_query::{
    admitted_query_context::QueryResultCapacityBinding,
    api::{
        LiveWorkerTarget, WorkerProcessObservation, WorkerProcessObservationPort,
        WorkerTopologyError, WorkerTopologyPort, WorkerTopologySnapshot,
        WorkerTopologyValidationError,
    },
    coordination::{LogicalExecutionRowsConfig, LogicalExecutionSupervisorConfig},
    execution_error::{ExecutionFailureSite, QueryFailureReason},
};
use novarocks_workload_control::{ResultCapacityConfig, RootWork, WorkClass, WorkRequest};
use std::{
    num::{NonZeroU32, NonZeroUsize},
    sync::OnceLock,
    task::{Context, Waker},
};

/// Actual independent peer processes remain Current at their frozen endpoints.
/// Future eligibility moves to B without claiming that A exited or was replaced.
struct OriginalPeers {
    descriptors: Vec<WorkerProcessDescriptor>,
    catalog_manifest: CatalogManifest,
    snapshot: Mutex<WorkerTopologySnapshot>,
    changes: tokio::sync::watch::Sender<u64>,
    process_changes: tokio::sync::watch::Sender<u64>,
}
impl OriginalPeers {
    fn new(
        distributed: bool,
        descriptors: Vec<WorkerProcessDescriptor>,
        catalog_manifest: CatalogManifest,
    ) -> Arc<Self> {
        let (changes, _) = tokio::sync::watch::channel(1);
        let (process_changes, _) = tokio::sync::watch::channel(0);
        let snapshot = Self::snapshot_for(
            1,
            if distributed {
                &descriptors
            } else {
                &descriptors[..1]
            },
            &catalog_manifest,
        );
        Arc::new(Self {
            descriptors,
            catalog_manifest,
            snapshot: Mutex::new(snapshot),
            changes,
            process_changes,
        })
    }
    fn snapshot_for(
        revision: u64,
        descriptors: &[WorkerProcessDescriptor],
        catalog_manifest: &CatalogManifest,
    ) -> WorkerTopologySnapshot {
        WorkerTopologySnapshot::try_new(
            revision,
            descriptors
                .iter()
                .enumerate()
                .map(|(index, descriptor)| {
                    let process = descriptor.process_id();
                    let page = catalog_manifest.page(process, 0, 4096).unwrap();
                    let CatalogManifestProgress::Verified(verified) =
                        CatalogManifestReader::new(process, catalog_manifest.root())
                            .accept_page(page)
                            .unwrap()
                    else {
                        panic!("the empty role manifest fits in its first page");
                    };
                    LiveWorkerTarget::new(
                        index,
                        descriptor.clone(),
                        AdmissionEpochCapability::try_from_bytes([0x61; 16]).unwrap(),
                    )
                    .with_catalog_manifest(Arc::new(verified))
                    .unwrap()
                })
                .collect(),
        )
        .unwrap()
        .with_catalog_management_mode(CatalogManagementMode::Static)
        .unwrap()
    }
    fn admit_only_other_peer(&self) {
        *self.snapshot.lock().unwrap() =
            Self::snapshot_for(2, &self.descriptors[1..], &self.catalog_manifest);
        self.changes.send_replace(2);
    }
}
impl WorkerTopologyPort for OriginalPeers {
    fn snapshot(&self) -> Result<WorkerTopologySnapshot, WorkerTopologyError> {
        Ok(self.snapshot.lock().unwrap().clone())
    }
    fn subscribe_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changes.subscribe()
    }
    fn validate_snapshot(
        &self,
        expected: &WorkerTopologySnapshot,
    ) -> Result<(), WorkerTopologyValidationError> {
        let current = self.snapshot.lock().unwrap();
        if expected.places_the_same_work_as(&current) {
            Ok(())
        } else {
            Err(WorkerTopologyValidationError::RevisionChanged {
                captured_revision: expected.revision(),
                current_revision: current.revision(),
            })
        }
    }
    fn wait_for_eligible_after(
        &self,
        revision: u64,
        deadline: std::time::Instant,
    ) -> Result<WorkerTopologySnapshot, WorkerTopologyError> {
        let current = self.snapshot.lock().unwrap();
        if current.revision() > revision
            && !current.targets().is_empty()
            && std::time::Instant::now() < deadline
        {
            Ok(current.clone())
        } else {
            Err(WorkerTopologyError::Unavailable {
                message: "the explicit peer topology has no newer eligible cut".into(),
            })
        }
    }
    fn record_successful_stage(&self, _: usize, _: usize) {}
}
impl WorkerProcessObservationPort for OriginalPeers {
    fn subscribe_process_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.process_changes.subscribe()
    }
    fn observe_process_at_endpoint(
        &self,
        process: WorkerProcessId,
        endpoint: &RuntimeEndpoint,
    ) -> Result<WorkerProcessObservation, WorkerTopologyError> {
        let original = self
            .descriptors
            .iter()
            .find(|descriptor| descriptor.process_id() == process)
            .ok_or_else(|| WorkerTopologyError::Unavailable {
                message: "foreign finite peer process".into(),
            })?;
        if original.endpoint() != endpoint {
            return Err(WorkerTopologyError::Unavailable {
                message: "foreign finite peer endpoint".into(),
            });
        }
        Ok(WorkerProcessObservation::Current)
    }
}

struct OriginalProfileRun {
    bootstrap: PreparedOriginalRecipeProcess,
    data: CoordinatorDataRuntime,
    peers: Vec<Loopback>,
    root: Option<RootWork>,
    metadata: Option<Arc<MetadataIoAdmission>>,
    stage: Option<StatementStageAdmission>,
    binding: Option<QueryResultCapacityBinding>,
    prepared: Option<PreparedLogicalComputation>,
    start: OriginalComputationStart,
    output: Option<crate::query_execution::internal_consumer::profile::ProfileComputationOutput>,
    receiving: Option<novarocks_query::api::ExecutionOutputObligation>,
    ready: Option<ReadyProfileComputation>,
    held_establish: Option<Arc<crate::task_execution::host::transport::OriginalSendHandoff>>,
    captured_history: Option<crate::fixtures::history::CapturedHistory>,
}
struct RetainOriginalProfile(Option<Box<OriginalProfileRun>>);
impl Drop for RetainOriginalProfile {
    fn drop(&mut self) {
        if let Some(original) = self.0.take() {
            // Assertion unwind preserves SAME unresolved originals, without
            // asynchronous cleanup, forgotten owners or any claimed exit.
            #[allow(
                clippy::vec_box,
                reason = "Retain the same allocated whole-run owner after unproven teardown"
            )]
            static UNKNOWN: OnceLock<Mutex<Vec<Box<OriginalProfileRun>>>> = OnceLock::new();
            UNKNOWN
                .get_or_init(Default::default)
                .lock()
                .unwrap()
                .push(original);
        }
    }
}
async fn drive<F: Future>(
    phase: &'static str,
    probe: Option<&OriginalInstallProbe>,
    originals: Option<(&OriginalComputationStart, &[Loopback])>,
    original: &mut PreparedOriginalRecipeProcess,
    metadata: &Arc<MetadataIoAdmission>,
    advance_indexed_clock: bool,
    future: F,
) -> F::Output {
    let mut future = Box::pin(future);
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            crate::query_execution::backend_execution_adapter::source_cohort::tests::drive(
                &mut original.joint,
            );
            metadata
                .poll_actual_progress_continuing(&mut Context::from_waker(Waker::noop()))
                .unwrap();
            if let Poll::Ready(value) = futures::poll!(future.as_mut()) {
                return value;
            }
            let actual = original
                .fixture
                .progress(
                    crate::fixtures::ProgressSelection::All,
                    crate::fixtures::ProgressBudget::default(),
                )
                .await;
            if advance_indexed_clock
                && actual.actors == 0
                && actual.hosts == 0
                && let Some(next) = original.fixture.runtime().next_deadline()
                && std::time::Duration::from_nanos(next.0) > original.clock.now().since_origin()
            {
                original.clock.advance(Duration::from_nanos(
                    next.0 - u64::try_from(original.clock.now().since_origin().as_nanos()).unwrap(),
                ));
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    if result.is_err() {
        eprintln!(
            "original production Profile recovery wait expired: phase={phase}, clock={:?}, indexed_deadline={:?}, advance_indexed_clock={}, unresolved_work={:?}, ledger_empty={}",
            original.clock.now(),
            original.fixture.runtime().next_deadline(),
            advance_indexed_clock,
            original.fixture.ledger().unresolved_work(),
            original.fixture.ledger().is_empty(),
        );
        eprintln!(
            "original production Profile preparation owners: phase={phase}, metadata_failure={:?}, metadata_cleanup={:?}, metadata_health_failed={}, supervisor_exited={}, process_failure={}, process_registries_empty={}, actual_workload={:?}, runtime_observation={:?}",
            metadata.failure(),
            metadata.cleanup_failure(),
            metadata.health_failure().is_some(),
            original.supervisor.service_has_exited(),
            original.supervisor.process_failure().is_some(),
            original.process.original_registries_empty_for_fixture(),
            original.workload.snapshot(),
            original.fixture.runtime().observation_snapshot(),
        );
        if let Some((start, peers)) = originals {
            // Borrow the original exit view only. Do not poll/take/drop Ready,
            // advance preparation, clone a raw cause, or manufacture a receipt.
            let actual = start.exit.as_ref().and_then(|observer| {
                observer.view().map(|view| {
                    let preparation = view
                        .backend_preparation_failure()
                        .and_then(|raw| {
                            raw.downcast_ref::<novarocks_coordination_types::ExecutionFailure>()
                        })
                        .map(|failure| format!("{failure:?}"));
                    (
                        view.actor_phase(),
                        view.role_ended(),
                        view.role_failed(),
                        format!("{:?}", view.runtime_actor_result()),
                        view.backend_preparation_failure().is_some(),
                        preparation,
                        view.backend_dormant_failed(),
                        view.backend_preparation_exited(),
                        view.backend_action_started(),
                        view.pending_backend_returns(),
                        view.backend_closure_observed(),
                        view.backend_return_disposition(),
                    )
                })
            });
            eprintln!(
                "original production Profile fixed start: reservation={}, request={}, input={}, ready={}, exit={}, original_exit={actual:?}",
                start.reservation.is_some(),
                start.request.is_some(),
                start.input.is_some(),
                start.ready.is_some(),
                start.exit.is_some(),
            );
            assert_eq!(peers.len(), 2);
        }
        if let Some(probe) = probe {
            for ordinal in 0..2 {
                if let Some(row) = probe.row(ordinal) {
                    eprintln!(
                        "original production Profile installed row: ordinal={ordinal}, activation={:?}, root={:?}, tasks={:?}, participations={:?}, actual_exit={}, original_read_failure={:?}, admissions={:?}, closed={:?}",
                        row.activation,
                        row.root,
                        row.tasks,
                        row.participations,
                        row.actual_exit_observed(),
                        row.read_observation.failure(),
                        row.admissions,
                        row.closed,
                    );
                    // This identity comes from the SAME successful AP install,
                    // never from actor numbering or the requested activation.
                    if let Some(actor) = row.actual_actor() {
                        let runtime = original.fixture.runtime();
                        eprintln!(
                            "original production Profile actual AP: ordinal={ordinal}, actor={actor:?}, snapshot={:?}",
                            runtime.snapshot(actor),
                        );
                        if let Ok(inputs) = runtime.input_inventory(actor, None, 8) {
                            let standing = runtime.standing_input_inventory(actor, None, 32);
                            for input in inputs {
                                eprintln!(
                                    "original production Profile actual AP input: actor={actor:?}, input={input:?}, preflight={:?}, header_authors={:?}, matching_standing={:?}",
                                    runtime.input_retirement_status(actor, input.input),
                                    runtime.input_header_authors(actor, input.input, 8),
                                    standing.as_ref().ok().and_then(|rows| rows.iter().find(
                                        |row| {
                                            Some(row.standing_input_id) == input.standing_input_id
                                        }
                                    )),
                                );
                            }
                        }
                        if let Ok(batches) = runtime.committed_batches(actor, None, 8) {
                            for (ordinal, input) in batches {
                                eprintln!(
                                    "original production Profile actual AP effects: actor={actor:?}, batch={ordinal:?}, input={input:?}, effects={:?}",
                                    runtime.effect_inventory(actor, input, None, 16),
                                );
                            }
                        }
                    }
                } else {
                    eprintln!(
                        "original production Profile installed row: ordinal={ordinal}, not_captured=true"
                    );
                }
            }
            eprintln!(
                "original production Profile actual isolation finishes: {:?}",
                probe.isolation_finished(),
            );
            for qualification in probe.qualifications() {
                eprintln!(
                    "original production Profile qualification: identity={:?}, operation={:?}, failed={:?}, replacement={:?}, issued_at={:?}, expiry={:?}",
                    qualification.identity,
                    qualification.operation,
                    qualification.failed,
                    qualification.replacement,
                    qualification.issued_at,
                    qualification.conservative_expiry,
                );
            }
            if let Some(candidate) = probe.candidate(0) {
                eprintln!(
                    "original production Profile candidate: execution={:?}, root={:?}, tasks={:?}, participations={:?}",
                    candidate.execution, candidate.root, candidate.tasks, candidate.participations,
                );
            }
        }
    }
    result.unwrap_or_else(|_| panic!("Profile component watchdog: same production Profile Source"))
}
fn configure_original_peer(peer: &Loopback, root: TaskIdentity, tasks: &[TaskIdentity]) {
    peer.enable_single_root_lifecycle(root, novarocks_result_types::RootOutputKind::CountOnly);
    assert!(!tasks.is_empty());
    peer.enable_original_task_roster(tasks).unwrap();
    for &task in tasks {
        peer.enable_original_final_task_info(task, Vec::new(), false)
            .unwrap();
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Scenario {
    Cancel,
    Disconnect,
    Distributed,
}
async fn run_original(scenario: Scenario) {
    let distributed = scenario == Scenario::Distributed;
    let cancel_after_handoff = scenario == Scenario::Cancel;
    const QUERY_MAX_RUN_TIME_MS: u64 = 60_000;

    let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let first_peer = if distributed {
        Loopback::start().await
    } else {
        Loopback::start_with_original_root_connection_control().await
    };
    let next_peer = Loopback::start().await;
    let peers = vec![first_peer, next_peer];
    let catalog_manifest = CatalogManifest::try_from_handles([]).unwrap();
    let commitment =
        CatalogManifestCommitment::new(CatalogManagementMode::Static, catalog_manifest.root());
    let descriptors = peers
        .iter()
        .map(|peer| {
            peer.bounded_root_descriptor(novarocks_cluster_types::testkit::worker_process_id())
                .with_catalog_manifest(commitment)
                .unwrap()
        })
        .collect::<Vec<_>>();
    let topology = OriginalPeers::new(distributed, descriptors.clone(), catalog_manifest);
    let config = LogicalExecutionSupervisorConfig::new(
        NonZeroUsize::MIN,
        NonZeroUsize::MIN,
        LogicalExecutionRowsConfig::new(
            NonZeroUsize::MIN,
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(30),
        ),
    )
    .with_diagnostic_timeout(Duration::from_secs(1))
    .with_remote_cleanup_timeout(Duration::from_secs(5));
    let bootstrap = prepare_original_recipe_process_with_policy(
        &data,
        descriptors[0].clone(),
        novarocks_control_runtime::history::HistoryCapture::new(65_536),
        ResultCapacityConfig::V1,
        None,
        OriginalRecipeProcessPolicy {
            supervisor: config,
            namespace: QueryProcessNamespace::new(712),
            observation_budget: None,
            process_observation: topology.clone(),
        },
    );
    let mut retained = RetainOriginalProfile(Some(Box::new(OriginalProfileRun {
        bootstrap,
        data,
        peers,
        root: None,
        metadata: None,
        stage: None,
        binding: None,
        prepared: None,
        start: OriginalComputationStart::default(),
        output: None,
        receiving: None,
        ready: None,
        held_establish: None,
        captured_history: None,
    })));
    let original = retained.0.as_mut().unwrap();
    original.root = Some(
        original
            .bootstrap
            .workload
            .try_begin_root(WorkRequest {
                class: WorkClass::Query,
                deadline: Some(
                    tokio::time::Instant::now() + Duration::from_millis(QUERY_MAX_RUN_TIME_MS),
                ),
            })
            .unwrap(),
    );
    let root = original.root.as_ref().unwrap();
    original.metadata =
        Some(MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap());
    let metadata = original.metadata.as_ref().unwrap().clone();
    watchdog("same positive original metadata Root", async {
        loop {
            crate::query_execution::backend_execution_adapter::source_cohort::tests::drive(
                &mut original.bootstrap.joint,
            );
            if metadata
                .poll_progress(&root.owner, &mut Context::from_waker(Waker::noop()))
                .unwrap()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let carrier = crate::query_execution::package_freeze::CompiledPackageCarrier::for_test(
        novarocks_plan_codec::physical_package_v2::PACKAGE_ADMISSION_FIXTURE,
    );
    let (description, plan, encoded) = if distributed {
        distributed::description(&carrier)
    } else {
        crate::query_execution::internal_consumer::test_fixture::internal_profile_recovery_encoded_description(
            &root.owner.scope(), &carrier, &novarocks_sql::compiler::SqlCompileControl::unbounded()).await.unwrap()
    };
    assert_eq!(
        description.kind(),
        novarocks_query::api::QueryExecutionKind::Read
    );
    assert_eq!(
        description.effect(),
        novarocks_coordination_types::ExecutionEffect::None
    );
    assert!(description.matches_plan_seal(plan));
    assert_eq!(
        description.recovery(),
        novarocks_coordination_types::RecoveryMode::NoRecovery
    );
    let novarocks_query::api::PlanSeal::Version(version) = plan;
    let template = encoded.into_attempt_template(version);
    original.stage = Some(StatementStageAdmission::new(root.owner.scope(), 0));
    let stage = original.stage.as_mut().unwrap();
    drive(
        "original metadata stage admission",
        None,
        None,
        &mut original.bootstrap,
        &metadata,
        false,
        std::future::poll_fn(|cx| stage.poll_admit(&metadata, &root.owner, cx)),
    )
    .await
    .unwrap();
    stage
        .install_internal_read_capacity_in(&metadata, &mut original.binding)
        .unwrap();
    let (consumer, offers, output) = profile_computation_consumer(&description, plan).unwrap();
    original.output = Some(output);
    let options = Arc::new(ResolvedQueryOptions::from_upstream(Some(
        novarocks_rpc_codec::lifecycle::QueryOptions::from_proto(
            novarocks_proto::novarocks::QueryOptions {
                pipeline_dop: 1,
                query_max_run_time_ms: Some(QUERY_MAX_RUN_TIME_MS),
                enable_profile: true,
                ..Default::default()
            },
        ),
    )));
    original.prepared = Some(
        PreparedLogicalComputation::new(
            description,
            template,
            options,
            consumer,
            offers,
            ComputationDiagnostics::Profile,
        )
        .unwrap(),
    );
    let probe = Arc::new(OriginalInstallProbe::default());
    let runtime = CoordinatorBackendLogicalExecutionRuntime::new(
        topology.clone(),
        topology.clone(),
        original.data.clone(),
        original.bootstrap.process.clone(),
        NonZeroUsize::MIN,
        novarocks_attempt::config::TaskUpdateRetryPolicy::default(),
        Duration::from_millis(1),
        novarocks_attempt::config::CoordinationBudgets::DEFAULT,
        Arc::new(CoordinatorLifecycleDiagnostics::default()),
        original.bootstrap.clock.clone(),
    )
    .with_original_install_probe(probe.clone());
    let launcher =
        CoordinatorBackendLogicalExecutionLauncher::new(original.bootstrap.client.clone(), runtime);
    launcher
        .start_computation_in(
            &mut original.prepared,
            original.stage.as_mut().unwrap().owner_slot(),
            original.binding.as_ref().unwrap(),
            &metadata,
            &mut original.start,
            None,
        )
        .unwrap()
        .finish()
        .unwrap();
    let first_candidate = drive(
        "same request initial candidate",
        Some(&probe),
        Some((&original.start, &original.peers)),
        &mut original.bootstrap,
        &metadata,
        false,
        async {
            loop {
                if let Some(candidate) = probe.candidate(0) {
                    break candidate;
                }
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
    assert_eq!(
        first_candidate.root.query_execution_id(),
        first_candidate.execution
    );
    if !distributed {
        assert_eq!(
            first_candidate.root.worker_process_id(),
            descriptors[0].process_id()
        );
    }
    assert!(probe.row(0).is_none());
    // This original candidate pause precedes control binding/initialization.
    // It is not the later row pause at the actual Source installation seam.
    first_candidate.release();
    let first = drive(
        "actual A Source install",
        Some(&probe),
        Some((&original.start, &original.peers)),
        &mut original.bootstrap,
        &metadata,
        false,
        async {
            loop {
                if let Some(row) = probe.row(0) {
                    break row;
                }
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
    assert_eq!(first.activation.execution(), first_candidate.execution);
    assert_eq!(first.root, first_candidate.root);
    assert_eq!(
        first
            .tasks
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>(),
        first_candidate.tasks.iter().copied().collect()
    );
    assert_eq!(first.participations, first_candidate.participations);
    if distributed {
        distributed::complete(original, &probe, &metadata, &first, &descriptors).await;
        finish_original_run(
            retained,
            &probe,
            metadata,
            launcher,
            first.actual_actor().unwrap(),
            false,
        )
        .await;
        return;
    }
    configure_original_peer(&original.peers[0], first.root, &first.tasks);
    original.peers[0].defer_single_root_first_reply().unwrap();
    original.peers[0]
        .close_original_stopped_roster_on_abort()
        .unwrap();
    let held_originals = Arc::new(ReadCloseGate::default());
    let _release_on_unwind = held_originals.release_guard();
    if cancel_after_handoff {
        assert_eq!(first.participations.len(), 1);
        first
            .hold_original_establish(first.participations[0])
            .unwrap();
    } else {
        first.hold_original_disposal(&held_originals);
    }
    first.release();
    if cancel_after_handoff {
        authorized_establish::cancel_original_authorized_handoff(
            original, &probe, &metadata, &first,
        )
        .await;
        finish_original_run(
            retained,
            &probe,
            metadata,
            launcher,
            first.actual_actor().unwrap(),
            true,
        )
        .await;
        return;
    }
    let peer = &original.peers[0];
    drive(
        "actual A Root RPC entered",
        Some(&probe),
        None,
        &mut original.bootstrap,
        &metadata,
        false,
        async {
            while !peer.single_root_first_reply_waiting() {
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
    assert_eq!(peer.single_root_result_progress(), (false, 0));
    assert!(
        futures::poll!(original.start.ready.as_mut().unwrap()).is_pending(),
        "no Root End, no original Ready"
    );
    topology.admit_only_other_peer();
    peer.disconnect_original_root_connection();
    drive(
        "actual A original BackendLost read",
        Some(&probe),
        None,
        &mut original.bootstrap,
        &metadata,
        false,
        async {
            while first.read_observation.failure().is_none() {
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
    let actual_failure = first.read_observation.failure().unwrap();
    assert_eq!(
        actual_failure.fact(),
        QueryFailureReason::BackendLost.failure_fact()
    );
    assert_eq!(
        actual_failure.fact().evidence(),
        FailureEvidence::Originating
    );
    assert_eq!(
        actual_failure.site(),
        ExecutionFailureSite::Backend {
            process: first.root.worker_process_id()
        }
    );
    assert_eq!(
        actual_failure.attempt_class(),
        AttemptFailureClass::RecoverableInfrastructure
    );
    assert!(!first.actual_exit_observed());
    assert!(probe.candidate(1).is_none());
    assert!(probe.row(1).is_none());
    held_originals.release();
    let error = drive(
        "original read failure without Profile Ready",
        Some(&probe),
        None,
        &mut original.bootstrap,
        &metadata,
        true,
        original.start.ready.take().unwrap(),
    )
    .await
    .err()
    .expect("a failed root read cannot produce Profile Ready");
    assert_eq!(error.execution_failure(), Some(&actual_failure));
    drop(original.output.take());
    let mut exit = original.start.exit.take().unwrap();
    let receipt = drive(
        "same logical actual exit receipt",
        Some(&probe),
        None,
        &mut original.bootstrap,
        &metadata,
        true,
        std::future::poll_fn(|cx| exit.poll_exit(cx)),
    )
    .await
    .unwrap();
    assert_eq!(held_originals.calls(), 1);
    assert!(first.actual_exit_observed());
    assert!(original.peers[0].single_root_abort_observed());
    assert!(original.peers[1].applied_requests().is_empty());
    assert!(probe.candidate(1).is_none() && probe.row(1).is_none());
    assert!(!receipt.view().role_failed());
    assert!(matches!(
        receipt.view().runtime_actor_result(),
        Some(novarocks_query::api::logical_runtime::LogicalExit::Completed)
    ));
    drop((receipt, exit));
    finish_original_run(
        retained,
        &probe,
        metadata,
        launcher,
        first.actual_actor().unwrap(),
        false,
    )
    .await;
}

async fn finish_original_run(
    mut retained: RetainOriginalProfile,
    probe: &Arc<OriginalInstallProbe>,
    metadata: Arc<MetadataIoAdmission>,
    launcher: CoordinatorBackendLogicalExecutionLauncher,
    actual: novarocks_control_runtime_core::identity::ActorId,
    cancelled: bool,
) {
    let original = retained.0.as_mut().unwrap();
    original.stage.as_mut().unwrap().release_capacity_alias();
    original.stage.as_mut().unwrap().retire_unlaunched();
    drop(original.stage.take());
    drop(original.binding.take());
    drop(launcher);
    let root_owner = &original.root.as_ref().unwrap().owner;
    drive(
        "original metadata quiescence",
        Some(probe),
        None,
        &mut original.bootstrap,
        &metadata,
        true,
        std::future::poll_fn(|cx| metadata.poll_quiescent(root_owner, cx)),
    )
    .await
    .unwrap();
    drop(original.metadata.take());
    drop(metadata);
    let PreparedOriginalRecipeProcess {
        fixture,
        joint,
        supervisor,
        clock,
        ..
    } = &mut original.bootstrap;
    drive_original_profile_source(
        fixture,
        joint,
        clock.as_ref(),
        true,
        supervisor.shutdown_until(std::time::Instant::now() + Duration::from_secs(5)),
    )
    .await
    .unwrap();
    original
        .bootstrap
        .process
        .close_original_host_registration_for_fixture();
    original.bootstrap.fixture.finish().await;
    let capture = original.bootstrap.fixture.history();
    let history = match original.captured_history.take() {
        Some(mut history) => {
            history.append_from(&capture, usize::MAX);
            history
        }
        None => crate::fixtures::history::CapturedHistory::drain(&capture, usize::MAX),
    };
    history
        .check_completed_runtime(
            original.bootstrap.fixture.runtime(),
            original.bootstrap.fixture.ledger(),
        )
        .unwrap();
    {
        use novarocks_control_runtime_core::history::HistoryFact;
        let child = history
            .entries()
            .iter()
            .find_map(|entry| match entry.fact {
                HistoryFact::InputConsumed { target, .. } if target.actor == actual => {
                    Some(target.scope_origin)
                }
                _ => None,
            })
            .expect("SAME actual AP actor consumed its original input");
        let parent = history
            .entries()
            .iter()
            .find_map(|entry| match entry.fact {
                HistoryFact::ScopeOpened {
                    scope,
                    parent: Some(parent),
                    ..
                } if scope == child => Some(parent.scope),
                _ => None,
            })
            .expect("SAME activation child retains its original parent link");
        history.check_child_scope_removed(child, parent).unwrap();
    }
    let root = original.root.take().unwrap();
    let scope = root.owner.scope();
    if cancelled {
        root.owner.complete_after_terminal_cancel_settled();
    } else {
        root.owner.complete();
    }
    root.business.release();
    crate::query_execution::backend_execution_adapter::source_cohort::tests::drive(
        &mut original.bootstrap.joint,
    );
    tokio::time::timeout(Duration::from_secs(5), scope.wait_released())
        .await
        .unwrap();
    original.bootstrap.workload.close_admission();
    crate::query_execution::backend_execution_adapter::source_cohort::tests::drive(
        &mut original.bootstrap.joint,
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    original
        .data
        .drain_original_apply_until(deadline)
        .await
        .unwrap();
    original
        .data
        .drain_rpc_outgoing_until(deadline)
        .await
        .unwrap();
    for peer in &mut original.peers {
        assert!(peer.settle().await);
    }
    assert!(
        original
            .bootstrap
            .process
            .original_registries_empty_for_fixture()
    );
    // All actual RPC/peer cleanup completed before consuming the SAME WC
    // owner and disarming the assertion-unwind custody guard.
    drop(scope);
    let completed = *retained.0.take().unwrap();
    if let Err(failure) = completed.bootstrap.workload.shutdown() {
        let (error, owner) = failure.into_parts();
        // All actual Source/peer joins above were observed. Preserve the
        // remaining SAME WC owner if its independent final drain refuses.
        static UNRESOLVED_WC: OnceLock<Mutex<Vec<novarocks_workload_control::WorkloadControl>>> =
            OnceLock::new();
        UNRESOLVED_WC
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .push(owner);
        panic!("same original workload shutdown failed: {error:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn profile_root_disconnect_preserves_the_original_worker_failure_without_restart() {
    run_original(Scenario::Disconnect).await;
}
