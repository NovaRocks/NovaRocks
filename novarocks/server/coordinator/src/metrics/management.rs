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

use std::collections::HashMap;
use std::sync::{Arc, Weak};

use novarocks_memory::MemoryAuthority;

use axum::extract::{Query, State};
#[cfg(novarocks_dev_controls)]
use axum::http::header;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::{Json, Router, routing::get};
use novarocks_http_access::{
    AccessLevel, CATALOG_ACTIVITY_PATH, CLUSTER_PATH, HttpAccess, MEMORY_AUTHORITY_PATH,
    WORKERS_PATH,
};

use crate::query_execution::lifecycle_diagnostics::QueryLifecycleConvergenceReader;
use crate::topology::{
    CoordinatorNodeIdentity, NodeConflict, WorkerClusterSnapshot, WorkerClusterSnapshotReader,
    WorkerTopologyRow,
};
use crate::workload_lifecycle::{
    CoordinatorCatalogServingSnapshot, CoordinatorDrainServingSnapshot, CoordinatorServingSnapshot,
    CoordinatorServingSnapshotReader, CoordinatorWorkloadServingSnapshot,
};
#[cfg(novarocks_dev_controls)]
use axum::routing::post;
use novarocks_query::serving_admission::CoordinatorServingState;

use novarocks_native_adapter::management_http::ManagementWork;

use super::CoordinatorMetricsRegistry;

#[derive(Clone)]
struct CoordinatorManagementState {
    registry: Arc<CoordinatorMetricsRegistry>,
    work: ManagementWork,
    serving_reader: Arc<dyn CoordinatorServingSnapshotReader>,
    cluster_reader: Arc<dyn WorkerClusterSnapshotReader>,
    coordinator: Arc<CoordinatorNodeIdentity>,
    memory_authority: Arc<MemoryAuthority>,
    catalog_activity: Option<Weak<dyn novarocks_catalog::CatalogApplicationPort>>,
    #[cfg(novarocks_dev_controls)]
    statement_observation: Option<Arc<crate::preparation_diagnostics::StatementObservationOwner>>,
}

/// Versioned management document composed from independent read-only owners.
/// The serving lifecycle remains FE-local; topology remains the membership
/// authority. This type only joins their already-sanitized observations.
#[derive(serde::Serialize)]
struct CoordinatorManagementSnapshot {
    schema_version: u8,
    serving_state: CoordinatorServingState,
    catalog: CoordinatorCatalogServingSnapshot,
    workload: CoordinatorWorkloadServingSnapshot,
    drain: CoordinatorDrainServingSnapshot,
    coordinator: CoordinatorIdentitySnapshot,
    cluster: ClusterManagementSnapshot,
}

#[derive(serde::Serialize)]
struct CoordinatorIdentitySnapshot {
    node_id: String,
    process_id: String,
}

#[derive(serde::Serialize)]
struct ClusterManagementSnapshot {
    node_version: String,
    topology_revision: u64,
    eligible_worker_count: usize,
    ready: bool,
}

/// Management consumes the topology owner's typed rows.
#[derive(serde::Serialize)]
struct WorkersManagementSnapshot {
    schema_version: u8,
    workers: Vec<WorkerTopologyRow>,
    conflicts: Vec<NodeConflict>,
}

async fn workers(State(state): State<CoordinatorManagementState>) -> axum::response::Response {
    state
        .work
        .clone()
        .observe(
            move || match state.cluster_reader.workers_snapshot(&state.coordinator) {
                Ok(snapshot) => Json(WorkersManagementSnapshot {
                    schema_version: 4,
                    workers: snapshot.workers,
                    conflicts: snapshot.conflicts,
                })
                .into_response(),
                Err(error) => (StatusCode::SERVICE_UNAVAILABLE, error).into_response(),
            },
        )
        .await
}

impl CoordinatorManagementSnapshot {
    fn compose(
        serving: CoordinatorServingSnapshot,
        cluster: WorkerClusterSnapshot,
        coordinator: &CoordinatorNodeIdentity,
    ) -> Self {
        let ready = serving.base_ready() && cluster.eligible_backend_count() >= 1;
        Self {
            schema_version: 5,
            serving_state: serving.serving_state,
            catalog: serving.catalog,
            workload: serving.workload,
            drain: serving.drain,
            coordinator: CoordinatorIdentitySnapshot {
                node_id: coordinator.node_id().to_owned(),
                process_id: coordinator.process_id().to_string(),
            },
            cluster: ClusterManagementSnapshot {
                node_version: cluster.node_version().as_str().to_owned(),
                topology_revision: cluster.topology_revision(),
                eligible_worker_count: cluster.eligible_backend_count(),
                ready,
            },
        }
    }
}

/// Builds the complete Coordinator management HTTP surface. report gRPC
/// must not compose any management routes.
/// The process memory authority's own facts, rendered for a reader.
///
/// The memory core carries no dependencies at all, so it cannot derive
/// `Serialize`; this projection is where its numbers meet a wire format, and
/// keeping it here is what lets the core stay neutral.
///
/// Managed responsibility and observation coverage are reported separately.
/// `capacity_bytes` is the current managed target; headroom covers declared
/// blind spots. Neither is measured RSS. Shrink preserves existing commitment
/// and the control floor, so excess is pressure rather than erased liability.
#[derive(serde::Serialize)]
struct MemoryAuthorityManagementSnapshot {
    schema_version: u8,
    /// `P`: what the whole process may use.
    process_bound_bytes: u64,
    /// Current managed target B, which can fall below existing commitment.
    capacity_bytes: u64,
    /// `H`: the part set aside for declared blind spots.
    headroom_budget_bytes: u64,
    /// `C` at the root, as the root itself maintains it.
    committed_bytes: u64,
    /// Last incorporated payload L plus prepaid metadata, not current RSS.
    live_bytes: u64,
    /// `F`: issued rights not yet fulfilled.
    granted_bytes: u64,
    /// `O`: authorised third-party upper bound, not measured usage.
    bounded_bytes: u64,
    /// What `B` can still issue.
    capacity_remaining_bytes: u64,
    /// Whether `C <= B` held in this reading.
    honours_capacity_bound: bool,
    ledger_revision: u64,
    capacity_revision: u64,
    control_floor_bytes: u64,
    elastic_capacity_bytes: u64,
    elastic_committed_bytes: u64,
    root_excess_bytes: u64,
    elastic_excess_bytes: u64,
    floor_target_gap_bytes: u64,
    settled_payload_live_bytes: u64,
    sampled_payload_live_bytes: u64,
    sampling_span_ns: u64,
    active_scopes: u64,
    settled_idle_authorization_bytes: u64,
    pending_drain_domains: u64,
    dirty_domains: u64,
    changing_live_samples: u64,
    settled_debt_bytes: u64,
    sampled_debt_bytes: u64,
    /// Complete classification shares the root ledger/capacity versions.
    classification_complete: bool,
    classified_committed_bytes: u64,
    unclassified_committed_bytes: u64,
    query_committed_bytes: u64,
    residual_committed_bytes: u64,
    residual_query_committed_bytes: u64,
    residual_metadata_bytes: u64,
    active_metadata_bytes: u64,
    storage_metadata_bytes: u64,
    account_slack_bytes: u64,
    /// Null when a bounded observation cannot classify all commitment.
    query_pressure_bytes: Option<u64>,
    live_accounts: u32,
    /// Whether a separate control partition is installed in this process.
    control_branch_installed: bool,
}

impl MemoryAuthorityManagementSnapshot {
    fn of(authority: &MemoryAuthority) -> Self {
        let (snapshot, pressure) = authority.accounting_snapshot();
        Self {
            schema_version: 2,
            process_bound_bytes: snapshot.process_bound_bytes,
            capacity_bytes: snapshot.capacity_bytes,
            headroom_budget_bytes: snapshot.headroom_budget_bytes,
            committed_bytes: snapshot.root.committed_bytes,
            live_bytes: snapshot.root.live_bytes,
            granted_bytes: snapshot.root.granted_bytes,
            bounded_bytes: snapshot.root.bounded_bytes,
            capacity_remaining_bytes: snapshot.capacity_remaining_bytes(),
            honours_capacity_bound: snapshot.honours_capacity_bound(),
            ledger_revision: pressure.root_revision,
            capacity_revision: pressure.capacity_revision,
            control_floor_bytes: pressure.control_floor,
            elastic_capacity_bytes: pressure.elastic_capacity,
            elastic_committed_bytes: pressure.elastic_committed,
            root_excess_bytes: snapshot.root.excess_bytes,
            elastic_excess_bytes: pressure.elastic_excess,
            floor_target_gap_bytes: pressure.floor_target_gap,
            settled_payload_live_bytes: pressure.settled_payload_live,
            sampled_payload_live_bytes: pressure.sampled_payload_live,
            sampling_span_ns: snapshot.root.sampling_span_ns,
            active_scopes: pressure.active_scopes,
            settled_idle_authorization_bytes: pressure.settled_idle_authorization,
            pending_drain_domains: pressure.pending_drain_domains,
            dirty_domains: pressure.dirty_domains,
            changing_live_samples: pressure.changing_live_samples,
            settled_debt_bytes: pressure.settled_debt,
            sampled_debt_bytes: pressure.sampled_debt,
            classification_complete: pressure.classification_complete,
            classified_committed_bytes: pressure.classified_committed,
            unclassified_committed_bytes: pressure.unclassified_committed,
            query_committed_bytes: pressure.query_committed,
            residual_committed_bytes: pressure.residual_committed,
            residual_query_committed_bytes: pressure.residual_query_committed,
            residual_metadata_bytes: pressure.residual_metadata,
            active_metadata_bytes: pressure.active_metadata,
            storage_metadata_bytes: pressure.storage_metadata,
            account_slack_bytes: pressure.account_slack,
            query_pressure_bytes: pressure.complete_query_pressure(),
            live_accounts: snapshot.live_accounts,
            control_branch_installed: authority.control_branch().is_some(),
        }
    }
}

async fn memory_authority_snapshot(
    State(state): State<CoordinatorManagementState>,
) -> axum::response::Response {
    state
        .work
        .clone()
        .observe(move || {
            axum::Json(MemoryAuthorityManagementSnapshot::of(
                &state.memory_authority,
            ))
            .into_response()
        })
        .await
}

#[derive(serde::Serialize)]
struct CatalogActivityManagementRow {
    provider_id: String,
    catalog: String,
    source_entry_id: uuid::Uuid,
    current: bool,
    /// Null means this provider has no activity reader.
    observation: Option<novarocks_spi::connector::CatalogActivitySnapshot>,
}
#[derive(serde::Serialize)]
struct CatalogActivityManagementSnapshot {
    schema_version: u8,
    catalogs: Vec<CatalogActivityManagementRow>,
    /// Sum of the observed scopes; unsupported scopes are listed separately.
    phases: Vec<novarocks_spi::connector::CatalogPhaseActivity>,
    unsupported_catalogs: usize,
}
async fn catalog_activity_snapshot(
    State(state): State<CoordinatorManagementState>,
) -> axum::response::Response {
    state
        .work
        .clone()
        .observe(move || {
            let sources = {
                let Some(reader) = state.catalog_activity.as_ref().and_then(Weak::upgrade) else {
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        "Catalog activity observation is unavailable",
                    )
                        .into_response();
                };
                match reader.catalog_activity_sources() {
                    Ok(sources) => sources,
                    Err(_) => {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            "Catalog activity observation is unavailable",
                        )
                            .into_response();
                    }
                }
            };
            let mut phases = novarocks_spi::connector::CatalogActivityPhase::ALL
                .into_iter()
                .map(|phase| novarocks_spi::connector::CatalogPhaseActivity {
                    phase,
                    inflight: 0,
                    started: 0,
                    exited: 0,
                    elapsed_count: 0,
                    elapsed_sum_ns: 0,
                    elapsed_max_ns: 0,
                })
                .collect::<Vec<_>>();
            let mut unsupported_catalogs = 0;
            // Provider snapshots run after the Catalog Application owner lock is released.
            let catalogs = sources
                .into_iter()
                .map(|source| {
                    let observation = source.reader.map(|reader| reader.snapshot());
                    if let Some(observation) = &observation {
                        for phase in &observation.phases {
                            let total = &mut phases[phase.phase as usize];
                            total.inflight = total.inflight.saturating_add(phase.inflight);
                            total.started = total.started.saturating_add(phase.started);
                            total.exited = total.exited.saturating_add(phase.exited);
                            total.elapsed_count =
                                total.elapsed_count.saturating_add(phase.elapsed_count);
                            total.elapsed_sum_ns =
                                total.elapsed_sum_ns.saturating_add(phase.elapsed_sum_ns);
                            total.elapsed_max_ns = total.elapsed_max_ns.max(phase.elapsed_max_ns);
                        }
                    } else {
                        unsupported_catalogs += 1;
                    }
                    CatalogActivityManagementRow {
                        provider_id: source.identity.provider_id().as_str().into(),
                        catalog: source.identity.instance_id().as_str().into(),
                        source_entry_id: source.identity.source_entry_id(),
                        current: source.current,
                        observation,
                    }
                })
                .collect();
            Json(CatalogActivityManagementSnapshot {
                schema_version: 1,
                catalogs,
                phases,
                unsupported_catalogs,
            })
            .into_response()
        })
        .await
}

/// Builds the management surface from late-bindable, read-only capabilities.
/// No route in this router can mutate the serving lifecycle.
pub(crate) fn coordinator_management_router_with_readers(
    registry: Arc<CoordinatorMetricsRegistry>,
    work: ManagementWork,
    serving_reader: Arc<dyn CoordinatorServingSnapshotReader>,
    cluster_reader: Arc<dyn WorkerClusterSnapshotReader>,
    coordinator: Arc<CoordinatorNodeIdentity>,
    #[cfg(novarocks_dev_controls)] convergence_reader: Option<
        Arc<dyn QueryLifecycleConvergenceReader>,
    >,
    memory_authority: Arc<MemoryAuthority>,
    catalog_activity: Option<Weak<dyn novarocks_catalog::CatalogApplicationPort>>,
    access: HttpAccess,
    #[cfg(novarocks_dev_controls)] statement_observation: Option<
        Arc<crate::preparation_diagnostics::StatementObservationOwner>,
    >,
) -> Router {
    let state = CoordinatorManagementState {
        registry,
        work,
        serving_reader,
        cluster_reader,
        coordinator,
        memory_authority,
        catalog_activity,
        #[cfg(novarocks_dev_controls)]
        statement_observation: statement_observation.clone(),
    };
    let router = access.route(
        Router::new(),
        "/metrics",
        AccessLevel::ManagementRead,
        get(handle_management_metrics),
    );
    let router = access.route(router, "/livez", AccessLevel::Public, get(livez));
    let router = access.route(router, "/readyz", AccessLevel::Public, get(readyz));
    let router = access.route(
        router,
        "/cluster-readyz",
        AccessLevel::Public,
        get(cluster_readyz),
    );
    let router = access.route(
        router,
        CLUSTER_PATH,
        AccessLevel::ManagementRead,
        get(cluster),
    );
    let router = access.route(
        router,
        WORKERS_PATH,
        AccessLevel::ManagementRead,
        get(workers),
    );
    let router = access.route(
        router,
        MEMORY_AUTHORITY_PATH,
        AccessLevel::ManagementRead,
        get(memory_authority_snapshot),
    );
    let router = access.route(
        router,
        CATALOG_ACTIVITY_PATH,
        AccessLevel::ManagementRead,
        get(catalog_activity_snapshot),
    );
    #[cfg(novarocks_dev_controls)]
    let router = if let Some(owner) = statement_observation {
        let authorize = {
            let owner = Arc::clone(&owner);
            move |headers: &HeaderMap| preparation_diagnostic_authorized(&owner, headers)
        };
        let router = if let Some(reader) = convergence_reader {
            access.internal_route(
                router,
                crate::metrics::lifecycle_debug::LIFECYCLE_CONVERGENCE_DEBUG_PATH,
                get(move |headers: HeaderMap| {
                    latest_lifecycle_convergence_snapshot(
                        Arc::clone(&reader),
                        Arc::clone(&owner),
                        headers,
                    )
                }),
                authorize.clone(),
            )
        } else {
            router
        };
        let router = access.internal_route(
            router,
            "/v1/diagnostics/preparation/statement/arm",
            post(arm_statement_observation),
            authorize.clone(),
        );
        let router = access.internal_route(
            router,
            "/v1/diagnostics/preparation/statement/peek",
            post(peek_statement_observation),
            authorize.clone(),
        );
        access.internal_route(
            router,
            "/v1/diagnostics/preparation/statement/drain",
            post(drain_statement_observation),
            authorize,
        )
    } else {
        router
    };
    router.with_state(state)
}

#[cfg(novarocks_dev_controls)]
async fn arm_statement_observation(
    State(state): State<CoordinatorManagementState>,
    headers: HeaderMap,
    Json(request): Json<crate::preparation_diagnostics::StatementObservationArmRequest>,
) -> axum::response::Response {
    let Some(owner) = state.statement_observation.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !preparation_diagnostic_authorized(owner, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match owner.arm(request) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => (StatusCode::CONFLICT, error).into_response(),
    }
}

#[cfg(novarocks_dev_controls)]
async fn peek_statement_observation(
    State(state): State<CoordinatorManagementState>,
    headers: HeaderMap,
    Json(request): Json<crate::preparation_diagnostics::ControlRequest>,
) -> axum::response::Response {
    let Some(owner) = state.statement_observation.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !preparation_diagnostic_authorized(owner, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match owner.peek(&request.run_token) {
        Ok(response) => Json(response).into_response(),
        Err(error) => (StatusCode::CONFLICT, error).into_response(),
    }
}

#[cfg(novarocks_dev_controls)]
async fn drain_statement_observation(
    State(state): State<CoordinatorManagementState>,
    headers: HeaderMap,
    Json(request): Json<crate::preparation_diagnostics::ControlRequest>,
) -> axum::response::Response {
    let Some(owner) = state.statement_observation.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !preparation_diagnostic_authorized(owner, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match owner.drain(&request.run_token) {
        Ok(response) => Json(response).into_response(),
        Err(error) => (StatusCode::CONFLICT, error).into_response(),
    }
}

#[cfg(novarocks_dev_controls)]
fn preparation_diagnostic_authorized(
    owner: &crate::preparation_diagnostics::StatementObservationOwner,
    headers: &HeaderMap,
) -> bool {
    owner.authorize(
        headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()),
    )
}

async fn handle_management_metrics(
    State(state): State<CoordinatorManagementState>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> axum::response::Response {
    state
        .work
        .clone()
        .render_metrics(
            &headers,
            params.get("type").map(String::as_str),
            move || {
                let serving = state.serving_reader.coordinator_serving_snapshot();
                state.cluster_reader.backend_cluster_snapshot();
                let mut families = state.registry.gather();
                families.extend(super::serving::serving_families(serving));
                families.sort_by(|left, right| left.get_name().cmp(right.get_name()));
                Ok(families)
            },
        )
        .await
}

async fn livez(State(state): State<CoordinatorManagementState>) -> StatusCode {
    if state.serving_reader.coordinator_serving_phase().state == CoordinatorServingState::Stopping {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    }
}

async fn readyz(State(state): State<CoordinatorManagementState>) -> StatusCode {
    if state.serving_reader.coordinator_base_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn cluster(State(state): State<CoordinatorManagementState>) -> axum::response::Response {
    state
        .work
        .clone()
        .observe(move || {
            Json(CoordinatorManagementSnapshot::compose(
                state.serving_reader.coordinator_serving_snapshot(),
                state.cluster_reader.backend_cluster_snapshot(),
                &state.coordinator,
            ))
            .into_response()
        })
        .await
}

async fn cluster_readyz(State(state): State<CoordinatorManagementState>) -> StatusCode {
    if state.serving_reader.coordinator_base_ready()
        && state
            .cluster_reader
            .backend_cluster_snapshot()
            .eligible_backend_count()
            > 0
    {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

#[cfg(novarocks_dev_controls)]
async fn latest_lifecycle_convergence_snapshot(
    reader: Arc<dyn QueryLifecycleConvergenceReader>,
    owner: Arc<crate::preparation_diagnostics::StatementObservationOwner>,
    headers: HeaderMap,
) -> axum::response::Response {
    if !preparation_diagnostic_authorized(&owner, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(snapshot) = reader.latest_convergence_snapshot() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    Json(crate::metrics::lifecycle_debug::lifecycle_convergence_debug_json(snapshot))
        .into_response()
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, RwLock};

    use axum::http::{Method, Request, StatusCode};
    use axum::{Router, body::Body};
    use novarocks_http_access::{
        CATALOG_ACTIVITY_PATH, CLUSTER_PATH, HttpAccess, MEMORY_AUTHORITY_PATH, WORKERS_PATH,
    };
    use novarocks_native_adapter::management_http::ManagementWork;
    use tower::ServiceExt;

    use super::{
        CoordinatorMetricsRegistry, MemoryAuthority, coordinator_management_router_with_readers,
    };
    use crate::query_execution::lifecycle_diagnostics::{
        QueryLifecycleConvergenceReader, QueryLifecycleConvergenceSnapshot,
    };
    use crate::topology::{
        CoordinatorNodeIdentity, WorkerClusterSnapshot, WorkerClusterSnapshotReader,
        WorkerManagementSnapshot,
    };
    use crate::workload_lifecycle::{
        CoordinatorCatalogCounts, CoordinatorCatalogSnapshotIdentity, CoordinatorCatalogSourceMode,
        CoordinatorServingLifecycle,
    };
    use novarocks_execution_contract::membership::NodeVersion;

    struct EmptyConvergenceReader;

    impl QueryLifecycleConvergenceReader for EmptyConvergenceReader {
        fn latest_convergence_snapshot(&self) -> Option<QueryLifecycleConvergenceSnapshot> {
            None
        }
    }

    struct TestClusterReader {
        snapshot: RwLock<WorkerClusterSnapshot>,
    }

    impl TestClusterReader {
        fn new(snapshot: WorkerClusterSnapshot) -> Self {
            Self {
                snapshot: RwLock::new(snapshot),
            }
        }

        fn set(&self, snapshot: WorkerClusterSnapshot) {
            *self.snapshot.write().expect("test cluster reader lock") = snapshot;
        }
    }

    impl WorkerClusterSnapshotReader for TestClusterReader {
        fn backend_cluster_snapshot(&self) -> WorkerClusterSnapshot {
            self.snapshot
                .read()
                .expect("test cluster reader lock")
                .clone()
        }

        fn workers_snapshot(
            &self,
            _coordinator: &CoordinatorNodeIdentity,
        ) -> Result<WorkerManagementSnapshot, String> {
            Ok(WorkerManagementSnapshot::default())
        }
    }

    fn cluster_snapshot(revision: u64, eligible: usize) -> WorkerClusterSnapshot {
        WorkerClusterSnapshot::new(
            NodeVersion::try_new("novarocks-00000071").unwrap(),
            revision,
            eligible,
        )
    }

    /// A small but real authority, so the management surface is exercised
    /// against the same type production installs rather than a stub.
    fn test_memory_authority() -> Arc<MemoryAuthority> {
        const BOUND: u64 = 64 * 1024 * 1024;
        let authority = MemoryAuthority::new(novarocks_memory::AuthorityConfig::new(
            BOUND,
            BOUND - BOUND / 4,
            BOUND / 4,
        ))
        .expect("the test partition must be valid");
        authority
            .install_control_branch(1024 * 1024)
            .expect("the control branch must install");
        Arc::new(authority)
    }

    fn test_coordinator_identity() -> Arc<CoordinatorNodeIdentity> {
        Arc::new(CoordinatorNodeIdentity::new(
            "coordinator-west".to_owned(),
            "01800000-0000-7000-8000-000000000001".parse().unwrap(),
        ))
    }

    fn test_access() -> HttpAccess {
        HttpAccess::primary(
            novarocks_http_access::HttpRole::Coordinator,
            novarocks_http_access::ForwardedPolicy::Reject,
            true,
        )
    }

    fn router(
        _debug_enabled: bool,
        lifecycle: Arc<CoordinatorServingLifecycle>,
        cluster: Arc<TestClusterReader>,
    ) -> axum::Router {
        coordinator_management_router_with_readers(
            CoordinatorMetricsRegistry::new().expect("create coordinator metrics registry"),
            ManagementWork::default(),
            lifecycle,
            cluster,
            test_coordinator_identity(),
            #[cfg(novarocks_dev_controls)]
            Some(Arc::new(EmptyConvergenceReader)),
            test_memory_authority(),
            None,
            test_access(),
            #[cfg(novarocks_dev_controls)]
            None,
        )
    }

    #[test]
    fn management_backend_projection_preserves_original_typed_rows() {
        use novarocks_types::WorkerProcessId;

        let service = Arc::new(crate::topology::ClusterWorkerService::new_transient_for_test(1));
        let announcer = WorkerProcessId::new_v7();
        service
            .register_backend("127.0.0.1:9071".parse().unwrap(), announcer)
            .unwrap();
        let expected =
            serde_json::to_value(service.backend_rows().expect("typed topology rows")).unwrap();
        let app = coordinator_management_router_with_readers(
            CoordinatorMetricsRegistry::new().unwrap(),
            ManagementWork::default(),
            Arc::new(CoordinatorServingLifecycle::new()),
            service.clone(),
            test_coordinator_identity(),
            #[cfg(novarocks_dev_controls)]
            None,
            test_memory_authority(),
            None,
            test_access(),
            #[cfg(novarocks_dev_controls)]
            None,
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let json: serde_json::Value = runtime.block_on(async {
            let response = app
                .oneshot(
                    Request::builder()
                        .uri(WORKERS_PATH)
                        .header("X-Trino-User", "observer")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            serde_json::from_slice(&bytes).unwrap()
        });
        assert_eq!(json["schema_version"], 4);
        assert_eq!(json["conflicts"], serde_json::json!([]));
        let workers = json["workers"].as_array().expect("worker rows");
        assert_eq!(workers.len(), 1);
        let backend = &workers[0];
        let mut observed = backend.as_object().unwrap().clone();
        let mut expected = expected[0].as_object().unwrap().clone();
        assert!(observed.remove("last_announce_age_ms").unwrap().is_u64());
        expected.remove("last_announce_age_ms").unwrap();
        assert_eq!(observed, expected);
        assert_eq!(backend["control_endpoint"], "127.0.0.1:9071");
        assert_eq!(backend["last_announcer_process_id"], announcer.to_string());
        assert!(backend["process_id"].is_null());
        assert!(backend["node_id"].is_null());
        assert!(backend["last_heartbeat_ms"].is_null());
        assert_eq!(backend["eligible"], false);
    }

    #[tokio::test]
    async fn topology_identity_uses_management_read_access_on_each_listener() {
        for (access, authorized, expected) in [
            (test_access(), false, StatusCode::UNAUTHORIZED),
            (
                HttpAccess::primary(
                    novarocks_http_access::HttpRole::Coordinator,
                    novarocks_http_access::ForwardedPolicy::Reject,
                    false,
                ),
                true,
                StatusCode::FORBIDDEN,
            ),
            (
                HttpAccess::local_client(novarocks_http_access::ForwardedPolicy::Reject),
                false,
                StatusCode::UNAUTHORIZED,
            ),
            (
                HttpAccess::local_client(novarocks_http_access::ForwardedPolicy::Reject),
                true,
                StatusCode::OK,
            ),
        ] {
            let app = coordinator_management_router_with_readers(
                CoordinatorMetricsRegistry::new().unwrap(),
                ManagementWork::default(),
                Arc::new(CoordinatorServingLifecycle::new()),
                Arc::new(TestClusterReader::new(cluster_snapshot(0, 0))),
                test_coordinator_identity(),
                #[cfg(novarocks_dev_controls)]
                None,
                test_memory_authority(),
                None,
                access,
                #[cfg(novarocks_dev_controls)]
                None,
            );
            for path in [CLUSTER_PATH, WORKERS_PATH] {
                let mut request = Request::builder().uri(path);
                if authorized {
                    request = request.header("X-Trino-User", "observer");
                }
                let response = app
                    .clone()
                    .oneshot(request.body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(response.status(), expected);
                let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                if expected == StatusCode::OK {
                    let json = serde_json::from_slice::<serde_json::Value>(&bytes).unwrap();
                    if path == CLUSTER_PATH {
                        assert_eq!(json["coordinator"]["node_id"], "coordinator-west");
                        assert_eq!(json["cluster"]["eligible_worker_count"], 0);
                    } else {
                        assert_eq!(json["workers"], serde_json::json!([]));
                        assert_eq!(json["conflicts"], serde_json::json!([]));
                    }
                } else {
                    assert!(!String::from_utf8_lossy(&bytes).contains("coordinator-west"));
                }
            }
        }
    }

    #[test]
    fn backend_management_does_not_serve_coordinator_topology() {
        use novarocks_native_adapter::management_http::{MetricsHttpServer, RoleMetricsRenderer};
        use std::io::{Read, Write};
        use std::net::TcpStream;
        use std::time::Duration;

        struct BackendMetrics;
        impl RoleMetricsRenderer for BackendMetrics {
            fn gather_metrics(&self) -> Result<Vec<prometheus::proto::MetricFamily>, String> {
                Ok(Vec::new())
            }
        }
        let server = MetricsHttpServer::start(
            "127.0.0.1:0".parse().unwrap(),
            HttpAccess::primary(
                novarocks_http_access::HttpRole::Worker,
                novarocks_http_access::ForwardedPolicy::Reject,
                true,
            ),
            Arc::new(BackendMetrics),
            Router::new(),
            ManagementWork::default(),
            #[cfg(novarocks_dev_controls)]
            None,
            #[cfg(novarocks_dev_controls)]
            None,
        )
        .expect("backend management listener");
        let response = (|| -> std::io::Result<String> {
            let mut stream =
                TcpStream::connect_timeout(&server.bound_addr(), Duration::from_secs(5))?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            stream.set_write_timeout(Some(Duration::from_secs(5)))?;
            write!(
                stream,
                "GET {WORKERS_PATH} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            )?;
            let mut response = String::new();
            stream.read_to_string(&mut response)?;
            Ok(response)
        })();
        server.stop().expect("backend management actual exit");
        let response = response.expect("backend management response");
        assert!(response.starts_with("HTTP/1.1 404"), "{response:?}");
    }

    #[tokio::test]
    async fn management_backend_projection_reports_uninstalled_owner() {
        let app = coordinator_management_router_with_readers(
            CoordinatorMetricsRegistry::new().unwrap(),
            ManagementWork::default(),
            Arc::new(CoordinatorServingLifecycle::new()),
            Arc::new(crate::topology::LateBoundWorkerClusterSnapshotReader::new(
                NodeVersion::try_new("novarocks-00000071").unwrap(),
            )),
            test_coordinator_identity(),
            #[cfg(novarocks_dev_controls)]
            None,
            test_memory_authority(),
            None,
            test_access(),
            #[cfg(novarocks_dev_controls)]
            None,
        );
        let mutation = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(WORKERS_PATH)
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(mutation.status(), StatusCode::METHOD_NOT_ALLOWED);
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(WORKERS_PATH)
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        let response = app
            .oneshot(
                Request::builder()
                    .uri(CLUSTER_PATH)
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["coordinator"]["node_id"], "coordinator-west");
        assert_eq!(
            json["coordinator"]["process_id"],
            "01800000-0000-7000-8000-000000000001"
        );
        assert_eq!(json["cluster"]["eligible_worker_count"], 0);
    }

    struct ActivityCatalogPort {
        sources: Vec<novarocks_spi::connector::CatalogActivitySource>,
    }
    impl novarocks_catalog::CatalogApplicationPort for ActivityCatalogPort {
        fn create_catalog(
            &self,
            _: novarocks_catalog::CatalogCreateCommand,
        ) -> Result<
            novarocks_catalog::CatalogRuntimeObservation,
            novarocks_catalog::CatalogApplicationError,
        > {
            panic!("management may not mutate catalogs")
        }
        fn drop_catalog(
            &self,
            _: novarocks_catalog::CatalogDropCommand,
        ) -> Result<(), novarocks_catalog::CatalogApplicationError> {
            panic!("management may not mutate catalogs")
        }
        fn admit_catalog(
            &self,
            _: &novarocks_spi::connector::ConnectorInstanceId,
        ) -> novarocks_catalog::CatalogAdmission {
            panic!("activity may not admit catalogs")
        }
        fn catalog_activity_sources(
            &self,
        ) -> Result<
            Vec<novarocks_spi::connector::CatalogActivitySource>,
            novarocks_catalog::CatalogApplicationError,
        > {
            Ok(self.sources.clone())
        }
    }
    struct FixedActivity(novarocks_spi::connector::CatalogActivitySnapshot);
    impl novarocks_spi::connector::CatalogActivityReader for FixedActivity {
        fn snapshot(&self) -> novarocks_spi::connector::CatalogActivitySnapshot {
            self.0.clone()
        }
    }
    #[tokio::test]
    async fn catalog_activity_management_distinguishes_blocked_scopes_and_unsupported_observation()
    {
        use novarocks_spi::connector::{
            CatalogActivityEvents, CatalogActivityPhase as P, CatalogActivitySnapshot,
            CatalogActivitySource, CatalogPhaseActivity, CatalogScopeIdentity, ConnectorInstanceId,
            ConnectorProviderId,
        };
        let mut sources = Vec::new();
        for (name, current, inflight, supported) in [
            ("blocked", false, 2, true),
            ("normal", true, 0, true),
            ("unsupported", true, 0, false),
        ] {
            let identity = CatalogScopeIdentity::new(
                ConnectorProviderId::parse("iceberg").unwrap(),
                ConnectorInstanceId::parse(name).unwrap(),
                uuid::Uuid::now_v7(),
            );
            let snapshot = CatalogActivitySnapshot {
                provider_id: "iceberg".into(),
                catalog: name.into(),
                source_entry_id: identity.source_entry_id(),
                phases: vec![CatalogPhaseActivity {
                    phase: P::Bridge,
                    inflight,
                    started: inflight,
                    exited: 0,
                    elapsed_count: 0,
                    elapsed_sum_ns: 0,
                    elapsed_max_ns: 0,
                }],
                events: CatalogActivityEvents::default(),
                generations: Vec::new(),
            };
            sources.push(CatalogActivitySource {
                identity,
                current,
                reader: supported.then(|| {
                    Arc::new(FixedActivity(snapshot))
                        as Arc<dyn novarocks_spi::connector::CatalogActivityReader>
                }),
            });
        }
        let lifecycle = Arc::new(CoordinatorServingLifecycle::new());
        let cluster = Arc::new(TestClusterReader::new(cluster_snapshot(0, 0)));
        let owner: Arc<dyn novarocks_catalog::CatalogApplicationPort> =
            Arc::new(ActivityCatalogPort { sources });
        let app = coordinator_management_router_with_readers(
            CoordinatorMetricsRegistry::new().unwrap(),
            ManagementWork::default(),
            lifecycle,
            cluster,
            test_coordinator_identity(),
            #[cfg(novarocks_dev_controls)]
            None,
            test_memory_authority(),
            Some(Arc::downgrade(&owner)),
            test_access(),
            #[cfg(novarocks_dev_controls)]
            None,
        );
        assert_eq!(
            Arc::strong_count(&owner),
            1,
            "the router must not retain the catalog service"
        );
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(CATALOG_ACTIVITY_PATH)
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let document: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(document["catalogs"].as_array().unwrap().len(), 3);
        assert_eq!(document["unsupported_catalogs"], 1);
        assert_eq!(document["phases"][P::Bridge as usize]["inflight"], 2);
        assert_eq!(document["catalogs"][0]["current"], false);
        assert_eq!(
            document["catalogs"][1]["observation"]["phases"][0]["inflight"],
            0
        );
        assert!(document["catalogs"][2]["observation"].is_null());
        fn assert_no_sensitive_fields(value: &serde_json::Value) {
            match value {
                serde_json::Value::Object(fields) => {
                    for (key, value) in fields {
                        for forbidden in [
                            "request_key",
                            "table_path",
                            "warehouse",
                            "authorization",
                            "endpoint",
                            "marker",
                            "secret",
                        ] {
                            assert!(
                                !key.contains(forbidden),
                                "unexpected diagnostic field: {key}"
                            );
                        }
                        assert_no_sensitive_fields(value);
                    }
                }
                serde_json::Value::Array(values) => {
                    for value in values {
                        assert_no_sensitive_fields(value);
                    }
                }
                _ => {}
            }
        }
        assert_no_sensitive_fields(&document);
        assert_eq!(
            Arc::strong_count(&owner),
            1,
            "the completed snapshot must release its service upgrade"
        );
        let ready = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            ready.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "activity does not make a booting FE ready"
        );
        drop(owner);
        let retired = app
            .oneshot(
                Request::builder()
                    .uri(CATALOG_ACTIVITY_PATH)
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            retired.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "a retired owner must not be reported as an empty activity snapshot"
        );
        let unavailable = router(
            false,
            Arc::new(CoordinatorServingLifecycle::new()),
            Arc::new(TestClusterReader::new(cluster_snapshot(0, 0))),
        )
        .oneshot(
            Request::builder()
                .uri(CATALOG_ACTIVITY_PATH)
                .header("X-Trino-User", "observer")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn the_management_surface_reports_both_memory_tiers_without_adding_them() {
        let lifecycle = Arc::new(CoordinatorServingLifecycle::new());
        let cluster = Arc::new(TestClusterReader::new(cluster_snapshot(0, 0)));
        let response = router(false, lifecycle, cluster)
            .oneshot(
                axum::http::Request::builder()
                    .uri(MEMORY_AUTHORITY_PATH)
                    .header("X-Trino-User", "observer")
                    .body(axum::body::Body::empty())
                    .expect("build the authority snapshot request"),
            )
            .await
            .expect("the authority snapshot route must answer");
        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read the authority snapshot body");
        let document: serde_json::Value =
            serde_json::from_slice(&body).expect("the snapshot must be JSON");

        const BOUND: u64 = 64 * 1024 * 1024;
        assert_eq!(document["process_bound_bytes"], BOUND);
        assert_eq!(document["capacity_bytes"], BOUND - BOUND / 4);
        assert_eq!(document["headroom_budget_bytes"], BOUND / 4);
        // The two tiers are reported separately and are never summed for the
        // reader: B + H is the partition of P, not a total of anything used.
        assert_eq!(
            document["capacity_bytes"].as_u64().unwrap()
                + document["headroom_budget_bytes"].as_u64().unwrap(),
            BOUND
        );
        assert_eq!(document["honours_capacity_bound"], true);
        assert_eq!(document["control_branch_installed"], true);
        for decomposed in ["live_bytes", "granted_bytes", "bounded_bytes"] {
            assert!(
                document[decomposed].is_u64(),
                "the snapshot must report {decomposed} so L/F/O can be read apart"
            );
        }
    }

    #[test]
    fn management_separates_dirty_samples_and_excludes_residual_from_query_pressure() {
        use novarocks_memory::{AccountKind, ExternalRef, OWNER_METADATA_BYTES, TeardownEvidence};
        let authority = test_memory_authority();
        let query = authority
            .create_account(AccountKind::Work, ExternalRef::NONE)
            .unwrap();
        let domain = query.create_domain(1_024).unwrap();
        let mut scope = domain.activate(1_024).unwrap();
        let origin = scope.record_allocation(1_024);
        let sample =
            serde_json::to_value(super::MemoryAuthorityManagementSnapshot::of(&authority)).unwrap();
        assert_eq!(sample["schema_version"], 2);
        assert_eq!(sample["settled_payload_live_bytes"], 0);
        assert_eq!(sample["sampled_payload_live_bytes"], 1_024);
        assert_eq!(sample["active_scopes"], 1);
        assert_eq!(sample["dirty_domains"], 1);
        assert_eq!(sample["classification_complete"], true);
        assert_eq!(sample["query_pressure_bytes"], 1_024 + OWNER_METADATA_BYTES);
        scope.finish();
        let before = super::MemoryAuthorityManagementSnapshot::of(&authority);
        let evidence = TeardownEvidence {
            tasks_exited: true,
            operators_destroyed: true,
            io: &[],
            now_ns: 1,
        };
        query.retire(&evidence).unwrap();
        let after =
            serde_json::to_value(super::MemoryAuthorityManagementSnapshot::of(&authority)).unwrap();
        assert_eq!(after["committed_bytes"], before.committed_bytes);
        assert!(before.query_pressure_bytes.unwrap() > 0);
        assert_eq!(after["query_pressure_bytes"], 0);
        assert_eq!(after["query_committed_bytes"], 0);
        assert_eq!(
            after["residual_query_committed_bytes"],
            1_024 + OWNER_METADATA_BYTES
        );
        assert_eq!(
            after["residual_committed_bytes"],
            1_024 + OWNER_METADATA_BYTES
        );
        assert_eq!(after["residual_metadata_bytes"], OWNER_METADATA_BYTES);
        assert_eq!(after["dirty_domains"], 0);
        assert_eq!(after["active_scopes"], 0);
        assert_eq!(after["classification_complete"], true);
        // SAFETY: this is the one release paired with the outstanding origin.
        unsafe {
            origin.record_deallocation(1_024);
        }
    }

    #[test]
    fn management_reports_floor_gap_and_elastic_excess_after_target_shrink() {
        let authority = test_memory_authority();
        let mut writer = authority.take_capacity_writer().unwrap();
        let revision = writer.set_capacity(0).unwrap();
        let sample =
            serde_json::to_value(super::MemoryAuthorityManagementSnapshot::of(&authority)).unwrap();
        assert_eq!(sample["capacity_bytes"], 0);
        assert_eq!(sample["capacity_revision"], revision);
        assert_eq!(sample["control_floor_bytes"], 1_024 * 1_024);
        assert_eq!(sample["floor_target_gap_bytes"], 1_024 * 1_024);
        assert_eq!(sample["elastic_capacity_bytes"], 0);
        assert_eq!(
            sample["elastic_excess_bytes"],
            sample["elastic_committed_bytes"]
        );
        assert_eq!(sample["root_excess_bytes"], sample["committed_bytes"]);
        assert_eq!(sample["classification_complete"], true);
        assert_eq!(sample["honours_capacity_bound"], false);
        assert_eq!(
            sample["classified_committed_bytes"],
            sample["committed_bytes"]
        );
        assert_eq!(sample["unclassified_committed_bytes"], 0);
        assert!(sample["storage_metadata_bytes"].as_u64().unwrap() > 0);
    }

    #[tokio::test]
    async fn moved_management_routes_require_reader_identity_and_retire_the_old_paths() {
        let lifecycle = Arc::new(CoordinatorServingLifecycle::new());
        let cluster = Arc::new(TestClusterReader::new(cluster_snapshot(3, 0)));
        let app = router(false, lifecycle, cluster);
        for path in [
            CLUSTER_PATH,
            WORKERS_PATH,
            MEMORY_AUTHORITY_PATH,
            CATALOG_ACTIVITY_PATH,
        ] {
            let refused = app
                .clone()
                .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(refused.status(), StatusCode::UNAUTHORIZED, "{path}");
        }
        for path in [
            "/v1/coordinator/state",
            "/v1/coordinator/backends",
            "/v1/memory/authority",
            "/v1/catalogs/activity",
        ] {
            let retired = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .header("X-Trino-User", "observer")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(retired.status(), StatusCode::NOT_FOUND, "{path}");
        }
    }

    #[tokio::test]
    async fn management_router_serves_metrics_and_gates_lifecycle_debug_route() {
        let lifecycle = Arc::new(CoordinatorServingLifecycle::new());
        let cluster = Arc::new(TestClusterReader::new(cluster_snapshot(0, 0)));
        let metrics = router(false, Arc::clone(&lifecycle), Arc::clone(&cluster))
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("metrics request"),
            )
            .await
            .expect("metrics response");
        assert_eq!(metrics.status(), StatusCode::OK);

        let debug_off = router(false, Arc::clone(&lifecycle), Arc::clone(&cluster))
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(crate::metrics::lifecycle_debug::LIFECYCLE_CONVERGENCE_DEBUG_PATH)
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("debug-off request"),
            )
            .await
            .expect("debug-off response");
        assert_eq!(debug_off.status(), StatusCode::NOT_FOUND);

        let debug_on = router(true, lifecycle, cluster)
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(crate::metrics::lifecycle_debug::LIFECYCLE_CONVERGENCE_DEBUG_PATH)
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("debug-on request"),
            )
            .await
            .expect("debug-on response");
        assert_eq!(debug_on.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn management_routes_report_liveness_readiness_and_sanitized_state() {
        let lifecycle = Arc::new(CoordinatorServingLifecycle::new());
        let cluster = Arc::new(TestClusterReader::new(cluster_snapshot(3, 0)));
        lifecycle.publish_catalog_bootstrap(
            CoordinatorCatalogSourceMode::StaticFile,
            true,
            Some(
                CoordinatorCatalogSnapshotIdentity::try_new(2, "0123456789abcdef")
                    .expect("snapshot identity"),
            ),
            CoordinatorCatalogCounts {
                desired: 2,
                ready: 1,
                unavailable: 1,
            },
        );
        let live = router(false, Arc::clone(&lifecycle), Arc::clone(&cluster))
            .oneshot(
                Request::builder()
                    .uri("/livez")
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("live request"),
            )
            .await
            .expect("live response");
        assert_eq!(live.status(), StatusCode::OK);
        let not_ready = router(false, Arc::clone(&lifecycle), Arc::clone(&cluster))
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("ready request"),
            )
            .await
            .expect("ready response");
        assert_eq!(not_ready.status(), StatusCode::SERVICE_UNAVAILABLE);

        lifecycle.mark_ready().expect("mark ready");
        let state = router(false, Arc::clone(&lifecycle), Arc::clone(&cluster))
            .oneshot(
                Request::builder()
                    .uri(CLUSTER_PATH)
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("state request"),
            )
            .await
            .expect("state response");
        assert_eq!(state.status(), StatusCode::OK);
        let body = axum::body::to_bytes(state.into_body(), usize::MAX)
            .await
            .expect("state body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("state json");
        assert_eq!(json["schema_version"], 5);
        assert_eq!(
            json["coordinator"],
            serde_json::json!({
                "node_id": "coordinator-west",
                "process_id": "01800000-0000-7000-8000-000000000001"
            })
        );
        assert_eq!(json["catalog"]["counts"]["desired"], 2);
        assert!(json.get("properties").is_none());
        assert!(json.to_string().contains("0123456789abcdef"));
        assert_eq!(
            json["cluster"],
            serde_json::json!({
                "node_version": "novarocks-00000071",
                "topology_revision": 3,
                "eligible_worker_count": 0,
                "ready": false
            })
        );

        let ready = router(false, lifecycle, cluster)
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("ready request"),
            )
            .await
            .expect("ready response");
        assert_eq!(ready.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn cluster_readyz_requires_base_readiness_and_an_eligible_backend() {
        let lifecycle = Arc::new(CoordinatorServingLifecycle::new());
        let cluster = Arc::new(TestClusterReader::new(cluster_snapshot(1, 1)));
        let base_false = router(false, Arc::clone(&lifecycle), Arc::clone(&cluster))
            .oneshot(
                Request::builder()
                    .uri("/cluster-readyz")
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("cluster ready request"),
            )
            .await
            .expect("cluster ready response");
        assert_eq!(base_false.status(), StatusCode::SERVICE_UNAVAILABLE);

        lifecycle.publish_catalog_bootstrap(
            CoordinatorCatalogSourceMode::StaticFile,
            true,
            None,
            CoordinatorCatalogCounts::default(),
        );
        lifecycle.mark_ready().expect("mark ready");
        cluster.set(cluster_snapshot(2, 0));
        let no_backend = router(false, Arc::clone(&lifecycle), Arc::clone(&cluster))
            .oneshot(
                Request::builder()
                    .uri("/cluster-readyz")
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("cluster ready request"),
            )
            .await
            .expect("cluster ready response");
        assert_eq!(no_backend.status(), StatusCode::SERVICE_UNAVAILABLE);

        cluster.set(cluster_snapshot(3, 1));
        let eligible_backend = router(false, Arc::clone(&lifecycle), Arc::clone(&cluster))
            .oneshot(
                Request::builder()
                    .uri("/cluster-readyz")
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("cluster ready request"),
            )
            .await
            .expect("cluster ready response");
        assert_eq!(eligible_backend.status(), StatusCode::OK);

        cluster.set(cluster_snapshot(4, 0));
        let no_eligible_backend = router(false, lifecycle, cluster)
            .oneshot(
                Request::builder()
                    .uri("/cluster-readyz")
                    .header("X-Trino-User", "observer")
                    .body(Body::empty())
                    .expect("cluster ready request"),
            )
            .await
            .expect("cluster ready response");
        assert_eq!(
            no_eligible_backend.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}
