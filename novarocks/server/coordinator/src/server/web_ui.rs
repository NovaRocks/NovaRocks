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

//! What the UI shows about this cluster, from readings of this process alone.

mod query;

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::get,
};
use novarocks_cluster_types::{NodeVersion, ReferenceHost};
use novarocks_config_value::DurationValue;
use novarocks_http_access::{AccessLevel, HttpAccess};
use novarocks_query::{
    query_control::ClientQuerySummary,
    serving_admission::CoordinatorServingState,
    session_control::QueryControlService,
    worker_snapshot::{
        CoordinatorNodeIdentity, LateBoundWorkerClusterSnapshotReader, WorkerClusterSnapshotReader,
        WorkerNodes,
    },
    workload_lifecycle::{
        CoordinatorServingSnapshotReader, LateBoundCoordinatorServingSnapshotReader,
    },
};
use serde::Serialize;
use std::{
    sync::{Arc, OnceLock},
    time::Instant,
};

/// The sources of both listeners. Each request needs only some of them and
/// answers 503 until those are installed.
#[derive(Clone)]
pub(super) struct MonitorReaders {
    pub(super) identity: Arc<CoordinatorNodeIdentity>,
    pub(super) host: ReferenceHost,
    pub(super) version: NodeVersion,
    pub(super) environment: String,
    pub(super) started_at: Instant,
    pub(super) serving: Arc<LateBoundCoordinatorServingSnapshotReader>,
    pub(super) workers: Arc<LateBoundWorkerClusterSnapshotReader>,
    pub(super) queries: Arc<OnceLock<QueryControlService>>,
}

impl MonitorReaders {
    fn coordinator_serves(&self) -> bool {
        self.serving.coordinator_serving_phase().state == CoordinatorServingState::Ready
    }

    fn workers(&self) -> Result<WorkerNodes, StatusCode> {
        self.workers
            .worker_nodes()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
    }

    fn queries(&self) -> Result<ClientQuerySummary, StatusCode> {
        self.queries
            .get()
            .and_then(QueryControlService::client_query_summary)
            .ok_or(StatusCode::SERVICE_UNAVAILABLE)
    }
}

/// Everything the product serves relative to `/ui/api`.
pub(super) fn routes(access: HttpAccess, readers: MonitorReaders) -> Router {
    query::routes(access.clone(), readers.clone()).merge(monitor_routes(access, readers))
}

/// Relative to `/ui/api`. None of these shows a query, so a viewer is enough.
// Design: ADR-0452 (docs/adr/ADR-0452-report-statement-progress-and-usage-from-the-original-statement.md)
pub(super) fn monitor_routes(access: HttpAccess, readers: MonitorReaders) -> Router {
    let mut routes = Router::new();
    for (path, methods) in [
        ("/cluster", get(cluster)),
        ("/stats", get(stats)),
        ("/worker", get(nodes)),
        ("/worker/:node_id/status", get(node_diagnostics)),
        ("/worker/:node_id/thread", get(node_diagnostics)),
    ] {
        routes = access.route(routes, path, AccessLevel::WebUi, methods);
    }
    routes.with_state(readers)
}

#[derive(Serialize)]
struct Version {
    version: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ClusterInfo {
    node_version: Version,
    environment: String,
    uptime: String,
}

async fn cluster(State(readers): State<MonitorReaders>) -> Json<ClusterInfo> {
    Json(ClusterInfo {
        node_version: Version {
            version: readers.version.as_str().to_owned(),
        },
        environment: readers.environment,
        uptime: DurationValue::succinct(readers.started_at.elapsed()).canonical_text(),
    })
}

/// Trino declares every count as a Java long and the memory as a double.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ClusterStats {
    running_queries: i64,
    blocked_queries: i64,
    queued_queries: i64,
    active_coordinators: i64,
    active_workers: i64,
    running_drivers: i64,
    total_available_processors: i64,
    reserved_memory: f64,
    total_input_rows: i64,
    total_input_bytes: i64,
    total_cpu_time_secs: i64,
}

fn long(value: impl TryInto<i64>) -> i64 {
    value.try_into().unwrap_or(i64::MAX)
}

async fn stats(State(readers): State<MonitorReaders>) -> Result<Json<ClusterStats>, StatusCode> {
    let queries = readers.queries()?;
    let workers = readers.workers()?;
    let serves = readers.coordinator_serves();
    // A worker reports its cores in the same way.
    let own_cores = if serves {
        std::thread::available_parallelism().map_or(1, |cores| cores.get() as u64)
    } else {
        0
    };
    let work = queries.work;
    Ok(Json(ClusterStats {
        running_queries: long(queries.running),
        blocked_queries: long(queries.blocked),
        queued_queries: long(queries.queued),
        active_coordinators: i64::from(serves),
        active_workers: long(workers.active_workers),
        running_drivers: long(queries.runnable_drivers),
        total_available_processors: long(workers.reported_cores + own_cores),
        reserved_memory: queries.user_memory_bytes as f64,
        total_input_rows: long(work.processed_rows),
        total_input_bytes: long(work.physical_input_bytes + work.network_input_bytes),
        total_cpu_time_secs: long(work.cpu_time_nanos / 1_000_000_000),
    }))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Node {
    node_id: String,
    node_ip: String,
    node_version: String,
    coordinator: bool,
    state: &'static str,
}

async fn nodes(State(readers): State<MonitorReaders>) -> Result<Json<Vec<Node>>, StatusCode> {
    let workers = readers.workers()?;
    let own = readers.coordinator_serves().then(|| Node {
        node_id: readers.identity.node_id().to_owned(),
        node_ip: readers.host.to_string(),
        node_version: readers.version.as_str().to_owned(),
        coordinator: true,
        state: "active",
    });
    let workers = workers.listed.into_iter().map(|worker| Node {
        node_id: worker.node_id,
        node_ip: worker.host,
        node_version: worker.node_version,
        coordinator: false,
        state: if worker.active { "active" } else { "inactive" },
    });
    Ok(Json(own.into_iter().chain(workers).collect()))
}

/// Trino shows JVM heap and threads here, which no node of this engine has.
async fn node_diagnostics(
    State(readers): State<MonitorReaders>,
    Path(node_id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    let workers = readers.workers()?.listed;
    let active = (readers.coordinator_serves() && readers.identity.node_id() == node_id)
        || workers
            .iter()
            .any(|worker| worker.active && worker.node_id == node_id);
    Ok(if active {
        StatusCode::NOT_IMPLEMENTED
    } else {
        StatusCode::NOT_FOUND
    })
}
