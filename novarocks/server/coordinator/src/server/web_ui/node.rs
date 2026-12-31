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

//! One node as Trino's worker page reads it. A value nobody measured is left
//! out, because the page would draw a null as zero.

// Design: ADR-0466 (docs/adr/ADR-0466-read-node-details-on-demand-and-name-process-memory-as-heap.md)
use super::MonitorReaders;
use crate::cluster_memory::Subscription;
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::get,
};
use futures::future::BoxFuture;
use novarocks_cluster_types::{NodeReading, WorkerProcessId};
use novarocks_config_value::DurationValue;
use novarocks_coordination::cluster_memory::MemoryInfo;
use novarocks_coordinator_rpc::{
    data_runtime::WorkerCalls, reads::read_task_info, transport::get_node_status,
};
use novarocks_execution_types::{RuntimeEndpoint, TaskIdentity, TaskInfo, TaskInfoUnavailable};
use novarocks_http_access::{AccessLevel, HttpAccess};
use novarocks_query::query_control::ClientQueryTime;
use novarocks_web_ui::QueryAccess;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

/// The memory reads of the coordinator wait as long.
const READ_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) fn routes(access: HttpAccess, readers: MonitorReaders) -> Router {
    let mut routes = Router::new();
    for (path, methods) in [
        ("/worker/:node_id/status", get(status)),
        ("/worker/:node_id/thread", get(threads)),
    ] {
        routes = access.route(routes, path, AccessLevel::WebUi, methods);
    }
    routes.with_state(readers)
}

/// What this process can learn about a worker.
pub(in crate::server) trait ClusterReadings: Send + Sync {
    /// The last memory report, unless the read after it failed.
    fn memory(&self, process: WorkerProcessId) -> Option<Arc<MemoryInfo>>;
    fn read(&self, process: WorkerProcessId) -> BoxFuture<'static, Option<NodeReading>>;
    /// Ask the process that ran the Task, once. `None` when it did not answer.
    fn task(
        &self,
        task: TaskIdentity,
        data_endpoint: &RuntimeEndpoint,
    ) -> BoxFuture<'static, Option<Result<TaskInfo, TaskInfoUnavailable>>>;
}

pub(in crate::server) struct WorkerReadings {
    pub calls: WorkerCalls,
    pub memory: Subscription,
}

impl ClusterReadings for WorkerReadings {
    fn memory(&self, process: WorkerProcessId) -> Option<Arc<MemoryInfo>> {
        let view = self.memory.clone().current();
        let node = view.nodes.get(&process)?;
        node.usable()?;
        Some(Arc::clone(&node.last_success.as_ref()?.reading))
    }

    fn read(&self, process: WorkerProcessId) -> BoxFuture<'static, Option<NodeReading>> {
        let view = self.memory.clone().current();
        let calls = self.calls.clone();
        Box::pin(async move {
            let endpoint = &view.nodes.get(&process)?.member.endpoint;
            let deadline = Instant::now() + READ_TIMEOUT;
            get_node_status(&calls, endpoint, process, deadline)
                .await
                .inspect_err(|error| tracing::debug!(%process, %error, "Node reading failed"))
                .ok()
        })
    }

    fn task(
        &self,
        task: TaskIdentity,
        data_endpoint: &RuntimeEndpoint,
    ) -> BoxFuture<'static, Option<Result<TaskInfo, TaskInfoUnavailable>>> {
        let calls = self.calls.clone();
        let data_endpoint = data_endpoint.clone();
        Box::pin(async move {
            let deadline = Instant::now() + READ_TIMEOUT;
            read_task_info(&calls, &data_endpoint, task, deadline)
                .await
                .inspect_err(|error| tracing::debug!(%task, %error, "Task reading failed"))
                .ok()
        })
    }
}

pub(super) struct Target {
    host: String,
    version: String,
    /// `None` is this coordinator.
    pub(super) worker: Option<WorkerProcessId>,
}

impl MonitorReaders {
    pub(super) fn active_node(&self, node_id: &str) -> Result<Target, StatusCode> {
        let workers = self.workers()?.listed;
        if self.coordinator_serves() && self.identity.node_id() == node_id {
            return Ok(Target {
                host: self.host.to_string(),
                version: self.version.as_str().to_owned(),
                worker: None,
            });
        }
        workers
            .into_iter()
            .find(|worker| worker.active && worker.node_id == node_id)
            .map(|worker| Target {
                host: worker.host,
                version: worker.node_version,
                worker: Some(worker.process_id),
            })
            .ok_or(StatusCode::NOT_FOUND)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NodeStatus {
    node_id: String,
    node_version: super::Version,
    environment: String,
    coordinator: bool,
    uptime: String,
    external_address: String,
    internal_address: String,
    memory_info: NodeMemory,
    processors: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    process_cpu_load: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    system_cpu_load: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    heap_used: Option<i64>,
    heap_available: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    non_heap_used: Option<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NodeMemory {
    available_processors: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pool: Option<Pool>,
}

/// Queries the viewer may not see count in the total alone.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Pool {
    max_bytes: i64,
    free_bytes: i64,
    reserved_bytes: i64,
    reserved_revocable_bytes: i64,
    query_memory_reservations: BTreeMap<String, i64>,
    query_memory_revocable_reservations: BTreeMap<String, i64>,
}

impl Pool {
    /// Balances can dip below zero for a moment while frees overtake charges.
    fn new(report: &MemoryInfo, queries: BTreeMap<String, i64>) -> Self {
        let max_bytes = super::long(report.capacity_bytes);
        let reserved_bytes = report.accounted_bytes.max(0);
        Self {
            max_bytes,
            free_bytes: (max_bytes - reserved_bytes).max(0),
            reserved_bytes,
            reserved_revocable_bytes: 0,
            query_memory_reservations: queries,
            query_memory_revocable_reservations: BTreeMap::new(),
        }
    }
}

async fn status(
    State(readers): State<MonitorReaders>,
    Path(node_id): Path<String>,
    QueryAccess(access): QueryAccess,
) -> Result<Json<NodeStatus>, StatusCode> {
    let node = readers.active_node(&node_id)?;
    let (reading, pool) = match node.worker {
        None => ((readers.own)(), None),
        Some(process) => {
            let cluster = readers
                .cluster
                .get()
                .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
            let reading = cluster.read(process).await;
            let reading = reading.ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
            let pool = match cluster.memory(process) {
                None => None,
                Some(report) => {
                    let visible = readers
                        .queries
                        .get()
                        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?
                        .visible_executions(
                            &access,
                            &report.balances.keys().copied().collect(),
                            ClientQueryTime::now(),
                        )
                        .await
                        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
                    let mut queries = BTreeMap::<String, i64>::new();
                    for (execution, id) in visible {
                        let held = queries.entry(id).or_default();
                        *held = held.saturating_add(report.balances[&execution].max(0));
                    }
                    Some(Pool::new(&report, queries))
                }
            };
            (reading, pool)
        }
    };
    Ok(Json(NodeStatus {
        node_id,
        node_version: super::Version {
            version: node.version,
        },
        environment: readers.environment,
        coordinator: node.worker.is_none(),
        uptime: DurationValue::succinct(reading.uptime).canonical_text(),
        external_address: node.host.clone(),
        internal_address: node.host,
        memory_info: NodeMemory {
            available_processors: reading.processors,
            pool,
        },
        processors: reading.processors,
        process_cpu_load: reading.process_cpu_load,
        system_cpu_load: reading.system_cpu_load,
        heap_used: reading.allocator_bytes.map(super::long),
        heap_available: super::long(reading.memory_limit_bytes),
        non_heap_used: reading.other_resident_bytes.map(super::long),
    }))
}

/// Trino answers with Java threads, which no node of this engine has.
async fn threads(
    State(readers): State<MonitorReaders>,
    Path(node_id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    readers
        .active_node(&node_id)
        .map(|_| StatusCode::NOT_IMPLEMENTED)
}
