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

//! Trino QueryInfo projection of one original client statement observation.

use crate::body;
use axum::{
    body::Body,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use chrono::{DateTime, SecondsFormat, Utc};
use novarocks_execution_types::StageId;
use novarocks_execution_types::{OperatorStats, TaskExecutionCounters};
use novarocks_query::{
    query_control::{
        ClientQueryDetail, ClientQueryDetailLookup, ClientQueryFailure, ClientQueryTime,
        StatementDetailAttempt, StatementDetailMissingReason, StatementDetailOperators,
        StatementDetailPlanNode, StatementDetailStage, StatementDetailTask,
        StatementMemoryStatistics, StatementStageState, StatementTaskAcceptance,
    },
    session_control::QueryControlService,
};
use serde::{
    Serialize, Serializer,
    ser::{SerializeMap, SerializeSeq, SerializeStruct},
};
use std::{sync::Arc, time::SystemTime};

pub(crate) async fn response(
    control: &QueryControlService,
    access: &novarocks_access_control::StatementAccess,
    id: &str,
    pruned: bool,
) -> Response {
    let Ok(detail) = control
        .visible_query_detail(access, id, pruned, ClientQueryTime::now())
        .await
    else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match detail {
        ClientQueryDetailLookup::Found(detail) => {
            encode(detail).unwrap_or_else(|_| StatusCode::SERVICE_UNAVAILABLE.into_response())
        }
        ClientQueryDetailLookup::Forbidden => StatusCode::FORBIDDEN.into_response(),
        ClientQueryDetailLookup::Missing => StatusCode::GONE.into_response(),
    }
}

fn encode(detail: ClientQueryDetail) -> Result<Response, serde_json::Error> {
    let bytes = serde_json::to_vec(&QueryInfo(&detail))?;
    let backing = Arc::new(DetailBody {
        bytes,
        _detail: detail,
    });
    let content = Bytes::from_owner(DetailBytes(Arc::clone(&backing)));
    let mut response = (
        [(header::CONTENT_TYPE, "application/json")],
        Body::from(content),
    )
        .into_response();
    body::retain_until_flush(&mut response, backing);
    Ok(response)
}

struct DetailBody {
    bytes: Vec<u8>,
    _detail: ClientQueryDetail,
}

struct DetailBytes(Arc<DetailBody>);

impl AsRef<[u8]> for DetailBytes {
    fn as_ref(&self) -> &[u8] {
        &self.0.bytes
    }
}

struct Sequence<I>(I);

impl<I> Serialize for Sequence<I>
where
    I: Iterator + Clone,
    I::Item: Serialize,
{
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.clone())
    }
}

fn timestamp(time: SystemTime) -> String {
    DateTime::<Utc>::from(time).to_rfc3339_opts(SecondsFormat::Millis, true)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QueryStats<'a> {
    create_time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_start_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    end_time: Option<String>,
    elapsed_time: String,
    queued_time: String,
    #[serde(flatten)]
    counters: Counters,
    #[serde(flatten)]
    memory: QueryMemoryStats,
    optimizer_rules_summaries: Vec<OptimizerRule<'a>>,
}

/// Fields of `QueryPlanOptimizerStatistics` in Trino 484. The time is in
/// nanoseconds.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OptimizerRule<'a> {
    rule: &'a str,
    invocations: u64,
    applied: u64,
    total_time: u64,
    failures: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QueryMemoryStats {
    #[serde(skip_serializing_if = "Option::is_none")]
    user_memory_reservation: Option<DataSizeBytes>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_memory_reservation: Option<DataSizeBytes>,
    revocable_memory_reservation: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    peak_user_memory_reservation: Option<DataSizeBytes>,
    #[serde(skip_serializing_if = "Option::is_none")]
    peak_total_memory_reservation: Option<DataSizeBytes>,
    peak_revocable_memory_reservation: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    peak_task_user_memory: Option<DataSizeBytes>,
    #[serde(skip_serializing_if = "Option::is_none")]
    peak_task_total_memory: Option<DataSizeBytes>,
    peak_task_revocable_memory: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    cumulative_user_memory: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    failed_cumulative_user_memory: Option<f64>,
}

impl From<StatementMemoryStatistics> for QueryMemoryStats {
    fn from(memory: StatementMemoryStatistics) -> Self {
        let user = memory.user_reservation_bytes.map(DataSizeBytes);
        let peak = memory.peak_user_reservation_bytes.map(DataSizeBytes);
        let task_peak = memory.peak_task_user_memory_bytes.map(DataSizeBytes);
        Self {
            user_memory_reservation: user,
            total_memory_reservation: user,
            revocable_memory_reservation: "0B",
            peak_user_memory_reservation: peak,
            peak_total_memory_reservation: peak,
            peak_revocable_memory_reservation: "0B",
            peak_task_user_memory: task_peak,
            peak_task_total_memory: task_peak,
            peak_task_revocable_memory: "0B",
            cumulative_user_memory: memory.cumulative_user_memory_byte_millis,
            failed_cumulative_user_memory: memory.failed_cumulative_user_memory_byte_millis,
        }
    }
}

#[derive(Serialize)]
struct ErrorCode {
    code: i32,
    name: &'static str,
    #[serde(rename = "type")]
    error_type: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FailureInfo<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    message: &'a str,
    error_code: ErrorCode,
    stack: [(); 0],
    suppressed: [(); 0],
}

impl From<ClientQueryFailure> for ErrorCode {
    fn from(failure: ClientQueryFailure) -> Self {
        Self {
            code: failure.code,
            name: failure.name,
            error_type: failure.error_type,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Counters {
    #[serde(skip_serializing_if = "Option::is_none")]
    total_drivers: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    queued_drivers: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    completed_drivers: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    processed_input_positions: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    physical_input_data_size: Option<DataSizeBytes>,
    #[serde(skip_serializing_if = "Option::is_none")]
    internal_network_input_data_size: Option<DataSizeBytes>,
    #[serde(skip_serializing_if = "Option::is_none")]
    physical_written_data_size: Option<DataSizeBytes>,
}

// Airlift's JSON DataSize representation preserves the exact byte count.
#[derive(Clone, Copy)]
struct DataSizeBytes(u64);

impl Serialize for DataSizeBytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&format_args!("{}B", self.0))
    }
}

impl From<TaskExecutionCounters> for Counters {
    fn from(counters: TaskExecutionCounters) -> Self {
        Self {
            total_drivers: counters.total_drivers,
            queued_drivers: counters.queued_drivers,
            completed_drivers: counters.completed_drivers,
            processed_input_positions: counters.processed_rows,
            physical_input_data_size: counters.physical_input_bytes.map(DataSizeBytes),
            internal_network_input_data_size: counters
                .internal_network_input_bytes
                .map(DataSizeBytes),
            physical_written_data_size: counters.physical_written_bytes.map(DataSizeBytes),
        }
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
struct MissingScope<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stage_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan_node_id: Option<i32>,
}

impl<'a> MissingScope<'a> {
    const STATEMENT: Self = Self {
        execution_id: None,
        attempt_id: None,
        stage_id: None,
        task_id: None,
        plan_node_id: None,
    };
}

#[derive(Clone, Copy, Serialize)]
struct Missing<'a> {
    scope: MissingScope<'a>,
    reason: &'static str,
}

impl<'a> Missing<'a> {
    fn new(scope: MissingScope<'a>, reason: StatementDetailMissingReason) -> Self {
        Self {
            scope,
            reason: reason.as_str(),
        }
    }
}

#[derive(Serialize)]
struct Observation<M> {
    state: &'static str,
    missing: M,
}

struct QueryInfo<'a>(&'a ClientQueryDetail);

impl Serialize for QueryInfo<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let detail = self.0;
        let base = &detail.observation;
        let query_id = base.query_id.as_str();
        let stats = QueryStats {
            create_time: timestamp(base.created),
            execution_start_time: detail.execution_started.map(timestamp),
            end_time: base.end.map(timestamp),
            elapsed_time: format!("{}ms", detail.elapsed.as_millis()),
            queued_time: format!("{}ms", base.queued.as_millis()),
            counters: detail.execution.counters.into(),
            memory: detail.execution.memory.into(),
            optimizer_rules_summaries: detail
                .optimizer_rules
                .iter()
                .map(|rule| OptimizerRule {
                    rule: &rule.rule,
                    invocations: rule.invocations,
                    applied: rule.applied,
                    total_time: rule.total_nanos,
                    failures: rule.failures,
                })
                .collect(),
        };
        let mut query = serializer.serialize_map(None)?;
        query.serialize_entry("queryId", query_id)?;
        query.serialize_entry("state", base.state.as_str())?;
        if let Some(group) = base.admission.as_ref().and_then(|a| a.admission.group()) {
            query.serialize_entry("resourceGroupId", group.segments())?;
        }
        query.serialize_entry("queryStats", &stats)?;
        query.serialize_entry("pruned", &detail.pruned)?;
        if let Some(text) = base.query.as_ref() {
            query.serialize_entry("query", text.as_str())?;
        }
        if let Some(failure) = base.error {
            query.serialize_entry("errorCode", &ErrorCode::from(failure))?;
            if let Some(message) = &detail.failure_message {
                query.serialize_entry(
                    "failureInfo",
                    &FailureInfo {
                        kind: failure.name,
                        message: message.as_str(),
                        error_code: failure.into(),
                        stack: [],
                        suppressed: [],
                    },
                )?;
            }
        }
        if let Some(attempt) = detail.attempts.iter().find(|attempt| attempt.output) {
            query.serialize_entry("stages", &Graph::new(query_id, attempt, detail.pruned))?;
        } else if let Some(root) = &detail.pruned_output_stage {
            let stage_id = format!("{query_id}.{}", root.output_number);
            query.serialize_entry("stages", &RootSummary { stage_id, root })?;
        }
        query.serialize_entry("nova", &QueryNova { query_id, detail })?;
        query.end()
    }
}

#[derive(Serialize)]
struct ResultBytes {
    retained: u64,
    buffer: u64,
    snapshot: u64,
    internal: u64,
    replay: u64,
    response: u64,
}

impl ResultBytes {
    fn new(retained: u64, [buffer, snapshot, internal, replay, response]: [u64; 5]) -> Self {
        Self {
            retained,
            buffer,
            snapshot,
            internal,
            replay,
            response,
        }
    }
}

struct QueryNova<'a> {
    query_id: &'a str,
    detail: &'a ClientQueryDetail,
}

impl Serialize for QueryNova<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let detail = self.detail;
        let mut nova = serializer.serialize_map(None)?;
        if let Some(admission) = &detail.observation.admission {
            let base = &detail.observation;
            if admission.admission.group().is_some() {
                nova.serialize_entry(
                    "resourceGroupWaitMillis",
                    &base.resource_group_wait.as_millis(),
                )?;
                for (field, event) in [
                    ("queuedAt", admission.admission.queued_at()),
                    ("dequeuedAt", admission.admission.dequeued_at()),
                    ("grantedAt", admission.admission.granted_at()),
                    ("releasedAt", admission.admission.released_at()),
                ] {
                    if let Some(time) = event.and_then(|event| base.group_event_time(event)) {
                        nova.serialize_entry(field, &timestamp(time))?;
                    }
                }
                if admission.admission.released_at().is_some() && base.end.is_some() {
                    let reason = base
                        .error
                        .map_or_else(|| base.state.as_str(), |error| error.name);
                    nova.serialize_entry("releaseReason", reason)?;
                }
            }
            let bytes = admission.results.snapshot();
            nova.serialize_entry(
                "resultBytes",
                &ResultBytes::new(bytes.retained_bytes, bytes.current_bytes),
            )?;
            nova.serialize_entry(
                "peakResultBytes",
                &ResultBytes::new(bytes.peak_retained_bytes, bytes.peak_bytes),
            )?;
        }
        if let Some(nodes) = detail.execution.nodes {
            nova.serialize_entry("nodes", &nodes)?;
        }
        let reason = if detail.storage_unavailable {
            Some(StatementDetailMissingReason::StorageUnavailable)
        } else if detail.observation.end.is_none() && detail.attempts.is_empty() {
            Some(StatementDetailMissingReason::Pending)
        } else {
            None
        };
        let pending = detail.attempts.iter().any(|attempt| {
            attempt
                .stages
                .iter()
                .flat_map(|stage| stage.tasks.iter())
                .any(|task| {
                    matches!(
                        task.operators,
                        StatementDetailOperators::Missing(StatementDetailMissingReason::Pending)
                    )
                })
        });
        let state = if detail.observation.end.is_none() {
            "running"
        } else if pending {
            "pending"
        } else {
            "settled"
        };
        nova.serialize_entry(
            "observation",
            &Observation {
                state,
                missing: QueryMissing {
                    statement: reason,
                    attempts: if detail.pruned { &[] } else { &detail.attempts },
                },
            },
        )?;
        if !detail.pruned {
            nova.serialize_entry(
                "executions",
                &Executions {
                    query_id: self.query_id,
                    attempts: &detail.attempts,
                },
            )?;
        }
        nova.end()
    }
}

struct QueryMissing<'a> {
    statement: Option<StatementDetailMissingReason>,
    attempts: &'a [StatementDetailAttempt],
}

impl Serialize for QueryMissing<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut missing = serializer.serialize_seq(None)?;
        if let Some(reason) = self.statement {
            missing.serialize_element(&Missing::new(MissingScope::STATEMENT, reason))?;
        }
        for attempt in self.attempts {
            if let Err(reason) = attempt.plan {
                let execution_id = attempt.execution.query_id().to_string();
                let scope = MissingScope {
                    execution_id: Some(&execution_id),
                    attempt_id: Some(attempt.execution.attempt_id().get()),
                    ..MissingScope::STATEMENT
                };
                missing.serialize_element(&Missing::new(scope, reason))?;
            }
        }
        missing.end()
    }
}

struct Executions<'a> {
    query_id: &'a str,
    attempts: &'a [StatementDetailAttempt],
}

impl Serialize for Executions<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let groups = self
            .attempts
            .chunk_by(|left, right| left.execution.query_id() == right.execution.query_id());
        serializer.collect_seq(groups.map(|attempts| Execution {
            query_id: self.query_id,
            attempts,
        }))
    }
}

struct Execution<'a> {
    query_id: &'a str,
    attempts: &'a [StatementDetailAttempt],
}

impl Serialize for Execution<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let execution_id = self.attempts[0].execution.query_id().to_string();
        let mut execution = serializer.serialize_struct("Execution", 2)?;
        execution.serialize_field("executionId", &execution_id)?;
        execution.serialize_field(
            "attempts",
            &Sequence(
                self.attempts
                    .iter()
                    .map(|attempt| Attempt(Graph::new(self.query_id, attempt, false))),
            ),
        )?;
        execution.end()
    }
}

struct Attempt<'a>(Graph<'a>);

impl Serialize for Attempt<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let graph = &self.0;
        let attempt = graph.attempt;
        let mut result = serializer.serialize_map(None)?;
        result.serialize_entry("attemptId", &attempt.execution.attempt_id().get())?;
        result.serialize_entry(
            "role",
            if attempt.output {
                "output"
            } else {
                "auxiliary"
            },
        )?;
        if attempt.analyzed {
            result.serialize_entry("analyzed", &true)?;
        }
        if attempt.output {
            result.serialize_entry("stagesRef", "/stages")?;
        } else {
            result.serialize_entry("stages", graph)?;
        }
        let edges = attempt
            .plan
            .as_ref()
            .ok()
            .into_iter()
            .flat_map(|plan| plan.edges.iter());
        result.serialize_entry(
            "edges",
            &Sequence(edges.map(|edge| Edge {
                edge_id: edge.id.get(),
                source_stage_id: graph.stage_id(edge.source),
                target_stage_id: graph.stage_id(edge.target),
                target_plan_node_id: edge.target_node.get(),
            })),
        )?;
        result.end()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Edge {
    edge_id: u32,
    source_stage_id: String,
    target_stage_id: String,
    target_plan_node_id: i32,
}

struct Graph<'a> {
    query_id: &'a str,
    attempt: &'a StatementDetailAttempt,
    pruned: bool,
}

impl<'a> Graph<'a> {
    fn new(query_id: &'a str, attempt: &'a StatementDetailAttempt, pruned: bool) -> Self {
        Self {
            query_id,
            attempt,
            pruned,
        }
    }

    fn stage_id(&self, stage: StageId) -> String {
        if !self.attempt.output {
            return stage.to_string();
        }
        let number = self
            .attempt
            .stages
            .iter()
            .find(|row| row.id == stage)
            .expect("edge endpoints are original stage members")
            .output_number;
        format!("{}.{number}", self.query_id)
    }
}

impl Serialize for Graph<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut graph = serializer.serialize_struct("StagesInfo", 2)?;
        graph.serialize_field("outputStageId", &self.stage_id(self.attempt.root))?;
        let stages = self
            .attempt
            .stages
            .iter()
            .map(|stage| Stage { graph: self, stage });
        graph.serialize_field("stages", &Sequence(stages))?;
        graph.end()
    }
}

struct Stage<'a> {
    graph: &'a Graph<'a>,
    stage: &'a StatementDetailStage,
}

fn standard_stage_state(state: StatementStageState) -> Option<&'static str> {
    match state {
        StatementStageState::Planned
        | StatementStageState::Running
        | StatementStageState::Finished
        | StatementStageState::Aborted
        | StatementStageState::Failed => Some(state.as_str()),
        StatementStageState::Pending
        | StatementStageState::Canceled
        | StatementStageState::Aborting => None,
    }
}

struct RootSummary<'a> {
    stage_id: String,
    root: &'a StatementDetailStage,
}

impl Serialize for RootSummary<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut graph = serializer.serialize_struct("StagesInfo", 2)?;
        graph.serialize_field("outputStageId", &self.stage_id)?;
        graph.serialize_field("stages", &[self.stage()])?;
        graph.end()
    }
}

impl RootSummary<'_> {
    fn stage(&self) -> RootStage<'_> {
        RootStage(self)
    }
}

struct RootStage<'a>(&'a RootSummary<'a>);

impl Serialize for RootStage<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut stage = serializer.serialize_map(None)?;
        stage.serialize_entry("stageId", &self.0.stage_id)?;
        let root = self.0.root;
        if let Some(state) = root.state.and_then(standard_stage_state) {
            stage.serialize_entry("state", state)?;
        }
        stage.serialize_entry("stageStats", &Counters::from(root.counters))?;
        stage.serialize_entry("subStages", &[] as &[&str])?;
        stage.serialize_entry(
            "nova",
            &StageNova {
                original: root,
                nodes: None,
            },
        )?;
        stage.end()
    }
}

#[derive(Serialize)]
struct NativeStageState {
    state: &'static str,
}

impl Serialize for Stage<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let graph = self.graph;
        let original = self.stage;
        let stage_id = graph.stage_id(original.id);
        let mut stage = serializer.serialize_map(None)?;
        stage.serialize_entry("stageId", &stage_id)?;
        if let Some(state) = original.state.and_then(standard_stage_state) {
            stage.serialize_entry("state", state)?;
        }
        stage.serialize_entry("stageStats", &Counters::from(original.counters))?;
        let plan = (!graph.pruned)
            .then(|| graph.attempt.plan.as_ref().ok())
            .flatten();
        let upstream = original
            .upstream
            .iter()
            .enumerate()
            .filter(|(index, stage)| !graph.pruned && !original.upstream[..*index].contains(stage))
            .map(|(_, stage)| graph.stage_id(*stage));
        stage.serialize_entry("subStages", &Sequence(upstream))?;
        let execution_id = graph.attempt.execution.query_id().to_string();
        let attempt_id = graph.attempt.execution.attempt_id().get();
        let scope = MissingScope {
            execution_id: Some(&execution_id),
            attempt_id: Some(attempt_id),
            stage_id: Some(&stage_id),
            ..MissingScope::STATEMENT
        };
        if !graph.pruned {
            stage.serialize_entry(
                "tasks",
                &Sequence(original.tasks.iter().map(|task| Task { task, scope })),
            )?;
        }
        let nodes = plan
            .and_then(|plan| plan.stages.iter().find(|row| row.stage == original.id))
            .map(|row| &row.nodes[..]);
        stage.serialize_entry("nova", &StageNova { original, nodes })?;
        stage.end()
    }
}

struct StageNova<'a> {
    original: &'a StatementDetailStage,
    nodes: Option<&'a [StatementDetailPlanNode]>,
}

impl Serialize for StageNova<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut nova = serializer.serialize_map(None)?;
        nova.serialize_entry("stageId", &self.original.id.get())?;
        if let Some(state) = self.original.state {
            nova.serialize_entry("state", state.as_str())?;
        }
        if let Some(nodes) = self.nodes {
            nova.serialize_entry("planNodes", &Sequence(nodes.iter().map(PlanNode)))?;
        }
        nova.end()
    }
}

struct PlanNode<'a>(&'a StatementDetailPlanNode);

impl Serialize for PlanNode<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let node = self.0;
        let mut result = serializer.serialize_map(None)?;
        result.serialize_entry("planNodeId", &node.id.get())?;
        result.serialize_entry("kind", node.kind.as_str())?;
        if let Some(relation) = node.relation.as_deref() {
            result.serialize_entry("relation", relation)?;
        }
        result.serialize_entry(
            "inputs",
            &Sequence(node.inputs.iter().map(|input| PlanInput {
                role: input.role,
                plan_node_id: input.node.get(),
            })),
        )?;
        result.end()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlanInput {
    role: &'static str,
    plan_node_id: i32,
}

struct Task<'a> {
    task: &'a StatementDetailTask,
    scope: MissingScope<'a>,
}

impl Serialize for Task<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut result = serializer.serialize_map(None)?;
        if let Some(status) = &self.task.status {
            result.serialize_entry(
                "taskStatus",
                &NativeStageState {
                    state: status.state().as_str(),
                },
            )?;
        }
        result.serialize_entry("nova", &TaskNova(self))?;
        result.end()
    }
}

#[derive(Serialize)]
struct VersionedCounters {
    version: u64,
    #[serde(flatten)]
    counters: Counters,
}

struct TaskNova<'a>(&'a Task<'a>);

impl Serialize for TaskNova<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let task = self.0.task;
        let task_id = task.identity.task_id().get();
        let scope = MissingScope {
            task_id: Some(task_id),
            ..self.0.scope
        };
        let mut nova = serializer.serialize_map(None)?;
        nova.serialize_entry("taskId", &task_id)?;
        nova.serialize_entry(
            "workerProcessId",
            &task.identity.worker_process_id().to_string(),
        )?;
        if let Some(acceptance) = task.acceptance {
            nova.serialize_entry(
                "acceptance",
                match acceptance {
                    StatementTaskAcceptance::Accepted => "accepted",
                    StatementTaskAcceptance::Rejected => "rejected",
                },
            )?;
        }
        if let Some((version, counters)) = task.status.as_ref().and_then(|status| {
            status
                .execution_counters()
                .map(|counters| (status.version().get(), counters))
        }) {
            nova.serialize_entry(
                "taskCounters",
                &VersionedCounters {
                    version,
                    counters: counters.into(),
                },
            )?;
        }
        if let Some(exit) = &task.final_counters {
            nova.serialize_entry(
                "exitCounters",
                &VersionedCounters {
                    version: exit.version().get(),
                    counters: exit.final_counters().into(),
                },
            )?;
        }
        match &task.operators {
            StatementDetailOperators::Available(info) => {
                let statistics = info.operator_stats();
                nova.serialize_entry(
                    "operatorSummaries",
                    &Sequence(statistics.iter().map(Operator)),
                )?;
                let missing_all = info
                    .operator_stats_truncated()
                    .then_some(Missing::new(scope, StatementDetailMissingReason::Truncated));
                let missing_counter = statistics
                    .iter()
                    .filter(|operator| operator.counters_truncated())
                    .map(|operator| {
                        Missing::new(
                            MissingScope {
                                plan_node_id: Some(operator.plan_node_id()),
                                ..scope
                            },
                            StatementDetailMissingReason::Truncated,
                        )
                    });
                nova.serialize_entry(
                    "observation",
                    &Observation {
                        state: "settled",
                        missing: Sequence(missing_all.into_iter().chain(missing_counter)),
                    },
                )?;
            }
            StatementDetailOperators::Missing(reason) => {
                let state = if *reason == StatementDetailMissingReason::Pending {
                    if task
                        .status
                        .as_ref()
                        .is_some_and(|status| !status.is_terminal())
                        && task.final_counters.is_none()
                    {
                        "running"
                    } else {
                        "pending"
                    }
                } else {
                    "settled"
                };
                nova.serialize_entry(
                    "observation",
                    &Observation {
                        state,
                        missing: [Missing::new(scope, *reason)],
                    },
                )?;
            }
        }
        nova.end()
    }
}

struct Operator<'a>(&'a OperatorStats);

impl Serialize for Operator<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let owner = self.0;
        let mut summary = serializer.serialize_map(None)?;
        summary.serialize_entry("planNodeId", &owner.plan_node_id())?;
        summary.serialize_entry("operatorKind", owner.operator().as_str())?;
        if let Some(rows) = owner.input_rows() {
            summary.serialize_entry("inputPositions", &rows)?;
        }
        if let Some(rows) = owner.output_rows() {
            summary.serialize_entry("outputPositions", &rows)?;
        }
        summary.serialize_entry("metrics", &Metrics(owner))?;
        summary.end()
    }
}

struct Metrics<'a>(&'a OperatorStats);

impl Serialize for Metrics<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut metrics = serializer.serialize_map(None)?;
        for counter in self.0.counters() {
            metrics.serialize_entry(counter.name().as_str(), &counter.value())?;
        }
        metrics.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::{OperatorCounter, SafeDetail};
    use novarocks_query::query_control::{
        ClientQueryConclusion, ClientQueryHistoryConfig, ClientQueryText, ClientQueryTextTracker,
        QueryApplicationControl, USER_CANCELED,
    };

    #[test]
    fn encodes_exact_positions_bytes_and_missing_metrics() {
        let counters = Counters::from(TaskExecutionCounters {
            total_drivers: Some(2),
            running_drivers: Some(1),
            physical_input_bytes: Some(1024),
            physical_written_bytes: Some(0),
            ..TaskExecutionCounters::default()
        });
        let stats = serde_json::to_value(counters).unwrap();
        assert_eq!(stats["totalDrivers"], 2);
        assert_eq!(stats["physicalInputDataSize"], "1024B");
        assert_eq!(stats["physicalWrittenDataSize"], "0B");
        assert!(stats.get("runningDrivers").is_none());
        assert!(stats.get("processedInputPositions").is_none());

        let info = OperatorStats::new(3, SafeDetail::new("scan").unwrap())
            .with_output_rows(0)
            .with_counters(vec![OperatorCounter::new(
                SafeDetail::new("readerCloses").unwrap(),
                0,
            )]);
        let operator = serde_json::to_value(Operator(&info)).unwrap();
        assert_eq!(operator["planNodeId"], 3);
        assert_eq!(operator["outputPositions"], 0);
        assert_eq!(operator["metrics"]["readerCloses"], 0);
        assert!(operator.get("inputPositions").is_none());
        assert!(operator["metrics"].get("readerOpens").is_none());

        assert_eq!(
            standard_stage_state(StatementStageState::Finished),
            Some("FINISHED")
        );
        assert_eq!(standard_stage_state(StatementStageState::Pending), None);
    }

    #[tokio::test]
    async fn optimizer_rules_have_the_fields_and_numbers_of_trino() {
        use novarocks_query::optimizer_rules::OptimizerRuleSummary;
        let control = QueryControlService::new(Arc::new(
            QueryApplicationControl::with_client_query_history(
                novarocks_cluster_types::testkit::coordinator_process_id(),
                ClientQueryHistoryConfig::default(),
            ),
        ));
        let registration = control
            .register_client_query(
                control.mint_client_query_id(),
                novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
                None,
                None,
                ClientQueryTime::now(),
            )
            .unwrap();
        let ClientQueryDetailLookup::Found(mut detail) = control
            .visible_query_detail(
                &crate::fixtures::access("root"),
                registration.id().as_str(),
                false,
                ClientQueryTime::now(),
            )
            .await
            .unwrap()
        else {
            panic!("the query is visible");
        };
        let summaries = |detail: &ClientQueryDetail| {
            let info = serde_json::to_value(QueryInfo(detail)).unwrap();
            info["queryStats"]["optimizerRulesSummaries"].clone()
        };
        assert_eq!(summaries(&detail), serde_json::json!([]));
        detail.optimizer_rules = vec![OptimizerRuleSummary {
            rule: "ReorderJoins".into(),
            invocations: 3,
            applied: 2,
            total_nanos: 1_500_000,
            failures: 1,
        }];
        assert_eq!(
            summaries(&detail),
            serde_json::json!([{
                "rule": "ReorderJoins",
                "invocations": 3,
                "applied": 2,
                "totalTime": 1_500_000,
                "failures": 1,
            }])
        );
    }

    #[tokio::test]
    async fn local_limit_details_never_infer_the_message_from_the_shared_code() {
        let control = QueryControlService::new(Arc::new(
            QueryApplicationControl::with_client_query_history(
                novarocks_cluster_types::testkit::coordinator_process_id(),
                ClientQueryHistoryConfig::default(),
            ),
        ));
        let failure = ClientQueryFailure {
            code: 131_079,
            name: "EXCEEDED_LOCAL_MEMORY_LIMIT",
            error_type: "INSUFFICIENT_RESOURCES",
        };
        for message in [
            None,
            Some("Query exceeded per-node memory limit of 100kB [Allocated: 90kB, Delta: 20kB]"),
            Some(
                "Worker process reached its memory limit of 16GB (jemalloc resident after purge 17GB)",
            ),
        ] {
            let registration = control
                .register_client_query(
                    control.mint_client_query_id(),
                    novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
                    None,
                    None,
                    ClientQueryTime::now(),
                )
                .unwrap();
            control
                .settle_client_query(
                    &registration,
                    ClientQueryConclusion::Failed(failure),
                    ClientQueryTime::now(),
                )
                .unwrap();
            if let Some(message) = message {
                registration.retain_public_failure(failure, message);
            }
            let reply = response(
                &control,
                &crate::fixtures::access("root"),
                registration.id().as_str(),
                false,
            )
            .await;
            let body = axum::body::to_bytes(reply.into_body(), usize::MAX)
                .await
                .unwrap();
            let detail: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(detail["errorCode"]["code"], failure.code);
            assert_eq!(detail["errorCode"]["name"], failure.name);
            match message {
                Some(message) => assert_eq!(detail["failureInfo"]["message"], message),
                None => assert!(detail.get("failureInfo").is_none()),
            }
        }
    }

    #[tokio::test]
    async fn history_backing_lives_through_socket_flush_and_frame_aliases() {
        use hyper::body::Body as HttpBody;
        use std::{future::poll_fn, pin::Pin};

        let control = QueryControlService::new(Arc::new(
            QueryApplicationControl::with_client_query_history(
                novarocks_cluster_types::testkit::coordinator_process_id(),
                ClientQueryHistoryConfig {
                    max_history: 0,
                    min_expire_age: std::time::Duration::from_secs(10),
                    ..Default::default()
                },
            ),
        ));
        let id = control.mint_client_query_id();
        let query_id = id.as_str().to_owned();
        let text = ClientQueryText::new("SELECT 274".to_owned());
        let tracker = ClientQueryTextTracker::default();
        text.observe_original_backing(&tracker);
        let registration = control
            .register_client_query(
                id,
                novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
                None,
                Some(&text),
                ClientQueryTime::now(),
            )
            .unwrap();
        let finished = std::time::Instant::now();
        control
            .settle_client_query(
                &registration,
                ClientQueryConclusion::Failed(USER_CANCELED),
                ClientQueryTime::new(finished, SystemTime::now()),
            )
            .unwrap();
        drop(text);
        drop(registration);
        let response = response(&control, &crate::fixtures::access("root"), &query_id, false).await;
        assert_eq!(response.status(), StatusCode::OK);
        let deadlines = body::WriteDeadlines::new(body::WRITE_TIMEOUT);
        let mut stream = deadlines.wrap(response).into_body();

        let expired =
            control.evict_client_query_history(finished + std::time::Duration::from_secs(10));
        assert_eq!(expired.rows, 0);
        assert_eq!(tracker.status().backings, 1);
        let frame = poll_fn(|context| Pin::new(&mut stream).poll_frame(context))
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(json["queryId"], query_id);
        assert_eq!(json["query"], "SELECT 274");
        assert_eq!(json["state"], "FAILED");
        assert_eq!(json["errorCode"]["name"], USER_CANCELED.name);
        assert!(json.get("failureInfo").is_none());
        drop(stream);
        deadlines.flushed();
        assert_eq!(tracker.status().backings, 1);
        drop(frame);
        assert_eq!(tracker.status().backings, 0);
        assert_eq!(
            super::response(&control, &crate::fixtures::access("root"), &query_id, false)
                .await
                .status(),
            StatusCode::GONE,
        );
    }
}
