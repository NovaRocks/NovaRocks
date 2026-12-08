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

use crate::statement_detail_directive::{
    Comparison, Node, Reduction, Scope, StatementDetailDirective,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashSet};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Detail {
    pruned: bool,
    stages: Option<StageGraph>,
    nova: DetailNova,
}

#[derive(Debug, Deserialize)]
struct DetailNova {
    nodes: Option<u64>,
    executions: Option<Vec<Execution>>,
    observation: Observation,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Execution {
    execution_id: String,
    attempts: Vec<Attempt>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Attempt {
    attempt_id: u64,
    role: AttemptRole,
    #[serde(default)]
    analyzed: bool,
    stages_ref: Option<String>,
    stages: Option<StageGraph>,
    edges: Option<Vec<Edge>>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum AttemptRole {
    Output,
    Auxiliary,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Edge {
    source_stage_id: String,
    target_stage_id: String,
    target_plan_node_id: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StageGraph {
    output_stage_id: String,
    stages: Vec<Stage>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Stage {
    stage_id: String,
    nova: Option<StageNova>,
    tasks: Option<Vec<Task>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StageNova {
    plan_nodes: Option<Vec<PlanNode>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlanNode {
    plan_node_id: u64,
    kind: String,
    relation: Option<String>,
    inputs: Vec<PlanInput>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlanInput {
    role: String,
    plan_node_id: u64,
}

#[derive(Debug, Deserialize)]
struct Task {
    nova: TaskNova,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TaskNova {
    task_id: u64,
    backend_process_id: Option<String>,
    acceptance: Option<Acceptance>,
    operator_summaries: Option<Vec<Operator>>,
    observation: Observation,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Acceptance {
    Accepted,
    Rejected,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Operator {
    plan_node_id: u64,
    operator_kind: String,
    input_positions: Option<Value>,
    output_positions: Option<Value>,
    metrics: Option<serde_json::Map<String, Value>>,
}

impl Operator {
    fn value(&self, name: &str) -> Result<Option<u64>, String> {
        let field = match name {
            "inputPositions" => self.input_positions.as_ref(),
            "outputPositions" => self.output_positions.as_ref(),
            _ => self.metrics.as_ref().and_then(|metrics| metrics.get(name)),
        };
        field
            .map(|raw| {
                raw.as_u64().ok_or_else(|| {
                    format!(
                        "metric {name} on node {} is not a nonnegative integer: {raw}",
                        self.plan_node_id
                    )
                })
            })
            .transpose()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum ObservationState {
    Running,
    Pending,
    Settled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum MissingReason {
    Pending,
    Lost,
    Truncated,
    StorageUnavailable,
    Unavailable,
}

impl MissingReason {
    fn name(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Lost => "lost",
            Self::Truncated => "truncated",
            Self::StorageUnavailable => "storageUnavailable",
            Self::Unavailable => "unavailable",
        }
    }
}

#[derive(Debug, Deserialize)]
struct Observation {
    state: ObservationState,
    missing: Vec<Missing>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Missing {
    scope: ObservationScope,
    reason: MissingReason,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ObservationScope {
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stage_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan_node_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metric: Option<String>,
}

impl ObservationScope {
    fn intersects(&self, target: &Self) -> bool {
        fn agrees<T: PartialEq>(left: Option<&T>, right: Option<&T>) -> bool {
            left.zip(right).is_none_or(|(left, right)| left == right)
        }
        agrees(self.execution_id.as_ref(), target.execution_id.as_ref())
            && agrees(self.attempt_id.as_ref(), target.attempt_id.as_ref())
            && agrees(self.stage_id.as_ref(), target.stage_id.as_ref())
            && agrees(self.task_id.as_ref(), target.task_id.as_ref())
            && agrees(self.plan_node_id.as_ref(), target.plan_node_id.as_ref())
            && agrees(self.metric.as_ref(), target.metric.as_ref())
    }
}

#[derive(Debug, Serialize)]
struct Contribution {
    scope: ObservationScope,
    backend_process_id: String,
    value: u64,
}

#[derive(Debug, Serialize)]
struct Gap {
    scope: ObservationScope,
    reason: String,
    missing: Vec<Missing>,
    pending: bool,
}

#[derive(Debug, Default, Serialize)]
pub(super) struct Observed {
    selected: Vec<ObservationScope>,
    contributions: Vec<Contribution>,
    distinct_positive_backend_processes: BTreeSet<String>,
    pub(super) observed_value: Option<Value>,
    gaps: Vec<Gap>,
    explicit_no_backend_work: bool,
}

impl Observed {
    fn gap(
        &mut self,
        scope: ObservationScope,
        reason: impl Into<String>,
        observations: &[&Observation],
    ) {
        let mut missing = Vec::new();
        for item in observations
            .iter()
            .flat_map(|observation| &observation.missing)
        {
            if item.scope.intersects(&scope) && !missing.contains(item) {
                missing.push(item.clone());
            }
        }
        let pending = !missing.is_empty()
            && missing
                .iter()
                .all(|item| item.reason == MissingReason::Pending);
        self.gaps.push(Gap {
            scope,
            reason: reason.into(),
            missing,
            pending,
        });
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case", tag = "state", content = "reason")]
pub(super) enum Verdict {
    Passed,
    Pending(String),
    Failed(String),
}

fn has_exact_no_backend_work(detail: &Detail, executions: &[Execution]) -> bool {
    detail.nova.nodes == Some(0)
        && detail.nova.observation.state == ObservationState::Settled
        && detail.nova.observation.missing.is_empty()
        && executions
            .iter()
            .flat_map(|execution| &execution.attempts)
            .all(|attempt| {
                graph(detail, attempt).is_ok_and(|graph| {
                    graph.stages.iter().all(|stage| {
                        stage.tasks.as_ref().is_some_and(|tasks| {
                            tasks
                                .iter()
                                .all(|task| task.nova.acceptance == Some(Acceptance::Rejected))
                        })
                    })
                })
            })
}

fn graph<'a>(detail: &'a Detail, attempt: &'a Attempt) -> Result<&'a StageGraph, &'static str> {
    match (attempt.stages_ref.as_deref(), attempt.stages.as_ref()) {
        (Some("/stages"), None) if attempt.role == AttemptRole::Output => detail
            .stages
            .as_ref()
            .ok_or("output plan stages are missing"),
        (None, Some(graph)) => Ok(graph),
        (None, None) => Err("attempt plan stages are missing"),
        _ => Err("invalid attempt stages reference"),
    }
}

fn plan_node(nodes: &[PlanNode], id: u64) -> Result<&PlanNode, String> {
    let mut matches = nodes.iter().filter(|node| node.plan_node_id == id);
    match (matches.next(), matches.next()) {
        (Some(node), None) => Ok(node),
        (None, _) => Err(format!("plan input refers to missing node {id}")),
        _ => Err(format!("plan input refers to ambiguous node {id}")),
    }
}

fn join_probe<'a>(
    graph: &StageGraph,
    stage: &Stage,
    join: &PlanNode,
    nodes: &'a [PlanNode],
    edges: &[Edge],
) -> Result<&'a PlanNode, String> {
    let unique_input = |role| {
        let mut inputs = join.inputs.iter().filter(|input| input.role == role);
        match (inputs.next(), inputs.next()) {
            (Some(input), None) => Ok(input.plan_node_id),
            _ => Err(format!("partitioned join must have a unique {role} input")),
        }
    };
    let mut id = unique_input("probe")?;
    let mut visited = HashSet::new();
    let receiver = loop {
        if !visited.insert(id) {
            return Err("cycle in partitioned join probe input".into());
        }
        let node = plan_node(nodes, id)?;
        if node.kind == "remoteSource" {
            break node;
        }
        let [input] = node.inputs.as_slice() else {
            return Err("partitioned join probe has no uniquely attributable remote input".into());
        };
        if input.role != "input" {
            return Err("partitioned join probe crosses a non-unary input role".into());
        }
        id = input.plan_node_id;
    };
    if !receiver.inputs.is_empty() {
        return Err("partitioned join probe receiver also has a local input".into());
    }
    let mut stack = vec![unique_input("build")?];
    visited.clear();
    while let Some(id) = stack.pop() {
        if !visited.insert(id) {
            continue;
        }
        if id == receiver.plan_node_id {
            return Err("partitioned join build and probe share the same receiver".into());
        }
        stack.extend(
            plan_node(nodes, id)?
                .inputs
                .iter()
                .map(|input| input.plan_node_id),
        );
    }
    let mut incoming = edges
        .iter()
        .filter(|edge| {
            edge.target_stage_id == stage.stage_id
                && edge.target_plan_node_id == receiver.plan_node_id
        })
        .peekable();
    if incoming.peek().is_none()
        || incoming.any(|edge| {
            edge.source_stage_id == stage.stage_id
                || !graph
                    .stages
                    .iter()
                    .any(|source| source.stage_id == edge.source_stage_id)
        })
    {
        return Err("partitioned join probe receiver has no valid incoming exchange edge".into());
    }
    Ok(receiver)
}

fn read_attempt(
    directive: &StatementDetailDirective,
    detail: &Detail,
    execution: &Execution,
    attempt: &Attempt,
    observed: &mut Observed,
) -> Result<(), String> {
    let scope = ObservationScope {
        execution_id: Some(execution.execution_id.clone()),
        attempt_id: Some(attempt.attempt_id),
        metric: Some(directive.metric.clone()),
        ..Default::default()
    };
    let observations = &[&detail.nova.observation];
    let graph = match graph(detail, attempt) {
        Ok(graph) => graph,
        Err(reason @ "invalid attempt stages reference") => return Err(reason.into()),
        Err(reason) => {
            observed.gap(scope, reason, observations);
            return Ok(());
        }
    };
    let mut stages = HashSet::new();
    if !graph
        .stages
        .iter()
        .all(|stage| stages.insert(stage.stage_id.as_str()))
        || !stages.contains(graph.output_stage_id.as_str())
    {
        return Err("invalid stage identity in attempt plan".into());
    }
    let kind = match directive.node {
        Node::Scan => "scan",
        Node::MulticastSink => "multicastSink",
        Node::PartitionedJoinProbe => "partitionedJoin",
    };
    let mut found = None;
    let mut layout_complete = true;
    for stage in &graph.stages {
        let Some(nodes) = stage
            .nova
            .as_ref()
            .and_then(|nova| nova.plan_nodes.as_deref())
        else {
            observed.gap(
                ObservationScope {
                    stage_id: Some(stage.stage_id.clone()),
                    ..scope.clone()
                },
                "stage plan nodes are missing",
                observations,
            );
            layout_complete = false;
            continue;
        };
        let mut ids = HashSet::new();
        if !nodes.iter().all(|node| ids.insert(node.plan_node_id)) {
            return Err(format!(
                "duplicate plan node identity in stage {}",
                stage.stage_id
            ));
        }
        for node in nodes.iter().filter(|node| node.kind == kind) {
            if let Some(relation) = directive.relation.as_deref() {
                match node.relation.as_deref() {
                    Some(actual) if actual != relation => continue,
                    Some(_) => {}
                    None => {
                        observed.gap(
                            ObservationScope {
                                stage_id: Some(stage.stage_id.clone()),
                                plan_node_id: Some(node.plan_node_id),
                                ..scope.clone()
                            },
                            "cannot verify the qualified scan relation",
                            observations,
                        );
                        layout_complete = false;
                        continue;
                    }
                }
            }
            if found.replace((stage, node, nodes)).is_some() {
                return Err(format!(
                    "ambiguous {kind} selector in execution {} attempt {}",
                    execution.execution_id, attempt.attempt_id
                ));
            }
        }
    }
    // Until every stage's layout is known, a displayed match could have a
    // second occurrence in this attempt. Its observations cannot contribute.
    if !layout_complete {
        return Ok(());
    }
    let Some((stage, node, plan_nodes)) = found else {
        return Err(format!(
            "no matching {kind} node in execution {} attempt {}",
            execution.execution_id, attempt.attempt_id
        ));
    };
    let target = if directive.node == Node::PartitionedJoinProbe {
        let Some(edges) = attempt.edges.as_deref() else {
            observed.gap(
                ObservationScope {
                    stage_id: Some(stage.stage_id.clone()),
                    ..scope
                },
                "partitioned join exchange edges are missing",
                observations,
            );
            return Ok(());
        };
        join_probe(graph, stage, node, plan_nodes, edges)?
    } else {
        node
    };
    let scope = ObservationScope {
        stage_id: Some(stage.stage_id.clone()),
        plan_node_id: Some(target.plan_node_id),
        ..scope
    };
    observed.selected.push(scope.clone());
    let Some(tasks) = stage.tasks.as_deref() else {
        observed.gap(scope, "selected stage tasks are missing", observations);
        return Ok(());
    };
    if tasks.is_empty() && detail.nova.observation.state != ObservationState::Settled {
        observed.gap(
            scope.clone(),
            "selected stage has no settled task inventory",
            observations,
        );
    }
    let mut task_ids = HashSet::new();
    for task in tasks.iter().map(|task| &task.nova) {
        if task.task_id == 0 || !task_ids.insert(task.task_id) {
            return Err(format!(
                "invalid task identity {} in stage {}",
                task.task_id, stage.stage_id
            ));
        }
        if task.acceptance == Some(Acceptance::Rejected) {
            continue;
        }
        let scope = ObservationScope {
            task_id: Some(task.task_id),
            ..scope.clone()
        };
        let observations = &[&detail.nova.observation, &task.observation];
        let Some(backend) = task
            .backend_process_id
            .as_ref()
            .filter(|backend| !backend.is_empty())
        else {
            observed.gap(
                scope,
                "task backend process identity is missing",
                observations,
            );
            continue;
        };
        if task.acceptance != Some(Acceptance::Accepted) {
            observed.gap(scope, "task acceptance is unknown", observations);
            continue;
        }
        let mut operators = task.operator_summaries.iter().flatten().filter(|operator| {
            operator.plan_node_id == target.plan_node_id && operator.operator_kind == target.kind
        });
        let operator = operators.next();
        if operators.next().is_some() {
            return Err(format!(
                "duplicate {} operator summary for task {} node {}",
                target.kind, task.task_id, target.plan_node_id
            ));
        }
        let value = operator
            .map(|operator| operator.value(&directive.metric))
            .transpose()?
            .flatten();
        let Some(value) = value else {
            observed.gap(scope, "selected operator metric is missing", observations);
            continue;
        };
        if value > 0 {
            observed
                .distinct_positive_backend_processes
                .insert(backend.clone());
        }
        for missing in observations
            .iter()
            .flat_map(|observation| &observation.missing)
        {
            if missing.scope.intersects(&scope) {
                observed.gap(
                    scope.clone(),
                    "selected operator coverage is incomplete",
                    observations,
                );
                break;
            }
        }
        observed.contributions.push(Contribution {
            scope,
            backend_process_id: backend.clone(),
            value,
        });
    }
    // A missing task need not occur in the array at all. An exact comparison
    // must not drop an applicable explicit gap even when present tasks match.
    for missing in &detail.nova.observation.missing {
        if missing.scope.intersects(&scope)
            && missing
                .scope
                .task_id
                .is_none_or(|id| !task_ids.contains(&id))
        {
            let missing_scope = ObservationScope {
                task_id: missing.scope.task_id,
                ..scope.clone()
            };
            if !observed
                .gaps
                .iter()
                .any(|gap| gap.scope == missing_scope && gap.missing.contains(missing))
            {
                observed.gap(
                    missing_scope,
                    "selected stage coverage is incomplete",
                    observations,
                );
            }
        }
    }
    Ok(())
}

pub(super) fn evaluate(
    directive: &StatementDetailDirective,
    detail: &Detail,
) -> (Verdict, Observed) {
    let mut observed = Observed::default();
    let result = observe(directive, detail, &mut observed);
    let verdict = match result {
        Err(reason) => Verdict::Failed(reason),
        Ok(()) => compare(directive, detail.pruned, &mut observed),
    };
    (verdict, observed)
}

fn observe(
    directive: &StatementDetailDirective,
    detail: &Detail,
    observed: &mut Observed,
) -> Result<(), String> {
    let scope = ObservationScope {
        metric: Some(directive.metric.clone()),
        ..Default::default()
    };
    let observations = &[&detail.nova.observation];
    let Some(executions) = &detail.nova.executions else {
        observed.gap(scope, "execution layout is missing", observations);
        return Ok(());
    };
    if directive.scope == Scope::All
        && directive.node == Node::Scan
        && directive.relation.is_none()
        && has_exact_no_backend_work(detail, executions)
    {
        observed.explicit_no_backend_work = true;
        return Ok(());
    }
    let mut ids = HashSet::new();
    let mut selected = Vec::new();
    for execution in executions {
        if execution.execution_id.is_empty() || !ids.insert(execution.execution_id.as_str()) {
            return Err("invalid execution identity in query detail".into());
        }
        let mut attempt_ids = HashSet::new();
        for attempt in &execution.attempts {
            if !attempt_ids.insert(attempt.attempt_id) {
                return Err("duplicate attempt identity in query detail".into());
            }
            let selected_attempt = match directive.scope {
                Scope::Output => attempt.stages_ref.as_deref() == Some("/stages"),
                Scope::Analyzed => attempt.analyzed,
                Scope::All => true,
            };
            if selected_attempt {
                selected.push((execution, attempt));
            }
        }
    }
    if directive.scope == Scope::Output && selected.len() > 1 {
        return Err("query detail has multiple designated output attempts".into());
    }
    if selected.is_empty() {
        observed.gap(
            scope,
            "selector has no matching execution attempt",
            observations,
        );
        return Ok(());
    }
    if directive.scope == Scope::All {
        for missing in &detail.nova.observation.missing {
            if missing.scope.intersects(&scope)
                && missing.scope.execution_id.is_some()
                && !selected.iter().any(|(execution, attempt)| {
                    missing.scope.execution_id.as_deref() == Some(execution.execution_id.as_str())
                        && missing
                            .scope
                            .attempt_id
                            .is_none_or(|id| id == attempt.attempt_id)
                })
            {
                observed.gap(
                    ObservationScope {
                        metric: scope.metric.clone(),
                        ..missing.scope.clone()
                    },
                    "execution or attempt inventory is incomplete",
                    observations,
                );
            }
        }
    }
    for (execution, attempt) in selected {
        read_attempt(directive, detail, execution, attempt, observed)?;
    }
    Ok(())
}

fn compare(directive: &StatementDetailDirective, pruned: bool, observed: &mut Observed) -> Verdict {
    let expected = u128::from(directive.expected);
    let value = match directive.reduction {
        Reduction::Sum => observed
            .contributions
            .iter()
            .map(|item| u128::from(item.value))
            .sum::<u128>(),
        Reduction::DistinctBe => observed.distinct_positive_backend_processes.len() as u128,
    };
    let has_value = observed.explicit_no_backend_work
        || !observed.contributions.is_empty()
        || !observed.selected.is_empty() && observed.gaps.is_empty();
    if has_value {
        observed.observed_value = Some(
            u64::try_from(value)
                .map_or_else(|_| Value::String(value.to_string()), |value| json!(value)),
        );
    }
    let matches = directive.comparison.matches(value, expected);
    if has_value
        && matches
        && (directive.comparison != Comparison::Equal || observed.gaps.is_empty())
    {
        return Verdict::Passed;
    }
    if !observed.gaps.is_empty()
        && !(has_value && directive.comparison == Comparison::Equal && value > expected)
    {
        let gaps = observed
            .gaps
            .iter()
            .map(|gap| gap.reason.as_str())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
            .join("; ");
        let missing_reasons = observed
            .gaps
            .iter()
            .flat_map(|gap| gap.missing.iter())
            .map(|missing| missing.reason.name())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
            .join(", ");
        let reason = if missing_reasons.is_empty() {
            gaps
        } else {
            format!("{gaps} ({missing_reasons})")
        };
        if pruned {
            return Verdict::Failed(format!("detail pruned before observation: {reason}"));
        }
        let can_wait = if directive.comparison == Comparison::Equal {
            observed.gaps.iter().all(|gap| gap.pending)
        } else {
            observed.gaps.iter().any(|gap| gap.pending)
        };
        if can_wait {
            return Verdict::Pending(reason);
        }
        return Verdict::Failed(format!("query detail evidence unavailable: {reason}"));
    }
    Verdict::Failed(format!(
        "statement detail comparison failed: observed {value}, expected {:?} {expected}",
        directive.comparison
    ))
}
