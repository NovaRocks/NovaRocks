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

//! RPC rendering of already-decided Worker task lifecycle facts.
//!
//! The Worker remains the only task/node execution lifecycle owner. This adapter
//! renders its settled facts as role-local evidence, metrics, and result-buffer
//! cleanup without gaining a second transition or admission authority.

use std::sync::Arc;

use novarocks_execution_types::task_execution::identity::{NodeExecutionRef, TaskIdentity};
use novarocks_worker::{
    RuntimeFilterSealObservation, TaskExecutionMetrics, TaskExecutionPorts, TaskProtocolEvent,
    TaskProtocolObserver,
};

#[derive(Debug)]
struct RpcTaskExecutionPorts {
    #[cfg(novarocks_dev_controls)]
    observations: Option<Arc<crate::test_observation_controls::WorkerObservationControls>>,
}

impl TaskProtocolObserver for RpcTaskExecutionPorts {
    fn observe(&self, event: TaskProtocolEvent) {
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = self.observations.as_deref() {
            emit(controls, event);
        }
        #[cfg(not(novarocks_dev_controls))]
        let _ = event;
    }
}

impl TaskExecutionMetrics for RpcTaskExecutionPorts {
    fn record_task_created(&self) {
        crate::execution_metrics::record_task_execution_task_created();
    }
}

/// Uses the same metrics and timeout as the process shutdown supervisor.
pub struct WorkerTerminationObserver(pub novarocks_execution::runtime::termination::Termination);

impl novarocks_worker::WorkerTermination for WorkerTerminationObserver {
    fn timeout(&self) -> std::time::Duration {
        self.0.timeout()
    }
    fn has_detached_work(&self) -> bool {
        self.0.has_detached_work()
    }
    fn detach(
        &self,
        query: novarocks_execution_types::QueryId,
        kind: novarocks_worker::WorkKind,
        reason: novarocks_worker::DetachReason,
        waited: std::time::Duration,
    ) -> Box<dyn FnOnce() + Send> {
        use novarocks_execution::runtime::termination::{DetachReason, WorkKind};
        let kind = match kind {
            novarocks_worker::WorkKind::Task => WorkKind::Task,
            novarocks_worker::WorkKind::NodeExecution => WorkKind::NodeExecution,
        };
        let reason = match reason {
            novarocks_worker::DetachReason::Deadline => DetachReason::Deadline,
            novarocks_worker::DetachReason::UnprovenExit => DetachReason::UnprovenExit,
            novarocks_worker::DetachReason::Shutdown => DetachReason::Shutdown,
        };
        let original = self.0.detach(query, kind, reason, waited, None);
        Box::new(move || original.exited("physical_exit"))
    }
}

/// Builds the role-local effects injected into the Worker task owner.
pub fn worker_task_execution_ports(
    termination: novarocks_execution::runtime::termination::Termination,
    #[cfg(novarocks_dev_controls)] observations: Option<
        Arc<crate::test_observation_controls::WorkerObservationControls>,
    >,
    #[cfg(novarocks_dev_controls)] node_execution_observer: Option<
        Arc<dyn novarocks_worker::NodeExecutionLifecycleObserver>,
    >,
) -> TaskExecutionPorts {
    let adapter = Arc::new(RpcTaskExecutionPorts {
        #[cfg(novarocks_dev_controls)]
        observations,
    });
    let observer: Arc<dyn TaskProtocolObserver> = adapter.clone();
    let metrics: Arc<dyn TaskExecutionMetrics> = adapter;
    let ports = TaskExecutionPorts::new(WorkerTerminationObserver(termination), observer, metrics);
    #[cfg(novarocks_dev_controls)]
    let ports = match node_execution_observer {
        Some(observer) => ports.with_node_execution_observer(observer),
        None => ports,
    };
    ports
}

#[cfg(novarocks_dev_controls)]
fn emit_node_execution(
    observer: &dyn novarocks_execution::runtime::exchange::TestEventObserver,
    name: &str,
    node_execution: NodeExecutionRef,
) {
    emit_node_execution_with(observer, name, node_execution, "");
}

#[cfg(novarocks_dev_controls)]
fn emit_node_execution_with(
    observer: &dyn novarocks_execution::runtime::exchange::TestEventObserver,
    name: &str,
    node_execution: NodeExecutionRef,
    extra: &str,
) {
    observer.observe(&node_execution_line(name, node_execution, extra));
}

#[cfg(novarocks_dev_controls)]
fn node_execution_line(name: &str, node_execution: NodeExecutionRef, extra: &str) -> String {
    let execution = node_execution.query_execution_id();
    let separator = if extra.is_empty() { "" } else { " " };
    format!(
        "{name} execution_id={}:{}:{} coordinator={} backend={}{separator}{extra}",
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        node_execution.coordinator_process_id(),
        node_execution.worker_process_id(),
    )
}

#[cfg(novarocks_dev_controls)]
fn emit_task(
    observer: &dyn novarocks_execution::runtime::exchange::TestEventObserver,
    name: &str,
    identity: TaskIdentity,
) {
    let execution = identity.query_execution_id();
    observer.observe(&format!(
        "{name} execution_id={}:{}:{} stage={} task={} backend={}",
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        identity.worker_process_id(),
    ));
}

/// Resolve the original statement's TaskProtocol grant once per stopped
/// Task. No lane array is retained or transferred to the coordinator.
#[cfg(novarocks_dev_controls)]
pub(crate) fn operator_lane_observer(
    controls: Option<&crate::test_observation_controls::WorkerObservationControls>,
    identity: TaskIdentity,
) -> impl FnMut(novarocks_execution::runtime::operator_stats::OperatorLaneDetail<'_>) + use<> {
    let observer = controls.and_then(|controls| task_observer(controls, identity));
    move |detail| {
        let Some(observer) = &observer else { return };
        let execution = identity.query_execution_id();
        let lane = detail.lane;
        let rows = |n: Option<u64>| n.map_or_else(|| "none".to_owned(), |n| n.to_string());
        // Keep the engine label reversible in whitespace-separated fields.
        let operator = lane
            .operator
            .replace('%', "%25")
            .replace(' ', "%20")
            .replace('=', "%3D");
        observer.observe(&format!(
            "{} execution_id={}:{}:{} stage={} task={} backend={} node={} operator={operator} pipeline={} ordinal={} driver={} dop={} input_rows={} output_rows={}",
            novarocks_observation_markers::TASK_OPERATOR_LANE,
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            identity.stage_id().get(),
            identity.task_id().get(),
            identity.worker_process_id(),
            detail.node,
            lane.pipeline,
            lane.ordinal,
            lane.driver,
            lane.dop,
            rows(detail.input_rows),
            rows(detail.output_rows),
        ));
    }
}

/// Test-only observation of the exact effective DOP admitted with a task.
/// The execution kernel uses this positive descriptor value unchanged as its
/// base graph DOP; this marker carries no scheduling authority.
#[cfg(novarocks_dev_controls)]
pub(crate) fn emit_prepared_task_dop(
    controls: Option<&crate::test_observation_controls::WorkerObservationControls>,
    identity: TaskIdentity,
    task_key: novarocks_cluster_types::UniqueId,
    dop: usize,
) {
    let Some(controls) = controls else { return };
    let Some(observer) = task_observer(controls, identity) else {
        return;
    };
    let execution = identity.query_execution_id();
    observer.observe(&format!(
        "{} execution_id={}:{}:{} stage={} task={} backend={} task_key={:x}:{:x} dop={dop}",
        novarocks_observation_markers::TASK_PREPARED_DOP,
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get(),
        identity.stage_id().get(),
        identity.task_id().get(),
        identity.worker_process_id(),
        task_key.high(),
        task_key.low(),
    ));
}

/// Test-only identity of a successfully prepared ClientRows root. This
/// renders the exact bound channel contract, with no installation authority.
#[cfg(novarocks_dev_controls)]
pub(crate) fn emit_prepared_client_root(
    controls: Option<&crate::test_observation_controls::WorkerObservationControls>,
    identity: TaskIdentity,
    contract: &novarocks_result_types::RootOutputContract,
) {
    let Some(controls) = controls else { return };
    let Some(observer) = task_observer(controls, identity) else {
        return;
    };
    if contract.profile() == novarocks_result_types::RootProfileId::V1
        && contract.kind() == novarocks_result_types::RootOutputKind::ClientRows
    {
        emit_task(
            observer.as_ref(),
            novarocks_observation_markers::TASK_PREPARED_CLIENT_ROOT,
            identity,
        );
    }
}

#[cfg(novarocks_dev_controls)]
fn emit(
    controls: &crate::test_observation_controls::WorkerObservationControls,
    event: TaskProtocolEvent,
) {
    let (execution, process) = match &event {
        TaskProtocolEvent::TaskCreateApplied { identity }
        | TaskProtocolEvent::TaskCreateIdempotent { identity }
        | TaskProtocolEvent::TaskUsage { identity, .. }
        | TaskProtocolEvent::TaskTerminalRetained { identity, .. } => {
            (identity.query_execution_id(), identity.worker_process_id())
        }
        TaskProtocolEvent::NodeExecutionCreationHeaderApplied { node_execution }
        | TaskProtocolEvent::NodeExecutionCreationHeaderIdempotent { node_execution }
        | TaskProtocolEvent::NodeExecutionCreationHeaderConflict { node_execution }
        | TaskProtocolEvent::RuntimeFiltersSealed { node_execution, .. }
        | TaskProtocolEvent::NodeExecutionReleaseApplied { node_execution, .. }
        | TaskProtocolEvent::NodeExecutionAbortApplied { node_execution } => (
            node_execution.query_execution_id(),
            node_execution.worker_process_id(),
        ),
    };
    if !controls.owns_backend(process) {
        return;
    }
    use novarocks_dev_controls::target_binding::TaskObservationFact;
    let Some(observer) = controls.task_observer(execution) else {
        return;
    };
    match event {
        TaskProtocolEvent::NodeExecutionCreationHeaderApplied { node_execution } => {
            observer.observe_task(
                Some(&node_execution_line(
                    novarocks_observation_markers::NODE_EXECUTION_HEADER_APPLIED,
                    node_execution,
                    "",
                )),
                TaskObservationFact::HeaderApplied {
                    coordinator: node_execution.coordinator_process_id().to_string(),
                },
            );
        }
        TaskProtocolEvent::NodeExecutionCreationHeaderIdempotent { node_execution } => {
            observer.observe_task(
                Some(&node_execution_line(
                    novarocks_observation_markers::NODE_EXECUTION_HEADER_IDEMPOTENT,
                    node_execution,
                    "",
                )),
                TaskObservationFact::HeaderIdempotent {
                    coordinator: node_execution.coordinator_process_id().to_string(),
                },
            );
        }
        TaskProtocolEvent::NodeExecutionCreationHeaderConflict { node_execution } => {
            emit_node_execution(
                observer.as_ref(),
                novarocks_observation_markers::NODE_EXECUTION_HEADER_CONFLICT,
                node_execution,
            );
        }
        TaskProtocolEvent::TaskCreateApplied { identity } => emit_task(
            observer.as_ref(),
            novarocks_observation_markers::TASK_CREATE_APPLIED,
            identity,
        ),
        TaskProtocolEvent::TaskCreateIdempotent { identity } => emit_task(
            observer.as_ref(),
            novarocks_observation_markers::TASK_CREATE_IDEMPOTENT,
            identity,
        ),
        TaskProtocolEvent::NodeExecutionReleaseApplied { node_execution } => emit_node_execution(
            observer.as_ref(),
            novarocks_observation_markers::NODE_EXECUTION_RELEASE_APPLIED,
            node_execution,
        ),
        TaskProtocolEvent::RuntimeFiltersSealed {
            node_execution,
            runtime_filter,
        } => {
            let runtime_filter = match runtime_filter {
                RuntimeFilterSealObservation::Absent => "absent",
                RuntimeFilterSealObservation::Available => "available",
                RuntimeFilterSealObservation::Unavailable => "unavailable",
            };
            emit_node_execution_with(
                observer.as_ref(),
                novarocks_observation_markers::NODE_EXECUTION_RUNTIME_FILTERS_SEALED,
                node_execution,
                &format!("runtime_filter={runtime_filter}"),
            );
        }
        TaskProtocolEvent::TaskUsage {
            identity,
            source,
            version,
            counters,
            user_memory,
        } => {
            use novarocks_execution::runtime::exchange::TestEventObserver;
            observer.observe(&format!(
                "{} execution_id={}:{}:{} stage={} task={} backend={} source={source} version={version} cpu_ns={:?} input_bytes={:?} written_bytes={:?} network_bytes={:?} processed_rows={:?} total_drivers={:?} queued_drivers={:?} running_drivers={:?} blocked_drivers={:?} completed_drivers={:?} memory_waiting={:?} user_memory={:?} scheduled_ns={:?} read_ns={:?} input_rows={:?} network_rows={:?} processed_bytes={:?} output_rows={:?} output_bytes={:?} written_rows={:?} logical_written_bytes={:?}",
                novarocks_observation_markers::TASK_USAGE_SAMPLED,
                execution.query_id().high(), execution.query_id().low(), execution.attempt_id().get(),
                identity.stage_id().get(), identity.task_id().get(), identity.worker_process_id(),
                counters.cpu_time_nanos, counters.physical_input_bytes, counters.physical_written_bytes,
                counters.internal_network_input_bytes, counters.processed_rows, counters.total_drivers, counters.queued_drivers, counters.running_drivers, counters.blocked_drivers, counters.completed_drivers, counters.waiting_for_memory, user_memory,
            counters.scheduled_nanos,
            counters.physical_input_read_nanos,
            counters.physical_input_rows,
            counters.internal_network_input_rows,
            counters.processed_bytes,
            counters.output_rows,
            counters.output_bytes,
            counters.written_rows,
            counters.logical_written_bytes,
            ));
        }
        TaskProtocolEvent::TaskTerminalRetained { identity, state } => {
            let execution = identity.query_execution_id();
            observer.observe_task(
                Some(&format!(
                    "{} execution_id={}:{}:{} stage={} task={} backend={} state={state}",
                    novarocks_observation_markers::TASK_TERMINAL_RETAINED,
                    execution.query_id().high(),
                    execution.query_id().low(),
                    execution.attempt_id().get(),
                    identity.stage_id().get(),
                    identity.task_id().get(),
                    identity.worker_process_id(),
                )),
                TaskObservationFact::TerminalRetained {
                    stage: identity.stage_id().get(),
                    task: identity.task_id().get(),
                    state: state.to_string(),
                },
            );
        }
        TaskProtocolEvent::NodeExecutionAbortApplied { node_execution } => {
            observer.observe_task(
                Some(&node_execution_line(
                    novarocks_observation_markers::NODE_EXECUTION_ABORT_APPLIED,
                    node_execution,
                    "",
                )),
                TaskObservationFact::AbortApplied {
                    coordinator: node_execution.coordinator_process_id().to_string(),
                },
            );
        }
    }
}

#[cfg(novarocks_dev_controls)]
fn resolve_observer(
    controls: &crate::test_observation_controls::WorkerObservationControls,
    execution: novarocks_execution_types::QueryExecutionId,
) -> Option<Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>> {
    match controls.observation_for(
        novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
        execution,
    ) {
        Ok(observer) => observer,
        Err(error) => {
            eprintln!("Task observation rejected: {error}");
            None
        }
    }
}
/// The exact TaskProtocol observation for one preparation. It only renders
/// facts emitted by the decoder and its prepared LocalProgram.
#[cfg(novarocks_dev_controls)]
pub(crate) struct PreparedTaskValueObservation {
    identity: TaskIdentity,
    observer: Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
}

#[cfg(novarocks_dev_controls)]
impl PreparedTaskValueObservation {
    pub(crate) fn resolve(
        controls: Option<&crate::test_observation_controls::WorkerObservationControls>,
        identity: TaskIdentity,
    ) -> Option<Self> {
        Some(Self {
            identity,
            observer: task_observer(controls?, identity)?,
        })
    }

    fn emit(&self, marker: &str, fragment: u32, facts: std::fmt::Arguments<'_>) {
        let execution = self.identity.query_execution_id();
        self.observer.observe(&format!(
            "{marker} execution_id={}:{}:{} stage={} task={} backend={} fragment={fragment} {facts}",
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            self.identity.stage_id().get(),
            self.identity.task_id().get(),
            self.identity.worker_process_id(),
        ));
    }

    pub(crate) fn emit_limits(
        &self,
        package: &novarocks_physical_plan::FragmentPackage,
        program: &novarocks_local_program::LocalProgram,
    ) {
        use novarocks_local_program::ProgramNodeKind;
        use novarocks_physical_plan::{FragmentSink, LimitPhase, NodeId, NodeKind};

        let fragment = package.fragment();
        let graph = program.graph();
        let plan_version = u128::from_be_bytes(*package.version().as_bytes());
        for (index, node) in graph.nodes().iter().enumerate() {
            let ProgramNodeKind::Limit { scope, .. } = node.kind() else {
                continue;
            };
            let [source] = node.physical_sources() else {
                continue;
            };
            let Some(physical) = fragment.nodes().get(&NodeId::new(source.get())) else {
                continue;
            };
            let NodeKind::Limit {
                limit,
                offset,
                phase,
            } = physical.kind
            else {
                continue;
            };
            let (phase, sequence) = match phase {
                LimitPhase::Single => ("single", None),
                LimitPhase::Partial { sequence } => ("partial", Some(sequence.get())),
                LimitPhase::Final { sequence } => ("final", Some(sequence.get())),
                LimitPhase::OrderedFinal => ("ordered_final", None),
            };
            let input = physical.inputs.first().copied();
            let edge = if phase == "partial" {
                match fragment.sink() {
                    FragmentSink::Stream { edge } => Some(*edge),
                    _ => None,
                }
            } else {
                input
                    .and_then(|id| fragment.nodes().get(&id))
                    .and_then(|node| match node.kind {
                        NodeKind::ExchangeSource { edge, .. } => Some(edge),
                        _ => None,
                    })
            };
            self.emit(
                novarocks_observation_markers::TASK_PREPARED_LIMIT,
                fragment.id().get(),
                format_args!(
                    "plan_version={plan_version:032x} node_id={} root={} input_node={:?} phase={phase} sequence={sequence:?} row_limit={limit:?} offset={offset} edge={:?} scope={scope:?}",
                    physical.id.get(), graph.root().index() == index, input.map(NodeId::get), edge.map(|id| id.get())
                ),
            );
        }
    }

    pub(crate) fn emit_values(
        &self,
        package: &novarocks_physical_plan::FragmentPackage,
        records: &[(novarocks_physical_plan::ConstantPoolId, usize)],
        program: &novarocks_local_program::LocalProgram,
    ) {
        use novarocks_expression_types::ExprKind;
        use novarocks_local_program::ProgramNodeKind;
        use novarocks_observation_markers::{
            TASK_CONSTANT_IPC_RECORD, TASK_VALUES_BACKING, TASK_VALUES_CAST_SOURCE,
            TASK_VALUES_SOURCE,
        };
        use novarocks_physical_plan::{ConstantReference, NodeId, NodeKind};
        let fragment = package.fragment();
        let fragment_id = fragment.id().get();
        for &(id, body_bytes) in records {
            if let Some(pool) = package.constants().entries().get(&id) {
                self.emit(
                    TASK_CONSTANT_IPC_RECORD,
                    fragment_id,
                    format_args!(
                        "pool_id={} rows={} retained_bytes={} body_bytes={body_bytes}",
                        id.get(),
                        pool.array().len(),
                        pool.resource_facts().retained_buffer_capacity_bytes
                    ),
                );
            }
        }
        for node in program.graph().nodes() {
            let ProgramNodeKind::Values { values } = node.kind() else {
                continue;
            };
            let [source] = node.physical_sources() else {
                continue;
            };
            let source = NodeId::new(source.get());
            let Some(physical) = fragment.nodes().get(&source) else {
                continue;
            };
            let NodeKind::Values { rows } = &physical.kind else {
                continue;
            };
            let Some(unit) = fragment.unit(source) else {
                continue;
            };
            let backing = match values.backing() {
                novarocks_local_program::StaticValuesBacking::Batch(_) => "batch",
                novarocks_local_program::StaticValuesBacking::Cells { .. } => "cells",
            };
            let columns = values.layout().schema().fields().len();
            self.emit(
                TASK_VALUES_BACKING,
                fragment_id,
                format_args!(
                    "node_id={} backing={backing} rows={} columns={columns} retained_bytes={}",
                    source.get(),
                    values.num_rows(),
                    values.retained_bytes()
                ),
            );
            for column in 0..columns {
                // Retain the exact original ordinal sequence. One event per
                // contiguous run keeps sequential literal pools compact.
                let references = rows.iter().map(|row| {
                    let root = fragment.root_expression(source, *row.get(column)?)?;
                    match &root.kind {
                        ExprKind::Constant(reference) => Some((*reference, TASK_VALUES_SOURCE)),
                        // Record the consumed operand without identifying the
                        // cast result itself as an original pool value.
                        ExprKind::Cast { expr, .. } => {
                            let ExprKind::Constant(reference) = &unit.definition(*expr)?.kind
                            else {
                                return None;
                            };
                            Some((*reference, TASK_VALUES_CAST_SOURCE))
                        }
                        _ => None,
                    }
                });
                let mut run: Option<((ConstantReference, &str), u32)> = None;
                for next in references.chain(std::iter::once(None)) {
                    if let (Some(((first, marker), length)), Some((next, next_marker))) =
                        (&mut run, next)
                        && *marker == next_marker
                        && first.pool == next.pool
                        && first.ordinal.checked_add(*length) == Some(next.ordinal)
                        && let Some(increased) = length.checked_add(1)
                    {
                        *length = increased;
                        continue;
                    }
                    if let Some(((first, marker), length)) = run.take() {
                        self.emit(
                            marker,
                            fragment_id,
                            format_args!(
                                "node_id={} column={column} pool_id={} first_ordinal={} length={length}",
                                source.get(),
                                first.pool.get(),
                                first.ordinal,
                            ),
                        );
                    }
                    run = next.map(|first| (first, 1));
                }
            }
        }
    }
}

#[cfg(novarocks_dev_controls)]
fn task_observer(
    controls: &crate::test_observation_controls::WorkerObservationControls,
    identity: TaskIdentity,
) -> Option<Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>> {
    if !controls.owns_backend(identity.worker_process_id()) {
        return None;
    }
    resolve_observer(controls, identity.query_execution_id())
}

#[cfg(all(test, novarocks_dev_controls))]
mod tests;
