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

use super::{ExecutionFailure, sink_failure};
use crate::exec::fragment::sink::DataStreamSinkOperatorFactoryInput;
use crate::exec::operators::StreamOutputPolicy;
use crate::exec::operators::compiled_multicast::{CompiledMulticastFactory, RetainedMulticast};
use crate::exec::operators::{
    CompiledPartitionKeys, DataStreamSinkOperatorFactory, NoopSinkOperatorFactory,
};
use crate::exec::pipeline::{
    builder::IndependentSinkPipeline, driver_step::WorkPages, operator_factory::OperatorFactory,
};
use crate::runtime::execution_runtime::ExecutionRuntime;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::error::{
    LocalTaskLaunchError, LocalTaskLaunchErrorKind, LocalTaskLaunchStage,
};
use crate::runtime::task::instance::TaskSinkAssignment;
use crate::runtime::task::io::ExchangeFrameTransmitter;
use crate::runtime::task::io::exchange_edge::ExchangeEdgeGates;
use crate::runtime::task::io::exchange_retained_payload::ExchangeSendBuffer;
use novarocks_local_program::{
    StaticMulticastInput, StaticRetainedOutput, StaticSinkProgram, StaticStreamBranch,
};
use std::{num::NonZeroUsize, sync::Arc};

pub(crate) fn output_branch_count(
    root: usize,
    summaries: usize,
) -> Result<usize, LocalTaskLaunchError> {
    root.checked_add(summaries)
        .ok_or_else(|| materialization_contract("output branch count exceeds usize"))
}

fn reserve_outputs<T>(storage: &mut Vec<T>, count: usize) -> Result<(), LocalTaskLaunchError> {
    storage.try_reserve_exact(count).map_err(|source| {
        materialization_error(ExecutionFailure::from_domain(
            novarocks_functions::allocation_failure::AllocationRefusal::new(
                "reserve Task output bindings",
                source,
            ),
        ))
    })
}

/// Materialize the root sink of one compiled LocalProgram (local-compiler
/// output).
///
/// Partition keys are frozen compiled roots. Task-local destinations and
/// outbound edge gates are bound without constructing an expression arena.
pub(crate) fn materialize_compiled_sink(
    program: &std::sync::Arc<novarocks_local_program::LocalProgram>,
    assignment: &TaskSinkAssignment,
    task_key: novarocks_cluster_types::UniqueId,
    transmitter: std::sync::Arc<dyn ExchangeFrameTransmitter>,
    result_sink: Option<Box<dyn OperatorFactory>>,
    edge_gates: Option<std::sync::Arc<ExchangeEdgeGates>>,
    runtime: &ExecutionRuntime,
    work_pages: WorkPages,
) -> Result<Box<dyn OperatorFactory>, LocalTaskLaunchError> {
    let graph = program.graph();
    let sink = graph
        .sink()
        .ok_or_else(|| materialization_contract("compiled local program has no static sink"))?;
    if !matches!(
        sink,
        StaticSinkProgram::Result | StaticSinkProgram::RootResult(_)
    ) && result_sink.is_some()
    {
        return Err(materialization_contract(format!(
            "compiled {} sink cannot take a result sink",
            sink_program_name(sink)
        )));
    }
    match (sink, assignment) {
        (
            StaticSinkProgram::Result | StaticSinkProgram::RootResult(_),
            TaskSinkAssignment::None,
        ) => result_sink
            .ok_or_else(|| materialization_contract("compiled RESULT_SINK requires a result sink")),
        (StaticSinkProgram::Noop, TaskSinkAssignment::None) => {
            Ok(Box::new(NoopSinkOperatorFactory::new()))
        }
        (
            StaticSinkProgram::DataStream { branch, .. },
            TaskSinkAssignment::StreamDestinations {
                destinations,
                sender_id,
            },
        ) => materialize_stream_branch(
            program,
            graph.nodes()[graph.root().index()].output_layout(),
            branch,
            destinations,
            *sender_id,
            task_key,
            transmitter,
            edge_gates,
            runtime.new_exchange_send_buffer(),
            work_pages,
        )
        .map(|factory| Box::new(factory) as Box<dyn OperatorFactory>),
        (StaticSinkProgram::ChangeStreamRouter { .. }, _) => Err(materialization_contract(
            "compiled change router requires computing-pipeline geometry and its independent summary output",
        )),
        (
            StaticSinkProgram::MultiCastDataStream {
                branches,
                retained: None,
            },
            TaskSinkAssignment::DestinationGroups { groups, .. },
        ) if branches.len() == groups.len() => materialize_multicast(
            program,
            graph.nodes()[graph.root().index()].output_layout(),
            branches,
            &AssignedStreams { assignment },
            task_key,
            transmitter,
            edge_gates,
            None,
            runtime,
            work_pages,
        )
        .map(|sink| sink.root),
        (StaticSinkProgram::SplitDataStream { .. }, _) => Err(materialization_contract(
            "compiled split sink not executable yet",
        )),
        (static_program, dynamic_assignment) => Err(materialization_contract(format!(
            "compiled sink {} cannot be materialized with assignment {}",
            sink_program_name(static_program),
            sink_assignment_name(dynamic_assignment)
        ))),
    }
}

/// A root sink and any independent, complete output pipelines.
/// All factories join the original Task driver batch before activation.
pub(crate) struct MaterializedCompiledSink {
    pub(crate) root: Box<dyn OperatorFactory>,
    pub(crate) independent: Vec<IndependentSinkPipeline>,
}
impl MaterializedCompiledSink {
    pub(crate) fn single(root: Box<dyn OperatorFactory>) -> Self {
        Self {
            root,
            independent: Vec::new(),
        }
    }
}

fn materialize_stream_branch(
    program: &std::sync::Arc<novarocks_local_program::LocalProgram>,
    output_layout: &novarocks_local_program::StaticLayout,
    branch: &StaticStreamBranch,
    destinations: &[crate::runtime::endpoint::TaskDestination],
    sender_id: Option<i32>,
    task_key: novarocks_cluster_types::UniqueId,
    transmitter: std::sync::Arc<dyn ExchangeFrameTransmitter>,
    edge_gates: Option<std::sync::Arc<ExchangeEdgeGates>>,
    send_buffer: Arc<ExchangeSendBuffer>,
    work_pages: WorkPages,
) -> Result<DataStreamSinkOperatorFactory, LocalTaskLaunchError> {
    let partition_keys = compiled_partition_keys(program, branch)?;
    let graph = program.graph();
    let root = graph.root().index();
    let plan_node_id = sink_failure::root_identity(root).map_err(materialization_error)?;
    let input = DataStreamSinkOperatorFactoryInput::try_from_static_program(
        branch.dest_node_id(),
        branch.partition_type(),
        branch.contract().delivery,
        branch.output_columns().to_vec(),
        destinations.to_vec(),
    )
    .map_err(materialization_error)?;
    let factory = DataStreamSinkOperatorFactory::new(
        input,
        task_key,
        sender_id,
        plan_node_id,
        transmitter,
        send_buffer,
        StreamOutputPolicy::new(work_pages, branch.contract().order, graph),
    )
    .with_frozen_output(output_layout)
    .with_profile_sources(graph.nodes()[root].physical_sources());
    #[cfg(novarocks_dev_controls)]
    let factory = factory.with_writer_results_observation(
        branch.contract().role == novarocks_local_program::ProgramOutputRole::WriterResults,
    );
    let factory = match partition_keys {
        Some(keys) => factory
            .with_compiled_partition_keys(keys)
            .map_err(materialization_error)?,
        None => factory,
    };
    let factory = match edge_gates {
        Some(gates) => factory.with_edge_gates(gates),
        None => factory,
    };
    Ok(factory)
}

/// Borrow the original assignment. Side outputs do not clone destination groups
/// or acquire a new routing authority.
struct AssignedStreams<'a> {
    assignment: &'a TaskSinkAssignment,
}
impl AssignedStreams<'_> {
    fn len(&self) -> usize {
        match self.assignment {
            TaskSinkAssignment::None => 0,
            TaskSinkAssignment::StreamDestinations { .. } => 1,
            TaskSinkAssignment::DestinationGroups { groups, .. } => groups.len(),
        }
    }
    fn get(&self, index: usize) -> Option<&[crate::runtime::endpoint::TaskDestination]> {
        match self.assignment {
            TaskSinkAssignment::None => None,
            TaskSinkAssignment::StreamDestinations { destinations, .. } => {
                (index == 0).then_some(destinations.as_slice())
            }
            TaskSinkAssignment::DestinationGroups { groups, .. } => {
                groups.get(index).map(Vec::as_slice)
            }
        }
    }
    fn sender_id(&self) -> Option<i32> {
        match self.assignment {
            TaskSinkAssignment::None => None,
            TaskSinkAssignment::StreamDestinations { sender_id, .. }
            | TaskSinkAssignment::DestinationGroups { sender_id, .. } => *sender_id,
        }
    }
}

struct MulticastRetention<'a> {
    output: &'a StaticRetainedOutput,
    dop: NonZeroUsize,
    pages: WorkPages,
    memory: Option<&'a crate::runtime::query_memory::QueryMemoryBinding>,
}

/// Exercise the production retention allocation and publication boundary in
/// an isolated test process with the real attributing allocator installed.
#[cfg(novarocks_dev_controls)]
pub fn prepare_retained_multicast_for_test(
    dop: NonZeroUsize,
    readers: usize,
    memory: &crate::runtime::query_memory::QueryMemoryBinding,
) -> Result<Box<dyn OperatorFactory>, LocalTaskLaunchError> {
    let state = RetainedMulticast::prepare(dop, readers, WorkPages::ENGINE, Some(memory))
        .map_err(materialization_error)?;
    Ok(state.append_factory(Arc::from([])))
}

fn materialize_multicast(
    program: &Arc<novarocks_local_program::LocalProgram>,
    root_layout: &novarocks_local_program::StaticLayout,
    branches: &[StaticStreamBranch],
    assigned: &AssignedStreams<'_>,
    task_key: novarocks_cluster_types::UniqueId,
    transmitter: Arc<dyn ExchangeFrameTransmitter>,
    edge_gates: Option<Arc<ExchangeEdgeGates>>,
    retention: Option<MulticastRetention<'_>>,
    runtime: &ExecutionRuntime,
    work_pages: WorkPages,
) -> Result<MaterializedCompiledSink, LocalTaskLaunchError> {
    let retained_reader_count = branches
        .iter()
        .filter(|branch| {
            branch.multicast().is_some_and(|multicast| {
                matches!(multicast.input(), StaticMulticastInput::Retained { .. })
            })
        })
        .count();
    if retention.is_some() != (retained_reader_count > 0) {
        return Err(materialization_contract(
            "compiled multicast retention differs from its branches",
        ));
    }
    let state = retention
        .as_ref()
        .map(|retention| {
            RetainedMulticast::prepare(
                retention.dop,
                retained_reader_count,
                retention.pages,
                retention.memory,
            )
        })
        .transpose()
        .map_err(materialization_error)?;
    let mut factories = Vec::new();
    reserve_outputs(&mut factories, branches.len())?;
    let mut independent = Vec::new();
    reserve_outputs(&mut independent, retained_reader_count)?;
    let mut coupled_buffer = None;
    for (index, branch) in branches.iter().enumerate() {
        if branch.contract().delivery
            != novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven
            || branch.contract().role != novarocks_local_program::ProgramOutputRole::Relational
        {
            return Err(materialization_contract(
                "compiled multicast branch requires a demand-driven relational stream",
            ));
        }
        let multicast = branch.multicast().ok_or_else(|| {
            materialization_contract("compiled multicast branch has no frozen edge identity")
        })?;
        let destinations = assigned
            .get(index)
            .ok_or_else(|| materialization_contract("multicast branch assignment is absent"))?;
        // The frozen retention decision already determines which readers can
        // exert backpressure on the producer. Bind the same domains here.
        let send_buffer = match multicast.input() {
            StaticMulticastInput::Coupled => coupled_buffer
                .get_or_insert_with(|| runtime.new_exchange_send_buffer())
                .clone(),
            StaticMulticastInput::Retained { .. } => runtime.new_exchange_send_buffer(),
        };
        let factory = materialize_stream_branch(
            program,
            root_layout,
            branch,
            destinations,
            assigned.sender_id(),
            task_key,
            transmitter.clone(),
            edge_gates.clone(),
            send_buffer,
            work_pages,
        )?
        .for_multicast_branch();
        match multicast.input() {
            StaticMulticastInput::Coupled => {
                factories.push(Box::new(factory) as Box<dyn OperatorFactory>)
            }
            StaticMulticastInput::Retained { output_sources } => {
                let retention = retention.as_ref().expect("verified multicast retention");
                let state = state.as_ref().expect("prepared multicast retention");
                independent.push(IndependentSinkPipeline {
                    dop: retention.dop,
                    source: state.reader_factory(
                        independent.len(),
                        multicast.edge(),
                        retention.output.root_ordinals().len(),
                    ),
                    sink: Box::new(
                        factory
                            .with_retained_input(retention.output.layout(), output_sources.clone()),
                    ),
                });
            }
        }
    }
    if let (Some(retention), Some(state)) = (retention, state) {
        factories.push(state.append_factory(retention.output.shared_root_ordinals()));
    }
    Ok(MaterializedCompiledSink {
        root: Box::new(CompiledMulticastFactory::new(factories)),
        independent,
    })
}

/// The graph has authored its exact root width. Every author freezes its unit
/// set before any driver exists; every independent Source joins this Task's batch.
pub(crate) fn materialize_compiled_sink_for_pipeline(
    program: &std::sync::Arc<novarocks_local_program::LocalProgram>,
    assignment: &TaskSinkAssignment,
    task_key: novarocks_cluster_types::UniqueId,
    transmitter: std::sync::Arc<dyn ExchangeFrameTransmitter>,
    result_sink: Option<Box<dyn OperatorFactory>>,
    edge_gates: Option<std::sync::Arc<ExchangeEdgeGates>>,
    actual_root_dop: NonZeroUsize,
    runtime_state: &RuntimeState,
    work_pages: WorkPages,
    mut authors: crate::exec::operators::logical_change_summary::SummaryAuthorAssemblyObligation,
) -> Result<MaterializedCompiledSink, LocalTaskLaunchError> {
    use crate::exec::operators::{
        compiled_change_router::CompiledChangeRouterFactory,
        logical_change_summary::SummarySourceOperatorFactory,
    };
    use novarocks_local_program::StaticSummaryAuthor;
    use novarocks_result_types::SummaryKind;
    let runtime = runtime_state
        .execution_runtime()
        .ok_or_else(|| materialization_contract("compiled output requires an execution runtime"))?;
    let graph = program.graph();
    let sink = graph
        .sink()
        .ok_or_else(|| materialization_contract("compiled local program has no static sink"))?;
    if graph.summaries().is_empty()
        && !matches!(
            sink,
            StaticSinkProgram::ChangeStreamRouter { .. }
                | StaticSinkProgram::MultiCastDataStream {
                    retained: Some(_),
                    ..
                }
        )
    {
        authors.seal().map_err(materialization_error)?;
        return materialize_compiled_sink(
            program,
            assignment,
            task_key,
            transmitter,
            result_sink,
            edge_gates,
            runtime,
            work_pages,
        )
        .map(MaterializedCompiledSink::single);
    }
    let assigned = AssignedStreams { assignment };
    let root_branches = sink.branches().len();
    if assigned.len() != output_branch_count(root_branches, graph.summaries().len())? {
        return Err(materialization_contract(
            "compiled output assignment differs from its exact branch set",
        ));
    }
    if !matches!(
        sink,
        StaticSinkProgram::Result | StaticSinkProgram::RootResult(_)
    ) && result_sink.is_some()
    {
        return Err(materialization_contract(
            "compiled non-result sink cannot take a result sink",
        ));
    }
    let root_layout = graph.nodes()[graph.root().index()].output_layout();
    let mut independent = Vec::new();
    let root: Box<dyn OperatorFactory> = match sink {
        StaticSinkProgram::Result | StaticSinkProgram::RootResult(_) => {
            result_sink.ok_or_else(|| {
                materialization_contract("compiled RESULT_SINK requires a result sink")
            })?
        }
        StaticSinkProgram::Noop => Box::new(NoopSinkOperatorFactory::new()),
        StaticSinkProgram::DataStream { branch, .. } => Box::new(materialize_stream_branch(
            program,
            root_layout,
            branch,
            assigned
                .get(0)
                .ok_or_else(|| materialization_contract("root stream assignment is absent"))?,
            assigned.sender_id(),
            task_key,
            transmitter.clone(),
            edge_gates.clone(),
            runtime.new_exchange_send_buffer(),
            work_pages,
        )?),
        StaticSinkProgram::ChangeStreamRouter {
            branches,
            effect_slot,
            routes,
            ..
        } => {
            let state =
                if authors.declares(SummaryKind::WriteCounts, StaticSummaryAuthor::RouterSink) {
                    Some(
                        authors
                            .claim(SummaryKind::WriteCounts, StaticSummaryAuthor::RouterSink)
                            .and_then(|obligation| obligation.declare_units(actual_root_dop.get()))
                            .map_err(materialization_error)?,
                    )
                } else {
                    None
                };
            let mut factories: Vec<Arc<dyn OperatorFactory>> = Vec::new();
            reserve_outputs(&mut factories, routes.len())?;
            let mut dense_routes = Vec::new();
            reserve_outputs(&mut dense_routes, routes.len())?;
            let send_buffer = runtime.new_exchange_send_buffer();
            for (dense, route) in routes.iter().enumerate() {
                let index = usize::try_from(route.branch)
                    .map_err(|_| materialization_contract("router branch index exceeds usize"))?;
                let branch = branches
                    .get(index)
                    .ok_or_else(|| materialization_contract("router connector branch is absent"))?;
                factories.push(Arc::new(materialize_stream_branch(
                    program,
                    root_layout,
                    branch,
                    assigned.get(index).ok_or_else(|| {
                        materialization_contract("router connector assignment is absent")
                    })?,
                    assigned.sender_id(),
                    task_key,
                    transmitter.clone(),
                    edge_gates.clone(),
                    send_buffer.clone(),
                    work_pages,
                )?));
                let mut dense_route = route.clone();
                dense_route.branch = u32::try_from(dense)
                    .map_err(|_| materialization_contract("router connector count exceeds u32"))?;
                dense_routes.push(dense_route);
            }
            Box::new(
                CompiledChangeRouterFactory::new(
                    *effect_slot,
                    dense_routes.into(),
                    factories,
                    state,
                )
                .map_err(materialization_error)?,
            )
        }
        StaticSinkProgram::MultiCastDataStream { branches, retained } => {
            let multicast = materialize_multicast(
                program,
                root_layout,
                branches,
                &assigned,
                task_key,
                transmitter.clone(),
                edge_gates.clone(),
                retained.as_ref().map(|output| MulticastRetention {
                    output,
                    dop: actual_root_dop,
                    pages: work_pages,
                    memory: runtime_state.query_memory(),
                }),
                runtime,
                work_pages,
            )?;
            independent = multicast.independent;
            multicast.root
        }
        StaticSinkProgram::SplitDataStream { .. } => {
            return Err(materialization_contract(
                "compiled split sink not executable yet",
            ));
        }
    };
    let states = authors.seal().map_err(materialization_error)?;
    reserve_outputs(&mut independent, graph.summaries().len())?;
    for (ordinal, output) in graph.summaries().iter().enumerate() {
        let index = root_branches
            .checked_add(ordinal)
            .ok_or_else(|| materialization_contract("summary branch index exceeds usize"))?;
        let state = states.get(output.kind()).ok_or_else(|| {
            materialization_contract("summary author did not register its exact state")
        })?;
        let summary_sink = Box::new(materialize_stream_branch(
            program,
            output.layout(),
            output.branch(),
            assigned
                .get(index)
                .ok_or_else(|| materialization_contract("summary assignment is absent"))?,
            assigned.sender_id(),
            task_key,
            transmitter.clone(),
            edge_gates.clone(),
            runtime.new_exchange_send_buffer(),
            work_pages,
        )?);
        independent.push(IndependentSinkPipeline {
            dop: NonZeroUsize::MIN,
            source: Box::new(
                SummarySourceOperatorFactory::new(state.clone(), output.layout().clone())
                    .map_err(materialization_error)?,
            ),
            sink: summary_sink,
        });
    }
    Ok(MaterializedCompiledSink { root, independent })
}

/// The compiled partition-key roots of the one DataStream branch, in key
/// order. A partitioning that evaluates no key must carry none.
fn compiled_partition_keys(
    program: &std::sync::Arc<novarocks_local_program::LocalProgram>,
    branch: &StaticStreamBranch,
) -> Result<Option<CompiledPartitionKeys>, LocalTaskLaunchError> {
    let keys = branch.partition_exprs().len();
    if !branch.partition_type().requires_exprs() {
        if keys != 0 {
            return Err(materialization_contract(format!(
                "compiled {} stream sink cannot carry partition keys",
                branch.partition_type().display_name()
            )));
        }
        return Ok(None);
    }
    if keys == 0 {
        return Err(materialization_contract(format!(
            "compiled {} stream sink has no partition key",
            branch.partition_type().display_name()
        )));
    }
    let sites = branch.partition_exprs().to_vec();
    use novarocks_local_program::StaticStreamRouting;
    let program = std::sync::Arc::clone(program);
    Ok(Some(match branch.contract().routing {
        StaticStreamRouting::Ordinary => CompiledPartitionKeys::new(program, sites),
        StaticStreamRouting::OrdinaryHash { algorithm } => {
            CompiledPartitionKeys::ordinary_hash(program, sites, algorithm)
        }
        StaticStreamRouting::HierarchicalHashV1 => {
            CompiledPartitionKeys::hierarchical(program, sites)
        }
        StaticStreamRouting::ConditionalKeyV1 { applies } => {
            CompiledPartitionKeys::conditional(program, sites, applies)
        }
    }))
}
fn materialization_error(source: impl Into<ExecutionFailure>) -> LocalTaskLaunchError {
    LocalTaskLaunchError::from_failure(
        LocalTaskLaunchStage::Materialize,
        LocalTaskLaunchErrorKind::Materialization,
        source.into(),
    )
}

fn materialization_contract(detail: impl std::fmt::Display) -> LocalTaskLaunchError {
    materialization_error(sink_failure::contract(detail))
}

fn sink_program_name(program: &StaticSinkProgram) -> &'static str {
    match program {
        StaticSinkProgram::Result => "result",
        StaticSinkProgram::RootResult(_) => "root_result",
        StaticSinkProgram::Noop => "noop",
        StaticSinkProgram::DataStream { .. } => "data_stream",
        StaticSinkProgram::MultiCastDataStream { .. } => "multi_cast_data_stream",
        StaticSinkProgram::SplitDataStream { .. } => "split_data_stream",
        StaticSinkProgram::ChangeStreamRouter { .. } => "change_stream_router",
    }
}

fn sink_assignment_name(assignment: &TaskSinkAssignment) -> &'static str {
    match assignment {
        TaskSinkAssignment::None => "none",
        TaskSinkAssignment::StreamDestinations { .. } => "stream_destinations",
        TaskSinkAssignment::DestinationGroups { .. } => "destination_groups",
    }
}
