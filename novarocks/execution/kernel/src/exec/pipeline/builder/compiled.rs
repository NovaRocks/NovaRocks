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

//! Pipeline construction for one compiled LocalProgram. Expressions are
//! evaluated through compiled roots. Each operator binds to its graph-local
//! node ID. Unsupported node families are refused explicitly.
//!
//! Project, Filter, Sort, row-count TopN, ChangeEventExpand and Aggregate
//! own compiled root instances per driver. Analytic reads projected columns
//! and frozen constants, instantiating only aggregate callback bodies. Its
//! partition geometry and row cursors belong to the driver. Operators are
//! reused only where they evaluate nothing: the all-constant Values source,
//! Limit, the local gather exchange, the row-count assertion and the UnionAll
//! fan-in queue. A Values with dynamic cells evaluates each cell root once
//! through the compiled Values source. Repeat is a compiled operator too,
//! because the legacy one re-derives its output schema. Both join families
//! evaluate their keys, residual and predicate through compiled roots and
//! reuse only array-level kernels: the hash map, build store, gather, match
//! decisions, the shared build states and the nested-loop build sink.
//!
//! Runtime filters bind to the Task's runtime-filter session. This milestone
//! executes BlockingSnapshot membership consumers at a compiled scan source,
//! applied row by row through the scan's compiled key roots, and membership
//! producers at a hash join's build keys. Every other runtime-filter shape is
//! refused by name when the pipeline is built.

use std::collections::BTreeSet;

use super::program_failure;
use super::runtime_filter::{runtime_filter_consumer_contract, runtime_filter_producer};
use super::*;
use crate::exec::fragment::error::FragmentBindingErrorKind;
use crate::exec::operators::compiled_aggregate::AggregationOperatorFactory;
use crate::exec::operators::compiled_change_events::ChangeEventOperatorFactory;
use crate::exec::operators::compiled_expression::RuntimeKernelControl;
use crate::exec::operators::compiled_expression::{FilterOperatorFactory, ProjectOperatorFactory};
use crate::exec::operators::compiled_generate_series::GenerateSeriesOperatorFactory;
use crate::exec::operators::compiled_grouped_topn::GroupedTopNOperatorFactory;
use crate::exec::operators::compiled_pattern::RowPatternOperatorFactory;
use crate::exec::operators::compiled_repeat::RepeatOperatorFactory;
use crate::exec::operators::compiled_sort::SortOperatorFactory;
use crate::exec::operators::compiled_table_function::TableFunctionOperatorFactory;
use crate::exec::operators::compiled_window::WindowOperatorFactory;
use crate::exec::operators::local_ordered_merge::{
    LocalOrderedMerge, LocalOrderedMergeSinkFactory, LocalOrderedMergeSourceFactory,
};
use crate::exec::operators::runtime_filter::{
    CompiledOrderedScanFactory, CompiledRuntimeFilterConsumers,
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::ExecutionResult;
use crate::runtime_filter::OrderedTopNAllocationHost;
use novarocks_local_program::{
    AssertRowsMode, FilterConsumerActivation, FilterConsumerAtExpr, LimitScope,
    LocalExchangeAction, LocalProgram, LocalSortMode, ProgramNodeId, ProgramNodeKind, RowAssertion,
    StaticFilterContract,
};

#[derive(Clone)]
pub(crate) struct CompiledOrderedFilterContext {
    pub host: OrderedTopNAllocationHost,
    pub control: RuntimeKernelControl,
}
impl CompiledOrderedFilterContext {
    pub(crate) fn for_program(
        program: &LocalProgram,
        state: &RuntimeState,
    ) -> ExecutionResult<Option<Self>> {
        let mut control = RuntimeKernelControl::new(state.error_state());
        control.bind_runtime_memory(state);
        let mut work = novarocks_functions::EvaluationCheckpoints::new(&control);
        let mut needed = false;
        let is_installed = |contract: &StaticFilterContract| {
            matches!(contract, StaticFilterContract::Ordered { keys, .. }
                if matches!(keys.as_slice(), [key] if novarocks_local_program::is_aggregate_topn_key_type(&key.value_type)))
        };
        for node in program.graph().nodes() {
            work.step()?;
            match node.kind() {
                ProgramNodeKind::Aggregate { topn_filters, .. } => {
                    for filter in topn_filters {
                        work.step()?;
                        needed |= is_installed(filter.producer.contract());
                    }
                }
                ProgramNodeKind::Scan {
                    runtime_filters, ..
                } => {
                    for filter in runtime_filters {
                        work.step()?;
                        needed |= is_installed(filter.consumer.contract());
                    }
                }
                _ => {}
            }
        }
        work.finish()?;
        if !needed {
            return Ok(None);
        }
        Ok(Some(Self {
            host: OrderedTopNAllocationHost::from_host(control.state_host()),
            control,
        }))
    }
}

/// Operator display identity for a compiled node: its local program index.
/// Profiles keep the program's provenance as the source relation.
fn display_id(id: ProgramNodeId) -> ExecutionResult<i32> {
    i32::try_from(id.index()).map_err(|_| {
        program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            "compiled program node index exceeds i32",
        )
    })
}

/// The receiver node id a compiled ExchangeSource is addressed by: the
/// physical destination node of its edge, which is also the sender's
/// `dest_node_id` routing key.
fn receiver_node_id(program: &LocalProgram, id: ProgramNodeId) -> ExecutionResult<i32> {
    let input = program.exchange_inputs().get(&id).ok_or_else(|| {
        program_failure(
            FragmentBindingErrorKind::MissingAssignment,
            format!(
                "compiled exchange source at local node {} has no exchange address",
                id.index()
            ),
        )
    })?;
    i32::try_from(input.receiver_node).map_err(|_| {
        program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!(
                "compiled exchange receiver node {} exceeds i32",
                input.receiver_node
            ),
        )
    })
}

/// The Task's exchange bindings must cover exactly the program's compiled
/// exchange sources: no source without its receiver, no binding without a
/// source, and every binding keyed by the receiver it was registered for.
/// The immutable program already addresses each source by its own receiver.
fn validate_compiled_exchange_bindings(
    program: &LocalProgram,
    bindings: &ExchangeBindings,
) -> ExecutionResult<()> {
    let mut receivers = BTreeSet::new();
    for id in program.exchange_inputs().keys() {
        let receiver = receiver_node_id(program, *id)?;
        receivers.insert(receiver);
        let binding = bindings.get(receiver).ok_or_else(|| {
            program_failure(
                FragmentBindingErrorKind::MissingAssignment,
                format!("missing exchange binding for compiled receiver node {receiver}"),
            )
        })?;
        if binding.key().node_id != receiver {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!(
                    "exchange binding for compiled receiver node {receiver} is keyed to node {}",
                    binding.key().node_id
                ),
            ));
        }
    }
    if let Some(extra) = bindings.node_ids().find(|id| !receivers.contains(id)) {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!("exchange binding for node {extra} has no compiled exchange source"),
        ));
    }
    Ok(())
}

/// The physical scan node a compiled Scan is addressed by: the key of its
/// Task split queue and of the scan binding its Task materialized.
fn scan_node_id(program: &LocalProgram, id: ProgramNodeId) -> ExecutionResult<i32> {
    let input = program.scan_inputs().get(&id).ok_or_else(|| {
        program_failure(
            FragmentBindingErrorKind::MissingAssignment,
            format!(
                "compiled scan at local node {} has no scan address",
                id.index()
            ),
        )
    })?;
    i32::try_from(input.scan_node).map_err(|_| {
        program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!("compiled scan node {} exceeds i32", input.scan_node),
        )
    })
}

/// The membership consumers of one compiled scan, keyed by its own output
/// roots. Complete-once SetUnion accepts blocking snapshots or Batch live
/// delivery of the final snapshot; ordered domains have their own owner.
fn compiled_runtime_filter_consumers(
    owner: &'static str,
    display_owner: &'static str,
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    bindings: &[FilterConsumerAtExpr],
    ctx: &PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
) -> ExecutionResult<Option<Arc<CompiledRuntimeFilterConsumers>>> {
    compiled_runtime_filter_consumers_selected(
        owner,
        display_owner,
        program,
        id,
        bindings,
        ctx,
        error,
        false,
    )
}

/// The ordered Scan keeps full-list root ordinals while sharing the original
/// membership contract author and blocking or Batch live activation.
fn compiled_runtime_filter_consumers_selected(
    owner: &'static str,
    display_owner: &'static str,
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    bindings: &[FilterConsumerAtExpr],
    ctx: &PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    omit_ordered: bool,
) -> ExecutionResult<Option<Arc<CompiledRuntimeFilterConsumers>>> {
    if bindings.is_empty() {
        return Ok(None);
    }
    let mut contracts = Vec::with_capacity(bindings.len());
    for binding in bindings {
        let consumer = &binding.consumer;
        if matches!(consumer.contract(), StaticFilterContract::Ordered { .. }) {
            if omit_ordered {
                continue;
            }
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!(
                    "compiled {display_owner} at local node {} runtime-filter binding_id={} with an ordered-domain contract is not executable yet",
                    id.index(),
                    consumer.binding_id()
                ),
            ));
        }
        if let FilterConsumerActivation::NonBlockingLive { late_apply } = consumer.activation()
            && late_apply != novarocks_local_program::FilterLateApplyGranularity::Batch
        {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!(
                    "compiled {display_owner} at local node {} runtime-filter binding_id={} with NonBlockingLive {late_apply:?} activation is not executable yet",
                    id.index(),
                    consumer.binding_id()
                ),
            ));
        }
        runtime_filter_session(&ctx.runtime_filter_execution, consumer.binding_id())?;
        contracts.push((binding.expr_id, runtime_filter_consumer_contract(consumer)?));
    }
    if contracts.is_empty() {
        return Ok(None);
    }
    CompiledRuntimeFilterConsumers::try_new(
        owner,
        Arc::clone(program),
        id,
        contracts,
        Arc::clone(error),
    )
    .map(|consumers| Some(Arc::new(consumers)))
}

#[cfg(any(test, novarocks_dev_controls))]
pub fn build_compiled_pipeline_graph_for_test(
    program: &Arc<LocalProgram>,
    exchange_bindings: ExchangeBindings,
    scan_bindings: ScanBindings,
    writer_bindings: crate::runtime::task::CompiledWriterBindings,
    runtime_filter_session: Option<crate::runtime_filter::RuntimeFilterSessionRef>,
    dep_manager: DependencyManager,
    pipeline_dop: i32,
    root_sink_dop: Option<i32>,
    function_set: Arc<SealedExecutionFunctionSet>,
    error: Arc<RuntimeErrorState>,
) -> ExecutionResult<PipelineGraph> {
    build_compiled_pipeline_graph(
        program,
        exchange_bindings,
        scan_bindings,
        writer_bindings,
        runtime_filter_session,
        dep_manager,
        pipeline_dop,
        root_sink_dop,
        function_set,
        error,
    )
}

pub(crate) fn build_compiled_pipeline_graph(
    program: &Arc<LocalProgram>,
    exchange_bindings: ExchangeBindings,
    scan_bindings: ScanBindings,
    writer_bindings: crate::runtime::task::CompiledWriterBindings,
    runtime_filter_session: Option<crate::runtime_filter::RuntimeFilterSessionRef>,
    dep_manager: DependencyManager,
    pipeline_dop: i32,
    root_sink_dop: Option<i32>,
    function_set: Arc<SealedExecutionFunctionSet>,
    error: Arc<RuntimeErrorState>,
) -> ExecutionResult<PipelineGraph> {
    build_compiled_pipeline_graph_typed(
        program,
        exchange_bindings,
        scan_bindings,
        writer_bindings,
        runtime_filter_session,
        dep_manager,
        pipeline_dop,
        root_sink_dop,
        function_set,
        error,
        None,
        1,
        WorkPages::ENGINE,
    )
    .map(|(graph, _preparation)| graph)
}

#[expect(
    clippy::too_many_arguments,
    reason = "The compiled program and its Task capabilities are independent inputs"
)]
pub(crate) fn build_compiled_pipeline_graph_typed(
    program: &Arc<LocalProgram>,
    exchange_bindings: ExchangeBindings,
    scan_bindings: ScanBindings,
    writer_bindings: crate::runtime::task::CompiledWriterBindings,
    runtime_filter_session: Option<crate::runtime_filter::RuntimeFilterSessionRef>,
    _dep_manager: DependencyManager,
    pipeline_dop: i32,
    root_sink_dop: Option<i32>,
    _function_set: Arc<SealedExecutionFunctionSet>,
    error: Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,

    local_exchange_buffer_bytes: usize,
    work_pages: WorkPages,
) -> ExecutionResult<(
    PipelineGraph,
    crate::exec::operators::logical_change_summary::SummaryAuthorAssemblyObligation,
)> {
    let graph = program.graph();
    validate_compiled_exchange_bindings(program, &exchange_bindings)?;
    positive_dop(pipeline_dop)?;
    let mut ctx = PipelineBuildContext {
        completed: Vec::new(),
        runtime_filter_execution: PipelineRuntimeFilterExecution {
            session: runtime_filter_session,
        },
        exchange_bindings,
        scan_bindings,
        compiled_writers: writer_bindings,
        summary_authors:
            crate::exec::operators::logical_change_summary::SummaryAuthorAssemblyObligation::new(
                graph.summaries(),
            )?,

        next_pipeline_id: 0,
        pipeline_dop,
        parallel_scan: false,
        local_exchange_buffer_bytes,
        work_pages,
    };
    let mut build = build_node(program, graph.root(), &mut ctx, &error, ordered, false)?;
    if let Some(novarocks_local_program::StaticSinkProgram::RootResult(_)) = graph.sink() {
        let factory = ProjectOperatorFactory::try_new_final_result_boundary(
            Arc::clone(program),
            Arc::clone(&error),
        )?;
        build.pipeline.factories.push(Box::new(factory));
    }
    match root_sink_dop {
        None => {}
        // The frozen profile places the root sink on one driver.
        Some(1) => build = gather_to_one(build, &mut ctx, FactoryOwner::ROOT_SINK)?,
        Some(other) => {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!("compiled root sink width {other} is not executable yet"),
            ));
        }
    }
    build.pipeline.needs_sink = true;
    let root_id = build.pipeline.id;
    let pipelines = ctx.finish(build);
    Ok((
        PipelineGraph {
            pipelines,
            root_id,
            work_pages: ctx.work_pages,
            // Every scan of the program is bound by now.
            shape: crate::runtime::task_measurements::PipelineShape::of(
                pipeline_dop,
                ctx.parallel_scan,
            ),
        },
        ctx.summary_authors,
    ))
}

/// Keeps the compiler's physical diagnostic sources through driver creation.
struct ProfiledCompiledFactory {
    inner: Box<dyn OperatorFactory>,
    identity: Arc<crate::runtime::profile::CompiledOperatorProfile>,
    measurement_name: Option<&'static str>,
}
impl OperatorFactory for ProfiledCompiledFactory {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn memory_role(&self) -> &'static str {
        self.inner.memory_role()
    }
    fn compiled_operator_profile(
        &self,
    ) -> Option<&Arc<crate::runtime::profile::CompiledOperatorProfile>> {
        Some(&self.identity)
    }
    fn measurement_operator_name(&self) -> Option<&str> {
        match self.measurement_name {
            Some(name) => Some(name),
            None => Some(&self.identity.label),
        }
    }
    fn bind_pipeline_dop(&self, dop: i32) -> ExecutionResult<()> {
        self.inner.bind_pipeline_dop(dop)
    }
    fn create(
        &self,
        dop: i32,
        driver_id: i32,
    ) -> Box<dyn crate::exec::pipeline::operator::Operator> {
        self.inner.create(dop, driver_id)
    }
    fn is_source(&self) -> bool {
        self.inner.is_source()
    }
    fn counts_task_input(&self) -> bool {
        self.inner.counts_task_input()
    }
    fn is_sink(&self) -> bool {
        self.inner.is_sink()
    }
    #[cfg(test)]
    fn is_edge_gated(&self) -> bool {
        self.inner.is_edge_gated()
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "The fallibly reserved worklist owns each prepared factory without a separate allocation"
)]
enum LinearPipelineStep<'a> {
    Project(ProgramNodeId),
    Aggregate(
        ProgramNodeId,
        Option<&'a CompiledOrderedFilterContext>,
        AggregationOperatorFactory,
    ),
}

fn publish_stream(
    build: &mut PipelineBuildResult,
    node: &novarocks_local_program::ProgramNode,
    task_dop: i32,
) -> ExecutionResult<()> {
    let port = node.stream();
    let dop = build.pipeline.dop;
    let parallel = !port.hash_slots.is_empty();
    if (port.single && dop != 1) || (parallel && (dop != task_dop || dop <= 1)) {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            "compiled stream has a different number of producers than the bound layout",
        ));
    }
    if let ProgramNodeKind::LocalExchange {
        action: LocalExchangeAction::HashToLanes(_),
        ..
    } = node.kind()
        && !matches!(&build.stream.distribution, Distribution::HashInputSlots { slots, partitions, hash_version:1 }
            if slots == &port.hash_slots && *partitions == positive_dop(dop)?)
    {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            "local exchange did not establish its bound hash layout",
        ));
    }
    build.stream = StreamDesc {
        dop,
        distribution: if parallel {
            Distribution::HashInputSlots {
                slots: port.hash_slots.clone(),
                partitions: positive_dop(dop)?,
                hash_version: 1,
            }
        } else if dop == 1 {
            Distribution::Single
        } else {
            Distribution::Any
        },
        ordering: port.ordering.clone(),
    };
    Ok(())
}

/// Join the ordered lanes of `build` into one ordered stream.
#[expect(
    clippy::too_many_arguments,
    reason = "One graph node is assembled from its bound facts and the build context."
)]
fn merge_lanes(
    program: &Arc<LocalProgram>,
    node: ProgramNodeId,
    mut build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    owner: FactoryOwner<'_>,
    keys: &[novarocks_local_program::StreamOrderingKey],
    limit: Option<std::num::NonZeroUsize>,
    prompt: bool,
    error: &Arc<RuntimeErrorState>,
) -> ExecutionResult<PipelineBuildResult> {
    if build.stream.ordering != keys {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            "local ordered merge input lacks its bound order",
        ));
    }
    let lanes = positive_dop(build.pipeline.dop)?;
    if lanes == 1 {
        // The only lane is already the merged stream.
        if let Some(limit) = limit {
            owner.push(
                &mut build.pipeline,
                Box::new(LimitOperatorFactory::new(owner.id, Some(limit.get()), 0)),
            );
        }
        return Ok(build);
    }
    let merge = LocalOrderedMerge::new(lanes, ctx.local_exchange_buffer_bytes);
    let source = LocalOrderedMergeSourceFactory::try_new(
        owner.id,
        Arc::clone(&merge),
        Arc::clone(program),
        node,
        keys,
        limit,
        prompt,
        Arc::clone(error),
    )?;
    owner.push(
        &mut build.pipeline,
        Box::new(LocalOrderedMergeSinkFactory::new(owner.id, merge)),
    );
    build.pipeline.needs_sink = false;
    let downstream = owner.source(ctx, Box::new(source), 1)?;
    ctx.push(&mut build.extra_pipelines, build.pipeline);
    Ok(PipelineBuildResult {
        pipeline: downstream,
        extra_pipelines: build.extra_pipelines,
        stream: StreamDesc::single(),
    })
}

fn check_window_stream(
    build: &PipelineBuildResult,
    node: &novarocks_local_program::ProgramNode,
    required_prefix: usize,
) -> ExecutionResult<()> {
    let stream = &build.stream;
    let port = node.stream();
    let colocated = match &stream.distribution {
        Distribution::HashInputSlots {
            slots,
            partitions,
            hash_version: 1,
        } => *partitions == positive_dop(build.pipeline.dop)? && slots == &port.hash_slots,
        _ => build.pipeline.dop == 1 && port.hash_slots.is_empty(),
    };
    if !colocated || stream.ordering.len() < required_prefix || stream.ordering != port.ordering {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            "window input lacks its bound routing or order",
        ));
    }
    Ok(())
}

// Design: ADR-0361 (docs/adr/ADR-0361-assemble-local-pipelines-and-transfer-prepared-drivers.md)
#[recursive::recursive]
fn build_node(
    program: &Arc<LocalProgram>,
    mut id: ProgramNodeId,
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,
    mut prompt: bool,
) -> ExecutionResult<PipelineBuildResult> {
    // A sequence of unary projections and aggregates can grow independently
    // of the depth of a value. Assemble that sequence in input-to-output
    // order without one Rust call frame per operator.
    let mut pending = Vec::new();
    let mut build = loop {
        let node = program.graph().nodes().get(id.index()).ok_or_else(|| {
            program_failure(
                FragmentBindingErrorKind::MissingAssignment,
                format!("missing compiled program node {}", id.index()),
            )
        })?;
        for kind in novarocks_result_types::SummaryKind::ALL {
            if ctx
                .summary_authors
                .declares(kind, novarocks_local_program::StaticSummaryAuthor::Node(id))
                && !(kind == novarocks_result_types::SummaryKind::DeleteVerification
                    && matches!(node.kind(), ProgramNodeKind::ContentApply(_)))
            {
                return Err(
                    crate::exec::operators::logical_change_summary::summary_failure(
                        crate::exec::operators::logical_change_summary::SummaryFailure::Author(
                            kind,
                        ),
                    ),
                );
            }
        }
        let Some(input) = node.kind().linear_pipeline_input() else {
            let mut built = build_recursive_node(program, id, node, ctx, error, ordered, prompt)?;
            publish_stream(&mut built, node, ctx.pipeline_dop)?;
            break built;
        };
        pending
            .try_reserve(1)
            .map_err(|_| novarocks_functions::KernelFailure::ResourceExhausted)?;
        let step = match node.kind() {
            ProgramNodeKind::Project { .. } => LinearPipelineStep::Project(id),
            ProgramNodeKind::Aggregate { topn_filters, .. } => {
                prompt = false;
                let ordered = ordered.filter(|_| !topn_filters.is_empty());
                let factory = if ordered.is_some() {
                    AggregationOperatorFactory::prepare_ordered(
                        Arc::clone(program),
                        id,
                        Arc::clone(error),
                    )?
                } else {
                    AggregationOperatorFactory::try_new(Arc::clone(program), id, Arc::clone(error))?
                };
                LinearPipelineStep::Aggregate(id, ordered, factory)
            }
            _ => unreachable!("linear pipeline input comes only from Project and Aggregate"),
        };
        pending.push(step);
        id = input;
    };
    for step in pending.into_iter().rev() {
        match step {
            LinearPipelineStep::Project(id) => {
                let factory =
                    ProjectOperatorFactory::try_new(Arc::clone(program), id, Arc::clone(error))?;
                let node = &program.graph().nodes()[id.index()];
                build
                    .pipeline
                    .factories
                    .push(with_compiled_profile(Box::new(factory), node));
                publish_stream(&mut build, node, ctx.pipeline_dop)?;
            }
            LinearPipelineStep::Aggregate(id, ordered, factory) => {
                build = finish_linear_aggregate(program, id, ctx, ordered, factory, build)?;
                publish_stream(
                    &mut build,
                    &program.graph().nodes()[id.index()],
                    ctx.pipeline_dop,
                )?;
            }
        }
    }
    Ok(build)
}

fn build_recursive_node(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    node: &novarocks_local_program::ProgramNode,
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,
    prompt: bool,
) -> ExecutionResult<PipelineBuildResult> {
    // The compiler binds OrderedFinal to its exclusive, adjacent receiver.
    // Attribute this one driver to the receiver; the FE retains both nodes.
    let (id, node, demand) = match node.kind() {
        ProgramNodeKind::Limit {
            input,
            limit: Some(take),
            offset,
            scope: LimitScope::OrderedFinal,
        } => (
            *input,
            &program.graph().nodes()[input.index()],
            Some((*offset, *take)),
        ),
        _ => (id, node, None),
    };
    let owner = FactoryOwner {
        id: display_id(id)?,
        node: Some(node),
    };
    match node.kind() {
        ProgramNodeKind::SystemRelation { .. } => {
            let source: Box<dyn OperatorFactory> = Box::new(
                system_relation_source::SystemRelationOperatorFactory::try_new(
                    Arc::clone(program),
                    id,
                    Arc::clone(error),
                )?,
            );
            let pipeline = owner.source(ctx, source, 1)?;
            Ok(PipelineBuildResult {
                pipeline,
                extra_pipelines: PipelineSpan::default(),
                stream: StreamDesc::any(1),
            })
        }
        ProgramNodeKind::Values { .. } => {
            let source: Box<dyn OperatorFactory> =
                Box::new(values_source::ValuesOperatorFactory::try_new(
                    Arc::clone(program),
                    id,
                    Arc::clone(error),
                )?);
            let pipeline = owner.source(ctx, source, 1)?;
            Ok(PipelineBuildResult {
                pipeline,
                extra_pipelines: PipelineSpan::default(),
                stream: StreamDesc::any(1),
            })
        }
        ProgramNodeKind::GenerateSeries { input, .. } => {
            let mut build = build_node(program, *input, ctx, error, ordered, prompt)?;
            owner.push(
                &mut build.pipeline,
                Box::new(GenerateSeriesOperatorFactory::try_new(
                    Arc::clone(program),
                    id,
                    Arc::clone(error),
                    ctx.work_pages.output_rows(),
                )?),
            );
            Ok(build)
        }
        ProgramNodeKind::Project { .. } | ProgramNodeKind::Aggregate { .. } => {
            unreachable!("linear operators are assembled by the worklist")
        }
        ProgramNodeKind::Filter { input, .. } => {
            let mut build = build_node(program, *input, ctx, error, ordered, prompt)?;
            owner.push(
                &mut build.pipeline,
                Box::new(
                    FilterOperatorFactory::try_new(Arc::clone(program), id, Arc::clone(error))?
                        .with_prompt(prompt),
                ),
            );
            Ok(build)
        }
        ProgramNodeKind::Scan {
            runtime_filters,
            residuals,
            limit,
            ..
        } => {
            let ordered_binding = runtime_filters.iter().find(|binding| {
                matches!(
                    binding.consumer.contract(),
                    StaticFilterContract::Ordered { .. }
                )
            });
            let ordered_factory = if let Some(binding) = ordered_binding {
                if !matches!(binding.consumer.contract(), StaticFilterContract::Ordered { keys, .. }
                    if matches!(keys.as_slice(), [key] if novarocks_local_program::is_aggregate_topn_key_type(&key.value_type)))
                {
                    return Err(program_failure(
                        FragmentBindingErrorKind::InvalidAssignment,
                        format!(
                            "compiled scan at local node {} runtime-filter binding_id={} with an ordered-domain contract is not executable yet",
                            id.index(),
                            binding.consumer.binding_id(),
                        ),
                    ));
                }
                let Some(context) = ordered else {
                    // Ordered resources must belong to the exact Task context
                    // frozen before entering the builder.
                    return Err(program_failure(
                        FragmentBindingErrorKind::InvalidAssignment,
                        format!(
                            "compiled scan at local node {} runtime-filter binding_id={} with an ordered-domain contract is not executable yet",
                            id.index(),
                            binding.consumer.binding_id(),
                        ),
                    ));
                };
                Some(CompiledOrderedScanFactory::try_new(
                    Arc::clone(program),
                    id,
                    Arc::clone(runtime_filter_session(
                        &ctx.runtime_filter_execution,
                        binding.consumer.binding_id(),
                    )?),
                    &context.host,
                    &context.control,
                )?)
            } else {
                None
            };
            // Consumers are built first, so a refused binding builds no driver.
            let runtime_filters = compiled_runtime_filter_consumers_selected(
                "Scan",
                "scan",
                program,
                id,
                runtime_filters,
                ctx,
                error,
                ordered_factory.is_some(),
            )?;
            if limit.is_some() && ordered_factory.is_none() {
                return Err(program_failure(
                    FragmentBindingErrorKind::InvalidAssignment,
                    format!(
                        "compiled scan at local node {} with a scan limit is not executable yet",
                        id.index()
                    ),
                ));
            }
            let scan_node = scan_node_id(program, id)?;
            let op = ctx.scan_bindings.get(scan_node).ok_or_else(|| {
                program_failure(
                    FragmentBindingErrorKind::MissingAssignment,
                    format!("missing scan binding for compiled scan node {scan_node}"),
                )
            })?;
            // The residual is the scan's own TruthOnly root over its output;
            // it is built first so a refused root binds no driver.
            let mut residual = (!residuals.is_empty())
                .then(|| FilterOperatorFactory::try_new(Arc::clone(program), id, Arc::clone(error)))
                .transpose()?;
            // The handoff lets a single reader feed every downstream driver.
            let scan_width = i32::try_from(op.scan_width()).map_err(|_| {
                program_failure(
                    FragmentBindingErrorKind::InvalidAssignment,
                    format!("invalid scan width at node {scan_node}"),
                )
            })?;
            ctx.parallel_scan |= scan_width > 1;
            let source: Box<dyn OperatorFactory> = if let Some(factory) = ordered_factory {
                let context = ordered.expect("validated original ordered Task context");
                Box::new(StreamScanSourceOperatorFactory::new_compiled_ordered(
                    owner.id,
                    op,
                    runtime_filters,
                    factory,
                    residual.take(),
                    *limit,
                    context.host.clone(),
                    context.control.clone(),
                ))
            } else {
                Box::new(StreamScanSourceOperatorFactory::new_compiled(
                    owner.id,
                    op,
                    runtime_filters,
                ))
            };
            let pipeline = owner.source(ctx, source, scan_width)?;
            let mut build = PipelineBuildResult {
                pipeline,
                extra_pipelines: PipelineSpan::default(),
                stream: StreamDesc::any(scan_width),
            };
            let target_dop = ctx.pipeline_dop;
            if scan_width > 1 || target_dop > 1 {
                build = hand_off_to_dop(build, ctx, owner, target_dop)?;
            }
            // The residual filters every downstream driver's rows; a scan
            // without one hands its rows on as read.
            if let Some(residual) = residual {
                owner.push(&mut build.pipeline, Box::new(residual.with_prompt(prompt)));
            }
            Ok(build)
        }
        ProgramNodeKind::ExchangeSource {
            runtime_filters,
            hash_partition_exprs,
        } => {
            if !runtime_filters.is_empty() {
                return Err(program_failure(
                    FragmentBindingErrorKind::InvalidAssignment,
                    format!(
                        "compiled exchange source at local node {} with runtime-filter consumers is not executable yet",
                        id.index()
                    ),
                ));
            }
            if !hash_partition_exprs.is_empty() {
                return Err(program_failure(
                    FragmentBindingErrorKind::InvalidAssignment,
                    format!(
                        "compiled exchange source at local node {} with hash-key expressions is not executable yet",
                        id.index()
                    ),
                ));
            }
            let receiver = receiver_node_id(program, id)?;
            let binding = ctx.exchange_bindings.get(receiver).ok_or_else(|| {
                program_failure(
                    FragmentBindingErrorKind::MissingAssignment,
                    format!("missing exchange binding for compiled receiver node {receiver}"),
                )
            })?;
            if id == program.graph().root()
                && matches!(program.graph().sink(), Some(novarocks_local_program::StaticSinkProgram::RootResult(contract))
                if contract.kind() == novarocks_result_types::RootOutputKind::InternalFacts(
                    novarocks_result_types::InternalResultDomain::DeleteVerificationV1,
                ))
            {
                use crate::exec::operators::logical_change_summary::{
                    SourceBoundSummaryInput, VerificationSummarySourceOperatorFactory,
                };
                use novarocks_result_types::SummaryKind;
                let kind = SummaryKind::DeleteVerification;
                if !matches!(
                    program.exchange_inputs()[&id].role,
                    novarocks_local_program::ProgramOutputRole::Summary(_)
                ) {
                    return Err(program_failure(
                        FragmentBindingErrorKind::MissingAssignment,
                        "delete verification root has no exact summary source roster",
                    ));
                }
                let handle = binding.consumer().map_err(|cause| cause.into_execution())?;
                let input = SourceBoundSummaryInput::new(
                    kind,
                    handle,
                    Arc::from(binding.sources()),
                    node.output_layout().clone(),
                )?;
                // The Task's verification root is not a profiled exchange operator.
                return Ok(PipelineBuildResult {
                    pipeline: FactoryOwner::ROOT_SINK.source(
                        ctx,
                        Box::new(VerificationSummarySourceOperatorFactory::new(input)),
                        1,
                    )?,
                    extra_pipelines: PipelineSpan::default(),
                    stream: StreamDesc::single(),
                });
            }
            let position_shards = match program.exchange_inputs().get(&id).map(|input| input.role) {
                Some(novarocks_local_program::ProgramOutputRole::PositionShards {
                    group, ..
                }) => {
                    let root = program.graph().root();
                    if !matches!(
                        program.graph().nodes()[root.index()].kind(),
                        ProgramNodeKind::TableWriter { input, .. } if *input == id
                    ) || binding.key().node_id != receiver
                    {
                        return Err(program_failure(
                            FragmentBindingErrorKind::InvalidAssignment,
                            "Position shard exchange requires its exact direct root writer",
                        ));
                    }
                    Some(
                        ctx.compiled_writers
                            .writer(root)
                            .and_then(|writer| writer.position_shards.as_ref())
                            .filter(|sources| {
                                sources.matches_receiver(
                                    receiver,
                                    group,
                                    binding.expected_senders(),
                                )
                            })
                            .cloned()
                            .ok_or_else(|| {
                                program_failure(
                                    FragmentBindingErrorKind::MissingAssignment,
                                    "Position shard exchange has no matching writer source roster",
                                )
                            })?,
                    )
                }
                _ => None,
            };
            let source = ExchangeOperatorFactory::new_compiled(owner.id, binding)
                .with_position_shards(position_shards)
                .with_output_policy(ctx.work_pages.output_policy());
            #[cfg(novarocks_dev_controls)]
            let source = {
                // receiver_node_id already checked that this node has a
                // compiled inbound edge with the original addresses.
                let edge = &program.exchange_inputs()[&id];
                source.with_observed_edge(edge.edge, edge.source_fragment)
            };
            if program.exchange_inputs()[&id].order
                == novarocks_local_program::ExchangeInputOrder::MergeSorted
            {
                let source = source.with_merge(
                    node,
                    demand,
                    prompt || demand.is_some(),
                    Arc::clone(error),
                )?;
                return Ok(PipelineBuildResult {
                    pipeline: owner.source(ctx, Box::new(source), 1)?,
                    extra_pipelines: PipelineSpan::default(),
                    stream: StreamDesc::single(),
                });
            }
            let source: Box<dyn OperatorFactory> = Box::new(source);
            // Every driver pulls from the one instance-wide receiver.
            let pipeline = owner.source(ctx, source, ctx.pipeline_dop)?;
            Ok(PipelineBuildResult {
                pipeline,
                extra_pipelines: PipelineSpan::default(),
                stream: StreamDesc::any(ctx.pipeline_dop),
            })
        }
        ProgramNodeKind::Limit {
            input,
            limit,
            offset,
            scope,
        } => {
            let build = build_node(
                program,
                *input,
                ctx,
                error,
                ordered,
                prompt || limit.is_some(),
            )?;
            let mut build = match scope {
                LimitScope::WholeInput => gather_to_one(build, ctx, owner)?,
                LimitScope::PerInstance => build,
                LimitScope::OrderedFinal => {
                    return Err(program_failure(
                        FragmentBindingErrorKind::InvalidAssignment,
                        "ordered final limit requires a finite count".to_owned(),
                    ));
                }
            };
            owner.push(
                &mut build.pipeline,
                Box::new(LimitOperatorFactory::new(owner.id, *limit, *offset)),
            );
            Ok(build)
        }
        ProgramNodeKind::LocalExchange { input, action } => {
            let build = build_node(program, *input, ctx, error, ordered, prompt)?;
            match action {
                LocalExchangeAction::Gather => gather_to_one(build, ctx, owner),
                LocalExchangeAction::HashToLanes(slots) => {
                    let keys = frozen_routing_keys(
                        program.graph().nodes()[input.index()].output_layout(),
                        slots,
                    )?;
                    let partitions = positive_dop(ctx.pipeline_dop)?;
                    shuffle_compiled_typed_keys(build, ctx, owner, keys, None, partitions)
                }
                // Several producers already keep the Task's lanes busy.
                LocalExchangeAction::BatchesToLanes
                    if build.pipeline.dop == 1 && ctx.pipeline_dop > 1 =>
                {
                    let lanes = ctx.pipeline_dop;
                    hand_off_to_dop(build, ctx, owner, lanes)
                }
                LocalExchangeAction::BatchesToLanes => Ok(build),
                LocalExchangeAction::MergeLanes { keys, limit } => {
                    merge_lanes(program, id, build, ctx, owner, keys, *limit, prompt, error)
                }
            }
        }
        ProgramNodeKind::RowNumber { input, spec } => {
            let factory = crate::exec::operators::row_number::RowNumberOperatorFactory::try_new(
                program,
                id,
                *input,
                spec,
                Arc::clone(error),
            )?;
            let mut build = build_node(program, *input, ctx, error, ordered, prompt)?;
            check_window_stream(&build, &program.graph().nodes()[input.index()], 0)?;
            owner.push(&mut build.pipeline, Box::new(factory));
            Ok(build)
        }
        ProgramNodeKind::Sort { input, mode, .. } => {
            let factory = SortOperatorFactory::try_new(Arc::clone(program), id, Arc::clone(error))?
                .with_prompt(prompt);
            let incremental =
                matches!(mode, LocalSortMode::Partitioned {known_prefix,..} if *known_prefix > 0);
            let mut build =
                build_node(program, *input, ctx, error, ordered, prompt && incremental)?;
            match mode {
                LocalSortMode::Full
                | LocalSortMode::RowsTopN {
                    per_lane: false, ..
                } => build = gather_to_one(build, ctx, owner)?,
                LocalSortMode::Lanes | LocalSortMode::RowsTopN { per_lane: true, .. } => {}
                LocalSortMode::Partitioned { known_prefix, .. } => check_window_stream(
                    &build,
                    &program.graph().nodes()[input.index()],
                    *known_prefix,
                )?,
                LocalSortMode::PartitionTopN { .. } => {
                    check_window_stream(&build, &program.graph().nodes()[input.index()], 0)?
                }
            }
            owner.push(&mut build.pipeline, Box::new(factory));
            Ok(build)
        }
        ProgramNodeKind::UnionAll { inputs } => {
            build_union_all(program, id, owner, inputs, ctx, error, ordered, prompt)
        }
        ProgramNodeKind::SetOp { kind, inputs } => {
            set_op_pipelines::build_set_op(program, id, owner, *kind, inputs, ctx, error, ordered)
        }
        ProgramNodeKind::GroupedTopN { input, .. } => {
            let factory =
                GroupedTopNOperatorFactory::try_new(Arc::clone(program), id, Arc::clone(error))?;
            let build = build_node(program, *input, ctx, error, ordered, false)?;
            let mut build = gather_to_one(build, ctx, owner)?;
            owner.push(&mut build.pipeline, Box::new(factory));
            build.stream = StreamDesc::single();
            Ok(build)
        }
        ProgramNodeKind::Analytic { input, .. } => {
            let factory = WindowOperatorFactory::try_new_with_pages(
                Arc::clone(program),
                id,
                Arc::clone(error),
                ctx.work_pages,
            )?
            .with_prompt(prompt);
            let mut build = build_node(program, *input, ctx, error, ordered, prompt)?;
            check_window_stream(&build, &program.graph().nodes()[input.index()], 0)?;
            owner.push(&mut build.pipeline, Box::new(factory));
            Ok(build)
        }
        ProgramNodeKind::RowPattern { input, spec } => {
            let factory =
                RowPatternOperatorFactory::try_new(program, id, *input, spec, Arc::clone(error))?
                    .with_prompt(prompt);
            let mut build = build_node(program, *input, ctx, error, ordered, prompt)?;
            check_window_stream(&build, &program.graph().nodes()[input.index()], 0)?;
            owner.push(&mut build.pipeline, Box::new(factory));
            // Matches leave in scan order. No key of that order is declared.
            build.stream.ordering.clear();
            Ok(build)
        }
        ProgramNodeKind::AssertNumRows { input, mode } => {
            let applies = match mode {
                AssertRowsMode::PerKeyAtMostOne {
                    applicability:
                        novarocks_local_program::ProgramAssertionApplicability::WhenTrue(slot),
                    ..
                } => Some(*slot),
                _ => None,
            };
            let factory = match applies {
                Some(slot) => AssertNumRowsOperatorFactory::new_with_applicability(
                    owner.id,
                    assertion_mode(mode),
                    slot,
                )?,
                None => AssertNumRowsOperatorFactory::new(owner.id, assertion_mode(mode))?,
            };
            let keys = if let AssertRowsMode::PerKeyAtMostOne { key_slots, .. } = mode {
                frozen_routing_keys(
                    program.graph().nodes()[input.index()].output_layout(),
                    key_slots,
                )?
            } else {
                Vec::new()
            };
            let factory = if keys.is_empty() {
                factory
            } else {
                factory.with_key_types(keys.iter().map(|(_, ty)| ty.clone()).collect())?
            };
            let build = build_node(program, *input, ctx, error, ordered, false)?;
            let partitions = positive_dop(ctx.pipeline_dop)?;
            let mut build = if matches!(mode, AssertRowsMode::PerKeyAtMostOne { .. }) {
                shuffle_compiled_typed_keys(build, ctx, owner, keys, applies, partitions)?
            } else {
                gather_to_one(build, ctx, owner)?
            };
            owner.push(&mut build.pipeline, Box::new(factory));
            build.stream = if matches!(mode, AssertRowsMode::PerKeyAtMostOne { .. }) {
                StreamDesc::any(build.pipeline.dop)
            } else {
                StreamDesc::single()
            };
            Ok(build)
        }
        ProgramNodeKind::Repeat { input, .. } => {
            let factory = RepeatOperatorFactory::try_new(program, id)?;
            let mut build = build_node(program, *input, ctx, error, ordered, prompt)?;
            owner.push(&mut build.pipeline, Box::new(factory));
            build.stream = StreamDesc::any(build.pipeline.dop);
            Ok(build)
        }

        ProgramNodeKind::WriteLayoutKey {
            input,
            key_inputs,
            output_key,
            branch,
            effects,
            ..
        } => {
            let invalid =
                |detail| program_failure(FragmentBindingErrorKind::InvalidAssignment, detail);
            let (evaluator, destinations) = ctx
                .compiled_writers
                .layout(id, *branch)
                .ok_or_else(|| invalid("missing write layout binding or sink destinations"))?;
            let mut build = build_node(program, *input, ctx, error, ordered, false)?;
            let writers = destinations
                .checked_mul(positive_dop(build.pipeline.dop)?)
                .and_then(|count| u32::try_from(count).ok())
                .and_then(std::num::NonZeroU32::new)
                .ok_or_else(|| invalid("write layout destination writer count is invalid"))?;
            let input_layout = program.graph().nodes()[input.index()].output_layout();
            let output_layout = program.graph().nodes()[id.index()].output_layout();
            if output_layout.slots().last() != Some(output_key)
                || output_layout.slots().len() != input_layout.slots().len() + 1
                || !output_layout.slots().starts_with(input_layout.slots())
            {
                return Err(invalid("write layout does not append one key"));
            }
            let ordinal = |slot| {
                input_layout
                    .slots()
                    .iter()
                    .position(|candidate| *candidate == slot)
                    .ok_or_else(|| invalid("write layout input slot is absent"))
            };
            let inputs = key_inputs
                .iter()
                .copied()
                .map(ordinal)
                .collect::<ExecutionResult<Vec<_>>>()?;
            let effects = effects
                .as_ref()
                .map(|effects| {
                    ordinal(effects.slot).map(|index| (index, Arc::clone(&effects.accepted)))
                })
                .transpose()?;
            owner.push(&mut build.pipeline, Box::new(
                crate::exec::operators::write_layout_key::WriteLayoutProjectionOperatorFactory::attach(
                    output_layout.clone(),
                    evaluator,
                    inputs,
                    effects,
                    writers,
                ),
            ));
            Ok(build)
        }
        ProgramNodeKind::PersistentGroupingHash {
            input,
            keys,
            algorithm,
        } => {
            let mut child = build_node(program, *input, ctx, error, ordered, prompt)?;
            let layout = program.graph().nodes()[input.index()].output_layout();
            let keys = keys
                .iter()
                .map(|slot| {
                    let ordinal = layout
                        .slots()
                        .iter()
                        .position(|actual| actual == slot)
                        .ok_or_else(|| {
                            program_failure(
                                FragmentBindingErrorKind::InvalidAssignment,
                                "persistent grouping hash input value is absent",
                            )
                        })?;
                    let binding = layout.value_binding(*slot).ok_or_else(|| {
                        program_failure(
                            FragmentBindingErrorKind::InvalidAssignment,
                            "persistent grouping hash input value has no exact declaration",
                        )
                    })?;
                    let binding =
                        novarocks_scalar_types::FunctionValueType::try_from_typed_binding(
                            binding.clone(),
                        )
                        .map_err(ExecutionFailure::from_domain)?;
                    Ok((ordinal, binding))
                })
                .collect::<ExecutionResult<_>>()?;
            owner.push(
                &mut child.pipeline,
                Box::new(
                    crate::exec::operators::PersistentGroupingHashOperatorFactory::new(
                        program.graph().nodes()[id.index()].output_layout().clone(),
                        keys,
                        *algorithm,
                        Arc::clone(error),
                    ),
                ),
            );
            Ok(child)
        }
        ProgramNodeKind::ContentApply(spec) => {
            let weighted = build_node(program, spec.weighted_input, ctx, error, ordered, false)?;
            let target = build_node(program, spec.target_input, ctx, error, ordered, false)?;
            content_apply::assemble(program, id, owner, weighted, target, ctx, error)
        }
        ProgramNodeKind::PositionShard {
            inputs,
            output_slots,
            ..
        } => build_position_shards(
            program,
            id,
            owner,
            (inputs, output_slots),
            ctx,
            error,
            ordered,
        ),
        ProgramNodeKind::ChangeEventExpand { input, .. } => {
            let factory =
                ChangeEventOperatorFactory::try_new(Arc::clone(program), id, Arc::clone(error))?;
            let mut build = build_node(program, *input, ctx, error, ordered, prompt)?;
            owner.push(&mut build.pipeline, Box::new(factory));
            build.stream = StreamDesc::any(build.pipeline.dop);
            Ok(build)
        }
        ProgramNodeKind::TableFunction { input, .. } => {
            // Each driver expands its own rows in input order; its input is
            // the subordinate argument Project, so the stream keeps its width
            // and placement.
            let factory =
                TableFunctionOperatorFactory::try_new(Arc::clone(program), id, Arc::clone(error))?;
            let mut build = build_node(program, *input, ctx, error, ordered, prompt)?;
            owner.push(&mut build.pipeline, Box::new(factory));
            Ok(build)
        }
        ProgramNodeKind::TableWriter { input, .. } => {
            writer_pipelines::build_table_writer(program, id, owner, *input, ctx, error, ordered)
        }
        ProgramNodeKind::TableFinish { inputs, .. } => {
            writer_pipelines::build_table_finish(program, id, owner, inputs, ctx, error, ordered)
        }
        // The probe is the left input and the build the right input.
        ProgramNodeKind::Join { left, right, .. } => join_pipelines::build_hash_join(
            program, id, owner, *left, *right, ctx, error, ordered, prompt,
        ),
        ProgramNodeKind::NestedLoopJoin { left, right, .. } => {
            join_pipelines::build_nested_loop_join(
                program, id, owner, *left, *right, ctx, error, ordered, prompt,
            )
        }
        ProgramNodeKind::RuntimeFilterConsumer { .. } => Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!(
                "compiled join probe-key runtime-filter consumer at local node {} is not executable yet",
                id.index()
            ),
        )),
    }
}

fn finish_linear_aggregate(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    ctx: &mut PipelineBuildContext,
    ordered: Option<&CompiledOrderedFilterContext>,
    mut factory: AggregationOperatorFactory,
    mut build: PipelineBuildResult,
) -> ExecutionResult<PipelineBuildResult> {
    let owner = FactoryOwner {
        id: display_id(id)?,
        node: Some(&program.graph().nodes()[id.index()]),
    };
    // Design: ADR-0467. Complete groups are divided by their whole key, so
    // every driver of the Task finishes the groups that only it owns.
    let complete = factory.completes_groups();
    if factory.requires_local_update_stages() && build.pipeline.dop > 1 {
        let partition_slots = factory.local_group_partition_slots();
        let (partial, final_stage) = factory.into_local_update_stages()?;
        owner.push(&mut build.pipeline, Box::new(partial));
        let layout = program.graph().nodes()[id.index()].output_layout();
        build = place_compiled_aggregate_groups(build, ctx, owner, layout, partition_slots)?;
        factory = final_stage;
    } else if complete
        && build.pipeline.dop > 1
        && factory.has_group_keys()
        // One driver must produce a group that no row routes to a driver.
        && !factory.starts_empty_groups()
    {
        let ProgramNodeKind::Aggregate {
            input, group_by, ..
        } = program.graph().nodes()[id.index()].kind()
        else {
            unreachable!("a compiled aggregate operator owns an aggregate node");
        };
        let layout = program.graph().nodes()[input.index()].output_layout();
        let slots = group_by
            .iter()
            .map(|reference| {
                let direct_slot = program.unit(reference.unit).and_then(|unit| {
                    let root = unit.root(reference.root)?;
                    if root.scope != novarocks_expression_types::RootScope::Port(0) {
                        return None;
                    }
                    let input = unit.input(root.use_id)?;
                    layout.slots().get(input.ordinal as usize).copied()
                });
                direct_slot.ok_or_else(|| {
                    program_failure(
                        FragmentBindingErrorKind::InvalidAssignment,
                        "aggregate grouping key has no direct input slot",
                    )
                })
            })
            .collect::<ExecutionResult<Vec<_>>>()?;
        build = place_compiled_aggregate_groups(build, ctx, owner, layout, slots)?;
        // The completed aggregate publishes its own output layout.
        build.stream = StreamDesc::any(build.pipeline.dop);
    } else if complete {
        build = gather_to_one(build, ctx, owner)?;
    } else {
        build.stream = StreamDesc::any(build.pipeline.dop);
    }
    if let Some(ordered) = ordered {
        let session = ctx
            .runtime_filter_execution
            .session
            .as_ref()
            .ok_or_else(|| {
                novarocks_functions::KernelFailure::InvalidProgram(
                    novarocks_functions::KernelDiagnostic::new(
                        "compiled ordered Aggregate TopN has no Task runtime-filter session",
                    ),
                )
            })?;
        // The operator that now owns the original endpoint acquires
        // its producer using this actual pipeline's width.
        factory.install_ordered(
            Arc::clone(session),
            build.pipeline.dop,
            &ordered.host,
            &ordered.control,
        )?;
    }
    owner.push(&mut build.pipeline, Box::new(factory));
    Ok(build)
}

fn place_compiled_aggregate_groups(
    build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    owner: FactoryOwner<'_>,
    layout: &novarocks_local_program::StaticLayout,
    slots: Vec<novarocks_local_program::SlotId>,
) -> ExecutionResult<PipelineBuildResult> {
    if slots.is_empty() {
        return gather_to_one(build, ctx, owner);
    }
    let partitions = positive_dop(build.pipeline.dop)?;
    let keys = frozen_routing_keys(layout, &slots)?;
    // Design: ADR-0467. The input may already hold one remainder class of the
    // same hash; the exchange mixes it before choosing a driver.
    use novarocks_scalar_types::PartitionHashAlgorithm;
    let algorithm = PartitionHashAlgorithm::for_grouping_value_types(keys.iter().map(|(_, ty)| ty));
    match algorithm {
        PartitionHashAlgorithm::VariantGroupingV1 => shuffle_local_partition(
            build,
            ctx,
            owner,
            LocalExchangePartitionSpec::VariantGroupingInputSlots(keys),
            Distribution::Any,
            partitions,
        ),
        PartitionHashAlgorithm::ExchangeV2 => {
            shuffle_compiled_map_group_keys(build, ctx, owner, keys, partitions)
        }
        _ => shuffle_compiled_typed_keys(build, ctx, owner, keys, None, partitions),
    }
}

pub(super) fn with_compiled_profile(
    factory: Box<dyn OperatorFactory>,
    node: &novarocks_local_program::ProgramNode,
) -> Box<dyn OperatorFactory> {
    if factory.compiled_operator_profile().is_some() {
        return factory;
    }
    let label = match node.kind() {
        ProgramNodeKind::Values { .. } => "ValuesSource".to_string(),
        ProgramNodeKind::SystemRelation { .. } => "SystemRelationSource".to_string(),
        _ => factory.name().to_string(),
    };
    let measurement_name = match node.kind() {
        ProgramNodeKind::Scan { .. } if factory.counts_task_input() => Some("scan"),
        ProgramNodeKind::ExchangeSource { .. } if factory.counts_task_input() => {
            Some("remoteSource")
        }
        _ => None,
    };
    Box::new(ProfiledCompiledFactory {
        inner: factory,
        identity: Arc::new(crate::runtime::profile::CompiledOperatorProfile {
            sources: node.physical_sources().into(),
            label,
        }),
        measurement_name,
    })
}

/// All contribution receivers feed one file-hash exchange whose producer
/// roster includes the actual drivers of every input pipeline.
fn build_position_shards(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    owner: FactoryOwner<'_>,
    ports: (
        &[novarocks_local_program::ProgramPositionShardInput],
        &[novarocks_local_program::SlotId; 9],
    ),
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,
) -> ExecutionResult<PipelineBuildResult> {
    use crate::exec::operators::position_shard::PositionShardOperatorFactory;
    use novarocks_scalar_types::FunctionValueType;

    let invalid = |detail| program_failure(FragmentBindingErrorKind::InvalidAssignment, detail);
    let (inputs, output_slots) = ports;
    let nodes = program.graph().nodes();
    let output = nodes[id.index()].output_layout();
    if inputs.is_empty() || output.slots() != output_slots {
        return Err(invalid(
            "Position shard output or contribution ports differ",
        ));
    }

    let key = output
        .value_binding(output_slots[0])
        .ok_or_else(|| invalid("Position shards have no frozen output file key"))?;
    let key = FunctionValueType::try_from_typed_binding(key.clone())
        .map_err(ExecutionFailure::from_domain)?;
    if key.nullable() {
        return Err(invalid("Position shard file key must be required"));
    }
    let mut builds = Vec::with_capacity(inputs.len());
    let mut producers = 0usize;
    for input in inputs {
        let child = nodes
            .get(input.input.index())
            .ok_or_else(|| invalid("Missing position contribution input"))?;
        let layout = child.output_layout();
        if !matches!(child.kind(), ProgramNodeKind::ExchangeSource { .. })
            || layout.slots() != [input.file, input.position, input.spec_id, input.partition]
        {
            return Err(invalid(
                "Position contribution differs from its exact receiver layout",
            ));
        }
        let ty = layout
            .value_binding(input.file)
            .ok_or_else(|| invalid("Position contribution has no frozen file key type"))?;
        let ty = FunctionValueType::try_from_typed_binding(ty.clone())
            .map_err(ExecutionFailure::from_domain)?;
        if !key.same_physical_binding_ignoring_root_nullability_observed(&ty, || {
            Ok::<_, ExecutionFailure>(())
        })? {
            return Err(invalid(
                "Position contributions have different file key types",
            ));
        }
        let build = build_node(program, input.input, ctx, error, ordered, false)?;
        let dop = positive_dop(build.pipeline.dop)?;
        producers = producers
            .checked_add(dop)
            .ok_or_else(|| invalid("Position contribution producer count overflow"))?;
        builds.push(build);
    }

    let dop = ctx.pipeline_dop;
    let partitions = positive_dop(dop)?;
    let local_exchange = LocalExchange::with_watermark(
        partitions,
        producers,
        LocalExchangePartitionSpec::HierarchicalFileInput(key),
        ctx.local_exchange_buffer_bytes,
    );
    let mut extra_pipelines = PipelineSpan::default();
    for mut build in builds {
        owner.push(
            &mut build.pipeline,
            Box::new(LocalExchangeSinkOperatorFactory::new(
                owner.id,
                Arc::clone(&local_exchange),
            )),
        );
        build.pipeline.needs_sink = false;
        ctx.push(&mut extra_pipelines, build.pipeline);
        ctx.append(&mut extra_pipelines, build.extra_pipelines);
    }
    let source = Box::new(LocalExchangeSourceOperatorFactory::new(
        owner.id,
        partitions,
        local_exchange,
    ));
    let mut pipeline = owner.source(ctx, source, dop)?;
    owner.push(
        &mut pipeline,
        Box::new(PositionShardOperatorFactory::new(
            output.clone(),
            Arc::clone(error),
            dop,
        )),
    );
    Ok(PipelineBuildResult {
        pipeline,
        extra_pipelines,
        stream: StreamDesc::any(dop),
    })
}

/// UnionAll as the compiler lowers it: every input is that branch's
/// subordinate normalizing Project, whose layout is exactly the union's
/// output layout, so each branch owns the union's channels in their frozen
/// order and its chunks pass through unchanged. The branches fan in through
/// the shared UnionAll queue, which carries no expression and no ordering.
fn build_union_all(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    owner: FactoryOwner<'_>,
    inputs: &[ProgramNodeId],
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,
    prompt: bool,
) -> ExecutionResult<PipelineBuildResult> {
    validate_set_branches(program, id, inputs, "UnionAll")?;
    let mut builds = Vec::with_capacity(inputs.len());
    let mut producers = 0usize;
    for input in inputs {
        let child = build_node(program, *input, ctx, error, ordered, prompt)?;
        producers = producers
            .checked_add(positive_dop(child.pipeline.dop)?)
            .ok_or_else(|| {
                program_failure(
                    FragmentBindingErrorKind::InvalidAssignment,
                    "compiled UnionAll producer count overflow",
                )
            })?;
        builds.push(child);
    }
    let state = UnionAllSharedState::new(producers, owner.id);
    let mut extra_pipelines = PipelineSpan::default();
    for mut child in builds {
        owner.push(
            &mut child.pipeline,
            Box::new(UnionAllSinkOperatorFactory::new(state.clone(), owner.id)),
        );
        child.pipeline.needs_sink = false;
        ctx.push(&mut extra_pipelines, child.pipeline);
        ctx.append(&mut extra_pipelines, child.extra_pipelines);
    }
    // The shared queue has one consumer; one driver drains it.
    let source: Box<dyn OperatorFactory> =
        Box::new(UnionAllSourceOperatorFactory::new(state, owner.id));
    let pipeline = owner.source(ctx, source, 1)?;
    Ok(PipelineBuildResult {
        pipeline,
        extra_pipelines,
        stream: StreamDesc::single(),
    })
}

/// Every set operation input must be a subordinate normalizing Project whose layout
/// is exactly the operator's: same complete fields, metadata and slot order.
fn validate_set_branches(
    program: &LocalProgram,
    id: ProgramNodeId,
    inputs: &[ProgramNodeId],
    family: &str,
) -> ExecutionResult<()> {
    let nodes = program.graph().nodes();
    let layout = nodes
        .get(id.index())
        .ok_or_else(|| {
            program_failure(
                FragmentBindingErrorKind::MissingAssignment,
                format!("missing compiled {family} node {}", id.index()),
            )
        })?
        .output_layout();
    if inputs.len() < 2 {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!(
                "compiled {family} at local node {} has fewer than two branches",
                id.index()
            ),
        ));
    }
    for (ordinal, input) in inputs.iter().enumerate() {
        let branch = nodes.get(input.index()).ok_or_else(|| {
            program_failure(
                FragmentBindingErrorKind::MissingAssignment,
                format!("missing compiled {family} branch {}", input.index()),
            )
        })?;
        let normalizer = matches!(
            branch.kind(),
            ProgramNodeKind::Project {
                is_subordinate: true,
                ..
            }
        );
        let same_layout = branch.output_layout().schema() == layout.schema()
            && branch.output_layout().slots() == layout.slots();
        if !normalizer || !same_layout {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!(
                    "compiled {family} at local node {} branch {ordinal} is not a normalizer owning the set layout",
                    id.index()
                ),
            ));
        }
    }
    Ok(())
}

fn frozen_routing_keys(
    layout: &novarocks_local_program::StaticLayout,
    slots: &[novarocks_local_program::SlotId],
) -> ExecutionResult<
    Vec<(
        novarocks_local_program::SlotId,
        novarocks_scalar_types::FunctionValueType,
    )>,
> {
    slots
        .iter()
        .map(|slot| {
            let binding = layout.value_binding(*slot).ok_or_else(|| {
                program_failure(
                    FragmentBindingErrorKind::InvalidAssignment,
                    "compiled routing key has no frozen type",
                )
            })?;
            let ty =
                novarocks_scalar_types::FunctionValueType::try_from_typed_binding(binding.clone())
                    .map_err(ExecutionFailure::from_domain)?;
            Ok((*slot, ty))
        })
        .collect()
}

/// The frozen assertion mode in the existing row-count owner's vocabulary.
fn assertion_mode(mode: &AssertRowsMode) -> AssertNumRowsMode {
    use crate::exec::node::assert::Assertion;
    match mode {
        AssertRowsMode::Global {
            desired_num_rows,
            assertion,
            subquery_string,
        } => AssertNumRowsMode::Global {
            desired_num_rows: *desired_num_rows,
            assertion: match assertion {
                RowAssertion::Eq => Assertion::Eq,
                RowAssertion::Ne => Assertion::Ne,
                RowAssertion::Lt => Assertion::Lt,
                RowAssertion::ScalarSubquery => Assertion::ScalarSubquery,
                RowAssertion::Le => Assertion::Le,
                RowAssertion::Gt => Assertion::Gt,
                RowAssertion::Ge => Assertion::Ge,
            },
            subquery_string: subquery_string.as_ref().map(ToString::to_string),
        },
        AssertRowsMode::RecursionProbe { max_depth } => AssertNumRowsMode::RecursionProbe {
            max_depth: *max_depth,
        },
        AssertRowsMode::PerKeyAtMostOne {
            key_slots,
            key_labels,
            message_prefix,
            declared_violation,
            ..
        } => AssertNumRowsMode::PerKeyAtMostOne {
            declared_violation: *declared_violation,
            key_slots: key_slots.clone(),
            key_labels: key_labels.iter().map(ToString::to_string).collect(),
            message_prefix: message_prefix.to_string(),
        },
    }
}

#[path = "compiled_system_relation.rs"]
mod system_relation_source;
#[path = "compiled_values.rs"]
mod values_source;

#[path = "compiled_writer.rs"]
mod writer_pipelines;

#[cfg(test)]
pub(crate) use tests::writer::{
    compiled_statistics_finish_fixture, compiled_statistics_writer_fixture,
};

#[path = "compiled_content_apply.rs"]
mod content_apply;
#[path = "compiled_join.rs"]
mod join_pipelines;

#[path = "compiled/set_op.rs"]
mod set_op_pipelines;

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "compiled_exchange_tests.rs"]
mod exchange_tests;

#[cfg(test)]
#[path = "compiled_scan_tests.rs"]
mod scan_tests;

#[cfg(test)]
pub(crate) use crate::exec::operators::family_fixture;

#[cfg(test)]
#[path = "compiled_sort_tests.rs"]
mod sort_tests;

#[cfg(test)]
#[path = "compiled_union_tests.rs"]
mod union_tests;

#[cfg(test)]
#[path = "compiled_assert_tests.rs"]
mod assert_tests;

#[cfg(test)]
#[path = "compiled_expand_tests.rs"]
pub(super) mod expand_tests;

#[cfg(test)]
#[path = "compiled_topn_split_tests.rs"]
mod topn_split_tests;

#[cfg(test)]
#[path = "compiled_values_tests.rs"]
pub(crate) mod values_tests;

#[cfg(test)]
#[path = "compiled_generate_series_tests.rs"]
mod generate_series_tests;

#[cfg(test)]
pub(crate) use crate::exec::operators::aggregate_fixture;

#[cfg(test)]
#[path = "compiled_aggregate_tests.rs"]
mod aggregate_tests;

#[cfg(test)]
#[path = "compiled_join_tests.rs"]
pub(super) mod join_tests;

#[cfg(any(test, novarocks_dev_controls))]
pub(super) mod runtime_filter_fixture;

#[cfg(test)]
#[path = "compiled_runtime_filter_tests.rs"]
mod runtime_filter_tests;
#[cfg(test)]
pub(crate) use runtime_filter_tests::observe_int64_membership_producer;
#[cfg(test)]
pub(crate) use runtime_filter_tests::ordered_scan_with_numeric_membership_fixture;

#[cfg(test)]
#[path = "compiled_runtime_filter_compile_tests.rs"]
mod runtime_filter_compile_tests;

#[cfg(test)]
#[path = "compiled_window_fixture.rs"]
mod window_fixture;

#[cfg(test)]
mod compiled_window_tests;

#[cfg(test)]
#[path = "compiled_window_metadata_tests.rs"]
mod compiled_window_metadata_tests;

#[cfg(test)]
#[path = "compiled_migration_shape_tests.rs"]
mod migration_shape_tests;

#[cfg(test)]
#[path = "compiled_system_relation_tests.rs"]
mod system_relation_tests;
