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

//! Pipeline construction for one compiled LocalProgram (local-compiler
//! output). Expressions are evaluated only through compiled roots; there is no
//! legacy ExprArena thaw and no legacy node identity. A node family without
//! a compiled processor is an explicit refusal, never a legacy fallback.
//!
//! Reuse boundary: families that evaluate expressions (Project, Filter, Sort
//! and every row-count TopN phase, Unpivot, ChangeEventExpand, Aggregate,
//! Analytic) run compiled processors that own one instance per root and
//! driver; Aggregate reuses only the key table that owns group-key
//! equivalence, and Analytic runs pure window kernels over its own partition
//! geometry. Legacy operators are
//! reused only where they evaluate nothing: the all-constant Values source,
//! Limit, the local gather exchange, the row-count assertion and the UnionAll
//! fan-in queue. A Values with dynamic cells evaluates each cell root once
//! through the compiled Values source. Repeat is a compiled processor too,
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

use std::collections::{BTreeMap, BTreeSet};

use super::program_failure;
use super::runtime_filter::{runtime_filter_consumer_contract, runtime_filter_producer};
use super::*;
use crate::exec::fragment::error::FragmentBindingErrorKind;
use crate::exec::operators::compiled_aggregate::CompiledAggregateProcessorFactory;
use crate::exec::operators::compiled_change_events::CompiledChangeEventProcessorFactory;
use crate::exec::operators::compiled_expression::RuntimeKernelControl;
use crate::exec::operators::compiled_expression::{
    CompiledFilterProcessorFactory, CompiledProjectProcessorFactory,
};
use crate::exec::operators::compiled_generate_series::CompiledGenerateSeriesProcessorFactory;
use crate::exec::operators::compiled_grouped_topn::CompiledGroupedTopNProcessorFactory;
use crate::exec::operators::compiled_repeat::CompiledRepeatProcessorFactory;
use crate::exec::operators::compiled_sort::CompiledSortProcessorFactory;
use crate::exec::operators::compiled_table_function::CompiledTableFunctionProcessorFactory;
use crate::exec::operators::compiled_unpivot::CompiledUnpivotProcessorFactory;
use crate::exec::operators::compiled_window::CompiledWindowProcessorFactory;
use crate::exec::operators::runtime_filter::{
    CompiledOrderedScanFactory, CompiledRuntimeFilterConsumers,
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::ExecutionResult;
use crate::runtime_filter::OrderedTopNAllocationHost;
use novarocks_local_program::{
    AssertRowsMode, BindingRequirement, FilterConsumerActivation, FilterConsumerAtExpr, LimitScope,
    LocalProgram, ProgramNodeId, ProgramNodeKind, RowAssertion, StaticFilterContract,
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
        let tracker = state.mem_tracker().ok_or_else(|| {
            novarocks_functions::KernelFailure::InvalidProgram(
                novarocks_functions::KernelDiagnostic::new(
                    "compiled ordered runtime filters require the original Task memory tracker",
                ),
            )
        })?;
        Ok(Some(Self {
            host: OrderedTopNAllocationHost::new(tracker),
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
fn validate_compiled_exchange_bindings(
    program: &LocalProgram,
    bindings: &ExchangeBindings,
) -> ExecutionResult<()> {
    let sources = program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .filter(|(_, node)| matches!(node.kind(), ProgramNodeKind::ExchangeSource { .. }))
        .map(|(index, _)| ProgramNodeId::new(index))
        .collect::<BTreeSet<_>>();
    if sources != program.exchange_inputs().keys().copied().collect() {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            "compiled exchange addresses do not match the program's exchange sources",
        ));
    }
    let mut receivers = BTreeSet::new();
    for id in &sources {
        let receiver = receiver_node_id(program, *id)?;
        if !receivers.insert(receiver) {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!(
                    "compiled exchange receiver node {receiver} is addressed by more than one source"
                ),
            ));
        }
        let binding = bindings.get(receiver).ok_or_else(|| {
            program_failure(
                FragmentBindingErrorKind::MissingAssignment,
                format!("missing exchange binding for compiled receiver node {receiver}"),
            )
        })?;
        if binding.key.node_id != receiver {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!(
                    "exchange binding for compiled receiver node {receiver} is keyed to node {}",
                    binding.key.node_id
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

/// The Task's scan bindings must cover exactly the program's compiled scans:
/// no scan without its bound operation, no binding without a scan, and every
/// binding keyed by the physical scan node it was bound for.
fn validate_compiled_scan_bindings(
    program: &LocalProgram,
    bindings: &ScanBindings,
) -> ExecutionResult<()> {
    let scans = program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .filter(|(_, node)| matches!(node.kind(), ProgramNodeKind::Scan { .. }))
        .map(|(index, _)| ProgramNodeId::new(index))
        .collect::<BTreeSet<_>>();
    if scans != program.scan_inputs().keys().copied().collect() {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            "compiled scan addresses do not match the program's scans",
        ));
    }
    let mut scan_nodes = BTreeSet::new();
    for id in &scans {
        let scan_node = scan_node_id(program, *id)?;
        if !scan_nodes.insert(scan_node) {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!("compiled scan node {scan_node} is addressed by more than one scan"),
            ));
        }
        if bindings.get(scan_node).is_none() {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!("missing scan binding for compiled scan node {scan_node}"),
            ));
        }
    }
    if let Some(extra) = bindings.node_ids().find(|id| !scan_nodes.contains(id)) {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!("scan binding for node {extra} has no compiled scan"),
        ));
    }
    Ok(())
}

/// The runtime-filter bindings one node's static sites declare, consumers
/// and producers alike, in their frozen order.
fn node_runtime_filter_bindings(kind: &ProgramNodeKind) -> Vec<u32> {
    match kind {
        ProgramNodeKind::Scan {
            runtime_filters, ..
        }
        | ProgramNodeKind::ExchangeSource {
            runtime_filters, ..
        } => runtime_filters
            .iter()
            .map(|binding| binding.consumer.binding_id())
            .collect(),
        ProgramNodeKind::RuntimeFilterConsumer { bindings, .. } => bindings
            .iter()
            .map(|binding| binding.consumer.binding_id())
            .collect(),
        ProgramNodeKind::Aggregate { topn_filters, .. } => topn_filters
            .iter()
            .map(|filter| filter.producer.binding_id())
            .collect(),
        ProgramNodeKind::ContentApply(spec) => spec
            .demand_filters
            .iter()
            .map(|(_, producer)| producer.binding_id())
            .collect(),
        ProgramNodeKind::Join {
            runtime_filters,
            runtime_filter_consumers,
            runtime_filter_build_presence,
            ..
        } => runtime_filter_build_presence
            .iter()
            .map(|producer| producer.binding_id())
            .chain(
                runtime_filters
                    .iter()
                    .map(|filter| filter.producer.binding_id()),
            )
            .chain(
                runtime_filter_consumers
                    .iter()
                    .map(|filter| filter.consumer.binding_id()),
            )
            .collect(),
        _ => Vec::new(),
    }
}

/// The program's runtime-filter binding requirements must name exactly the
/// bindings of its runtime-filter sites, and a binding is one participant: it
/// has exactly one site, as a consumer or as a producer. No site runs without
/// its requirement, no requirement is left without its site, and a program
/// with any site runs only with the Task's runtime-filter session.
fn validate_compiled_runtime_filter_bindings(
    program: &LocalProgram,
    session: Option<&crate::runtime_filter::RuntimeFilterSessionRef>,
) -> ExecutionResult<()> {
    let mut sites = BTreeMap::<i32, usize>::new();
    for (index, node) in program.graph().nodes().iter().enumerate() {
        for binding_id in node_runtime_filter_bindings(node.kind()) {
            let binding_id = i32::try_from(binding_id).map_err(|_| {
                program_failure(FragmentBindingErrorKind::InvalidAssignment, format!(
                    "compiled runtime-filter binding_id={binding_id} at local node {index} exceeds i32"
                ))
            })?;
            if let Some(other) = sites.insert(binding_id, index) {
                return Err(program_failure(
                    FragmentBindingErrorKind::InvalidAssignment,
                    format!(
                        "compiled runtime-filter binding_id={binding_id} has a site at local node {other} and at local node {index}"
                    ),
                ));
            }
        }
    }
    let required = program
        .graph()
        .requirements()
        .entries()
        .iter()
        .filter_map(|requirement| match requirement {
            BindingRequirement::RuntimeFilter { binding_id } => Some(*binding_id),
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    if let Some((binding_id, index)) = sites.iter().find(|(id, _)| !required.contains(id)) {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!(
                "compiled runtime-filter binding_id={binding_id} at local node {index} has no binding requirement"
            ),
        ));
    }
    if let Some(binding_id) = required.iter().find(|id| !sites.contains_key(id)) {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!(
                "compiled runtime-filter binding requirement binding_id={binding_id} has no program site"
            ),
        ));
    }
    if let Some((binding_id, index)) = sites.iter().next()
        && session.is_none()
    {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!(
                "compiled runtime-filter binding_id={binding_id} at local node {index} requires an execution runtime-filter session"
            ),
        ));
    }
    Ok(())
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
        None,
        1,
        0,
        novarocks_spi::connector::ENGINE_OUTPUT_POLICY.max_rows,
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
    task_tracker: Option<Arc<crate::runtime::mem_tracker::MemTracker>>,
    local_exchange_bytes_per_driver: usize,
    local_exchange_max_rows: i64,
    output_batch_rows: std::num::NonZeroU32,
) -> ExecutionResult<(
    PipelineGraph,
    crate::exec::operators::logical_change_summary::SummaryAuthorAssemblyObligation,
)> {
    let graph = program.graph();
    if graph
        .nodes()
        .iter()
        .any(|node| node.legacy_node_id().is_some())
    {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            "legacy-lowered nodes cannot enter the compiled pipeline",
        ));
    }
    validate_compiled_exchange_bindings(program, &exchange_bindings)?;
    validate_compiled_scan_bindings(program, &scan_bindings)?;
    writer_bindings.validate(program)?;
    validate_compiled_runtime_filter_bindings(program, runtime_filter_session.as_ref())?;
    let mut ctx = PipelineBuildContext {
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
        task_tracker,
        next_pipeline_id: 0,
        pipeline_dop: pipeline_dop.max(1),
        operator_buffer_chunks: 1,
        local_exchange_buffer_mem_limit_per_driver: local_exchange_bytes_per_driver,
        local_exchange_max_buffered_rows: local_exchange_max_rows,
        output_batch_rows,
    };
    let mut build = build_node(program, graph.root(), &mut ctx, &error, ordered)?;
    // Statistics owns its specific original bounded materializer. Other root
    // purposes validate the actual computing root output at one final boundary.
    if let Some(novarocks_local_program::StaticSinkProgram::RootResult(contract)) = graph.sink()
        && contract.kind()
            != novarocks_result_types::RootOutputKind::InternalFacts(
                novarocks_result_types::InternalResultDomain::StatisticsArtifactV1,
            )
    {
        let factory = CompiledProjectProcessorFactory::try_new_final_result_boundary(
            Arc::clone(program),
            Arc::clone(&error),
        )?;
        build.pipeline.factories.push(Box::new(factory));
    }
    match root_sink_dop {
        None => {}
        // The frozen profile places the root sink on one driver.
        Some(1) => build = gather_to_one(build, &mut ctx, ROOT_SINK_LOCAL_EXCHANGE_NODE_ID),
        Some(other) => {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!("compiled root sink width {other} is not executable yet"),
            ));
        }
    }
    build.pipeline.needs_sink = true;
    let root_id = build.pipeline.id;
    let mut pipelines = vec![build.pipeline];
    pipelines.append(&mut build.extra_pipelines);
    Ok((PipelineGraph { pipelines, root_id }, ctx.summary_authors))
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
        CompiledAggregateProcessorFactory,
    ),
}

fn build_node(
    program: &Arc<LocalProgram>,
    mut id: ProgramNodeId,
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,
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
            break build_recursive_node(program, id, node, ctx, error, ordered)?;
        };
        pending
            .try_reserve(1)
            .map_err(|_| novarocks_functions::KernelFailure::ResourceExhausted)?;
        let step = match node.kind() {
            ProgramNodeKind::Project { .. } => LinearPipelineStep::Project(id),
            ProgramNodeKind::Aggregate { topn_filters, .. } => {
                let ordered = ordered.filter(|_| !topn_filters.is_empty());
                let factory = if ordered.is_some() {
                    CompiledAggregateProcessorFactory::prepare_ordered(
                        Arc::clone(program),
                        id,
                        Arc::clone(error),
                    )?
                } else {
                    CompiledAggregateProcessorFactory::try_new(
                        Arc::clone(program),
                        id,
                        Arc::clone(error),
                    )?
                };
                LinearPipelineStep::Aggregate(id, ordered, factory)
            }
            _ => unreachable!("linear pipeline input comes only from Project and Aggregate"),
        };
        pending.push(step);
        id = input;
    };
    for step in pending.into_iter().rev() {
        let input_pipeline_id = build.pipeline.id;
        let input_factories = build.pipeline.factories.len();
        let input_extra_pipelines = build.extra_pipelines.len();
        let id = match step {
            LinearPipelineStep::Project(id) => {
                build
                    .pipeline
                    .factories
                    .push(Box::new(CompiledProjectProcessorFactory::try_new(
                        Arc::clone(program),
                        id,
                        Arc::clone(error),
                    )?));
                id
            }
            LinearPipelineStep::Aggregate(id, ordered, factory) => {
                build = finish_linear_aggregate(program, id, ctx, ordered, factory, build)?;
                id
            }
        };
        let node = &program.graph().nodes()[id.index()];
        // An aggregate can append a sink to its input and make a new
        // pipeline. Both tails belong to this node. Earlier factories have
        // already received their provenance and are left in place.
        for pipeline in std::iter::once(&mut build.pipeline)
            .chain(build.extra_pipelines[input_extra_pipelines..].iter_mut())
        {
            let start = if pipeline.id == input_pipeline_id {
                input_factories
            } else {
                0
            };
            let factories = pipeline.factories.split_off(start);
            pipeline.factories.extend(
                factories
                    .into_iter()
                    .map(|factory| with_compiled_profile(factory, node)),
            );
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
) -> ExecutionResult<PipelineBuildResult> {
    let node_id = display_id(id)?;
    let mut build = match node.kind() {
        ProgramNodeKind::SystemRelation { .. } => {
            let source: Box<dyn OperatorFactory> = Box::new(
                system_relation_source::CompiledSystemRelationSourceFactory::try_new(
                    Arc::clone(program),
                    id,
                    Arc::clone(error),
                )?,
            );
            let pipeline = new_source_pipeline_with_dop(ctx, source, 1);
            Ok(PipelineBuildResult {
                pipeline,
                extra_pipelines: Vec::new(),
                stream: StreamDesc::any(1),
            })
        }
        ProgramNodeKind::Values { .. } => {
            let source: Box<dyn OperatorFactory> =
                Box::new(values_source::CompiledValuesSourceFactory::try_new(
                    Arc::clone(program),
                    id,
                    Arc::clone(error),
                )?);
            let pipeline = new_source_pipeline_with_dop(ctx, source, 1);
            Ok(PipelineBuildResult {
                pipeline,
                extra_pipelines: Vec::new(),
                stream: StreamDesc::any(1),
            })
        }
        ProgramNodeKind::GenerateSeries { input, .. } => {
            let mut build = build_node(program, *input, ctx, error, ordered)?;
            build.pipeline.factories.push(Box::new(
                CompiledGenerateSeriesProcessorFactory::try_new(
                    Arc::clone(program),
                    id,
                    Arc::clone(error),
                    ctx.output_batch_rows,
                )?,
            ));
            Ok(build)
        }
        ProgramNodeKind::Project { .. } | ProgramNodeKind::Aggregate { .. } => {
            unreachable!("linear operators are assembled by the worklist")
        }
        ProgramNodeKind::Filter { input, .. } => {
            let mut build = build_node(program, *input, ctx, error, ordered)?;
            build
                .pipeline
                .factories
                .push(Box::new(CompiledFilterProcessorFactory::try_new(
                    Arc::clone(program),
                    id,
                    Arc::clone(error),
                )?));
            Ok(build)
        }
        ProgramNodeKind::Scan {
            source,
            runtime_filters,
            residuals,
            limit,
        } => {
            if source.compiled().is_none() {
                return Err(program_failure(
                    FragmentBindingErrorKind::InvalidAssignment,
                    format!(
                        "scan at local node {} carries no compiled provider read",
                        id.index()
                    ),
                ));
            }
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
                .then(|| {
                    CompiledFilterProcessorFactory::try_new(
                        Arc::clone(program),
                        id,
                        Arc::clone(error),
                    )
                })
                .transpose()?;
            // One driver owns the scan stream; the shared handoff restores the
            // downstream DOP without duplicating the Task's reader capability.
            // Its runtime filters gate the first read and filter every chunk
            // before the handoff.
            let source: Box<dyn OperatorFactory> = if let Some(factory) = ordered_factory {
                let context = ordered.expect("validated original ordered Task context");
                Box::new(StreamScanSourceFactory::new_compiled_ordered(
                    node_id,
                    op,
                    runtime_filters,
                    factory,
                    residual.take(),
                    *limit,
                    context.host.clone(),
                    context.control.clone(),
                ))
            } else {
                Box::new(StreamScanSourceFactory::new_compiled(
                    node_id,
                    op,
                    runtime_filters,
                ))
            };
            let pipeline = new_source_pipeline_with_dop(ctx, source, 1);
            let mut build = PipelineBuildResult {
                pipeline,
                extra_pipelines: Vec::new(),
                stream: StreamDesc::any(1),
            };
            let target_dop = ctx.pipeline_dop.max(1);
            if target_dop > 1 {
                build = hand_off_to_dop(build, ctx, node_id, target_dop);
            }
            // The residual filters every downstream driver's rows; a scan
            // without one hands its rows on as read.
            if let Some(residual) = residual {
                build.pipeline.factories.push(Box::new(residual));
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
                    SourceBoundSummaryInput, VerificationSummarySourceFactory,
                };
                use novarocks_result_types::SummaryKind;
                let kind = SummaryKind::DeleteVerification;
                let sources = ctx
                    .exchange_bindings
                    .summary_roster(receiver)
                    .filter(|sources| sources.len() == binding.expected_senders)
                    .ok_or_else(|| {
                        program_failure(
                            FragmentBindingErrorKind::MissingAssignment,
                            "delete verification root has no exact summary source roster",
                        )
                    })?;
                let handle = binding
                    .receiver_port
                    .receiver_pin(
                        crate::runtime::task::io::ExchangeReceiverKey {
                            task_key: novarocks_types::identity::UniqueId::new(
                                binding.key.task_key_hi,
                                binding.key.task_key_lo,
                            ),
                            node_id: binding.key.node_id,
                        },
                        binding.expected_senders,
                    )
                    .map_err(|cause| cause.into_execution())?;
                let input = SourceBoundSummaryInput::new(
                    kind,
                    handle,
                    sources,
                    node.output_layout().clone(),
                )?;
                return Ok(PipelineBuildResult {
                    pipeline: new_source_pipeline_with_dop(
                        ctx,
                        Box::new(VerificationSummarySourceFactory::new(input)),
                        1,
                    ),
                    extra_pipelines: Vec::new(),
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
                    ) || binding.key.node_id != receiver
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
                                sources.matches_receiver(receiver, group, binding.expected_senders)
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
            let source = ExchangeSourceFactory::new_compiled(node_id, binding)
                .with_position_shards(position_shards)
                .with_output_policy(novarocks_spi::connector::ScanOutputPolicy {
                    max_rows: ctx.output_batch_rows,
                    ..novarocks_spi::connector::ENGINE_OUTPUT_POLICY
                });
            #[cfg(novarocks_dev_controls)]
            let source = {
                // receiver_node_id already checked that this node has a
                // compiled inbound edge with the original addresses.
                let edge = &program.exchange_inputs()[&id];
                source.with_observed_edge(edge.edge, edge.source_fragment)
            };
            let source: Box<dyn OperatorFactory> = Box::new(source);
            // Every driver pulls from the one instance-wide receiver.
            let pipeline = new_source_pipeline(ctx, source);
            Ok(PipelineBuildResult {
                pipeline,
                extra_pipelines: Vec::new(),
                stream: StreamDesc::any(ctx.pipeline_dop),
            })
        }
        ProgramNodeKind::Limit {
            input,
            limit,
            offset,
            scope,
        } => {
            let build = build_node(program, *input, ctx, error, ordered)?;
            let mut build = match scope {
                LimitScope::WholeInput => gather_to_one(build, ctx, node_id),
                LimitScope::PerInstance => build,
            };
            build
                .pipeline
                .factories
                .push(Box::new(LimitProcessorFactory::new(
                    node_id, *limit, *offset,
                )));
            Ok(build)
        }
        ProgramNodeKind::Sort { input, .. } => {
            // Full/partitioned Sort and every row-count/partition-rank TopN
            // order the whole instance input on one driver. Partitioned Sort
            // and partition TopN read an input co-located by partition keys,
            // so one driver holds each partition whole. Single and Final read a Singleton
            // input, so the instance input is the relation. A row-count Partial keeps
            // its input distribution and declares its order keys as its
            // output ordering, which the TopN sequence trace matches against
            // the Final; one gathered driver is what makes the instance's
            // output one stream in that order. A per-driver partial would
            // still merge correctly at the Final, but it would emit DOP
            // interleaved runs the declared ordering does not describe, and
            // re-pruning them locally would evaluate a key twice.
            let factory =
                CompiledSortProcessorFactory::try_new(Arc::clone(program), id, Arc::clone(error))?;
            let build = build_node(program, *input, ctx, error, ordered)?;
            let mut build = gather_to_one(build, ctx, node_id);
            build.pipeline.factories.push(Box::new(factory));
            build.stream = StreamDesc::single();
            Ok(build)
        }
        ProgramNodeKind::UnionAll { inputs } => {
            build_union_all(program, id, node_id, inputs, ctx, error, ordered)
        }
        ProgramNodeKind::SetOp { kind, inputs } => {
            set_op_pipelines::build_set_op(program, id, node_id, *kind, inputs, ctx, error, ordered)
        }
        ProgramNodeKind::GroupedTopN { input, .. } => {
            let factory = CompiledGroupedTopNProcessorFactory::try_new(
                Arc::clone(program),
                id,
                Arc::clone(error),
            )?;
            let build = build_node(program, *input, ctx, error, ordered)?;
            let mut build = gather_to_one(build, ctx, node_id);
            build.pipeline.factories.push(Box::new(factory));
            build.stream = StreamDesc::single();
            Ok(build)
        }
        ProgramNodeKind::Analytic { input, .. } => {
            // M1 evaluates every partition on one driver: the instance input
            // is gathered, in the order its sorted source emits it.
            let factory = CompiledWindowProcessorFactory::try_new_with_output_batch_rows(
                Arc::clone(program),
                id,
                Arc::clone(error),
                ctx.output_batch_rows,
            )?;
            let build = build_node(program, *input, ctx, error, ordered)?;
            let mut build = gather_to_one(build, ctx, node_id);
            build.pipeline.factories.push(Box::new(factory));
            build.stream = StreamDesc::single();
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
                Some(slot) => AssertNumRowsProcessorFactory::new_with_applicability(
                    node_id,
                    assertion_mode(mode),
                    slot,
                )?,
                None => AssertNumRowsProcessorFactory::new(node_id, assertion_mode(mode))?,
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
            let build = build_node(program, *input, ctx, error, ordered)?;
            let partitions = ctx.pipeline_dop as usize;
            let mut build = if matches!(mode, AssertRowsMode::PerKeyAtMostOne { .. }) {
                shuffle_compiled_typed_keys(build, ctx, node_id, keys, applies, partitions)
            } else {
                gather_to_one(build, ctx, node_id)
            };
            build.pipeline.factories.push(Box::new(factory));
            build.stream = if matches!(mode, AssertRowsMode::PerKeyAtMostOne { .. }) {
                StreamDesc::any(build.pipeline.dop)
            } else {
                StreamDesc::single()
            };
            Ok(build)
        }
        ProgramNodeKind::Repeat { input, .. } => {
            let factory = CompiledRepeatProcessorFactory::try_new(program, id)?;
            let mut build = build_node(program, *input, ctx, error, ordered)?;
            build.pipeline.factories.push(Box::new(factory));
            build.stream = StreamDesc::any(build.pipeline.dop);
            Ok(build)
        }
        ProgramNodeKind::Unpivot {
            input,
            passthrough_columns,
            value_output_slot_id,
            literal_output_slot_ids,
            value_mappings,
            max_output_rows,
            max_output_bytes,
        } => {
            let mut build = build_node(program, *input, ctx, error, ordered)?;
            let statistics_root = id == program.graph().root()
                && matches!(program.graph().sink(),
                Some(novarocks_local_program::StaticSinkProgram::RootResult(contract))
                    if contract.kind()==novarocks_result_types::RootOutputKind::InternalFacts(novarocks_result_types::InternalResultDomain::StatisticsArtifactV1));
            if statistics_root {
                let mappings = value_mappings
                    .iter()
                    .map(|mapping| {
                        Ok(crate::exec::node::unpivot::UnpivotValueMapping {
                            input_value_slot_id: mapping.input_value_slot_id,
                            constants: mapping
                                .constants
                                .iter()
                                .map(|value| match value {
                                    novarocks_local_program::UnpivotConstant::Scalar {
                                        expr_id,
                                        nullable,
                                    } => Ok(crate::exec::node::unpivot::UnpivotConstant::Scalar {
                                        expr_id: *expr_id,
                                        nullable: *nullable,
                                    }),
                                    novarocks_local_program::UnpivotConstant::Int32List(values) => {
                                        Ok(crate::exec::node::unpivot::UnpivotConstant::Int32List(
                                            values.clone(),
                                        ))
                                    }
                                    novarocks_local_program::UnpivotConstant::Utf8Map(values) => {
                                        Ok(crate::exec::node::unpivot::UnpivotConstant::Utf8Map(
                                            values
                                                .iter()
                                                .map(|(k, v)| (k.to_string(), v.to_string()))
                                                .collect(),
                                        ))
                                    }
                                })
                                .collect::<ExecutionResult<Vec<_>>>()?,
                        })
                    })
                    .collect::<ExecutionResult<Vec<_>>>()?;
                let node = &program.graph().nodes()[id.index()];
                build.pipeline.factories.push(Box::new(
                    crate::exec::operators::StatisticsMaterializerFactory::try_new_compiled(
                        Arc::clone(program),
                        *value_output_slot_id,
                        literal_output_slot_ids.clone(),
                        mappings,
                        program.graph().nodes()[input.index()]
                            .output_layout()
                            .slots(),
                        node.output_layout().clone(),
                        passthrough_columns.len(),
                        *max_output_rows,
                        *max_output_bytes,
                    )?,
                ));
            } else {
                build
                    .pipeline
                    .factories
                    .push(Box::new(CompiledUnpivotProcessorFactory::try_new(
                        Arc::clone(program),
                        id,
                        Arc::clone(error),
                    )?));
            }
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
            let mut build = build_node(program, *input, ctx, error, ordered)?;
            let writers = destinations
                .checked_mul(build.pipeline.dop as usize)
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
            build.pipeline.factories.push(Box::new(
                crate::exec::operators::write_layout_key::WriteLayoutProjectionFactory::attach(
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
            let mut child = build_node(program, *input, ctx, error, ordered)?;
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
                        novarocks_type_contract::FunctionValueType::try_from_typed_binding(
                            binding.clone(),
                        )
                        .map_err(ExecutionFailure::from_domain)?;
                    Ok((ordinal, binding))
                })
                .collect::<ExecutionResult<_>>()?;
            child.pipeline.factories.push(Box::new(
                crate::exec::operators::PersistentGroupingHashFactory::new(
                    program.graph().nodes()[id.index()].output_layout().clone(),
                    keys,
                    *algorithm,
                    Arc::clone(error),
                ),
            ));
            Ok(child)
        }
        ProgramNodeKind::ContentApply(spec) => {
            let weighted = build_node(program, spec.weighted_input, ctx, error, ordered)?;
            let target = build_node(program, spec.target_input, ctx, error, ordered)?;
            content_apply::assemble(program, id, node_id, weighted, target, ctx, error)
        }
        ProgramNodeKind::PositionShard {
            inputs,
            output_slots,
            ..
        } => build_position_shards(
            program,
            id,
            node_id,
            (inputs, output_slots),
            ctx,
            error,
            ordered,
        ),
        ProgramNodeKind::ChangeEventExpand { input, .. } => {
            let factory = CompiledChangeEventProcessorFactory::try_new(
                Arc::clone(program),
                id,
                Arc::clone(error),
            )?;
            let mut build = build_node(program, *input, ctx, error, ordered)?;
            build.pipeline.factories.push(Box::new(factory));
            build.stream = StreamDesc::any(build.pipeline.dop);
            Ok(build)
        }
        ProgramNodeKind::TableFunction { input, .. } => {
            // Each driver expands its own rows in input order; its input is
            // the subordinate argument Project, so the stream keeps its width
            // and placement.
            let factory = CompiledTableFunctionProcessorFactory::try_new(
                Arc::clone(program),
                id,
                Arc::clone(error),
                ctx.output_batch_rows,
            )?;
            let mut build = build_node(program, *input, ctx, error, ordered)?;
            build.pipeline.factories.push(Box::new(factory));
            Ok(build)
        }
        ProgramNodeKind::TableWriter { input, .. } => {
            writer_pipelines::build_table_writer(program, id, node_id, *input, ctx, error, ordered)
        }
        ProgramNodeKind::TableFinish { inputs, .. } => {
            writer_pipelines::build_table_finish(program, id, node_id, inputs, ctx, error, ordered)
        }
        // The probe is the left input and the build the right input.
        ProgramNodeKind::Join { left, right, .. } => join_pipelines::build_hash_join(
            program, id, node_id, *left, *right, ctx, error, ordered,
        ),
        ProgramNodeKind::NestedLoopJoin { left, right, .. } => {
            join_pipelines::build_nested_loop_join(
                program, id, node_id, *left, *right, ctx, error, ordered,
            )
        }
        ProgramNodeKind::RuntimeFilterConsumer { .. } => Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!(
                "compiled join probe-key runtime-filter consumer at local node {} is not executable yet",
                id.index()
            ),
        )),
    }?;
    profile_created_factories(&mut build, node);
    Ok(build)
}

fn finish_linear_aggregate(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    ctx: &mut PipelineBuildContext,
    ordered: Option<&CompiledOrderedFilterContext>,
    mut factory: CompiledAggregateProcessorFactory,
    mut build: PipelineBuildResult,
) -> ExecutionResult<PipelineBuildResult> {
    let node_id = display_id(id)?;
    // Preserve the original Partial -> exchange -> Final driver placement.
    let complete = factory.completes_groups();
    let variant_grouping = match program.graph().nodes()[id.index()].kind() {
        ProgramNodeKind::Aggregate { group_by, .. } => group_by.iter().any(|reference| {
            program
                .unit(reference.unit)
                .and_then(|unit| {
                    let root = unit.root(reference.root)?;
                    match unit.types().get(root.definition.index())? {
                        novarocks_type_contract::FunctionArgumentType::Value(ty) => Some(ty),
                        _ => None,
                    }
                })
                .is_some_and(|ty| novarocks_type_contract::contains_variant(ty.value_type()))
        }),
        _ => false,
    };
    if factory.requires_local_update_stages() && build.pipeline.dop > 1 {
        let partition_slots = factory.local_group_partition_slots();
        let (partial, final_stage) = factory.into_local_update_stages()?;
        build.pipeline.factories.push(Box::new(partial));
        let layout = program.graph().nodes()[id.index()].output_layout();
        build = place_compiled_aggregate_groups(build, ctx, node_id, layout, partition_slots)?;
        factory = final_stage;
    } else if complete
        && (factory.requires_raw_group_input() || variant_grouping)
        && build.pipeline.dop > 1
    {
        let ProgramNodeKind::Aggregate {
            input, group_by, ..
        } = program.graph().nodes()[id.index()].kind()
        else {
            unreachable!("a compiled aggregate processor owns an aggregate node");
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
                        "single-stage aggregate grouping key has no direct raw input slot",
                    )
                })
            })
            .collect::<ExecutionResult<Vec<_>>>()?;
        build = place_compiled_aggregate_groups(build, ctx, node_id, layout, slots)?;
        // The completed aggregate publishes its own output layout.
        build.stream = StreamDesc::any(build.pipeline.dop);
    } else if complete {
        build = gather_to_one(build, ctx, node_id);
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
        // The processor that now owns the original endpoint acquires
        // its producer using this actual pipeline's width.
        factory.install_ordered(
            Arc::clone(session),
            build.pipeline.dop,
            &ordered.host,
            &ordered.control,
        )?;
    }
    build.pipeline.factories.push(Box::new(factory));
    Ok(build)
}

fn place_compiled_aggregate_groups(
    build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    node_id: i32,
    layout: &novarocks_local_program::StaticLayout,
    slots: Vec<novarocks_types::SlotId>,
) -> ExecutionResult<PipelineBuildResult> {
    if slots.is_empty() {
        return Ok(gather_to_one(build, ctx, node_id));
    }
    let partitions = build.pipeline.dop as usize;
    let keys = frozen_routing_keys(layout, &slots)?;
    use novarocks_type_contract::PartitionHashAlgorithm;
    let algorithm = PartitionHashAlgorithm::for_grouping_value_types(keys.iter().map(|(_, ty)| ty));
    Ok(match algorithm {
        PartitionHashAlgorithm::VariantGroupingV1 => shuffle_local_partition(
            build,
            ctx,
            node_id,
            LocalExchangePartitionSpec::VariantGroupingInputSlots(keys),
            Distribution::Any,
            partitions,
        ),
        PartitionHashAlgorithm::ExchangeV2 => {
            shuffle_compiled_map_group_keys(build, ctx, node_id, keys, partitions)
        }
        _ => shuffle_compiled_group_input_slots(build, ctx, node_id, slots, partitions),
    })
}

fn profile_created_factories(
    build: &mut PipelineBuildResult,
    node: &novarocks_local_program::ProgramNode,
) {
    for pipeline in std::iter::once(&mut build.pipeline).chain(build.extra_pipelines.iter_mut()) {
        pipeline.factories = pipeline
            .factories
            .drain(..)
            .map(|factory| with_compiled_profile(factory, node))
            .collect();
    }
}

fn with_compiled_profile(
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
    node_id: i32,
    ports: (
        &[novarocks_local_program::ProgramPositionShardInput],
        &[novarocks_types::SlotId; 9],
    ),
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,
) -> ExecutionResult<PipelineBuildResult> {
    use crate::exec::operators::position_shard::PositionShardFactory;
    use novarocks_type_contract::FunctionValueType;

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
        let build = build_node(program, input.input, ctx, error, ordered)?;
        let dop = usize::try_from(build.pipeline.dop)
            .map_err(|_| invalid("Invalid position contribution producer width"))?;
        producers = producers
            .checked_add(dop)
            .ok_or_else(|| invalid("Position contribution producer count overflow"))?;
        builds.push(build);
    }

    let dop = ctx.pipeline_dop;
    let partitions = usize::try_from(dop).map_err(|_| invalid("Invalid position shard DOP"))?;
    let exchanger = LocalExchanger::new_with_limits(
        partitions,
        producers,
        LocalExchangePartitionSpec::HierarchicalFileInput(key),
        ctx.local_exchange_buffer_mem_limit_per_driver,
        ctx.local_exchange_max_buffered_rows,
    );
    let mut extra_pipelines = Vec::new();
    for mut build in builds {
        build
            .pipeline
            .factories
            .push(Box::new(LocalExchangeSinkFactory::new(
                node_id,
                Arc::clone(&exchanger),
            )));
        build.pipeline.needs_sink = false;
        extra_pipelines.push(build.pipeline);
        extra_pipelines.append(&mut build.extra_pipelines);
    }
    let source = Box::new(LocalExchangeSourceFactory::new(
        node_id, partitions, exchanger,
    ));
    let mut pipeline = new_source_pipeline_with_dop(ctx, source, dop);
    pipeline.factories.push(Box::new(PositionShardFactory::new(
        output.clone(),
        Arc::clone(error),
        dop,
    )));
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
    node_id: i32,
    inputs: &[ProgramNodeId],
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,
) -> ExecutionResult<PipelineBuildResult> {
    validate_set_branches(program, id, inputs, "UnionAll")?;
    let mut builds = Vec::with_capacity(inputs.len());
    let mut producers = 0usize;
    for input in inputs {
        let child = build_node(program, *input, ctx, error, ordered)?;
        producers =
            producers.saturating_add(usize::try_from(child.pipeline.dop.max(1)).unwrap_or(1));
        builds.push(child);
    }
    let state = UnionAllSharedState::new(producers, node_id);
    let mut extra_pipelines = Vec::new();
    for mut child in builds {
        child
            .pipeline
            .factories
            .push(Box::new(UnionAllSinkFactory::new(state.clone(), node_id)));
        child.pipeline.needs_sink = false;
        extra_pipelines.push(child.pipeline);
        extra_pipelines.append(&mut child.extra_pipelines);
    }
    // The shared queue has one consumer; one driver drains it.
    let source: Box<dyn OperatorFactory> = Box::new(UnionAllSourceFactory::new(state, node_id));
    let pipeline = new_source_pipeline_with_dop(ctx, source, 1);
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
    slots: &[novarocks_types::SlotId],
) -> ExecutionResult<
    Vec<(
        novarocks_types::SlotId,
        novarocks_type_contract::FunctionValueType,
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
                novarocks_type_contract::FunctionValueType::try_from_typed_binding(binding.clone())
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
#[path = "compiled_writer_tests.rs"]
mod writer_tests;
#[cfg(test)]
pub(crate) use writer_tests::{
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
mod join_tests;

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
#[path = "compiled_window_tests.rs"]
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
