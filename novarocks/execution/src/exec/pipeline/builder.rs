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
//! Pipeline graph builder from lowered execution plans.
//!
//! Responsibilities:
//! - Transforms exec-node trees into source/processor/sink pipelines with dependencies.
//! - Allocates shared operator state and wiring metadata required for runtime scheduling.
//!
//! Key exported interfaces:
//! - Types: `PipelinePlan`, `PipelineGraph`.
//! - Functions: fixed native and compat pipeline graph builders.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

use crate::runtime::task::{ExecutionFailure, ExecutionResult};

fn program_failure(
    kind: crate::exec::fragment::error::FragmentBindingErrorKind,
    detail: impl Into<String>,
) -> ExecutionFailure {
    crate::exec::fragment::error::FragmentBindingError::new(
        crate::exec::fragment::error::FragmentBindingTarget::Program,
        kind,
        detail,
    )
    .into()
}

use std::sync::Arc;

mod compiled;
#[cfg(test)]
pub(crate) use compiled::expand_tests::{unpivot_program, unpivot_rows};
#[cfg(test)]
pub(crate) use compiled::family_fixture::{
    compile as compile_family_fixture, package_with_sink as family_package_with_sink,
    package_with_sink_and_names as family_package_with_sink_and_names, values as family_values,
    values_chunk_program,
};
#[cfg(test)]
pub(crate) use compiled::observe_int64_membership_producer;
#[cfg(test)]
pub(crate) use compiled::ordered_scan_with_numeric_membership_fixture;
#[cfg(test)]
pub(crate) use compiled::{compiled_statistics_finish_fixture, compiled_statistics_writer_fixture};
mod runtime_filter;
#[cfg(test)]
pub(crate) use compiled::build_compiled_pipeline_graph;
#[cfg(any(test, novarocks_dev_controls))]
pub use compiled::build_compiled_pipeline_graph_for_test;
pub(crate) use compiled::{CompiledOrderedFilterContext, build_compiled_pipeline_graph_typed};

use crate::runtime_filter as execution;

use super::operator_factory::OperatorFactory;
use crate::exec::node::assert::AssertNumRowsMode;
use crate::exec::operators::local_exchanger::{LocalExchangePartitionSpec, LocalExchanger};
use crate::exec::operators::scan::StreamScanSourceFactory;
use crate::exec::operators::{
    AssertNumRowsProcessorFactory, ExchangeSourceFactory, LimitProcessorFactory,
    LocalExchangeSinkFactory, LocalExchangeSourceFactory, UnionAllSharedState, UnionAllSinkFactory,
    UnionAllSourceFactory,
};
use crate::exec::pipeline::binding::{ExchangeBindings, ScanBindings};
use crate::exec::pipeline::dependency::DependencyManager;
use crate::exec::pipeline::distribution::{Distribution, StreamDesc};
use crate::runtime::function_set::SealedExecutionFunctionSet;

/// Pipeline-level plan metadata produced by pipeline graph construction.
pub struct PipelinePlan {
    pub id: i32,
    pub factories: Vec<Box<dyn OperatorFactory>>,
    pub dop: i32,
    pub needs_sink: bool,
}

/// A complete output pipeline with the actual width chosen by its author.
pub(crate) struct IndependentSinkPipeline {
    pub(crate) dop: std::num::NonZeroUsize,
    pub(crate) source: Box<dyn OperatorFactory>,
    pub(crate) sink: Box<dyn OperatorFactory>,
}

/// Pipeline graph with factories, dependencies, and stream edges for one fragment.
pub struct PipelineGraph {
    pub pipelines: Vec<PipelinePlan>,
    pub root_id: i32,
}

impl PipelineGraph {
    /// Add independent outputs to the original Task completion group.
    pub(crate) fn append_output_pipelines(
        &mut self,
        outputs: Vec<IndependentSinkPipeline>,
    ) -> ExecutionResult<()> {
        if outputs.is_empty() {
            return Ok(());
        }
        let mut ids = std::collections::BTreeSet::new();
        if self
            .pipelines
            .iter()
            .any(|pipeline| !ids.insert(pipeline.id))
            || !ids.contains(&self.root_id)
        {
            return Err(program_failure(
                crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                "compiled pipeline identities do not define one original root",
            ));
        }
        let mut id = *ids.last().expect("an original pipeline root was checked");
        let additional = i32::try_from(outputs.len()).ok();
        if additional.and_then(|count| id.checked_add(count)).is_none() {
            return Err(program_failure(
                crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                "compiled output pipeline identities are exhausted",
            ));
        }
        self.pipelines
            .try_reserve_exact(outputs.len())
            .map_err(|_| novarocks_functions::KernelFailure::ResourceExhausted)?;
        for output in outputs {
            id = id.checked_add(1).ok_or_else(|| {
                program_failure(
                    crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                    "compiled output pipeline identity is exhausted",
                )
            })?;
            let dop = i32::try_from(output.dop.get()).map_err(|_| {
                program_failure(
                    crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                    "compiled output pipeline width exceeds i32",
                )
            })?;
            self.pipelines.push(PipelinePlan {
                id,
                factories: vec![output.source, output.sink],
                dop,
                needs_sink: false,
            });
        }
        Ok(())
    }
}

struct PipelineBuildResult {
    pipeline: PipelinePlan,
    extra_pipelines: PipelineSequence,
    stream: StreamDesc,
}

/// The ordered suffix of a subtree's pipelines. Indices let a parent
/// splice two complete branches without moving either branch's factories.
#[derive(Default)]
struct PipelineSequence {
    first: Option<usize>,
    last: Option<usize>,
}

struct PipelineSequenceEntry {
    pipeline: Option<PipelinePlan>,
    next: Option<usize>,
}

struct PipelineBuildContext<'a> {
    preparation: Option<&'a dyn novarocks_type_contract::PureCompileControl>,
    runtime_filter_execution: PipelineRuntimeFilterExecution,
    exchange_bindings: ExchangeBindings,
    scan_bindings: ScanBindings,
    /// Exact task-owned write capabilities for the compiled program.
    compiled_writers: crate::runtime::task::CompiledWriterBindings,
    summary_authors:
        crate::exec::operators::logical_change_summary::SummaryAuthorAssemblyObligation,
    task_tracker: Option<Arc<crate::runtime::mem_tracker::MemTracker>>,
    next_pipeline_id: u32,
    pipeline_storage: Vec<PipelineSequenceEntry>,
    profile_program: Arc<novarocks_local_program::LocalProgram>,
    profile_node: Option<novarocks_local_program::ProgramNodeId>,
    pipeline_dop: i32,
    operator_buffer_chunks: usize,
    local_exchange_buffer_mem_limit_per_driver: usize,
    local_exchange_max_buffered_rows: i64,
    output_batch_rows: std::num::NonZeroU32,
}

struct PipelineRuntimeFilterExecution {
    session: Option<execution::RuntimeFilterSessionRef>,
}

pub(crate) fn observe_preparation(
    control: Option<&dyn novarocks_type_contract::PureCompileControl>,
) -> ExecutionResult<()> {
    if let Some(control) = control {
        control
            .checkpoint(novarocks_type_contract::CompilePhase::LowerProgram, 1)
            .map_err(crate::runtime::task::ExecutionFailure::from_domain)?;
    }
    Ok(())
}

impl PipelineBuildContext<'_> {
    fn checkpoint(&self) -> ExecutionResult<()> {
        observe_preparation(self.preparation)
    }

    fn next_pipeline_id(&mut self) -> ExecutionResult<i32> {
        next_pipeline_id(&mut self.next_pipeline_id)
    }

    fn push_pipeline(
        &mut self,
        sequence: &mut PipelineSequence,
        pipeline: PipelinePlan,
    ) -> ExecutionResult<()> {
        self.checkpoint()?;
        self.pipeline_storage
            .try_reserve(1)
            .map_err(|_| novarocks_functions::KernelFailure::ResourceExhausted)?;
        let index = self.pipeline_storage.len();
        self.pipeline_storage.push(PipelineSequenceEntry {
            pipeline: Some(pipeline),
            next: None,
        });
        self.append_pipelines(
            sequence,
            PipelineSequence {
                first: Some(index),
                last: Some(index),
            },
        );
        Ok(())
    }

    fn append_pipelines(&mut self, sequence: &mut PipelineSequence, suffix: PipelineSequence) {
        if let Some(last) = suffix.last {
            if let Some(previous) = sequence.last {
                self.pipeline_storage[previous].next = suffix.first;
            } else {
                sequence.first = suffix.first;
            }
            sequence.last = Some(last);
        }
    }

    fn finish_pipelines(&mut self, build: PipelineBuildResult) -> ExecutionResult<PipelineGraph> {
        let root_id = build.pipeline.id;
        let count = self
            .pipeline_storage
            .len()
            .checked_add(1)
            .ok_or(novarocks_functions::KernelFailure::ResourceExhausted)?;
        let mut pipelines = Vec::new();
        pipelines
            .try_reserve_exact(count)
            .map_err(|_| novarocks_functions::KernelFailure::ResourceExhausted)?;
        pipelines.push(build.pipeline);
        let mut next = build.extra_pipelines.first;
        while let Some(index) = next {
            self.checkpoint()?;
            let entry = &mut self.pipeline_storage[index];
            pipelines.push(entry.pipeline.take().ok_or_else(|| {
                program_failure(
                    crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                    "compiled pipeline has multiple structural owners",
                )
            })?);
            next = entry.next;
        }
        if pipelines.len() != count {
            return Err(program_failure(
                crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                "compiled pipeline was not linked to the original graph",
            ));
        }
        Ok(PipelineGraph { pipelines, root_id })
    }

    fn with_profile<T>(
        &mut self,
        id: novarocks_local_program::ProgramNodeId,
        build: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let previous = self.profile_node.replace(id);
        let result = build(self);
        self.profile_node = previous;
        result
    }

    fn add_factory(
        &self,
        pipeline: &mut PipelinePlan,
        factory: Box<dyn OperatorFactory>,
    ) -> ExecutionResult<()> {
        let factory = match self.profile_node {
            Some(id) => compiled::with_compiled_profile(
                factory,
                &self.profile_program.graph().nodes()[id.index()],
            ),
            None => factory,
        };
        pipeline
            .factories
            .try_reserve(1)
            .map_err(|_| novarocks_functions::KernelFailure::ResourceExhausted)?;
        pipeline.factories.push(factory);
        Ok(())
    }
}

fn next_pipeline_id(next: &mut u32) -> ExecutionResult<i32> {
    let id = i32::try_from(*next).map_err(|_| {
        program_failure(
            crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
            "compiled pipeline identity is exhausted",
        )
    })?;
    *next += 1;
    Ok(id)
}

const ROOT_SINK_LOCAL_EXCHANGE_NODE_ID: i32 = -1;

fn gather_to_one(
    mut build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext<'_>,
    owner_node_id: i32,
) -> ExecutionResult<PipelineBuildResult> {
    let dop = build.pipeline.dop.max(1);
    if dop <= 1 {
        build.stream = StreamDesc::single();
        return Ok(build);
    }

    let partition_count = 1usize;
    let exchanger = LocalExchanger::new_with_limits(
        partition_count,
        dop as usize,
        LocalExchangePartitionSpec::Single,
        ctx.local_exchange_buffer_mem_limit_per_driver,
        ctx.local_exchange_max_buffered_rows,
    );
    ctx.add_factory(
        &mut build.pipeline,
        Box::new(LocalExchangeSinkFactory::new(
            owner_node_id,
            Arc::clone(&exchanger),
        )),
    )?;
    build.pipeline.needs_sink = false;

    let source_factory = Box::new(LocalExchangeSourceFactory::new(
        owner_node_id,
        partition_count,
        exchanger,
    ));
    let downstream = new_source_pipeline_with_dop(ctx, source_factory, 1)?;

    let mut extra_pipelines = build.extra_pipelines;
    ctx.push_pipeline(&mut extra_pipelines, build.pipeline)?;

    Ok(PipelineBuildResult {
        pipeline: downstream,
        extra_pipelines,
        stream: StreamDesc::single(),
    })
}

// Design: ADR-0159 (docs/adr/ADR-0159-driver-polled-connector-scan-streams.md)
/// Spreads a pipeline's chunks over `target_dop` consumer drivers.
///
/// The consumers take whole chunks from one shared queue, so an idle consumer
/// takes the next chunk instead of it waiting behind a busy one. The queue
/// holds at most `operator_buffer_chunks` chunks for the whole exchange and
/// only applies backpressure when full; it never spills. The output carries
/// no key ownership or order.
fn hand_off_to_dop(
    mut build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext<'_>,
    owner_node_id: i32,
    target_dop: i32,
) -> ExecutionResult<PipelineBuildResult> {
    let consumer_count = target_dop.max(1) as usize;
    let producer_count = build.pipeline.dop.max(1) as usize;
    let exchanger =
        LocalExchanger::new_handoff(producer_count, consumer_count, ctx.operator_buffer_chunks);
    ctx.add_factory(
        &mut build.pipeline,
        Box::new(LocalExchangeSinkFactory::new(
            owner_node_id,
            Arc::clone(&exchanger),
        )),
    )?;
    build.pipeline.needs_sink = false;

    let source_factory = Box::new(LocalExchangeSourceFactory::new(owner_node_id, 1, exchanger));
    let downstream = new_source_pipeline_with_dop(ctx, source_factory, consumer_count as i32)?;

    let mut extra_pipelines = build.extra_pipelines;
    ctx.push_pipeline(&mut extra_pipelines, build.pipeline)?;

    Ok(PipelineBuildResult {
        pipeline: downstream,
        extra_pipelines,
        stream: StreamDesc::any(consumer_count as i32),
    })
}

fn shuffle_compiled_group_input_slots(
    build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext<'_>,
    owner_node_id: i32,
    slots: Vec<novarocks_types::SlotId>,
    partition_count: usize,
) -> ExecutionResult<PipelineBuildResult> {
    let distribution = Distribution::HashInputSlots {
        slots: slots.clone(),
        partitions: partition_count.max(1),
        hash_version: 0,
    };
    shuffle_local_partition(
        build,
        ctx,
        owner_node_id,
        LocalExchangePartitionSpec::InputSlotIds(slots),
        distribution,
        partition_count,
    )
}

fn shuffle_compiled_map_group_keys(
    build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext<'_>,
    owner_node_id: i32,
    keys: Vec<(
        novarocks_types::SlotId,
        novarocks_type_contract::FunctionValueType,
    )>,
    partition_count: usize,
) -> ExecutionResult<PipelineBuildResult> {
    let distribution = Distribution::HashInputSlots {
        slots: keys.iter().map(|(slot, _)| *slot).collect(),
        partitions: partition_count.max(1),
        hash_version: 2,
    };
    shuffle_local_partition(
        build,
        ctx,
        owner_node_id,
        LocalExchangePartitionSpec::CanonicalMapInputSlots(keys),
        distribution,
        partition_count,
    )
}

/// The receiver/assertion has already frozen its typed key and applicability.
/// DriverV1 routing is independent of the network's InstanceV1 selection.
fn shuffle_compiled_typed_keys(
    mut build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext<'_>,
    owner_node_id: i32,
    keys: Vec<(
        novarocks_types::SlotId,
        novarocks_type_contract::FunctionValueType,
    )>,
    applies: Option<novarocks_types::SlotId>,
    partition_count: usize,
) -> ExecutionResult<PipelineBuildResult> {
    if partition_count <= 1 {
        build.stream = StreamDesc::single();
        return Ok(build);
    }
    let slots = keys.iter().map(|(slot, _)| *slot).collect();
    let producer_count = build.pipeline.dop.max(1) as usize;
    let spec = match applies {
        Some(applies) => LocalExchangePartitionSpec::ConditionalKey { applies, keys },
        None => LocalExchangePartitionSpec::HierarchicalInputSlotIds(keys),
    };
    let exchanger = LocalExchanger::new_with_limits(
        partition_count,
        producer_count,
        spec,
        ctx.local_exchange_buffer_mem_limit_per_driver,
        ctx.local_exchange_max_buffered_rows,
    );
    ctx.add_factory(
        &mut build.pipeline,
        Box::new(LocalExchangeSinkFactory::new(
            owner_node_id,
            Arc::clone(&exchanger),
        )),
    )?;
    build.pipeline.needs_sink = false;
    let source = Box::new(LocalExchangeSourceFactory::new(
        owner_node_id,
        partition_count,
        exchanger,
    ));
    let pipeline = new_source_pipeline_with_dop(ctx, source, partition_count as i32)?;
    let mut extra_pipelines = build.extra_pipelines;
    ctx.push_pipeline(&mut extra_pipelines, build.pipeline)?;
    Ok(PipelineBuildResult {
        pipeline,
        extra_pipelines,
        stream: StreamDesc {
            dop: partition_count as i32,
            distribution: Distribution::HashInputSlots {
                slots,
                partitions: partition_count,
                hash_version: 1,
            },
        },
    })
}

fn shuffle_local_partition(
    mut build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext<'_>,
    owner_node_id: i32,
    partition: LocalExchangePartitionSpec,
    distribution: Distribution,
    partition_count: usize,
) -> ExecutionResult<PipelineBuildResult> {
    let partition_count = partition_count.max(1);
    if partition_count <= 1 {
        build.stream = StreamDesc::single();
        return Ok(build);
    }

    let producer_count = build.pipeline.dop.max(1) as usize;
    let exchanger = LocalExchanger::new_with_limits(
        partition_count,
        producer_count,
        partition,
        ctx.local_exchange_buffer_mem_limit_per_driver,
        ctx.local_exchange_max_buffered_rows,
    );
    ctx.add_factory(
        &mut build.pipeline,
        Box::new(LocalExchangeSinkFactory::new(
            owner_node_id,
            Arc::clone(&exchanger),
        )),
    )?;
    build.pipeline.needs_sink = false;

    let source_factory = Box::new(LocalExchangeSourceFactory::new(
        owner_node_id,
        partition_count,
        exchanger,
    ));
    let downstream = new_source_pipeline_with_dop(ctx, source_factory, partition_count as i32)?;

    let mut extra_pipelines = build.extra_pipelines;
    ctx.push_pipeline(&mut extra_pipelines, build.pipeline)?;

    Ok(PipelineBuildResult {
        pipeline: downstream,
        extra_pipelines,
        stream: StreamDesc {
            dop: partition_count as i32,
            distribution,
        },
    })
}

fn runtime_filter_session(
    execution: &PipelineRuntimeFilterExecution,
    binding_id: u32,
) -> ExecutionResult<&execution::RuntimeFilterSessionRef> {
    match execution {
        PipelineRuntimeFilterExecution {
            session: Some(session),
        } => Ok(session),
        PipelineRuntimeFilterExecution { session: None } => Err(crate::runtime_filter::RuntimeFilterContractViolation::new(crate::runtime_filter::RuntimeFilterContractViolationKind::MissingSession, format!(
            "native runtime-filter binding_id={binding_id} requires an execution runtime-filter session"
        )).into()),
    }
}

fn new_source_pipeline(
    ctx: &mut PipelineBuildContext<'_>,
    source: Box<dyn OperatorFactory>,
) -> ExecutionResult<PipelinePlan> {
    new_source_pipeline_with_dop(ctx, source, ctx.pipeline_dop)
}

fn new_source_pipeline_with_dop(
    ctx: &mut PipelineBuildContext<'_>,
    source: Box<dyn OperatorFactory>,
    dop: i32,
) -> ExecutionResult<PipelinePlan> {
    let mut pipeline = PipelinePlan {
        id: ctx.next_pipeline_id()?,
        factories: Vec::new(),
        dop: dop.max(1),
        needs_sink: true,
    };
    ctx.add_factory(&mut pipeline, source)?;
    Ok(pipeline)
}

#[cfg(test)]
pub(crate) fn compiled_root_result_fixture(
    project: Option<bool>,
) -> Arc<novarocks_local_program::LocalProgram> {
    compiled::values_tests::root_result_boundary_tests::boundary_program(project)
}

#[cfg(test)]
mod checked_identity_tests {
    use super::next_pipeline_id;

    #[test]
    fn pipeline_identity_accepts_the_last_id_and_refuses_the_next() {
        let mut next = i32::MAX as u32 - 1;
        assert_eq!(next_pipeline_id(&mut next).unwrap(), i32::MAX - 1);
        assert_eq!(next_pipeline_id(&mut next).unwrap(), i32::MAX);
        assert!(next_pipeline_id(&mut next).is_err());
        assert_eq!(next, i32::MAX as u32 + 1);
    }
}
