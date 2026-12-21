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
//! - Functions: fixed and compat pipeline graph builders.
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
pub(crate) use compiled::join_tests::{with_hash_probe, with_open_nested_mark_probe};
#[cfg(test)]
pub(crate) use compiled::observe_int64_membership_producer;
#[cfg(test)]
pub(crate) use compiled::ordered_scan_with_numeric_membership_fixture;
#[cfg(novarocks_dev_controls)]
pub use compiled::runtime_filter_fixture::run_scan_membership_for_test;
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
use crate::exec::operators::local_exchange::{LocalExchange, LocalExchangePartitionSpec};
use crate::exec::operators::scan::StreamScanSourceOperatorFactory;
use crate::exec::operators::{
    AssertNumRowsOperatorFactory, ExchangeOperatorFactory, LimitOperatorFactory,
    LocalExchangeSinkOperatorFactory, LocalExchangeSourceOperatorFactory, UnionAllSharedState,
    UnionAllSinkOperatorFactory, UnionAllSourceOperatorFactory,
};
use crate::exec::pipeline::binding::{ExchangeBindings, ScanBindings};
use crate::exec::pipeline::dependency::DependencyManager;
use crate::exec::pipeline::distribution::{Distribution, StreamDesc};
use crate::exec::pipeline::driver_step::WorkPages;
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
    pub(crate) work_pages: WorkPages,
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
        self.pipelines
            .try_reserve(outputs.len())
            .map_err(|source| {
                super::executor::allocation_failure("append independent Task outputs", source)
            })?;
        let mut id = *ids.last().expect("an original pipeline root was checked");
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
            positive_dop(dop)?;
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
    extra_pipelines: PipelineSpan,
    stream: StreamDesc,
}

// A completed chain has exactly one owner. Linking only the endpoints
// preserves the order specified by each operator, independent of allocation.
#[derive(Default)]
struct PipelineSpan {
    ends: Option<(usize, usize)>,
}

struct CompletedPipeline {
    plan: Option<PipelinePlan>,
    next: Option<usize>,
}

struct PipelineBuildContext {
    completed: Vec<CompletedPipeline>,
    runtime_filter_execution: PipelineRuntimeFilterExecution,
    exchange_bindings: ExchangeBindings,
    scan_bindings: ScanBindings,
    /// Exact task-owned write capabilities for the compiled program.
    compiled_writers: crate::runtime::task::CompiledWriterBindings,
    summary_authors:
        crate::exec::operators::logical_change_summary::SummaryAuthorAssemblyObligation,

    next_pipeline_id: u32,
    pipeline_dop: i32,
    operator_buffer_chunks: usize,
    local_exchange_buffer_mem_limit_per_driver: usize,
    local_exchange_max_buffered_rows: i64,
    work_pages: WorkPages,
}

struct PipelineRuntimeFilterExecution {
    session: Option<execution::RuntimeFilterSessionRef>,
}

impl PipelineBuildContext {
    fn append(&mut self, span: &mut PipelineSpan, suffix: PipelineSpan) {
        let Some((first, last)) = suffix.ends else {
            return;
        };
        if let Some((_, tail)) = &mut span.ends {
            self.completed[*tail].next = Some(first);
            *tail = last;
        } else {
            span.ends = Some((first, last));
        }
    }

    fn push(&mut self, span: &mut PipelineSpan, plan: PipelinePlan) {
        let index = self.completed.len();
        self.completed.push(CompletedPipeline {
            plan: Some(plan),
            next: None,
        });
        self.append(
            span,
            PipelineSpan {
                ends: Some((index, index)),
            },
        );
    }

    fn finish(&mut self, build: PipelineBuildResult) -> Vec<PipelinePlan> {
        let mut pipelines = Vec::with_capacity(self.completed.len() + 1);
        pipelines.push(build.pipeline);
        let mut next = build.extra_pipelines.ends.map(|(first, _)| first);
        while let Some(index) = next {
            let entry = &mut self.completed[index];
            pipelines.push(
                entry
                    .plan
                    .take()
                    .expect("a completed pipeline belongs to one span"),
            );
            next = entry.next;
        }
        pipelines
    }
}

// The exclusive end of the nonnegative i32 domain still fits the cursor.
fn take_pipeline_id(next: &mut u32) -> ExecutionResult<i32> {
    let id = i32::try_from(*next).map_err(|_| {
        program_failure(
            crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
            "compiled pipeline identity is exhausted",
        )
    })?;
    *next += 1;
    Ok(id)
}

// The physical plan owns these bounds. The kernel has no production
// dependency on its IR, so the boundary test checks both declarations.
const MAX_PIPELINE_DOP: usize = 1 << 20;
const MAX_PARTITION_COUNT: usize = 1 << 20;

pub(super) fn positive_dop(dop: i32) -> ExecutionResult<usize> {
    usize::try_from(dop)
        .ok()
        .filter(|value| (1..=MAX_PIPELINE_DOP).contains(value))
        .ok_or_else(|| {
            program_failure(
                crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                format!("compiled pipeline requires positive DOP no greater than {MAX_PIPELINE_DOP}, got {dop}"),
            )
        })
}

/// A compiled operator's display identity and original diagnostic sources.
/// Exchanges added solely for the Task's sink have no compiled node.
#[derive(Clone, Copy)]
struct FactoryOwner<'a> {
    id: i32,
    node: Option<&'a novarocks_local_program::ProgramNode>,
}

impl FactoryOwner<'_> {
    const ROOT_SINK: Self = Self { id: -1, node: None };

    fn profile(self, factory: Box<dyn OperatorFactory>) -> Box<dyn OperatorFactory> {
        match self.node {
            Some(node) => compiled::with_compiled_profile(factory, node),
            None => factory,
        }
    }

    fn push(self, pipeline: &mut PipelinePlan, factory: Box<dyn OperatorFactory>) {
        pipeline.factories.push(self.profile(factory));
    }

    fn source(
        self,
        ctx: &mut PipelineBuildContext,
        source: Box<dyn OperatorFactory>,
        dop: i32,
    ) -> ExecutionResult<PipelinePlan> {
        positive_dop(dop)?;
        Ok(PipelinePlan {
            id: take_pipeline_id(&mut ctx.next_pipeline_id)?,
            factories: vec![self.profile(source)],
            dop,
            needs_sink: true,
        })
    }
}

fn gather_to_one(
    mut build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    owner: FactoryOwner<'_>,
) -> ExecutionResult<PipelineBuildResult> {
    let producers = positive_dop(build.pipeline.dop)?;
    if producers == 1 {
        build.stream = StreamDesc::single();
        return Ok(build);
    }
    let exchange = LocalExchange::new_with_limits(
        1,
        producers,
        LocalExchangePartitionSpec::Single,
        ctx.local_exchange_buffer_mem_limit_per_driver,
        ctx.local_exchange_max_buffered_rows,
    );
    exchange_pipeline(build, ctx, owner, exchange, 1, StreamDesc::single())
}

fn exchange_pipeline(
    mut build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    owner: FactoryOwner<'_>,
    exchange: Arc<LocalExchange>,
    partitions: usize,
    stream: StreamDesc,
) -> ExecutionResult<PipelineBuildResult> {
    owner.push(
        &mut build.pipeline,
        Box::new(LocalExchangeSinkOperatorFactory::new(
            owner.id,
            Arc::clone(&exchange),
        )),
    );
    build.pipeline.needs_sink = false;
    let source = Box::new(LocalExchangeSourceOperatorFactory::new(
        owner.id, partitions, exchange,
    ));
    let downstream = owner.source(ctx, source, stream.dop)?;
    ctx.push(&mut build.extra_pipelines, build.pipeline);
    Ok(PipelineBuildResult {
        pipeline: downstream,
        extra_pipelines: build.extra_pipelines,
        stream,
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
    build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    owner: FactoryOwner<'_>,
    target_dop: i32,
) -> ExecutionResult<PipelineBuildResult> {
    let consumer_count = positive_dop(target_dop)?;
    let producer_count = positive_dop(build.pipeline.dop)?;
    let exchange =
        LocalExchange::new_handoff(producer_count, consumer_count, ctx.operator_buffer_chunks);
    exchange_pipeline(build, ctx, owner, exchange, 1, StreamDesc::any(target_dop))
}

fn shuffle_compiled_group_input_slots(
    build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    owner: FactoryOwner<'_>,
    slots: Vec<novarocks_local_program::SlotId>,
    partition_count: usize,
) -> ExecutionResult<PipelineBuildResult> {
    let distribution = Distribution::HashInputSlots {
        slots: slots.clone(),
        partitions: partition_count,
        hash_version: 0,
    };
    shuffle_local_partition(
        build,
        ctx,
        owner,
        LocalExchangePartitionSpec::InputSlotIds(slots),
        distribution,
        partition_count,
    )
}

fn shuffle_compiled_map_group_keys(
    build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    owner: FactoryOwner<'_>,
    keys: Vec<(
        novarocks_local_program::SlotId,
        novarocks_scalar_types::FunctionValueType,
    )>,
    partition_count: usize,
) -> ExecutionResult<PipelineBuildResult> {
    let distribution = Distribution::HashInputSlots {
        slots: keys.iter().map(|(slot, _)| *slot).collect(),
        partitions: partition_count,
        hash_version: 2,
    };
    shuffle_local_partition(
        build,
        ctx,
        owner,
        LocalExchangePartitionSpec::CanonicalMapInputSlots(keys),
        distribution,
        partition_count,
    )
}

/// The receiver/assertion has already frozen its typed key and applicability.
/// DriverV1 routing is independent of the network's InstanceV1 selection.
fn shuffle_compiled_typed_keys(
    build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    owner: FactoryOwner<'_>,
    keys: Vec<(
        novarocks_local_program::SlotId,
        novarocks_scalar_types::FunctionValueType,
    )>,
    applies: Option<novarocks_local_program::SlotId>,
    partition_count: usize,
) -> ExecutionResult<PipelineBuildResult> {
    let slots = keys.iter().map(|(slot, _)| *slot).collect();
    let spec = match applies {
        Some(applies) => LocalExchangePartitionSpec::ConditionalKey { applies, keys },
        None => LocalExchangePartitionSpec::HierarchicalInputSlotIds(keys),
    };
    shuffle_local_partition(
        build,
        ctx,
        owner,
        spec,
        Distribution::HashInputSlots {
            slots,
            partitions: partition_count,
            hash_version: 1,
        },
        partition_count,
    )
}

fn shuffle_local_partition(
    mut build: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    owner: FactoryOwner<'_>,
    partition: LocalExchangePartitionSpec,
    distribution: Distribution,
    partition_count: usize,
) -> ExecutionResult<PipelineBuildResult> {
    let dop = i32::try_from(partition_count)
        .ok()
        .filter(|count| *count > 0 && partition_count <= MAX_PARTITION_COUNT)
        .ok_or_else(|| {
            program_failure(
                crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                "compiled local partition count is outside the physical domain",
            )
        })?;
    if dop == 1 {
        build.stream = StreamDesc::single();
        return Ok(build);
    }
    let exchange = LocalExchange::new_with_limits(
        partition_count,
        positive_dop(build.pipeline.dop)?,
        partition,
        ctx.local_exchange_buffer_mem_limit_per_driver,
        ctx.local_exchange_max_buffered_rows,
    );
    exchange_pipeline(
        build,
        ctx,
        owner,
        exchange,
        partition_count,
        StreamDesc { dop, distribution },
    )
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
            "runtime filter binding_id={binding_id} requires an execution runtime-filter session"
        )).into()),
    }
}

#[cfg(test)]
pub(crate) fn compiled_root_result_fixture(
    project: Option<bool>,
) -> Arc<novarocks_local_program::LocalProgram> {
    compiled::values_tests::root_result_boundary_tests::boundary_program(project)
}

#[cfg(test)]
mod tests;
