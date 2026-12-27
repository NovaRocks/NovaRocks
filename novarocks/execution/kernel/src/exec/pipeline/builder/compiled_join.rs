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

//! Compiled join pipelines.
//!
//! Both join families share one build per admitted instance. Actual E drivers
//! capture input, independent F workers finalize it, Q drivers probe it, and
//! required build-preserving output has independent T sources. The compiler
//! normalizes the probe to the program's left input and the build to its right.
//! Frozen physical placement and LocalCompiler admission remain authoritative.
//!
//! Membership RF producers observe each actual E contribution. K chooses its
//! own partitions. Only T>0 installs the original Q+T producer Handoff; T=0
//! keeps probe and downstream fused.
// Design: ADR-0212 (docs/adr/ADR-0212-shared-join-stages-and-exact-demand-retirement.md)

use super::super::program_failure;
use super::*;
use crate::exec::fragment::error::FragmentBindingErrorKind;
use crate::exec::operators::compiled_expression::root_value_type;
use crate::exec::operators::hashjoin::compiled_hash_join::{
    CompiledHashJoinPlan, CompiledJoinFrame, JoinFinalizeSourceOperatorFactory,
    JoinInputSinkOperatorFactory, JoinProbeOperatorFactory, JoinTailSourceOperatorFactory,
};
use crate::exec::operators::hashjoin::rpc_runtime_filter::WorkerRuntimeFilterProducerFactory;
use crate::exec::operators::{NoopSinkOperatorFactory, hashjoin::JoinParticipants};
use novarocks_local_program::FilterProducerKind;
use std::num::NonZeroUsize;

/// The membership producers of one compiled hash join, one stream per
/// binding over the build key it names. This milestone executes Membership
/// (SetUnion) producers only; every other producer kind is refused by name.
fn compiled_join_producers(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    plan: &CompiledHashJoinPlan,
    ctx: &PipelineBuildContext,
    input_positions: i32,
) -> ExecutionResult<Option<Arc<WorkerRuntimeFilterProducerFactory>>> {
    let ProgramNodeKind::Join {
        runtime_filters,
        runtime_filter_build_presence,
        ..
    } = program
        .graph()
        .nodes()
        .get(id.index())
        .ok_or_else(|| {
            program_failure(
                FragmentBindingErrorKind::MissingAssignment,
                format!("compiled join node {} is absent", id.index()),
            )
        })?
        .kind()
    else {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            format!("compiled node {} is not a hash join", id.index()),
        ));
    };
    let first = runtime_filter_build_presence
        .as_ref()
        .or_else(|| runtime_filters.first().map(|filter| &filter.producer));
    let Some(first) = first else {
        return Ok(None);
    };
    let session =
        runtime_filter_session(&ctx.runtime_filter_execution, first.binding_id())?.clone();
    let mut producers = Vec::with_capacity(runtime_filters.len());
    for filter in runtime_filters {
        let producer = &filter.producer;
        if producer.kind() != FilterProducerKind::Membership {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!(
                    "compiled hash join at local node {} runtime-filter binding_id={} with a {:?} producer is not executable yet",
                    id.index(),
                    producer.binding_id(),
                    producer.kind()
                ),
            ));
        }
        producers.push((filter.key_ordinal, runtime_filter_producer(producer)?));
    }
    let factory = WorkerRuntimeFilterProducerFactory::from_compiled(
        &producers,
        plan.eq_null_safe(),
        |ordinal| {
            let site = plan.build_site(ordinal).ok_or_else(|| {
                program_failure(
                    FragmentBindingErrorKind::MissingAssignment,
                    format!(
                        "compiled hash join at local node {} has no build key {ordinal}",
                        id.index()
                    ),
                )
            })?;
            Ok(root_value_type(program, site)?.data_type().clone())
        },
        Arc::clone(&session),
        input_positions,
    )?;
    let factory = match runtime_filter_build_presence {
        Some(producer) if producer.is_exact_true_build_input() => {
            factory.with_exact_true_build_input(runtime_filter_producer(producer)?, session)?
        }
        Some(_) => {
            return Err(program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                "compiled join build presence has no exact true input contract",
            ));
        }
        None => factory,
    };
    Ok(Some(Arc::new(factory)))
}

pub(super) fn build_hash_join(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    owner: FactoryOwner<'_>,
    probe: ProgramNodeId,
    build: ProgramNodeId,
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,
    prompt: bool,
) -> ExecutionResult<PipelineBuildResult> {
    // A refused node, or a refused runtime-filter producer, builds no driver.
    let plan = Arc::new(CompiledHashJoinPlan::try_new(program, id)?);
    let ProgramNodeKind::Join {
        runtime_filter_consumers,
        ..
    } = program.graph().nodes()[id.index()].kind()
    else {
        unreachable!()
    };
    let bindings = runtime_filter_consumers
        .iter()
        .map(|filter| novarocks_local_program::FilterConsumerAtExpr {
            expr_id: filter.expr_id,
            consumer: filter.consumer.clone(),
        })
        .collect::<Vec<_>>();
    let consumers = super::compiled_runtime_filter_consumers(
        "Join", "join", program, id, &bindings, ctx, error,
    )?;
    let prompt = prompt
        && !matches!(
            program.graph().nodes()[id.index()].kind(),
            ProgramNodeKind::Join {
                join_type: novarocks_local_program::JoinType::RightSemi
                    | novarocks_local_program::JoinType::RightAnti,
                ..
            }
        );
    let probe_build = build_node(program, probe, ctx, error, ordered, prompt)?;
    let build_build = build_node(program, build, ctx, error, ordered, false)?;
    let producers = compiled_join_producers(program, id, &plan, ctx, build_build.pipeline.dop)?;
    let mut probe_build = probe_build;
    if let Some(consumers) = consumers {
        owner.push(&mut probe_build.pipeline, Box::new(
            crate::exec::operators::runtime_filter::WorkerRuntimeFilterOperatorFactory::new_compiled(owner.id, consumers)
        ));
    }
    assemble(
        program,
        id,
        owner,
        probe_build,
        build_build,
        prompt,
        ctx,
        error,
        Some(plan),
        producers,
    )
}

pub(super) fn build_nested_loop_join(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    owner: FactoryOwner<'_>,
    probe: ProgramNodeId,
    build: ProgramNodeId,
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,
    prompt: bool,
) -> ExecutionResult<PipelineBuildResult> {
    let probe_build = build_node(program, probe, ctx, error, ordered, prompt)?;
    let build_build = build_node(program, build, ctx, error, ordered, false)?;
    assemble(
        program,
        id,
        owner,
        probe_build,
        build_build,
        prompt,
        ctx,
        error,
        None,
        None,
    )
}

fn installed_positions(dop: i32, role: &str) -> ExecutionResult<NonZeroUsize> {
    usize::try_from(dop)
        .ok()
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| {
            program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                format!("compiled join {role} has no positive installed pipeline DOP"),
            )
        })
}

/// E and Q belong to the actual child pipelines. F owns independently installed
/// cooperative work positions; K chooses P later. Only build-output joins add
/// the original shared Q+T handoff boundary.
#[allow(clippy::too_many_arguments)]
fn assemble(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    owner: FactoryOwner<'_>,
    mut probe: PipelineBuildResult,
    mut input: PipelineBuildResult,
    prompt: bool,
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    hash: Option<Arc<CompiledHashJoinPlan>>,
    producers: Option<Arc<WorkerRuntimeFilterProducerFactory>>,
) -> ExecutionResult<PipelineBuildResult> {
    let e = installed_positions(input.pipeline.dop, "E")?;
    let q = installed_positions(probe.pipeline.dop, "Q")?;
    let f = installed_positions(ctx.pipeline_dop, "F")?;
    let build_output = matches!(
        program.graph().nodes()[id.index()].kind(),
        ProgramNodeKind::Join {
            join_type: novarocks_local_program::JoinType::RightOuter
                | novarocks_local_program::JoinType::FullOuter
                | novarocks_local_program::JoinType::RightSemi
                | novarocks_local_program::JoinType::RightAnti,
            ..
        } | ProgramNodeKind::NestedLoopJoin {
            join_type: novarocks_local_program::NestedLoopJoinType::RightOuter
                | novarocks_local_program::NestedLoopJoinType::FullOuter,
            ..
        }
    );
    let t = if build_output { f.get() } else { 0 };
    let participants = JoinParticipants {
        inputs: e.get(),
        finalizers: f,
        probes: q.get(),
        tails: t,
    };
    let handoff = participants.handoff_producers()?.map(|positions| {
        LocalExchange::new_handoff(positions, q.get(), ctx.local_exchange_buffer_bytes)
    });
    let declaration = Arc::new(match hash {
        Some(plan) => CompiledJoinFrame::new(program.clone(), plan, participants, handoff.clone()),
        None => {
            CompiledJoinFrame::new_nested_loop(program.clone(), id, participants, handoff.clone())?
        }
    });
    owner.push(
        &mut input.pipeline,
        Box::new(JoinInputSinkOperatorFactory::new(
            declaration.clone(),
            error.clone(),
            producers,
        )),
    );
    input.pipeline.needs_sink = false;
    owner.push(
        &mut probe.pipeline,
        Box::new(
            JoinProbeOperatorFactory::new(declaration.clone(), error.clone()).with_prompt(prompt),
        ),
    );
    let mut finalize = owner.source(
        ctx,
        Box::new(JoinFinalizeSourceOperatorFactory::new(
            declaration.clone(),
            error.clone(),
        )),
        i32::try_from(f.get()).expect("F came from installed i32 DOP"),
    )?;
    owner.push(&mut finalize, Box::new(NoopSinkOperatorFactory::new()));
    finalize.needs_sink = false;
    let mut extra = probe.extra_pipelines;
    ctx.append(&mut extra, input.extra_pipelines);
    ctx.push(&mut extra, input.pipeline);
    ctx.push(&mut extra, finalize);
    let output_dop = probe.pipeline.dop;
    if let Some(handoff) = handoff {
        owner.push(
            &mut probe.pipeline,
            Box::new(LocalExchangeSinkOperatorFactory::new(
                owner.id,
                handoff.clone(),
            )),
        );
        probe.pipeline.needs_sink = false;
        ctx.push(&mut extra, probe.pipeline);
        let mut tail = owner.source(
            ctx,
            Box::new(JoinTailSourceOperatorFactory::new(
                declaration,
                error.clone(),
            )),
            i32::try_from(t).expect("T came from installed i32 DOP"),
        )?;
        owner.push(
            &mut tail,
            Box::new(LocalExchangeSinkOperatorFactory::new(
                owner.id,
                handoff.clone(),
            )),
        );
        tail.needs_sink = false;
        ctx.push(&mut extra, tail);
        let output = owner.source(
            ctx,
            Box::new(LocalExchangeSourceOperatorFactory::new(
                owner.id, 1, handoff,
            )),
            output_dop,
        )?;
        Ok(PipelineBuildResult {
            pipeline: output,
            extra_pipelines: extra,
            stream: StreamDesc::any(output_dop),
        })
    } else {
        Ok(PipelineBuildResult {
            pipeline: probe.pipeline,
            extra_pipelines: extra,
            stream: StreamDesc::any(output_dop),
        })
    }
}
