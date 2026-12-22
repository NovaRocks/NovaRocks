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

use super::runtime_filter::runtime_filter_producer;
use super::*;
use crate::exec::operators::NoopSinkOperatorFactory;
use crate::exec::operators::content_apply::{
    ContentApplyPhase, ContentApplyStages, ContentOperatorFactory,
};
use crate::exec::operators::hashjoin::rpc_runtime_filter::WorkerRuntimeFilterProducerFactory;

use crate::exec::shared_stage::{arithmetic, stage_completion::StageParticipants};
use novarocks_local_program::StaticSummaryAuthor;
use novarocks_result_types::SummaryKind;
use std::num::NonZeroUsize;

// Design: ADR-0278 (docs/adr/ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md)
pub(super) fn assemble(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    owner: FactoryOwner<'_>,
    mut weighted: PipelineBuildResult,
    mut target: PipelineBuildResult,
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
) -> ExecutionResult<PipelineBuildResult> {
    let positions = |dop| {
        usize::try_from(dop)
            .ok()
            .and_then(NonZeroUsize::new)
            .map(NonZeroUsize::get)
            .ok_or_else(|| {
                program_failure(
                    FragmentBindingErrorKind::InvalidAssignment,
                    "content apply stage has no installed drivers",
                )
            })
    };
    let participants = StageParticipants {
        inputs: positions(weighted.pipeline.dop)?,
        // One cooperative finalizer owns the original index cursor and net reduction.
        finalizers: NonZeroUsize::MIN,
        probes: positions(target.pipeline.dop)?,
        tails: positions(ctx.pipeline_dop)?,
    };

    let summary = ctx
        .summary_authors
        .claim(
            SummaryKind::DeleteVerification,
            StaticSummaryAuthor::Node(id),
        )?
        .declare_units(participants.tails)?;
    let producers = participants
        .probes
        .checked_add(participants.tails)
        .ok_or_else(arithmetic)?;
    let handoff = LocalExchange::new_handoff(
        producers,
        participants.probes,
        ctx.local_exchange_buffer_bytes,
    );
    let ProgramNodeKind::ContentApply(spec) = program.graph().nodes()[id.index()].kind() else {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            "content demand factory does not belong to content application",
        ));
    };
    let demand = if let Some((_, first)) = spec.demand_filters.first() {
        let session =
            runtime_filter_session(&ctx.runtime_filter_execution, first.binding_id())?.clone();
        let contracts = spec
            .demand_filters
            .iter()
            .map(|(ordinal, producer)| Ok((*ordinal, runtime_filter_producer(producer)?)))
            .collect::<ExecutionResult<Vec<_>>>()?;
        let layout = program.graph().nodes()[spec.weighted_input.index()].output_layout();
        Some(WorkerRuntimeFilterProducerFactory::from_content_demand(
            &contracts,
            |ordinal| {
                spec.weighted_content
                    .get(ordinal)
                    .and_then(|slot| layout.value_binding(*slot))
                    .map(|binding| binding.layout().data_type().clone())
                    .ok_or_else(|| {
                        program_failure(
                            FragmentBindingErrorKind::InvalidAssignment,
                            "content demand key has no original weighted field",
                        )
                    })
            },
            session,
        )?)
    } else {
        None
    };
    let stages = Arc::new(
        ContentApplyStages::new(
            program.clone(),
            id,
            participants,
            handoff.clone(),
            summary,
            ctx.work_pages.output_rows(),
            error.clone(),
        )
        .with_demand_producer(demand),
    );
    let factory = |phase| Box::new(ContentOperatorFactory::new(stages.clone(), phase));
    owner.push(&mut weighted.pipeline, factory(ContentApplyPhase::Capture));
    weighted.pipeline.needs_sink = false;
    owner.push(&mut target.pipeline, factory(ContentApplyPhase::Probe));
    owner.push(
        &mut target.pipeline,
        Box::new(LocalExchangeSinkOperatorFactory::new(
            owner.id,
            handoff.clone(),
        )),
    );
    target.pipeline.needs_sink = false;
    let mut finalize = owner.source(ctx, factory(ContentApplyPhase::Finalize), 1)?;
    owner.push(&mut finalize, Box::new(NoopSinkOperatorFactory::new()));
    finalize.needs_sink = false;
    let tail_dop = ctx.pipeline_dop;
    let mut tail = owner.source(ctx, factory(ContentApplyPhase::Tail), tail_dop)?;
    owner.push(
        &mut tail,
        Box::new(LocalExchangeSinkOperatorFactory::new(
            owner.id,
            handoff.clone(),
        )),
    );
    tail.needs_sink = false;

    let output_dop = target.pipeline.dop;
    let mut extra_pipelines = weighted.extra_pipelines;
    ctx.append(&mut extra_pipelines, target.extra_pipelines);
    for plan in [weighted.pipeline, finalize, target.pipeline, tail] {
        ctx.push(&mut extra_pipelines, plan);
    }
    let pipeline = owner.source(
        ctx,
        Box::new(LocalExchangeSourceOperatorFactory::new(
            owner.id, 1, handoff,
        )),
        output_dop,
    )?;
    Ok(PipelineBuildResult {
        pipeline,
        extra_pipelines,
        stream: StreamDesc::any(output_dop),
    })
}
