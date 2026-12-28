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

use super::*;
use crate::exec::{
    operators::{
        NoopSinkOperatorFactory,
        setop::staged::{
            SetOpDeclaration, SetOpFinalizeOperatorFactory, SetOpInputOperatorFactory,
            SetOpTailOperatorFactory,
        },
    },
    shared_stage::stage_completion::StageParticipants,
};
use novarocks_local_program::SetOpKind;
use std::num::NonZeroUsize;

// Design: ADR-0243 (docs/adr/ADR-0243-set-operation-shared-stages-and-exactly-once-placement.md)
pub(super) fn build_set_op(
    program: &Arc<LocalProgram>,
    id: ProgramNodeId,
    owner: FactoryOwner<'_>,
    kind: SetOpKind,
    inputs: &[ProgramNodeId],
    ctx: &mut PipelineBuildContext,
    error: &Arc<RuntimeErrorState>,
    ordered: Option<&CompiledOrderedFilterContext>,
) -> ExecutionResult<PipelineBuildResult> {
    let family = match kind {
        SetOpKind::Intersect | SetOpKind::IntersectAll => "Intersect",
        SetOpKind::Except | SetOpKind::ExceptAll => "Except",
    };
    validate_set_branches(program, id, inputs, family)?;
    let output = program.graph().nodes()[id.index()].output_layout();
    if output.slots().is_empty() {
        return Err(program_failure(
            FragmentBindingErrorKind::InvalidAssignment,
            "compiled set operation has no comparison columns",
        ));
    }

    let mut branches = Vec::with_capacity(inputs.len());
    for input in inputs {
        let child = build_node(program, *input, ctx, error, ordered, false)?;
        let positions = installed_positions(child.pipeline.dop)?;
        branches.push((child, positions.get()));
    }
    let (mut build, build_positions) = branches.remove(0);
    let probe_positions = branches.iter().try_fold(0usize, |total, (_, positions)| {
        total.checked_add(*positions).ok_or_else(|| {
            program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                "compiled set operation probe position count overflows",
            )
        })
    })?;
    let dop = ctx.pipeline_dop;
    let workers = installed_positions(dop)?;
    let handoff = LocalExchange::new_handoff(
        workers.get(),
        workers.get(),
        ctx.local_exchange_buffer_bytes,
    );
    let declaration = Arc::new(SetOpDeclaration::new(
        id,
        output.clone(),
        kind,
        branches.len(),
        StageParticipants {
            inputs: build_positions,
            finalizers: workers,
            probes: probe_positions,
            tails: workers.get(),
        },
        handoff.clone(),
    ));

    let mut extra_pipelines = PipelineSpan::default();
    owner.push(
        &mut build.pipeline,
        Box::new(SetOpInputOperatorFactory::build(
            declaration.clone(),
            error.clone(),
        )),
    );
    build.pipeline.needs_sink = false;
    ctx.append(&mut extra_pipelines, build.extra_pipelines);
    ctx.push(&mut extra_pipelines, build.pipeline);

    let mut offset = 0;
    for (lane, (mut probe, positions)) in branches.into_iter().enumerate() {
        owner.push(
            &mut probe.pipeline,
            Box::new(SetOpInputOperatorFactory::probe(
                declaration.clone(),
                error.clone(),
                lane,
                offset,
                positions,
            )),
        );
        offset += positions;
        probe.pipeline.needs_sink = false;
        ctx.append(&mut extra_pipelines, probe.extra_pipelines);
        ctx.push(&mut extra_pipelines, probe.pipeline);
    }

    let mut finalize = owner.source(
        ctx,
        Box::new(SetOpFinalizeOperatorFactory::new(
            declaration.clone(),
            error.clone(),
        )),
        dop,
    )?;
    owner.push(&mut finalize, Box::new(NoopSinkOperatorFactory::new()));
    finalize.needs_sink = false;
    ctx.push(&mut extra_pipelines, finalize);

    let mut tail = owner.source(
        ctx,
        Box::new(SetOpTailOperatorFactory::new(declaration, error.clone())),
        dop,
    )?;
    owner.push(
        &mut tail,
        Box::new(LocalExchangeSinkOperatorFactory::new(
            owner.id,
            handoff.clone(),
        )),
    );
    tail.needs_sink = false;
    ctx.push(&mut extra_pipelines, tail);

    let pipeline = owner.source(
        ctx,
        Box::new(LocalExchangeSourceOperatorFactory::new(
            owner.id, 1, handoff,
        )),
        dop,
    )?;
    Ok(PipelineBuildResult {
        pipeline,
        extra_pipelines,
        stream: StreamDesc::any(dop),
    })
}

fn installed_positions(dop: i32) -> ExecutionResult<NonZeroUsize> {
    usize::try_from(dop)
        .ok()
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| {
            program_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                "compiled set operation requires a positive installed DOP",
            )
        })
}

#[cfg(test)]
#[path = "set_op/tests.rs"]
pub(super) mod tests;
