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

//! Admit, lower and prepare writer statistics (collect-on-write aggregates).
//!
//! A writer's partial calls read its projected connector input and write the
//! auxiliary channels of its multiplex relation. A finish's final calls merge
//! those channels per write target. Each target selects final channels in manifest order.
//!
//! Every call is prepared through its installed pure owner from the frozen
//! binding, the original request and the frozen call effects; the display
//! name copied into a local call is a diagnostic tag only.
//!
//! The coordinator freezes the writer's actual materialized Value context. Its
//! root domain belongs to the original flow, while its use is not an expression
//! invocation. Both carriers borrow that receipt through one preparation
//! body; this compiler never reconstructs a substitute context.

use crate::{
    aggregate::kernel_phase, assert_rows::reserve_vec, expressions::ExpressionLoweringError,
    lowering::FragmentCompileError,
};
use novarocks_functions::{
    AggregateBindingSelection, AggregateKernelPhase, AggregateOverloadIdentity,
    FunctionBindingSelection, FunctionResultType, PureCallSpecialization,
    PureEngineFunctionCatalog, ResolvedAggregateSignature,
};
use novarocks_local_program::SlotId;
use novarocks_local_program::{
    ProgramCallSite, ProgramChannelSite, ProgramNodeId, WriterFinalAggregateCall,
    WriterFinalAggregatePlan, WriterPartialAggregateCall, WriterStatisticsPlan,
    WriterStatisticsTarget,
};
use novarocks_physical_plan::{
    AggregateBinding, AggregatePhase, FragmentPackage, FunctionArgumentType, NodeId, NodeKind,
    PhysicalCallSite, PhysicalNode, ValueId, WriterAggregateCall, WriterFinishSpec,
    WriterRelationFieldRole, WriterRelationSchema, WriterTarget,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, FunctionKind, FunctionValueType,
};
use std::{collections::BTreeMap, sync::Arc};

fn unsupported(node: &PhysicalNode, feature: &'static str) -> FragmentCompileError {
    FragmentCompileError::Unsupported {
        node: Some(node.id),
        feature,
    }
}

/// Every writer call has one logical value channel.
fn admit_single_channel(
    node: &PhysicalNode,
    call: &WriterAggregateCall,
) -> Result<(), FragmentCompileError> {
    let function = &call.binding.function;
    if function.kind != FunctionKind::Aggregate {
        return Err(FragmentCompileError::Invalid(
            "writer aggregate binds a non-aggregate function",
        ));
    }
    if call.binding.logical_argument_count != 1
        || !matches!(
            function.argument_types.as_ref(),
            [FunctionArgumentType::Value(_)]
        )
    {
        return Err(unsupported(
            node,
            "writer aggregate over other than one logical value argument",
        ));
    }
    Ok(())
}

/// Only auxiliary fields can carry aggregate state. Preserve the first
/// occurrence for that role even when a prefix field has the same value.
fn auxiliary_positions(
    schema: &WriterRelationSchema,
    work: &mut CompileCheckpoints<'_>,
) -> Result<BTreeMap<ValueId, usize>, FragmentCompileError> {
    let mut positions = BTreeMap::new();
    for (ordinal, field) in schema.fields.iter().enumerate() {
        work.step()?;
        if field.role == WriterRelationFieldRole::Auxiliary {
            positions.entry(field.value).or_insert(ordinal);
        }
    }
    Ok(positions)
}

struct PartialPositions {
    projected: BTreeMap<ValueId, Option<usize>>,
    auxiliary: BTreeMap<ValueId, usize>,
}
impl PartialPositions {
    fn new(
        target: &WriterTarget,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, FragmentCompileError> {
        let mut projected = BTreeMap::new();
        for (ordinal, field) in target.target_fields.iter().enumerate() {
            work.step()?;
            // Reject ambiguity only when this projection is actually used.
            projected
                .entry(field.projected)
                .and_modify(|position| *position = None)
                .or_insert(Some(ordinal));
        }
        Ok(Self {
            projected,
            auxiliary: auxiliary_positions(&target.output_schema, work)?,
        })
    }
    fn input(&self, value: ValueId) -> Result<Option<usize>, FragmentCompileError> {
        match self.projected.get(&value) {
            Some(None) => Err(FragmentCompileError::Invalid(
                "writer partial aggregate input has duplicate projected owners",
            )),
            Some(position) => Ok(*position),
            None => Ok(None),
        }
    }
}

/// Admit a writer's partial calls: each runs its Partial phase over one value
/// of the writer's own projected input and writes one auxiliary channel of its
/// multiplex relation.
pub(crate) fn admit_partial_calls(
    node: &PhysicalNode,
    target: &WriterTarget,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FragmentCompileError> {
    let positions = PartialPositions::new(target, work)?;
    for call in target.partial_aggregates.iter() {
        work.step()?;
        if !matches!(call.binding.phase, AggregatePhase::Partial) {
            return Err(unsupported(
                node,
                "writer partial aggregate outside its Partial phase",
            ));
        }
        admit_single_channel(node, call)?;
        if positions.input(call.input)?.is_none() {
            return Err(unsupported(
                node,
                "writer partial aggregate over a value outside its target input",
            ));
        }
        let output = positions.auxiliary.get(&call.output).copied();
        if output.is_none() {
            return Err(FragmentCompileError::Invalid(
                "writer partial aggregate output is not an auxiliary writer relation field",
            ));
        }
    }
    Ok(())
}

/// Each Final call reads one multiplex auxiliary column. Grouping uses
/// the target ordinal in the same layout as those columns.
pub(crate) fn admit_finish_statistics(
    node: &PhysicalNode,
    spec: &WriterFinishSpec,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FragmentCompileError> {
    let inputs = auxiliary_positions(&spec.input_schema, work)?;
    for call in spec.final_aggregates.iter() {
        work.step()?;
        if !matches!(call.binding.phase, AggregatePhase::Final) {
            return Err(unsupported(
                node,
                "writer final aggregate outside its Final phase",
            ));
        }
        admit_single_channel(node, call)?;
        let input = inputs.get(&call.input).copied();
        if input.is_none() {
            return Err(unsupported(
                node,
                "writer final aggregate over a value outside its auxiliary writer channels",
            ));
        }
    }
    if !spec.statistics_targets.is_empty() {
        grouping_column(spec)?;
    }
    Ok(())
}

fn grouping_column(spec: &WriterFinishSpec) -> Result<usize, FragmentCompileError> {
    const TARGET_ORDINAL: usize = 1;
    let field =
        spec.input_schema
            .fields
            .get(TARGET_ORDINAL)
            .ok_or(FragmentCompileError::Invalid(
                "writer target ordinal is missing",
            ))?;
    if field.role != WriterRelationFieldRole::TargetOrdinal
        || field.ty.nullable()
        || !matches!(
            field.ty.logical_type(),
            novarocks_scalar_types::ValueLogicalType::Physical
        )
        || field.ty.data_type() != &arrow_schema::DataType::Int32
    {
        return Err(FragmentCompileError::Invalid(
            "writer target ordinal must be non-null Int32 at position 1",
        ));
    }
    Ok(TARGET_ORDINAL)
}

/// The local signature of one frozen writer binding. The binding itself is
/// the call's identity; this copy only names the carriers the local owners
/// check against the prepared contract.
fn resolved_signature(
    binding: &AggregateBinding,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(Arc<str>, ResolvedAggregateSignature), FragmentCompileError> {
    let function = &binding.function;
    let mut argument_types = Vec::new();
    reserve_vec(&mut argument_types, function.argument_types.len(), work)?;
    for argument in function.argument_types.iter() {
        let FunctionArgumentType::Value(value) = argument else {
            return Err(FragmentCompileError::Invalid(
                "writer aggregate channel is not a value",
            ));
        };
        work.flush()?;
        argument_types.push(value.data_type().clone());
        work.step()?;
    }
    let overload = AggregateOverloadIdentity::from(&function.overload);
    work.flush()?;
    // A diagnostic tag only; the frozen preparation owns the call.
    let name: Arc<str> = Arc::from(function.function_id.as_str());
    work.flush()?;
    let state = binding
        .merge_state
        .as_ref()
        .ok_or(FragmentCompileError::Invalid(
            "writer aggregate has no merge state",
        ))?;
    Ok((
        name,
        ResolvedAggregateSignature {
            overload,
            argument_types,
            intermediate_type: state.intermediate_type.data_type().clone(),
            output_type: function.result_type.data_type().clone(),
            state_format: state.state_format.clone(),
        },
    ))
}

/// Lower one writer's partial calls. A call reads the projected field of the
/// exact projected field position and writes the multiplex
/// slot of its auxiliary output field.
pub(crate) fn lower_partial_calls<H>(
    target: &WriterTarget,
    projection_slots: &[SlotId],
    output_slots: &[SlotId],
    work: &mut CompileCheckpoints<'_>,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
) -> Result<Vec<WriterPartialAggregateCall>, crate::FragmentCreationError<H>> {
    if projection_slots.len() != target.input.len()
        || output_slots.len() != target.output_schema.fields.len()
    {
        return Err((FragmentCompileError::Invalid(
            "writer statistics channels differ from the writer relations",
        ))
        .into());
    }
    let mut calls = Vec::new();
    reserve_vec(&mut calls, target.partial_aggregates.len(), work)?;
    let positions = PartialPositions::new(target, work)?;
    for call in target.partial_aggregates.iter() {
        let input = positions
            .input(call.input)?
            .ok_or(FragmentCompileError::Invalid(
                "writer partial aggregate input is not projected",
            ))?;
        let output =
            positions
                .auxiliary
                .get(&call.output)
                .copied()
                .ok_or(FragmentCompileError::Invalid(
                    "writer partial aggregate output has no multiplex channel",
                ))?;
        let (function_name, resolved) = resolved_signature(&call.binding, work)?;
        calls.push(WriterPartialAggregateCall {
            frozen: Some(crate::aggregate::freeze_binding_with_creation(
                &call.binding,
                work,
                creation,
            )?),
            input_slot_id: projection_slots[input],
            function_name,
            resolved,
            intermediate_slot_id: output_slots[output],
        });
        work.step()?;
    }
    Ok(calls)
}

/// The receiver relation and fresh internal grouping and final output slots.
pub(crate) struct FinishStatisticsChannels<'a> {
    pub node: ProgramNodeId,
    pub input_slots: &'a [SlotId],
    pub statistics_slots: &'a [SlotId],
}

pub(crate) struct LoweredFinishStatistics {
    pub plan: WriterFinalAggregatePlan,
    /// One `WriterFinalOutput` channel per final call, typed by the result
    /// its Final phase produces.
    pub channels: Vec<(ProgramChannelSite, FunctionValueType)>,
}

/// The number of fresh internal slots a finish's statistics own.
pub(crate) fn finish_statistics_slots(spec: &WriterFinishSpec) -> usize {
    if spec.statistics_targets.is_empty() {
        0
    } else {
        spec.final_aggregates.len().saturating_add(1)
    }
}

/// Lower the final calls and resolve the selection for each write target.
pub(crate) fn lower_finish_statistics<H>(
    spec: &WriterFinishSpec,
    channels: FinishStatisticsChannels<'_>,
    work: &mut CompileCheckpoints<'_>,
    creation: &mut novarocks_scalar_types::ValueSchemaCreation<'_, H>,
) -> Result<LoweredFinishStatistics, crate::FragmentCreationError<H>> {
    if spec.statistics_targets.is_empty() {
        return Ok(LoweredFinishStatistics {
            plan: WriterFinalAggregatePlan {
                prepared: None, // CompiledPackage uses its actual state-template owner.
                calls: Vec::new(),
                statistics: None,
            },
            channels: Vec::new(),
        });
    };
    if channels.input_slots.len() != spec.input_schema.fields.len()
        || channels.statistics_slots.len() != finish_statistics_slots(spec)
    {
        return Err((FragmentCompileError::Invalid(
            "writer statistics channels differ from the finish relations",
        ))
        .into());
    }
    let (grouping_output_slot_id, final_slots) =
        channels
            .statistics_slots
            .split_first()
            .ok_or(FragmentCompileError::Invalid(
                "writer finish has no grouping output channel",
            ))?;
    let mut calls = Vec::new();
    let mut lowered_channels = Vec::new();
    reserve_vec(&mut calls, spec.final_aggregates.len(), work)?;
    reserve_vec(&mut lowered_channels, spec.final_aggregates.len(), work)?;
    let inputs = auxiliary_positions(&spec.input_schema, work)?;
    let mut outputs = BTreeMap::new();
    for (ordinal, (call, final_output_slot_id)) in
        spec.final_aggregates.iter().zip(final_slots).enumerate()
    {
        let input = inputs
            .get(&call.input)
            .copied()
            .ok_or(FragmentCompileError::Invalid(
                "writer final aggregate input has no multiplex channel",
            ))?;
        let (function_name, resolved) = resolved_signature(&call.binding, work)?;
        calls.push(WriterFinalAggregateCall {
            frozen: Some(crate::aggregate::freeze_binding_with_creation(
                &call.binding,
                work,
                creation,
            )?),
            function_name,
            resolved,
            intermediate_input_slot_id: channels.input_slots[input],
            final_output_slot_id: *final_output_slot_id,
        });
        work.flush()?;
        lowered_channels.push((
            ProgramChannelSite::WriterFinalOutput {
                node: channels.node,
                call: u32::try_from(ordinal).map_err(|_| CompileControlError::ResourceExhausted)?,
            },
            call.binding.function.result_type.clone(),
        ));
        work.step()?;
        outputs.entry(call.output).or_insert(*final_output_slot_id);
    }
    let mut targets = Vec::new();
    reserve_vec(&mut targets, spec.statistics_targets.len(), work)?;
    for target in &spec.statistics_targets {
        work.step()?;
        let mut final_output_slots = Vec::new();
        reserve_vec(&mut final_output_slots, target.final_outputs.len(), work)?;
        for value in &target.final_outputs {
            work.step()?;
            final_output_slots.push(*outputs.get(value).ok_or(FragmentCompileError::Invalid(
                "writer statistics reference has no final output channel",
            ))?);
        }
        targets.push(WriterStatisticsTarget {
            write_target_ordinal: target.write_target_ordinal.get(),
            final_output_slots,
        });
    }
    Ok(LoweredFinishStatistics {
        plan: WriterFinalAggregatePlan {
            prepared: None,
            calls,
            statistics: Some(WriterStatisticsPlan {
                grouping_input_slot_id: channels.input_slots[grouping_column(spec)?],
                grouping_output_slot_id: *grouping_output_slot_id,
                targets,
            }),
        },
        channels: lowered_channels,
    })
}

/// Prepare every frozen writer Partial and Final call of the fragment through
/// its exact installed owner. `nodes` names the local node each physical
/// writer-family node lowers to.
pub(crate) fn prepare_writer_calls<H, F: novarocks_scalar_types::ValueSchemaCreationFactory<H>>(
    package: &FragmentPackage,
    functions: &PureEngineFunctionCatalog,
    nodes: &BTreeMap<NodeId, ProgramNodeId>,
    tokens: &mut BTreeMap<ProgramCallSite, PureCallSpecialization>,
    work: &mut CompileCheckpoints<'_>,
    creation: crate::expressions::CallCreation<'_, F>,
) -> Result<(), crate::expressions::ExpressionCreationFailure<H>> {
    let mut prepared = 0usize;
    for node in package.fragment().nodes().values() {
        work.step()?;
        let (calls, phase): (&[WriterAggregateCall], _) = match &node.kind {
            NodeKind::TableWriter { target } => {
                (&target.partial_aggregates, AggregateKernelPhase::Partial)
            }
            NodeKind::TableFinish(spec) => (&spec.final_aggregates, AggregateKernelPhase::Final),
            _ => continue,
        };
        if calls.is_empty() {
            continue;
        }
        let local = *nodes.get(&node.id).ok_or(ExpressionLoweringError::Invalid(
            "writer-family node has no local node",
        ))?;
        for (ordinal, call) in calls.iter().enumerate() {
            let ordinal = u32::try_from(ordinal).map_err(|_| {
                ExpressionLoweringError::Invalid("writer aggregate call ordinal exhausted")
            })?;
            let (site, local_site) = match phase {
                AggregateKernelPhase::Partial => (
                    PhysicalCallSite::WriterPartial {
                        node: node.id,
                        call: ordinal,
                    },
                    ProgramCallSite::WriterPartial {
                        node: local,
                        call: ordinal,
                    },
                ),
                _ => (
                    PhysicalCallSite::WriterFinal {
                        node: node.id,
                        call: ordinal,
                    },
                    ProgramCallSite::WriterFinal {
                        node: local,
                        call: ordinal,
                    },
                ),
            };
            let token = prepare_call(package, functions, site, phase, call, work, creation)?;
            if tokens.insert(local_site, token).is_some() {
                return Err(ExpressionLoweringError::Invalid(
                    "writer aggregate call site is prepared twice",
                )
                .into());
            }
            prepared += 1;
            work.step()?;
        }
    }
    // Every frozen writer claim names one actual call.
    let mut frozen = 0usize;
    for site in package.calls().entries().keys() {
        if matches!(
            site,
            PhysicalCallSite::WriterPartial { .. } | PhysicalCallSite::WriterFinal { .. }
        ) {
            frozen += 1;
        }
        work.step()?;
    }
    if frozen != prepared {
        return Err(ExpressionLoweringError::Invalid(
            "frozen writer aggregate calls differ from the actual writer aggregate calls",
        )
        .into());
    }
    Ok(())
}

fn prepare_call<H, F: novarocks_scalar_types::ValueSchemaCreationFactory<H>>(
    package: &FragmentPackage,
    functions: &PureEngineFunctionCatalog,
    site: PhysicalCallSite,
    phase: AggregateKernelPhase,
    call: &WriterAggregateCall,
    work: &mut CompileCheckpoints<'_>,
    creation: crate::expressions::CallCreation<'_, F>,
) -> Result<PureCallSpecialization, crate::expressions::ExpressionCreationFailure<H>> {
    let binding = &call.binding;
    let function = &binding.function;
    if function.kind != FunctionKind::Aggregate || kernel_phase(binding.phase) != phase {
        return Err(ExpressionLoweringError::UnsupportedCall(site).into());
    }
    let frozen = package
        .calls()
        .entries()
        .get(&site)
        .ok_or(ExpressionLoweringError::Invalid(
            "missing frozen writer aggregate call",
        ))?;
    let source_request = package.fragment().call_requests().get(site);
    work.step()?;
    let source_request = source_request.ok_or(ExpressionLoweringError::Invalid(
        "missing original writer aggregate call request",
    ))?;
    let request = crate::original_requests::materialize_call_request_created(
        source_request,
        package.constants(),
        work,
        creation,
    )?;
    work.flush()?;
    // The selection is the frozen binding itself, never a re-resolution.
    let state = binding.merge_state.as_ref().ok_or(
        crate::expressions::ExpressionLoweringError::Invalid("writer aggregate has no merge state"),
    )?;
    let selection = Arc::new(FunctionBindingSelection {
        overload: function.overload.clone(),
        argument_types: function.argument_types.clone(),
        result_type: FunctionResultType::Scalar(function.result_type.clone()),
        aggregate: Some(AggregateBindingSelection {
            state_argument_contract: state.state_argument_contract,
            intermediate_type: state.intermediate_type.clone(),
            state_format: state.state_format.clone(),
        }),
    });
    work.flush()?;
    crate::expressions::validate_call_created(
        functions.metadata(),
        &function.function_id,
        FunctionKind::Aggregate,
        selection.as_ref(),
        request.request(),
        work.control(),
        creation,
    )?;
    work.flush()?;
    let input_type = &package
        .fragment()
        .values()
        .get(&call.input)
        .ok_or(ExpressionLoweringError::Invalid(
            "missing writer aggregate input value",
        ))?
        .ty;
    let input_context =
        frozen
            .materialized_writer_input
            .ok_or(ExpressionLoweringError::Invalid(
                "frozen writer lacks its original materialized Value context",
            ))?;
    let source = novarocks_functions::FrozenWriterAggregatePreparation {
        function_id: &function.function_id,
        selected: &selection,
        original_request: request.request(),
        call_context: frozen.context,
        materialized_input_context: input_context,
        frozen_effects: &frozen.effects,
        decimal_overflow_policy: frozen.decimal_overflow_policy,
        parameters: package.parameters(),
        actual_input_type: input_type,
        phase,
    };
    let token = match creation {
        Some((factory, _)) => {
            let mut scope = factory
                .begin_scope()
                .map_err(crate::expressions::ExpressionCreationFailure::Creator)?;
            novarocks_functions::prepare_frozen_writer_aggregate_with_creator_in(
                functions.metadata(),
                source,
                &mut scope,
                work.control(),
            )?
        }
        None => novarocks_functions::prepare_frozen_writer_aggregate(
            functions.metadata(),
            source,
            work.control(),
        )?,
    };
    work.flush()?;
    Ok(token)
}

#[cfg(test)]
mod tests;
