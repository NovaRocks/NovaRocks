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

//! Mandatory complete types for actual operator/layout channel positions.
//! Relation calls borrow the same frozen prepared owner; scalar facts belong to
//! the actual compiled units. This channel table borrows that one graph/table;
//! this table is not a second function binding or logical-type inference path.
//! Root field attributes remain in the actual immutable StaticLayout. Explicit
//! value types add NULL/logical facts; optional legacy slot metadata is ignored.
//! JoinScope exposes complete actual field facts only. This is not a proof of
//! every outer-join output NULL rule or of an arbitrary source/capture path.

use crate::SlotId;
use crate::creation::{ProgramCreation, ProgramCreationFailure};
use crate::{
    AnalyticOutputColumn, LocalProgramGraph, ProgramCallSite, ProgramNodeId, ProgramNodeKind,
    ProgramResolvedCalls, ProgramRootRef, StaticLayout, TableFunctionOutputSlot,
};
use novarocks_functions::{
    AggregateCallContract, FunctionValueType, KernelFailure, PreparedPureKernel,
    validate_function_value_type_observed,
};
#[cfg(test)]
use novarocks_scalar_types::ValueSchemaCreation;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
    ValueSchemaCreationScope, ValueTypeError, ValueTypeStorageLifetime,
    arrow_data_types_exact_with_profile_observed,
};
use std::{collections::BTreeMap, fmt, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ProgramChannelLayoutRole {
    NodeOutput,
    WriterProjection,
    WriterMultiplex,
    WriterRootResult,
    JoinLeft,
    JoinRight,
    JoinScope,
    /// The values of one matched row that row pattern aggregates consume.
    RowPatternRows,
    /// The reads and aggregates that row pattern conditions consume.
    RowPatternReads,
}
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ProgramChannelSite {
    Layout {
        node: ProgramNodeId,
        role: ProgramChannelLayoutRole,
        ordinal: u32,
    },
    /// Actual finish-owned internal output, independent of its input layout.
    WriterFinalOutput { node: ProgramNodeId, call: u32 },
    /// Every actual produced relation column, including unprojected results.
    TableResult { node: ProgramNodeId, result: u32 },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProgramChannelTypeError {
    Control(CompileControlError),
    ValueType(ValueTypeError),
    Kernel(KernelFailure),
    PositionOverflow,
    CountOverflow,
    Ordinal(crate::ProgramOrdinalFailure),
    DuplicateSite,
    MissingSite(ProgramChannelSite),
    InvalidSite,
    WrongShape,
    WrongKind,
    TypeMismatch,
}
impl From<CompileControlError> for ProgramChannelTypeError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl From<ValueTypeError> for ProgramChannelTypeError {
    fn from(error: ValueTypeError) -> Self {
        Self::ValueType(error)
    }
}
impl fmt::Display for ProgramChannelTypeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid complete local channel types: {self:?}")
    }
}
impl std::error::Error for ProgramChannelTypeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(source) => Some(source),
            Self::ValueType(source) => Some(source),
            Self::Kernel(source) => Some(source),
            Self::Ordinal(source) => Some(source),
            _ => None,
        }
    }
}

#[derive(Debug)]
struct ChannelFacts<T> {
    value: T,
    _storage: ValueTypeStorageLifetime,
}
impl<T> std::ops::Deref for ChannelFacts<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}

impl<H> From<ProgramChannelTypeError> for ProgramCreationFailure<ProgramChannelTypeError, H> {
    fn from(error: ProgramChannelTypeError) -> Self {
        match error {
            ProgramChannelTypeError::Control(error) => Self::Control(error),
            error => Self::Owner(error),
        }
    }
}
fn pure_programchanneltypeerror(
    error: ProgramCreationFailure<ProgramChannelTypeError, std::convert::Infallible>,
) -> ProgramChannelTypeError {
    match error {
        ProgramCreationFailure::Control(error) => ProgramChannelTypeError::Control(error),
        ProgramCreationFailure::Owner(error) => error,
        ProgramCreationFailure::Resource(_) | ProgramCreationFailure::Capacity(_) => {
            ProgramChannelTypeError::Control(CompileControlError::ResourceExhausted)
        }
        ProgramCreationFailure::Creator(never) => match never {},
    }
}
impl<H> From<ValueTypeError> for ProgramCreationFailure<ProgramChannelTypeError, H> {
    fn from(error: ValueTypeError) -> Self {
        Self::Owner(ProgramChannelTypeError::ValueType(error))
    }
}
type SlotPosition = (ProgramNodeId, ProgramChannelLayoutRole, SlotId);
#[derive(Clone, Debug)]
pub struct ProgramTypedChannels {
    channels: Arc<ChannelFacts<BTreeMap<ProgramChannelSite, FunctionValueType>>>,
    slots: Arc<ChannelFacts<BTreeMap<SlotPosition, u32>>>,
}
impl ProgramTypedChannels {
    pub fn try_new(
        program: &LocalProgramGraph,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        calls: &ProgramResolvedCalls,
        channels: Vec<(ProgramChannelSite, FunctionValueType)>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ProgramChannelTypeError> {
        Self::try_new_core::<std::convert::Infallible>(
            program, units, calls, channels, None, control,
        )
        .map_err(pure_programchanneltypeerror)
    }
    pub fn try_new_with_creator_in<H>(
        program: &LocalProgramGraph,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        calls: &ProgramResolvedCalls,
        channels: Vec<(ProgramChannelSite, FunctionValueType)>,
        creation: &mut dyn ValueSchemaCreationScope<H>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ProgramCreationFailure<ProgramChannelTypeError, H>> {
        Self::try_new_core(program, units, calls, channels, Some(creation), control)
    }
    fn try_new_core<H>(
        program: &LocalProgramGraph,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        calls: &ProgramResolvedCalls,
        channels: Vec<(ProgramChannelSite, FunctionValueType)>,
        creator: Option<&mut dyn ValueSchemaCreationScope<H>>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ProgramCreationFailure<ProgramChannelTypeError, H>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let mut creation = ProgramCreation { creator };
        let mut expected_count = 0usize;
        for node in program.nodes() {
            work.step()?;
            visit_layouts(node.kind(), node.output_layout(), |_, layout| {
                work.step()?;
                add_count(&mut expected_count, layout.slots().len())
            })?;
            match node.kind() {
                ProgramNodeKind::TableFinish {
                    final_aggregates, ..
                } => add_count(&mut expected_count, final_aggregates.calls.len())?,
                ProgramNodeKind::TableFunction {
                    fn_result_slots, ..
                } => add_count(&mut expected_count, fn_result_slots.len())?,
                _ => {}
            }
        }
        let mut entries = BTreeMap::new();
        for (entry_insertions, (site, ty)) in channels.into_iter().enumerate() {
            work.step()?;
            creation.before_tree_insert::<ProgramChannelTypeError, ProgramChannelSite, FunctionValueType>(entry_insertions, &mut work)?;
            if entries.insert(site, ty).is_some() {
                return Err(ProgramChannelTypeError::DuplicateSite.into());
            }
        }
        let mut slots = BTreeMap::new();
        let mut slot_insertions = 0usize;
        for (index, node) in program.nodes().iter().enumerate() {
            let node_id = ProgramNodeId::new(index);
            visit_layouts(node.kind(), node.output_layout(), |role, layout| {
                for (ordinal, (slot, field)) in layout
                    .slots()
                    .iter()
                    .zip(layout.schema().fields())
                    .enumerate()
                {
                    work.step()?;
                    let ordinal = ordinal_id(ordinal)?;
                    let site = ProgramChannelSite::Layout {
                        node: node_id,
                        role,
                        ordinal,
                    };
                    let ty = entries
                        .get(&site)
                        .ok_or(ProgramChannelTypeError::MissingSite(site))?;
                    validate(ty, &mut work)?;
                    if layout.is_typed() {
                        let binding = layout
                            .value_binding_at(ordinal as usize)
                            .ok_or(ProgramChannelTypeError::TypeMismatch)?;
                        if !binding.exactly_equals_observed(ty.typed_binding(), || {
                            work.step().map_err(ProgramChannelTypeError::from)
                        })? {
                            return Err(ProgramChannelTypeError::TypeMismatch.into());
                        }
                    } else if !novarocks_scalar_types::value_layout_matches_carrier_observed::<
                        ProgramChannelTypeError,
                    >(
                        ty.typed_binding().layout(),
                        field.data_type(),
                        |units| {
                            for _ in 0..units {
                                work.step()?;
                            }
                            Ok(())
                        },
                    )? {
                        // Expansion-only source projection. It validates actual
                        // encoding/layout against the explicit supplied type;
                        // it never authors a semantic tree from annotations.
                        return Err(ProgramChannelTypeError::TypeMismatch.into());
                    }
                    if field.is_nullable() != ty.nullable() {
                        return Err(ProgramChannelTypeError::TypeMismatch.into());
                    }
                    if !layout.is_typed()
                        && field
                            .metadata()
                            .contains_key(novarocks_scalar_types::NR_LOGICAL_TYPE_KEY)
                        && novarocks_scalar_types::field_logical_type(field)? != ty.logical_type()
                    {
                        return Err(ProgramChannelTypeError::TypeMismatch.into());
                    }
                    creation.before_tree_insert::<ProgramChannelTypeError, SlotPosition, u32>(
                        slot_insertions,
                        &mut work,
                    )?;
                    slot_insertions += 1;
                    slots.insert((node_id, role, *slot), ordinal);
                }
                Ok::<(), ProgramCreationFailure<ProgramChannelTypeError, H>>(())
            })?;
            match node.kind() {
                ProgramNodeKind::TableFinish {
                    final_aggregates, ..
                } => {
                    for call in 0..final_aggregates.calls.len() {
                        work.step()?;
                        validate_entry(
                            &entries,
                            ProgramChannelSite::WriterFinalOutput {
                                node: node_id,
                                call: ordinal_id(call)?,
                            },
                            &mut work,
                        )?;
                    }
                }
                ProgramNodeKind::TableFunction {
                    fn_result_slots, ..
                } => {
                    for result in 0..fn_result_slots.len() {
                        work.step()?;
                        validate_entry(
                            &entries,
                            ProgramChannelSite::TableResult {
                                node: node_id,
                                result: ordinal_id(result)?,
                            },
                            &mut work,
                        )?;
                    }
                }
                _ => {}
            }
        }
        if entries.len() != expected_count {
            return Err(ProgramChannelTypeError::InvalidSite.into());
        }
        let storage = creation.storage();
        let channels = creation.arc::<ProgramChannelTypeError, _>(
            ChannelFacts {
                value: entries,
                _storage: storage.clone(),
            },
            &mut work,
        )?;
        let slots = creation.arc::<ProgramChannelTypeError, _>(
            ChannelFacts {
                value: slots,
                _storage: storage,
            },
            &mut work,
        )?;
        let checked = Self { channels, slots };
        ChannelValidation {
            channels: &checked,
            program,
            units,
            calls,
        }
        .validate_operators(&mut work)?;
        work.finish()?;
        Ok(checked)
    }
    pub fn channels(&self) -> &BTreeMap<ProgramChannelSite, FunctionValueType> {
        &self.channels
    }
    pub fn channel_type(&self, site: ProgramChannelSite) -> Option<&FunctionValueType> {
        self.channels.get(&site)
    }
    pub fn slot_type(
        &self,
        node: ProgramNodeId,
        role: ProgramChannelLayoutRole,
        slot: SlotId,
    ) -> Option<&FunctionValueType> {
        let ordinal = *self.slots.get(&(node, role, slot))?;
        self.channel_type(ProgramChannelSite::Layout {
            node,
            role,
            ordinal,
        })
    }
    pub fn channel_layout<'a>(
        &self,
        program: &'a LocalProgramGraph,
        node: ProgramNodeId,
        role: ProgramChannelLayoutRole,
    ) -> Option<&'a StaticLayout> {
        let node = program.nodes().get(node.index())?;
        layout_for(node.kind(), node.output_layout(), role)
    }
    pub fn channel_slot(
        &self,
        program: &LocalProgramGraph,
        site: ProgramChannelSite,
    ) -> Option<SlotId> {
        match site {
            ProgramChannelSite::Layout {
                node,
                role,
                ordinal,
            } => self
                .channel_layout(program, node, role)?
                .slots()
                .get(ordinal as usize)
                .copied(),
            ProgramChannelSite::WriterFinalOutput { node, call } => {
                match program.nodes().get(node.index())?.kind() {
                    ProgramNodeKind::TableFinish {
                        final_aggregates, ..
                    } => final_aggregates
                        .calls
                        .get(call as usize)
                        .map(|call| call.final_output_slot_id),
                    _ => None,
                }
            }
            ProgramChannelSite::TableResult { node, result } => {
                match program.nodes().get(node.index())?.kind() {
                    ProgramNodeKind::TableFunction {
                        fn_result_slots, ..
                    } => fn_result_slots.get(result as usize).copied(),
                    _ => None,
                }
            }
        }
    }
}
struct ChannelValidation<'a> {
    channels: &'a ProgramTypedChannels,
    program: &'a LocalProgramGraph,
    units: &'a [Arc<novarocks_expression::CompiledExprSet>],
    calls: &'a ProgramResolvedCalls,
}
impl std::ops::Deref for ChannelValidation<'_> {
    type Target = ProgramTypedChannels;
    fn deref(&self) -> &Self::Target {
        self.channels
    }
}
impl ChannelValidation<'_> {
    fn actual_slot(
        &self,
        node: ProgramNodeId,
        role: ProgramChannelLayoutRole,
        slot: SlotId,
    ) -> Result<&FunctionValueType, ProgramChannelTypeError> {
        self.slot_type(node, role, slot)
            .ok_or(ProgramChannelTypeError::WrongShape)
    }
    fn output(
        &self,
        node: ProgramNodeId,
        ordinal: usize,
    ) -> Result<&FunctionValueType, ProgramChannelTypeError> {
        let site = ProgramChannelSite::Layout {
            node,
            role: ProgramChannelLayoutRole::NodeOutput,
            ordinal: ordinal_id(ordinal)?,
        };
        self.channel_type(site)
            .ok_or(ProgramChannelTypeError::WrongShape)
    }
    fn definition(
        &self,
        reference: ProgramRootRef,
    ) -> Result<&FunctionValueType, ProgramChannelTypeError> {
        crate::unit_refs::root_type(self.units, reference).ok_or(ProgramChannelTypeError::WrongKind)
    }
    fn logical_arguments(
        &self,
        source: &crate::StaticAggregateCall,
        contract: &AggregateCallContract,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), ProgramChannelTypeError> {
        let expected = contract
            .logical_argument_types()
            .chain(contract.order_argument_types());
        if source.inputs.len()
            != contract.logical_argument_types().len() + contract.order_argument_types().len()
        {
            return Err(ProgramChannelTypeError::WrongShape);
        }
        for (id, expected) in source.inputs.iter().zip(expected) {
            same_value(self.definition(*id)?, expected, true, work)?;
        }
        Ok(())
    }
    fn aggregate(
        &self,
        site: ProgramCallSite,
    ) -> Result<&AggregateCallContract, ProgramChannelTypeError> {
        match self
            .calls
            .calls()
            .get(&site)
            .map(|entry| entry.specialization().prepared())
        {
            Some(PreparedPureKernel::Aggregate(kernel)) => Ok(kernel.contract()),
            _ => Err(ProgramChannelTypeError::WrongKind),
        }
    }
    fn validate_operators(
        &self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), ProgramChannelTypeError> {
        use ProgramChannelLayoutRole as Role;
        let program = self.program;
        for (index, node) in program.nodes().iter().enumerate() {
            work.step()?;
            let node_id = ProgramNodeId::new(index);
            match node.kind() {
                ProgramNodeKind::Values { values } => {
                    // A dynamic cell is assembled into its column unchanged,
                    // so its definition has exactly the column's full type.
                    for cell in values.dynamic_cells() {
                        same_value(
                            self.output(node_id, cell.column as usize)?,
                            self.definition(cell.definition)?,
                            false,
                            work,
                        )?;
                    }
                }
                ProgramNodeKind::GenerateSeries {
                    input,
                    parameter_slots,
                } => {
                    let input_layout = program.nodes()[input.index()].output_layout();
                    for slot in parameter_slots.iter() {
                        let ordinal = input_layout
                            .slots()
                            .iter()
                            .position(|candidate| candidate == slot)
                            .ok_or(ProgramChannelTypeError::WrongShape)?;
                        same_value(
                            self.output(*input, ordinal)?,
                            self.output(node_id, 0)?,
                            false,
                            work,
                        )?;
                        work.step()?;
                    }
                }
                ProgramNodeKind::Aggregate {
                    group_by,
                    functions,
                    ..
                }
                | ProgramNodeKind::GroupedTopN {
                    group_by,
                    functions,
                    ..
                } => {
                    let grouped = matches!(node.kind(), ProgramNodeKind::GroupedTopN { .. });
                    if let ProgramNodeKind::GroupedTopN {
                        order_by,
                        rank_group_ordinals,
                        comparator,
                        ..
                    } = node.kind()
                    {
                        for (key, group) in order_by.iter().zip(rank_group_ordinals) {
                            work.step()?;
                            let id = *group_by
                                .get(*group)
                                .ok_or(ProgramChannelTypeError::WrongShape)?;
                            let input = |reference: ProgramRootRef| {
                                let unit = self.units.get(reference.unit.index())?;
                                let root = unit.root(reference.root)?;
                                unit.input(root.use_id)
                                    .map(|binding| (reference.unit, binding))
                            };
                            if input(id).is_none() || input(id) != input(key.expr) {
                                return Err(ProgramChannelTypeError::WrongShape);
                            }
                            let ty = self.definition(id)?;
                            if !comparator.supports_grouped_state_key(ty)
                                || !novarocks_scalar_types::PartitionHashAlgorithm::ExchangeV1
                                    .supports_partition_value_type(ty)
                            {
                                return Err(ProgramChannelTypeError::TypeMismatch);
                            }
                            same_value(ty, self.definition(key.expr)?, false, work)?;
                        }
                    }
                    // Actual aggregate arrays are group keys followed by call
                    // emissions; the existing runtime consumes that prefix.
                    for (ordinal, id) in group_by.iter().enumerate() {
                        same_value(
                            self.output(node_id, ordinal)?,
                            self.definition(*id)?,
                            false,
                            work,
                        )?;
                    }
                    for (ordinal, source) in functions.iter().enumerate() {
                        work.step()?;
                        let call = ordinal_id(ordinal)?;
                        let site = if grouped {
                            ProgramCallSite::TopNState {
                                node: node_id,
                                call,
                            }
                        } else {
                            ProgramCallSite::Aggregate {
                                node: node_id,
                                call,
                            }
                        };
                        let contract = self.aggregate(site)?;
                        if let Some(reference) = source.filter_root {
                            use novarocks_expression_types::RootScope;
                            use novarocks_scalar_types::EvaluationDemand;
                            let Some(unit) = self.units.get(reference.unit.index()) else {
                                return Err(ProgramChannelTypeError::WrongShape);
                            };
                            let Some(root) = unit.root(reference.root) else {
                                return Err(ProgramChannelTypeError::WrongShape);
                            };
                            if grouped
                                || !contract.phase().consumes_logical_arguments()
                                || root.scope != RootScope::Port(0)
                                || root.demand != EvaluationDemand::TruthOnly
                                || unit.input(root.use_id).is_none()
                                || self.definition(reference)?.data_type()
                                    != &arrow_schema::DataType::Boolean
                            {
                                return Err(ProgramChannelTypeError::WrongShape);
                            }
                        }
                        if contract.phase().consumes_logical_arguments() {
                            self.logical_arguments(source, contract, work)?;
                        } else {
                            if source.inputs.len() != 1 {
                                return Err(ProgramChannelTypeError::WrongShape);
                            }
                            same_value(
                                self.definition(source.inputs[0])?,
                                contract
                                    .state_input_type()
                                    .ok_or(ProgramChannelTypeError::WrongShape)?,
                                true,
                                work,
                            )?;
                        }
                        let output = if contract.phase().produces_final_result() {
                            contract.final_type()
                        } else {
                            contract.intermediate_type()
                        };
                        same_value(
                            self.output(node_id, output_position(group_by.len(), ordinal)?)?,
                            output,
                            false,
                            work,
                        )?;
                    }
                }
                ProgramNodeKind::Analytic { input, .. }
                | ProgramNodeKind::RowNumber { input, .. } => {
                    let crate::program::WindowParts {
                        functions,
                        order_by_exprs,
                        output_columns,
                        ..
                    } = node.kind().window_parts();
                    for (ordinal, source) in functions.iter().enumerate() {
                        work.step()?;
                        let site = ProgramCallSite::Window {
                            node: node_id,
                            call: ordinal_id(ordinal)?,
                        };
                        let Some(PreparedPureKernel::Window(kernel)) = self
                            .calls
                            .calls()
                            .get(&site)
                            .map(|entry| entry.specialization().prepared())
                        else {
                            return Err(ProgramChannelTypeError::WrongKind);
                        };
                        let contract = kernel.contract();
                        if let Some(frame) = &source.frame {
                            use crate::{WindowOffset, WindowType};
                            for offset in frame.offsets() {
                                match (frame.window_type, offset) {
                                    (
                                        WindowType::Range,
                                        WindowOffset::Range {
                                            boundary,
                                            comparison_key,
                                            ..
                                        },
                                    ) if order_by_exprs.len() == 1 => {
                                        let value = self.definition(boundary)?;
                                        let key = self.definition(comparison_key)?;
                                        if !value.same_value_domain_observed(key, || {
                                            work.step().map_err(ProgramChannelTypeError::from)
                                        })? {
                                            return Err(ProgramChannelTypeError::TypeMismatch);
                                        }
                                        same_carrier(value.data_type(), key.data_type(), work)?;
                                    }
                                    (
                                        WindowType::Rows | WindowType::Groups,
                                        WindowOffset::Count(id),
                                    ) => {
                                        let ty = self.definition(id)?;
                                        if ty.nullable()
                                            || !novarocks_scalar_types::is_integer_value_type(ty)
                                            || ty.data_type() != &arrow_schema::DataType::Int64
                                        {
                                            return Err(ProgramChannelTypeError::TypeMismatch);
                                        }
                                    }
                                    _ => return Err(ProgramChannelTypeError::WrongShape),
                                }
                            }
                        }
                        let arguments = contract.logical_argument_types();
                        let ordering = contract.order_argument_types();
                        if source.args.len() != arguments.len()
                            || source.function_order_by.len() != ordering.len()
                        {
                            return Err(ProgramChannelTypeError::WrongShape);
                        }
                        for (id, expected) in source
                            .args
                            .iter()
                            .chain(&source.function_order_by)
                            .zip(arguments.chain(ordering))
                        {
                            same_value(self.definition(*id)?, expected, true, work)?;
                        }
                    }
                    for (ordinal, output) in output_columns.iter().enumerate() {
                        work.step()?;
                        let expected = match output {
                            AnalyticOutputColumn::InputSlotId(slot) => {
                                self.actual_slot(*input, Role::NodeOutput, *slot)?
                            }
                            AnalyticOutputColumn::Window(call) => {
                                let site = ProgramCallSite::Window {
                                    node: node_id,
                                    call: ordinal_id(*call)?,
                                };
                                let Some(PreparedPureKernel::Window(kernel)) = self
                                    .calls
                                    .calls()
                                    .get(&site)
                                    .map(|entry| entry.specialization().prepared())
                                else {
                                    return Err(ProgramChannelTypeError::WrongKind);
                                };
                                kernel.contract().result_type()
                            }
                        };
                        same_value(self.output(node_id, ordinal)?, expected, false, work)?;
                    }
                }
                ProgramNodeKind::RowPattern { input, spec } => {
                    let of_measures =
                        |call: &&crate::LocalRowPatternCall| !call.fold.extent.is_condition();
                    let measured =
                        spec.measures.len() + spec.calls.iter().filter(of_measures).count();
                    let passed = node.output_layout().slots().len() - measured;
                    for ordinal in 0..passed {
                        same_value(
                            self.output(node_id, ordinal)?,
                            self.output(*input, ordinal)?,
                            false,
                            work,
                        )?;
                    }
                    for (role, reads) in [
                        (Role::RowPatternRows, &spec.rows),
                        (Role::RowPatternReads, &spec.reads),
                        (Role::NodeOutput, &spec.measures),
                    ] {
                        for read in reads {
                            work.step()?;
                            let target = self.actual_slot(node_id, role, read.output)?;
                            // A label can lack a matching row.
                            if !target.nullable() {
                                return Err(ProgramChannelTypeError::TypeMismatch);
                            }
                            let declared = read.source.match_type();
                            let source = match (read.source.input(), &declared) {
                                (Some(source), _) => {
                                    self.actual_slot(*input, Role::NodeOutput, source)?
                                }
                                (None, Some(declared)) => declared,
                                (None, None) => return Err(ProgramChannelTypeError::TypeMismatch),
                            };
                            same_value(source, target, true, work)?;
                        }
                    }
                    for (ordinal, call) in spec.calls.iter().enumerate() {
                        work.step()?;
                        let contract = self.aggregate(ProgramCallSite::Aggregate {
                            node: node_id,
                            call: ordinal_id(ordinal)?,
                        })?;
                        self.logical_arguments(&call.call, contract, work)?;
                        let role = if call.fold.extent.is_condition() {
                            Role::RowPatternReads
                        } else {
                            Role::NodeOutput
                        };
                        let target = self.actual_slot(node_id, role, call.output)?;
                        // A row outside every match has no result.
                        if !target.nullable() {
                            return Err(ProgramChannelTypeError::TypeMismatch);
                        }
                        same_value(contract.final_type(), target, true, work)?;
                    }
                }
                ProgramNodeKind::TableWriter {
                    projection,
                    writer_multiplex_layout,
                    partial_aggregates,
                    ..
                } => {
                    for (ordinal, id) in projection.expressions.iter().enumerate() {
                        let site = ProgramChannelSite::Layout {
                            node: node_id,
                            role: Role::WriterProjection,
                            ordinal: ordinal_id(ordinal)?,
                        };
                        let output = self
                            .channel_type(site)
                            .ok_or(ProgramChannelTypeError::WrongShape)?;
                        let source = self.definition(*id)?;
                        let storage = projection
                            .storage_types
                            .get(ordinal)
                            .ok_or(ProgramChannelTypeError::WrongShape)?;
                        if let Some(storage) = storage {
                            if novarocks_scalar_types::CheckedWriteInputProjection::try_new_observed(
                                source.typed_binding().borrowed(), output.typed_binding().borrowed(),
                                Some(storage.typed_binding().borrowed()), || work.step().map_err(ProgramChannelTypeError::from),
                            )?.is_none() { return Err(ProgramChannelTypeError::TypeMismatch); }
                        } else {
                            same_write_assignment(output, source, work)?;
                        }
                    }
                    for (ordinal, source) in partial_aggregates.iter().enumerate() {
                        let contract = self.aggregate(ProgramCallSite::WriterPartial {
                            node: node_id,
                            call: ordinal_id(ordinal)?,
                        })?;
                        let expected = contract
                            .logical_argument_types()
                            .next()
                            .ok_or(ProgramChannelTypeError::WrongShape)?;
                        same_value(
                            self.actual_slot(
                                node_id,
                                Role::WriterProjection,
                                source.input_slot_id,
                            )?,
                            expected,
                            true,
                            work,
                        )?;
                        // The auxiliary channel carries this state on the
                        // writer's aggregate rows only and is NULL on every
                        // other row, so it may widen the state's nullability.
                        same_value(
                            contract.intermediate_type(),
                            self.actual_slot(
                                node_id,
                                Role::WriterMultiplex,
                                source.intermediate_slot_id,
                            )?,
                            true,
                            work,
                        )?;
                    }
                    for slot in writer_multiplex_layout.slots() {
                        same_value(
                            self.actual_slot(node_id, Role::NodeOutput, *slot)?,
                            self.actual_slot(node_id, Role::WriterMultiplex, *slot)?,
                            false,
                            work,
                        )?;
                    }
                }
                ProgramNodeKind::TableFinish {
                    inputs,
                    input_roles,
                    writer_multiplex_layout,
                    root_result_layout,
                    final_aggregates,
                    ..
                } => {
                    let writer_input = inputs
                        .get(input_roles.writer_results as usize)
                        .ok_or(ProgramChannelTypeError::WrongShape)?;
                    for input in std::iter::once(writer_input) {
                        for slot in writer_multiplex_layout.slots() {
                            same_value(
                                self.actual_slot(*input, Role::NodeOutput, *slot)?,
                                self.actual_slot(node_id, Role::WriterMultiplex, *slot)?,
                                false,
                                work,
                            )?;
                        }
                    }
                    for slot in root_result_layout.slots() {
                        same_value(
                            self.actual_slot(node_id, Role::NodeOutput, *slot)?,
                            self.actual_slot(node_id, Role::WriterRootResult, *slot)?,
                            false,
                            work,
                        )?;
                    }
                    for (ordinal, source) in final_aggregates.calls.iter().enumerate() {
                        let call = ordinal_id(ordinal)?;
                        let contract = self.aggregate(ProgramCallSite::WriterFinal {
                            node: node_id,
                            call,
                        })?;
                        same_value(
                            self.actual_slot(
                                node_id,
                                Role::WriterMultiplex,
                                source.intermediate_input_slot_id,
                            )?,
                            contract
                                .state_input_type()
                                .ok_or(ProgramChannelTypeError::WrongShape)?,
                            true,
                            work,
                        )?;
                        let site = ProgramChannelSite::WriterFinalOutput {
                            node: node_id,
                            call,
                        };
                        let output = self
                            .channel_type(site)
                            .ok_or(ProgramChannelTypeError::WrongShape)?;
                        same_value(output, contract.final_type(), false, work)?;
                    }
                }
                ProgramNodeKind::TableFunction {
                    input,
                    param_slots,
                    fn_result_slots,
                    output_slot_sources,
                    outer_slots,
                    is_left_join,
                    ..
                } => {
                    let site = ProgramCallSite::Table { node: node_id };
                    let Some(PreparedPureKernel::Table(kernel)) = self
                        .calls
                        .calls()
                        .get(&site)
                        .map(|entry| entry.specialization().prepared())
                    else {
                        return Err(ProgramChannelTypeError::WrongKind);
                    };
                    let contract = kernel.contract();
                    if param_slots.len() != contract.argument_types().len()
                        || fn_result_slots.len() != contract.result_types().len()
                        || output_slot_sources.len() != node.output_layout().slots().len()
                    {
                        return Err(ProgramChannelTypeError::WrongShape);
                    };
                    for (slot, expected) in param_slots.iter().zip(contract.argument_types()) {
                        same_value(
                            self.actual_slot(*input, Role::NodeOutput, *slot)?,
                            expected,
                            true,
                            work,
                        )?;
                    }
                    for (ordinal, expected) in contract.result_types().iter().enumerate() {
                        let site = ProgramChannelSite::TableResult {
                            node: node_id,
                            result: ordinal_id(ordinal)?,
                        };
                        same_value(
                            self.channel_type(site)
                                .ok_or(ProgramChannelTypeError::WrongShape)?,
                            expected,
                            false,
                            work,
                        )?;
                    }
                    for slot in outer_slots {
                        work.step()?;
                        self.actual_slot(*input, Role::NodeOutput, *slot)?;
                    }
                    for (ordinal, output) in output_slot_sources.iter().enumerate() {
                        work.step()?;
                        let expected = match output {
                            TableFunctionOutputSlot::Ordinality => {
                                let ty = self.output(node_id, ordinal)?;
                                if ordinal + 1 != output_slot_sources.len()
                                    || !ty.nullable()
                                    || !novarocks_scalar_types::is_integer_value_type(ty)
                                    || ty.data_type() != &arrow_schema::DataType::Int64
                                {
                                    return Err(ProgramChannelTypeError::TypeMismatch);
                                }
                                continue;
                            }
                            TableFunctionOutputSlot::Outer { slot } => {
                                self.actual_slot(*input, Role::NodeOutput, *slot)?
                            }
                            TableFunctionOutputSlot::Result { index } => self
                                .channel_type(ProgramChannelSite::TableResult {
                                    node: node_id,
                                    result: ordinal_id(*index)?,
                                })
                                .ok_or(ProgramChannelTypeError::WrongShape)?,
                        };
                        if *is_left_join && matches!(output, TableFunctionOutputSlot::Result { .. })
                        {
                            let actual = self.output(node_id, ordinal)?;
                            work.step()?;
                            if !actual.nullable() {
                                return Err(ProgramChannelTypeError::TypeMismatch);
                            }
                            same_value(expected, actual, true, work)?;
                        } else {
                            same_value(self.output(node_id, ordinal)?, expected, false, work)?;
                        }
                    }
                }
                ProgramNodeKind::Join {
                    left,
                    right,
                    left_layout,
                    right_layout,
                    ..
                }
                | ProgramNodeKind::NestedLoopJoin {
                    left,
                    right,
                    left_layout,
                    right_layout,
                    ..
                } => {
                    for (input, role, layout) in [
                        (*left, Role::JoinLeft, left_layout),
                        (*right, Role::JoinRight, right_layout),
                    ] {
                        for slot in layout.slots() {
                            same_value(
                                self.actual_slot(node_id, role, *slot)?,
                                self.actual_slot(input, Role::NodeOutput, *slot)?,
                                false,
                                work,
                            )?;
                        }
                    }
                    if let ProgramNodeKind::Join {
                        output_sources,
                        join_type,
                        ..
                    } = node.kind()
                    {
                        use crate::{JoinOutputSource, JoinType};
                        for (ordinal, source) in output_sources.iter().enumerate() {
                            work.step()?;
                            let (input, index, extended) = match *source {
                                JoinOutputSource::Probe(index) => (
                                    *left,
                                    index,
                                    matches!(join_type, JoinType::RightOuter | JoinType::FullOuter),
                                ),
                                JoinOutputSource::Build(index) => (
                                    *right,
                                    index,
                                    matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter),
                                ),
                                JoinOutputSource::Mark if *join_type == JoinType::LeftMark => {
                                    continue;
                                }
                                JoinOutputSource::Mark => {
                                    return Err(ProgramChannelTypeError::WrongKind);
                                }
                            };
                            let target = self.output(node_id, ordinal)?;
                            if extended && !target.nullable() {
                                return Err(ProgramChannelTypeError::TypeMismatch);
                            }
                            same_value(self.output(input, index)?, target, extended, work)?;
                        }
                    }
                }
                _ => {}
            }
            // Ordered sites reuse exactly the existing evaluated group/scan
            // key. Each root retains its own NULL fact; the bound shares the
            // value domain across validated endpoints, not their nullability.
            match node.kind() {
                ProgramNodeKind::Aggregate {
                    group_by,
                    topn_filters,
                    ..
                } => {
                    for filter in topn_filters {
                        work.step()?;
                        let crate::StaticFilterContract::Ordered { keys, .. } =
                            filter.producer.contract()
                        else {
                            return Err(ProgramChannelTypeError::WrongKind);
                        };
                        let [key] = keys.as_slice() else {
                            continue;
                        };
                        // Other ordered shapes retain their existing named
                        // unsupported gate; this is the installed key domain.
                        if !crate::is_aggregate_topn_key_type(&key.value_type) {
                            continue;
                        }
                        if group_by.get(filter.group_key_ordinal) != Some(&filter.group_key_expr) {
                            return Err(ProgramChannelTypeError::WrongShape);
                        }
                        same_ordered_value(
                            self.definition(filter.group_key_expr)?,
                            &key.value_type,
                            work,
                        )?;
                    }
                }
                ProgramNodeKind::Scan {
                    runtime_filters, ..
                } => {
                    for filter in runtime_filters {
                        work.step()?;
                        if let crate::StaticFilterContract::Ordered { keys, .. } =
                            filter.consumer.contract()
                        {
                            let [key] = keys.as_slice() else {
                                continue;
                            };
                            if !crate::is_aggregate_topn_key_type(&key.value_type) {
                                continue;
                            }
                            same_ordered_value(
                                self.definition(filter.expr_id)?,
                                &key.value_type,
                                work,
                            )?;
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}
fn layout_for<'a>(
    kind: &'a ProgramNodeKind,
    output: &'a StaticLayout,
    role: ProgramChannelLayoutRole,
) -> Option<&'a StaticLayout> {
    use ProgramChannelLayoutRole as Role;
    match (role, kind) {
        (Role::NodeOutput, _) => Some(output),
        (Role::WriterProjection, ProgramNodeKind::TableWriter { projection, .. }) => {
            Some(&projection.layout)
        }
        (
            Role::WriterMultiplex,
            ProgramNodeKind::TableWriter {
                writer_multiplex_layout,
                ..
            }
            | ProgramNodeKind::TableFinish {
                writer_multiplex_layout,
                ..
            },
        ) => Some(writer_multiplex_layout),
        (
            Role::WriterRootResult,
            ProgramNodeKind::TableFinish {
                root_result_layout, ..
            },
        ) => Some(root_result_layout),
        (
            Role::JoinLeft,
            ProgramNodeKind::Join { left_layout, .. }
            | ProgramNodeKind::NestedLoopJoin { left_layout, .. },
        ) => Some(left_layout),
        (
            Role::JoinRight,
            ProgramNodeKind::Join { right_layout, .. }
            | ProgramNodeKind::NestedLoopJoin { right_layout, .. },
        ) => Some(right_layout),
        (
            Role::JoinScope,
            ProgramNodeKind::Join {
                join_scope_layout, ..
            }
            | ProgramNodeKind::NestedLoopJoin {
                join_scope_layout, ..
            },
        ) => Some(join_scope_layout),
        (Role::RowPatternRows, ProgramNodeKind::RowPattern { spec, .. }) => Some(&spec.rows_layout),
        (Role::RowPatternReads, ProgramNodeKind::RowPattern { spec, .. }) => {
            Some(&spec.reads_layout)
        }
        _ => None,
    }
}
fn visit_layouts<E>(
    kind: &ProgramNodeKind,
    output: &StaticLayout,
    mut visit: impl FnMut(ProgramChannelLayoutRole, &StaticLayout) -> Result<(), E>,
) -> Result<(), E> {
    use ProgramChannelLayoutRole as Role;
    for role in [
        Role::NodeOutput,
        Role::WriterProjection,
        Role::WriterMultiplex,
        Role::WriterRootResult,
        Role::JoinLeft,
        Role::JoinRight,
        Role::JoinScope,
        Role::RowPatternRows,
        Role::RowPatternReads,
    ] {
        if let Some(layout) = layout_for(kind, output, role) {
            visit(role, layout)?;
        }
    }
    Ok(())
}
fn add_count(count: &mut usize, amount: usize) -> Result<(), ProgramChannelTypeError> {
    *count = count
        .checked_add(amount)
        .ok_or(ProgramChannelTypeError::CountOverflow)?;
    Ok(())
}
fn output_position(prefix: usize, ordinal: usize) -> Result<usize, ProgramChannelTypeError> {
    prefix
        .checked_add(ordinal)
        .ok_or(ProgramChannelTypeError::PositionOverflow)
}
fn ordinal_id(ordinal: usize) -> Result<u32, ProgramChannelTypeError> {
    crate::checked_program_ordinal(ordinal).map_err(ProgramChannelTypeError::Ordinal)
}
fn validate_entry(
    entries: &BTreeMap<ProgramChannelSite, FunctionValueType>,
    site: ProgramChannelSite,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ProgramChannelTypeError> {
    validate(
        entries
            .get(&site)
            .ok_or(ProgramChannelTypeError::MissingSite(site))?,
        work,
    )
}
fn validate(
    value: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ProgramChannelTypeError> {
    validate_function_value_type_observed(value, work).map_err(|error| match error {
        KernelFailure::CompileControl(cause) => ProgramChannelTypeError::Control(cause),
        KernelFailure::Cancelled => {
            ProgramChannelTypeError::Control(CompileControlError::Cancelled)
        }
        KernelFailure::DeadlineExceeded => {
            ProgramChannelTypeError::Control(CompileControlError::DeadlineExceeded)
        }
        KernelFailure::ResourceExhausted => {
            ProgramChannelTypeError::Control(CompileControlError::ResourceExhausted)
        }
        error => ProgramChannelTypeError::Kernel(error),
    })
}
fn same_carrier(
    actual: &arrow_schema::DataType,
    expected: &arrow_schema::DataType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ProgramChannelTypeError> {
    if arrow_data_types_exact_with_profile_observed::<ProgramChannelTypeError>(
        actual,
        expected,
        novarocks_scalar_types::ArrowTypeProfile::CanonicalValue,
        || work.step().map_err(Into::into),
    )? {
        Ok(())
    } else {
        Err(ProgramChannelTypeError::TypeMismatch)
    }
}
fn same_ordered_value(
    actual: &FunctionValueType,
    expected: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ProgramChannelTypeError> {
    if !actual.same_value_domain_observed(expected, || {
        work.step().map_err(ProgramChannelTypeError::from)
    })? {
        return Err(ProgramChannelTypeError::TypeMismatch);
    }
    same_carrier(actual.data_type(), expected.data_type(), work)
}
fn same_value(
    actual: &FunctionValueType,
    expected: &FunctionValueType,
    argument: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ProgramChannelTypeError> {
    work.step()?;
    let nullable = if argument {
        expected.nullable() || !actual.nullable()
    } else {
        expected.nullable() == actual.nullable()
    };
    if !nullable
        || !actual.same_value_domain_observed(expected, || {
            work.step().map_err(ProgramChannelTypeError::from)
        })?
    {
        return Err(ProgramChannelTypeError::TypeMismatch);
    };
    same_carrier(actual.data_type(), expected.data_type(), work)
}

// Writer output has the target's nested NULL requirements. The expression
// retains its source declaration until the writer checks the actual values.
// Every other logical and physical binding fact must remain identical.
fn same_write_assignment(
    output: &FunctionValueType,
    source: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ProgramChannelTypeError> {
    work.step()?;
    if output.same_physical_binding_ignoring_nullability_observed(source, || {
        work.step().map_err(ProgramChannelTypeError::from)
    })? {
        Ok(())
    } else {
        Err(ProgramChannelTypeError::TypeMismatch)
    }
}

#[cfg(test)]
mod tests;
