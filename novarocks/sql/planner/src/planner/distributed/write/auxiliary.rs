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

//! Connector-neutral plan facts for aggregates embedded in write operators.
//!
//! Connector metadata is consumed only while constructing these facts. The
//! resulting plan contains ordinary resolved aggregate identities, typed slot
//! bindings, target grouping, and generic literal mappings. Neither the wire
//! contract nor Execution receives a Connector session or artifact descriptor.
//!
//! Design: ADR-0136 (docs/adr/ADR-0136-ordinary-aggregate-statistics-dataflow.md)

use crate::column_value_type::ColumnValueType;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use arrow::datatypes::{DataType, Schema};
use novarocks_connector_api::connector::StatisticsRequiredAggregation;
use novarocks_connector_api::connector::write_stack::{
    ROOT_WRITE_RESULT_BODY_INDEX, ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX,
    ROOT_WRITE_RESULT_PROPERTIES_INDEX, ROOT_WRITE_RESULT_TARGET_INDEX, RootWriteResultSchema,
    WRITE_RELATION_TARGET_INDEX, WriterAuxiliaryChannel, WriterMultiplexSchema,
    root_write_result_column_id, write_relation_column_id,
};
use novarocks_connector_types::WriteTargetOrdinal;

use crate::analysis::{ExprKind, LiteralValue, TypedExpr, UnpivotConstant};
use crate::binding::SqlFunctionBinding;
use crate::compiler::SqlFunctionCatalog;
use novarocks_functions::ResolvedFunctionBinding;

const MAX_UNPIVOT_OUTPUT_ROWS: usize = 4_096;
const STATISTICS_UNPIVOT_BATCH_TARGET_BYTES: usize =
    novarocks_connector_types::MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES;

#[derive(Clone, Debug)]
pub struct WriterPartialAggregateCall {
    pub(crate) input_slot_id: u32,
    pub(crate) source:
        crate::binding::AggregateArgumentSource<TypedExpr, crate::analysis::SortItem>,
    pub(crate) intermediate_slot_id: u32,
}

impl WriterPartialAggregateCall {
    pub const fn input_slot_id(&self) -> u32 {
        self.input_slot_id
    }
    pub fn resolved(&self) -> &ResolvedFunctionBinding {
        self.source.binding().resolved()
    }
    pub const fn intermediate_slot_id(&self) -> u32 {
        self.intermediate_slot_id
    }
}

#[derive(Clone, Debug, Default)]
pub struct WriterPartialAggregatePlan {
    pub(crate) calls: Vec<WriterPartialAggregateCall>,
}

impl WriterPartialAggregatePlan {
    pub fn calls(&self) -> &[WriterPartialAggregateCall] {
        &self.calls
    }
}

#[derive(Clone, Debug)]
pub struct WriterFinalAggregateCall {
    pub(crate) source:
        crate::binding::AggregateArgumentSource<TypedExpr, crate::analysis::SortItem>,
    pub(crate) intermediate_input_slot_id: u32,
    pub(crate) final_output_slot_id: u32,
}

impl WriterFinalAggregateCall {
    pub fn resolved(&self) -> &ResolvedFunctionBinding {
        self.source.binding().resolved()
    }
    pub const fn intermediate_input_slot_id(&self) -> u32 {
        self.intermediate_input_slot_id
    }
    pub const fn final_output_slot_id(&self) -> u32 {
        self.final_output_slot_id
    }
}

#[derive(Clone, Debug)]
pub struct WriteUnpivotMapping {
    pub(crate) target: WriteTargetOrdinal,
    pub(crate) input_value_slot_id: u32,
    pub(crate) literals: Vec<UnpivotConstant>,
}

impl WriteUnpivotMapping {
    pub const fn target(&self) -> WriteTargetOrdinal {
        self.target
    }
    pub const fn input_value_slot_id(&self) -> u32 {
        self.input_value_slot_id
    }
    pub fn constants(&self) -> &[UnpivotConstant] {
        &self.literals
    }
}

#[derive(Clone, Debug)]
pub struct WriterUnpivotPlan {
    pub(crate) grouping_input_slot_id: u32,
    pub(crate) passthrough_output_slot_id: u32,
    pub(crate) value_output_slot_id: u32,
    pub(crate) literal_output_slot_ids: Vec<u32>,
    pub(crate) mappings: Vec<WriteUnpivotMapping>,
    pub(crate) max_output_rows: usize,
    pub(crate) max_output_bytes: usize,
}

impl WriterUnpivotPlan {
    pub const fn grouping_input_slot_id(&self) -> u32 {
        self.grouping_input_slot_id
    }
    pub const fn passthrough_output_slot_id(&self) -> u32 {
        self.passthrough_output_slot_id
    }
    pub const fn value_output_slot_id(&self) -> u32 {
        self.value_output_slot_id
    }
    pub fn literal_output_slot_ids(&self) -> &[u32] {
        &self.literal_output_slot_ids
    }
    pub fn mappings(&self) -> &[WriteUnpivotMapping] {
        &self.mappings
    }
    pub const fn max_output_rows(&self) -> usize {
        self.max_output_rows
    }
    pub const fn max_output_bytes(&self) -> usize {
        self.max_output_bytes
    }
}

#[derive(Clone, Debug)]
pub struct WriterFinalAggregatePlan {
    pub(crate) calls: Vec<WriterFinalAggregateCall>,
    pub(crate) unpivot: Option<WriterUnpivotPlan>,
}

impl WriterFinalAggregatePlan {
    pub const fn empty() -> Self {
        Self {
            calls: Vec::new(),
            unpivot: None,
        }
    }

    pub fn calls(&self) -> &[WriterFinalAggregateCall] {
        &self.calls
    }
    pub const fn unpivot(&self) -> Option<&WriterUnpivotPlan> {
        self.unpivot.as_ref()
    }
}

#[derive(Clone, Debug)]
pub struct WriterAuxiliaryPlan {
    schema: WriterMultiplexSchema,
    partial_by_target: BTreeMap<WriteTargetOrdinal, WriterPartialAggregatePlan>,
    final_plan: WriterFinalAggregatePlan,
}

impl WriterAuxiliaryPlan {
    pub fn empty() -> Self {
        Self {
            schema: WriterMultiplexSchema::empty(),
            partial_by_target: BTreeMap::new(),
            final_plan: WriterFinalAggregatePlan::empty(),
        }
    }

    pub(crate) fn without_requirements(
        targets: impl IntoIterator<Item = WriteTargetOrdinal>,
    ) -> Result<Self, String> {
        let mut partial_by_target = BTreeMap::new();
        let mut previous = None;
        for target in targets {
            if previous.is_some_and(|previous: WriteTargetOrdinal| previous >= target) {
                return Err(
                    "write auxiliary targets must be listed in strictly ascending ordinal order"
                        .to_string(),
                );
            }
            previous = Some(target);
            if partial_by_target
                .insert(target, WriterPartialAggregatePlan::default())
                .is_some()
            {
                return Err(format!(
                    "write auxiliary plan contains duplicate target {}",
                    target.get()
                ));
            }
        }
        Ok(Self {
            schema: WriterMultiplexSchema::empty(),
            partial_by_target,
            final_plan: WriterFinalAggregatePlan::empty(),
        })
    }

    pub fn schema(&self) -> &WriterMultiplexSchema {
        &self.schema
    }

    pub fn partial_for(
        &self,
        target: WriteTargetOrdinal,
    ) -> Result<WriterPartialAggregatePlan, String> {
        self.partial_by_target.get(&target).cloned().ok_or_else(|| {
            format!(
                "write auxiliary plan has no partial aggregate entry for target {}",
                target.get()
            )
        })
    }

    pub fn final_plan(&self) -> &WriterFinalAggregatePlan {
        &self.final_plan
    }
}

/// Target-local input facts used only while lowering Connector requirements.
pub struct WriterStatisticsTargetInput<'a> {
    pub target: WriteTargetOrdinal,
    /// Exact Arrow relation produced by the terminal writer projection. Slot
    /// IDs are its one-based ordinals, matching the frozen target schema.
    pub input_schema: &'a Schema,
    /// Original complete catalog declarations, in this same occurrence order.
    /// Arrow fields cannot reconstruct nominal semantics.
    pub input_columns: &'a [novarocks_catalog_types::schema::ColumnDef],
    pub requirements: &'a [StatisticsRequiredAggregation],
}

pub(super) enum WriterInputTypeError {
    Declaration(crate::column_value_type::ColumnValueTypeError),
    Control(novarocks_scalar_types::CompileControlError),
}
impl From<crate::column_value_type::ColumnValueTypeError> for WriterInputTypeError {
    fn from(error: crate::column_value_type::ColumnValueTypeError) -> Self {
        Self::Declaration(error)
    }
}
impl From<novarocks_scalar_types::ValueTypeError> for WriterInputTypeError {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Declaration(error.into())
    }
}
impl WriterInputTypeError {
    pub(super) fn into_compile_error(self) -> crate::compiler::SqlCompileError {
        match self {
            Self::Control(error) => error.into(),
            Self::Declaration(error) => {
                crate::compiler::SqlCompileError::Compilation(error.to_string())
            }
        }
    }
}

/// Resolve Connector-selected names once and erase the Connector descriptors
/// into ordinary engine plan facts.
pub fn plan_writer_statistics(
    targets: &[WriterStatisticsTargetInput<'_>],
    functions: &dyn SqlFunctionCatalog,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<WriterAuxiliaryPlan, crate::compiler::SqlCompileError> {
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    if targets.is_empty() {
        return Ok(WriterAuxiliaryPlan::empty());
    }

    let mut seen_targets = BTreeSet::new();
    let mut previous_target = None;
    for target in targets {
        if previous_target.is_some_and(|previous: WriteTargetOrdinal| previous >= target.target) {
            return Err(
                "write aggregate targets must be listed in strictly ascending ordinal order"
                    .to_string()
                    .into(),
            );
        }
        previous_target = Some(target.target);
        if !seen_targets.insert(target.target) {
            return Err(format!(
                "write aggregate plan contains duplicate target {}",
                target.target.get()
            )
            .into());
        }
    }
    if targets.iter().all(|target| target.requirements.is_empty()) {
        return WriterAuxiliaryPlan::without_requirements(
            targets.iter().map(|target| target.target),
        )
        .map_err(Into::into);
    }

    let mut next_slot = first_free_internal_slot(targets)?;
    let mut channels = Vec::new();
    let mut partial_by_target = BTreeMap::new();
    let mut final_calls = Vec::new();
    let mut mappings = Vec::new();
    let mut shared_channels = HashMap::<(SqlFunctionBinding, usize), (u32, u32)>::new();

    for target in targets {
        let mut partial_calls = Vec::with_capacity(target.requirements.len());
        let mut occurrence_by_signature = HashMap::<SqlFunctionBinding, usize>::new();
        for requirement in target.requirements {
            let input = target
                .input_schema
                .fields()
                .get(requirement.input().ordinal())
                .ok_or_else(|| {
                    format!(
                        "write aggregate input ordinal {} is absent for target {}",
                        requirement.input().ordinal(),
                        target.target.get()
                    )
                })?;
            let declaration = target
                .input_columns
                .get(requirement.input().ordinal())
                .ok_or_else(|| {
                    format!(
                        "write aggregate input declaration ordinal {} is absent for target {}",
                        requirement.input().ordinal(),
                        target.target.get()
                    )
                })?;
            control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
            let input_value_type = declaration
                .declared_value_type_observed::<WriterInputTypeError>(|| {
                    control
                        .checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)
                        .map_err(WriterInputTypeError::Control)
                })
                .map_err(WriterInputTypeError::into_compile_error)?;
            if input.name() != &declaration.name
                || input.data_type() != input_value_type.data_type()
                || input.is_nullable() != input_value_type.nullable()
            {
                return Err(
                    "writer input representation differs from its complete declaration"
                        .to_string()
                        .into(),
                );
            }
            if input.name() != requirement.input().name()
                || &input_value_type != requirement.input().value_type()
            {
                return Err(format!(
                    "write aggregate input ordinal {} does not match the pinned column for target {}",
                    requirement.input().ordinal(),
                    target.target.get()
                ).into());
            }
            let input_expr = TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: crate::column_id::ColumnId(target_input_slot_id(
                        requirement.input().ordinal(),
                    )?),
                    qualifier: None,
                    column: requirement.input().name().to_string(),
                },
                value_type: requirement.input().value_type().clone(),
            };
            let resolved = crate::functions::resolve_sql_aggregate_binding(
                functions,
                requirement.function_name(),
                std::slice::from_ref(&input_expr),
                &[],
                true,
                constant_policy,
                control,
            )
            .map_err(|error| match error {
                novarocks_functions::FunctionBindingError::Control(error) => {
                    crate::compiler::SqlCompileError::from(error)
                }
                error => crate::compiler::SqlCompileError::Compilation(format!(
                    "resolve trusted write aggregate `{}` for {:?}: {error}",
                    requirement.function_name(),
                    requirement.input().data_type()
                )),
            })?;
            if *crate::functions::aggregate_result_type(&resolved).data_type() != DataType::Binary
                || crate::functions::aggregate_result_type(&resolved).logical_type()
                    != novarocks_scalar_types::ValueLogicalType::Physical
            {
                return Err(format!(
                    "write aggregate `{}` output {:?} cannot feed the binary Root value slot",
                    requirement.function_name(),
                    crate::functions::aggregate_result_type(&resolved).data_type()
                )
                .into());
            }
            let resolved = SqlFunctionBinding::from_plan(
                crate::planner::BINDING_AUTHORITY,
                resolved,
                decimal_overflow_policy,
            );
            let source = crate::binding::AggregateArgumentSource::logical_update(
                vec![input_expr],
                Vec::new(),
                resolved.clone(),
            );
            let occurrence = occurrence_by_signature.entry(resolved.clone()).or_default();
            let shared_key = (resolved.clone(), *occurrence);
            *occurrence = occurrence
                .checked_add(1)
                .ok_or_else(|| "write aggregate occurrence overflowed".to_string())?;
            let (intermediate_slot_id, final_output_slot_id) = if let Some(slots) =
                shared_channels.get(&shared_key)
            {
                *slots
            } else {
                let intermediate_slot_id = allocate_slot(&mut next_slot)?;
                let final_output_slot_id = allocate_slot(&mut next_slot)?;
                let ordinal = channels.len();
                channels.push(
                    WriterAuxiliaryChannel::try_new(
                        intermediate_slot_id,
                        format!("auxiliary_channel_{ordinal}"),
                        {
                            let mut transport_type =
                                crate::functions::aggregate_selection(&resolved)
                                    .intermediate_type
                                    .clone();
                            transport_type = transport_type
                                .with_nullable(true)
                                .expect("validated root NULL contract");
                            transport_type
                        },
                    )
                    .map_err(|error| error.to_string())?,
                );
                final_calls.push(WriterFinalAggregateCall {
                    source: source.clone(),
                    intermediate_input_slot_id: intermediate_slot_id,
                    final_output_slot_id,
                });
                shared_channels.insert(shared_key, (intermediate_slot_id, final_output_slot_id));
                (intermediate_slot_id, final_output_slot_id)
            };
            partial_calls.push(WriterPartialAggregateCall {
                input_slot_id: target_input_slot_id(requirement.input().ordinal())?,
                source,
                intermediate_slot_id,
            });
            mappings.push(WriteUnpivotMapping {
                target: target.target,
                input_value_slot_id: final_output_slot_id,
                literals: vec![
                    UnpivotConstant::Int32List(requirement.artifact().input_fields().to_vec()),
                    UnpivotConstant::Scalar(TypedExpr {
                        kind: ExprKind::Literal(LiteralValue::String(
                            requirement.artifact().blob_type().to_string(),
                        )),
                        value_type: novarocks_scalar_types::FunctionValueType::new(
                            DataType::Utf8,
                            false,
                        ),
                    }),
                    UnpivotConstant::Utf8Map(Vec::new()),
                ],
            });
        }
        partial_by_target.insert(
            target.target,
            WriterPartialAggregatePlan {
                calls: partial_calls,
            },
        );
    }

    let schema = WriterMultiplexSchema::try_new(channels).map_err(|error| error.to_string())?;
    let unpivot = WriterUnpivotPlan {
        grouping_input_slot_id: write_relation_column_id(WRITE_RELATION_TARGET_INDEX),
        passthrough_output_slot_id: root_write_result_column_id(ROOT_WRITE_RESULT_TARGET_INDEX),
        value_output_slot_id: root_write_result_column_id(ROOT_WRITE_RESULT_BODY_INDEX),
        literal_output_slot_ids: vec![
            root_write_result_column_id(ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX),
            root_write_result_column_id(
                novarocks_connector_api::connector::write_stack::ROOT_WRITE_RESULT_BLOB_TYPE_INDEX,
            ),
            root_write_result_column_id(ROOT_WRITE_RESULT_PROPERTIES_INDEX),
        ],
        mappings,
        max_output_rows: MAX_UNPIVOT_OUTPUT_ROWS,
        max_output_bytes: STATISTICS_UNPIVOT_BATCH_TARGET_BYTES,
    };
    validate_plan(&schema, &partial_by_target, &final_calls, &unpivot)?;
    Ok(WriterAuxiliaryPlan {
        schema,
        partial_by_target,
        final_plan: WriterFinalAggregatePlan {
            calls: final_calls,
            unpivot: Some(unpivot),
        },
    })
}

fn first_free_internal_slot(targets: &[WriterStatisticsTargetInput<'_>]) -> Result<u32, String> {
    let maximum = targets
        .iter()
        .map(|target| u32::try_from(target.input_schema.fields().len()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "write target column count does not fit u32".to_string())?
        .into_iter()
        .max()
        .unwrap_or(0);
    let first_reserved =
        novarocks_connector_api::connector::write_stack::ROOT_WRITE_RESULT_FIRST_COLUMN_ID;
    if maximum >= first_reserved {
        return Err(
            "write input slot collides with the reserved write relation ranges".to_string(),
        );
    }
    maximum
        .checked_add(1)
        .filter(|slot| *slot < first_reserved)
        .ok_or_else(|| "write aggregate plan has no free internal slot IDs".to_string())
}

fn target_input_slot_id(ordinal: usize) -> Result<u32, String> {
    ordinal
        .checked_add(1)
        .and_then(|slot| u32::try_from(slot).ok())
        .filter(|slot| {
            *slot
                < novarocks_connector_api::connector::write_stack::ROOT_WRITE_RESULT_FIRST_COLUMN_ID
        })
        .ok_or_else(|| "write aggregate target input slot ID overflowed".to_string())
}

fn allocate_slot(next: &mut u32) -> Result<u32, String> {
    let slot = *next;
    if slot >= novarocks_connector_api::connector::write_stack::ROOT_WRITE_RESULT_FIRST_COLUMN_ID {
        return Err("write aggregate plan exhausted internal slot IDs".to_string());
    }
    *next = slot
        .checked_add(1)
        .ok_or_else(|| "write aggregate internal slot ID overflowed".to_string())?;
    Ok(slot)
}

fn validate_plan(
    schema: &WriterMultiplexSchema,
    partial_by_target: &BTreeMap<WriteTargetOrdinal, WriterPartialAggregatePlan>,
    final_calls: &[WriterFinalAggregateCall],
    unpivot: &WriterUnpivotPlan,
) -> Result<(), String> {
    let channels = schema
        .auxiliary_channels()
        .iter()
        .map(|channel| (channel.slot_id(), channel.value_type()))
        .collect::<BTreeMap<_, _>>();
    let partial_slots = partial_by_target
        .values()
        .flat_map(|plan| plan.calls.iter())
        .map(|call| call.intermediate_slot_id)
        .collect::<BTreeSet<_>>();
    if partial_slots.len() != final_calls.len() || partial_slots.len() != channels.len() {
        return Err(
            "write aggregate calls do not exactly cover the typed auxiliary tail".to_string(),
        );
    }
    for call in final_calls {
        let Some(data_type) = channels.get(&call.intermediate_input_slot_id) else {
            return Err("write final aggregate reads an unknown auxiliary slot".to_string());
        };
        let mut transport_type = crate::functions::aggregate_selection(call.source.binding())
            .intermediate_type
            .clone();
        transport_type = transport_type
            .with_nullable(true)
            .expect("validated root NULL contract");
        if **data_type != transport_type {
            return Err(
                "write aggregate intermediate type differs from its typed tail".to_string(),
            );
        }
    }
    let final_slots = final_calls
        .iter()
        .map(|call| call.final_output_slot_id)
        .collect::<BTreeSet<_>>();
    let mapping_slots = unpivot
        .mappings
        .iter()
        .map(|mapping| mapping.input_value_slot_id)
        .collect::<BTreeSet<_>>();
    if final_slots.len() != final_calls.len() || mapping_slots != final_slots {
        return Err(
            "write Unpivot mappings do not reference only final aggregate outputs".to_string(),
        );
    }
    let root = RootWriteResultSchema::new().arrow_schema();
    for mapping in &unpivot.mappings {
        if mapping.literals.len() != unpivot.literal_output_slot_ids.len() {
            return Err("write Unpivot literal arity mismatch".to_string());
        }
        for (literal, output_slot) in mapping
            .literals
            .iter()
            .zip(&unpivot.literal_output_slot_ids)
        {
            let index = RootWriteResultSchema::new()
                .slot_ids()
                .iter()
                .position(|slot| slot == output_slot)
                .ok_or_else(|| "write Unpivot literal output is not a Root slot".to_string())?;
            if literal.data_type() != *root.field(index).data_type() {
                return Err(
                    "write Unpivot literal type differs from its Root output slot".to_string(),
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
