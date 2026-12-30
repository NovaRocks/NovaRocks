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

//! Runtime binding and value obligations of a compiled TableWriter.
//!
//! `TableWriter` is an ordinary unary operator *with output*, not a terminal
//! sink. Every driver opens, owns, appends to, and finishes or aborts
//! its own [`ConnectorBatchWriter`]. Nothing about the writer is shared between
//! drivers, so this node carries no driver count, no writer mutex, and no
//! "last driver finishes" protocol: only an immutable logical recipe plus the
//! attempt-local facts a driver needs to build its own physical context.

use std::num::NonZeroU32;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::DataType;
use novarocks_scalar_types::{BorrowedTypedValueBinding, TypedValueBinding, ValueKind};
use novarocks_value_arrays::{ValueError, ValueFailure, ValueViolation};

use novarocks_connector_api::connector::write_stack::{
    ConnectorPositionShardSource, ConnectorPreparedWriter, ConnectorWriteExecution,
    ConnectorWriterHandle, ConnectorWriterPhysicalContext,
};
use novarocks_connector_api::connector::{ConnectorRequestContext, ConnectorResourceLedger};
use novarocks_connector_types::ConnectorMutationContributionGroupId;
use novarocks_execution_types::descriptor::ExchangeSource;

use crate::exec::fragment::error::{ExecPlanBuildError, ExecPlanInvariant};
use crate::exec::node::table_write_relation::ConnectorCommitFragmentEncoder;
#[cfg(novarocks_dev_controls)]
use crate::exec::node::table_write_relation::{
    AllowTableWriteAggregates, TableWriteAggregateFaultHook,
};

/// The attempt-local facts every driver of one `TableWriter` shares.
///
/// The driver id is deliberately absent: it is the one field that differs per
/// driver, and it is supplied by `OperatorFactory::create` when that driver
/// opens its own writer. These facts are never a commit authority and never a
/// recovery token.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct TableWriterPhysicalContextTemplate {
    execution_query_id: [u8; 16],
    execution_attempt_id: u64,
    task_key: [u8; 16],
    writer_ordinal: u32,
}

impl TableWriterPhysicalContextTemplate {
    pub const fn new(
        execution_query_id: [u8; 16],
        execution_attempt_id: u64,
        task_key: [u8; 16],
        writer_ordinal: u32,
    ) -> Self {
        Self {
            execution_query_id,
            execution_attempt_id,
            task_key,
            writer_ordinal,
        }
    }

    /// Complete this template for the exact driver that is opening a writer.
    pub const fn for_driver(self, driver_id: u32) -> ConnectorWriterPhysicalContext {
        ConnectorWriterPhysicalContext::new(
            self.execution_query_id,
            self.execution_attempt_id,
            self.task_key,
            driver_id,
            self.writer_ordinal,
        )
    }

    pub const fn writer_ordinal(self) -> u32 {
        self.writer_ordinal
    }
}

/// The channel one materialized column is published to.
pub(crate) struct TargetColumn<'a> {
    pub(crate) column: usize,
    pub(crate) name: &'a str,
    /// The output may keep the source's root NULL declaration. Its nested
    /// declarations and physical layout are those of the requirement.
    pub(crate) output: &'a TypedValueBinding,
    /// Original input row of each value, when only some rows were assigned.
    pub(crate) input_rows: Option<&'a [usize]>,
}

/// The facts of one assignment that do not change per batch: its converted
/// source V, required input W, optional storage T, and where W excludes a NULL
/// that V allows.
#[derive(Clone)]
pub(crate) struct BoundAssignment {
    source: TypedValueBinding,
    requirement: TypedValueBinding,
    storage: Option<TypedValueBinding>,
    tightened: Option<Tightening>,
}

impl BoundAssignment {
    /// None means that the declarations do not form a writer assignment, or
    /// that the output layout differs from the requirement.
    pub(crate) fn try_new(
        source: &TypedValueBinding,
        requirement: &TypedValueBinding,
        storage: Option<&TypedValueBinding>,
        output: &TypedValueBinding,
    ) -> Option<Self> {
        let observe = || Ok::<(), std::convert::Infallible>(());
        let Ok(proof) = novarocks_scalar_types::CheckedWriteInputProjection::try_new_observed(
            source.borrowed(),
            requirement.borrowed(),
            storage.map(TypedValueBinding::borrowed),
            observe,
        );
        proof?;
        let Ok(same_layout) = output
            .borrowed()
            .same_physical_binding_ignoring_root_nullability_observed(
                requirement.borrowed(),
                observe,
            );
        same_layout.then(|| Self {
            source: source.clone(),
            requirement: requirement.clone(),
            storage: storage.cloned(),
            tightened: Tightening::between(source.borrowed(), requirement.borrowed()),
        })
    }

    /// Check the assigned rows and construct the output layout using the
    /// original construction owner.
    pub(crate) fn materialize(
        &self,
        array: &ArrayRef,
        target: TargetColumn<'_>,
        context: &mut novarocks_value_arrays::decode::ValueConversionContext,
        owner: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
        work: &mut impl FnMut(usize) -> crate::runtime::task::ExecutionResult<()>,
    ) -> crate::runtime::task::ExecutionResult<ArrayRef> {
        use crate::exec::chunk::ArrayNormalizationStep;
        use crate::runtime::task::ExecutionFailure;
        use novarocks_value_arrays::hydrate::{HydrateOptions, HydratePlan, HydrateProjection};
        let mut observed_work = |units| {
            work(units)?;
            owner
                .observe(
                    target.column,
                    &[],
                    ArrayNormalizationStep::ValueWork { units },
                )
                .map_err(ExecutionFailure::from)
        };
        let original = |failure| match failure {
            ValueFailure::Caller(cause) => cause,
            ValueFailure::Value(cause) => ExecutionFailure::from_domain(cause),
        };
        observed_work(1)?;
        let converted = array.data_type() != target.output.data_type();
        if converted {
            novarocks_value_arrays::carrier::validate_engine_carrier_observed(
                array.data_type(),
                &mut |_| observed_work(1),
            )
            .map_err(original)?;
        }
        self.check_tightened(array, &target, &mut observed_work)?;
        if !converted {
            return Ok(Arc::clone(array));
        }
        let mut growth = |layout| owner.request(layout).map_err(ExecutionFailure::from);
        let mut observe = |event: novarocks_value_arrays::hydrate::HydrateEvent<'_>| {
            novarocks_functions::array_projection::observe_value_hydration(event, &mut |step| {
                owner
                    .observe(target.column, &[], step)
                    .map_err(ExecutionFailure::from)
            })
        };
        let plan = if let Some(storage) = &self.storage {
            // The projection borrows these declarations and says nothing about
            // values, so each real conversion takes its own.
            let proof = novarocks_scalar_types::CheckedWriteInputProjection::try_new_observed(
                self.source.borrowed(),
                self.requirement.borrowed(),
                Some(storage.borrowed()),
                || observed_work(1),
            )?
            .ok_or_else(|| target_value_contract(ValueViolation::Layout))?;
            HydratePlan::plan_assignment_projection_with_storage_observed(
                array,
                &self.requirement,
                proof,
                context,
                &owner.storage_lifetime(),
                &mut growth,
                &mut observed_work,
                &mut observe,
            )
        } else {
            HydratePlan::plan_with_options_and_storage_observed(
                array,
                target.output,
                HydrateOptions {
                    dictionary_value_layout: None,
                    projection: HydrateProjection::FrozenNamesAndNullability,
                },
                context,
                &owner.storage_lifetime(),
                &mut |_, _| false,
                &mut growth,
                &mut observed_work,
                &mut observe,
            )
        }
        .map_err(original)?;
        plan.require_complete()
            .map_err(ExecutionFailure::from_domain)?;
        let output = plan
            .execute_observed(context, &mut growth, &mut observed_work, &mut observe)
            .map_err(original)?;
        let output = if self.storage.is_some() {
            // Hydrate normalizes raw annotations. The exact W layout, rather than
            // a source Field or storage T, authors the published wrapper metadata.
            novarocks_functions::array_projection::rebuild_array_observed::<ExecutionFailure, _>(
                &output,
                target.output.data_type(),
                &mut |step| {
                    owner
                        .observe(target.column, &[], step)
                        .map_err(ExecutionFailure::from)
                },
            )?
        } else {
            output
        };
        if output.data_type() != target.output.data_type() {
            return Err(target_value_contract(ValueViolation::Layout));
        }
        Ok(output)
    }

    /// Reject the first assigned NULL that the source allows and the
    /// requirement does not. Every other required position is already promised
    /// by the source.
    fn check_tightened(
        &self,
        array: &ArrayRef,
        target: &TargetColumn<'_>,
        work: &mut impl FnMut(usize) -> crate::runtime::task::ExecutionResult<()>,
    ) -> crate::runtime::task::ExecutionResult<()> {
        let Some(tightened) = &self.tightened else {
            return Ok(());
        };
        if target
            .input_rows
            .is_some_and(|rows| rows.len() != array.len())
        {
            return Err(target_value_contract(ValueViolation::Bounds));
        }
        if tightened.excluded_by_validity(array, None)? {
            return Ok(());
        }
        let callback = std::cell::RefCell::new(work);
        let observed_work = |units| (callback.borrow_mut())(units);
        // Requiredness names one step per logical binding edge. Map entries and
        // encoding wrappers are handled by the reachability and NULL owners.
        let mut path = [RequirementPathStep::Item; novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH];
        for row in 0..array.len() {
            check_tightened_row(
                array,
                self.requirement.borrowed(),
                tightened,
                row,
                row,
                target,
                &mut path,
                0,
                &observed_work,
            )?;
        }
        Ok(())
    }
}

fn target_value_contract(violation: ValueViolation) -> crate::runtime::task::ExecutionFailure {
    crate::runtime::task::ExecutionFailure::from_domain(ValueError::Invariant(violation))
}

/// A position where the requirement excludes a NULL that the source allows, or
/// that has such positions below it.
#[derive(Clone)]
struct Tightening {
    required: bool,
    /// Logical child ordinals, in declaration order.
    children: Box<[(usize, Tightening)]>,
}

impl Tightening {
    fn between(
        source: BorrowedTypedValueBinding<'_>,
        requirement: BorrowedTypedValueBinding<'_>,
    ) -> Option<Self> {
        if !requirement.value_type().requires_values() {
            return None;
        }
        let required = !requirement.value_type().nullable() && source.value_type().nullable();
        let children = (0..requirement.value_type().child_count())
            .filter_map(|index| {
                let child = Self::between(source.child_at(index)?, requirement.child_at(index)?)?;
                Some((index, child))
            })
            .collect::<Box<[_]>>();
        (required || !children.is_empty()).then_some(Self { required, children })
    }

    /// Prove from NULL counts and bitmaps that no tightened position holds a
    /// NULL. Unreferenced slots count as well, so false only means that the
    /// assigned rows have to be visited in order. `parent` is the validity of
    /// the enclosing struct over the same rows.
    fn excluded_by_validity(
        &self,
        array: &ArrayRef,
        parent: Option<&NullBuffer>,
    ) -> crate::runtime::task::ExecutionResult<bool> {
        let valid = |nulls: Option<&NullBuffer>| {
            nulls.is_none_or(|nulls| {
                nulls.null_count() == 0 || parent.is_some_and(|parent| parent.contains(nulls))
            })
        };
        if self.required
            && !match array.data_type() {
                DataType::Null | DataType::Union(..) => array.is_empty(),
                DataType::Dictionary(..) => {
                    let dictionary = array.as_any_dictionary();
                    valid(dictionary.keys().nulls()) && dictionary.values().null_count() == 0
                }
                _ => valid(array.nulls()),
            }
        {
            return Ok(false);
        }
        let parent = matches!(array.data_type(), DataType::Struct(_))
            .then(|| array.nulls())
            .flatten();
        for (index, child) in &self.children {
            if !child.excluded_by_validity(required_child(array, *index)?, parent)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

fn logical_null(
    array: &ArrayRef,
    binding: BorrowedTypedValueBinding<'_>,
    row: usize,
) -> crate::runtime::task::ExecutionResult<bool> {
    if row >= array.len() {
        return Err(target_value_contract(ValueViolation::Bounds));
    }
    // Null and Union have no validity bitmap. A union takes the NULL of its
    // active branch.
    if let DataType::Union(fields, _) = array.data_type() {
        let union = array
            .as_any()
            .downcast_ref::<arrow::array::UnionArray>()
            .ok_or_else(|| target_value_contract(ValueViolation::Structure))?;
        let id = union.type_id(row);
        let child = fields
            .iter()
            .position(|(candidate, _)| candidate == id)
            .and_then(|index| binding.child_at(index))
            .ok_or_else(|| target_value_contract(ValueViolation::Structure))?;
        return logical_null(union.child(id), child, union.value_offset(row));
    }
    if matches!(array.data_type(), DataType::Dictionary(..)) {
        let layout = novarocks_value_arrays::ByteLayout::from_data_type(binding.data_type())
            .ok_or_else(|| target_value_contract(ValueViolation::Layout))?;
        let source = novarocks_value_arrays::access::ByteSource::parse(array, layout, None)
            .map_err(crate::runtime::task::ExecutionFailure::from_domain)?;
        return source
            .mapped_row(row)
            .map(|row| row.is_none_or(|row| source.values().is_null(row)))
            .map_err(crate::runtime::task::ExecutionFailure::from_domain);
    }
    Ok(*array.data_type() == DataType::Null || array.is_null(row))
}

#[derive(Clone, Copy)]
enum RequirementPathStep<'a> {
    Field(&'a str),
    Item,
    Key,
    Value,
}
struct RequirementPath<'a> {
    root: &'a str,
    steps: &'a [RequirementPathStep<'a>],
}
impl std::fmt::Display for RequirementPath<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.root)?;
        for step in self.steps {
            match step {
                RequirementPathStep::Field(name) => write!(formatter, ".{name}")?,
                RequirementPathStep::Item => formatter.write_str(".item")?,
                RequirementPathStep::Key => formatter.write_str(".key")?,
                RequirementPathStep::Value => formatter.write_str(".value")?,
            }
        }
        Ok(())
    }
}

fn required_child(
    array: &ArrayRef,
    index: usize,
) -> crate::runtime::task::ExecutionResult<&ArrayRef> {
    use arrow::array::{
        FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray, UnionArray,
    };
    let invalid = || target_value_contract(ValueViolation::Structure);
    match array.data_type() {
        DataType::Struct(_) => array
            .as_any()
            .downcast_ref::<StructArray>()
            .and_then(|array| array.columns().get(index))
            .ok_or_else(invalid),
        DataType::List(_) => array
            .as_any()
            .downcast_ref::<ListArray>()
            .map(|array| array.values())
            .filter(|_| index == 0)
            .ok_or_else(invalid),
        DataType::LargeList(_) => array
            .as_any()
            .downcast_ref::<LargeListArray>()
            .map(|array| array.values())
            .filter(|_| index == 0)
            .ok_or_else(invalid),
        DataType::FixedSizeList(..) => array
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .map(|array| array.values())
            .filter(|_| index == 0)
            .ok_or_else(invalid),
        DataType::Map(..) => {
            let array = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(invalid)?;
            match index {
                0 => Ok(array.keys()),
                1 => Ok(array.values()),
                _ => Err(invalid()),
            }
        }
        DataType::Union(fields, _) => {
            let id = fields.iter().nth(index).ok_or_else(invalid)?.0;
            Ok(array
                .as_any()
                .downcast_ref::<UnionArray>()
                .ok_or_else(invalid)?
                .child(id))
        }
        _ => Err(invalid()),
    }
}

fn check_tightened_row<'a>(
    array: &ArrayRef,
    binding: BorrowedTypedValueBinding<'a>,
    tightened: &Tightening,
    row: usize,
    root_row: usize,
    target: &TargetColumn<'_>,
    path: &mut [RequirementPathStep<'a>],
    depth: usize,
    work: &impl Fn(usize) -> crate::runtime::task::ExecutionResult<()>,
) -> crate::runtime::task::ExecutionResult<()> {
    work(1)?;
    if logical_null(array, binding, row)? {
        if tightened.required {
            return Err(crate::runtime::task::ExecutionFailure::from_domain(
                WriterRequiredValue {
                    column: target.column,
                    row: Some(target.input_rows.map_or(root_row, |rows| rows[root_row])),
                    field: novarocks_failure_types::BoundedDetail::truncating_display(
                        RequirementPath {
                            root: target.name,
                            steps: &path[..depth],
                        },
                    ),
                },
            ));
        }
        // A NULL union still has an active branch with its own declaration.
        if !matches!(array.data_type(), DataType::Union(..)) {
            return Ok(());
        }
    }
    if tightened.children.is_empty() {
        return Ok(());
    }
    if depth >= path.len() {
        return Err(target_value_contract(ValueViolation::Depth));
    }
    novarocks_value_arrays::visit_reachable_child_rows_observed(
        array,
        [row],
        &mut |units| work(units),
        &mut |index, rows| {
            let Some((_, tightened)) = tightened
                .children
                .iter()
                .find(|(ordinal, _)| *ordinal == index)
            else {
                return Ok(());
            };
            let child_binding = binding
                .child_at(index)
                .ok_or_else(|| target_value_contract(ValueViolation::Layout))?;
            path[depth] = match binding.value_type().kind() {
                ValueKind::Struct(fields) => RequirementPathStep::Field(
                    fields
                        .get(index)
                        .ok_or_else(|| target_value_contract(ValueViolation::Layout))?
                        .name(),
                ),
                ValueKind::Map { .. } => {
                    if index == 0 {
                        RequirementPathStep::Key
                    } else {
                        RequirementPathStep::Value
                    }
                }
                ValueKind::Union(fields) => RequirementPathStep::Field(
                    fields
                        .get(index)
                        .ok_or_else(|| target_value_contract(ValueViolation::Layout))?
                        .field
                        .name(),
                ),
                _ => RequirementPathStep::Item,
            };
            let child = required_child(array, index)?;
            for child_row in rows {
                check_tightened_row(
                    child,
                    child_binding,
                    tightened,
                    child_row,
                    root_row,
                    target,
                    path,
                    depth + 1,
                    work,
                )?;
            }
            Ok(())
        },
    )
    .map_err(|failure| match failure {
        ValueFailure::Caller(cause) => cause,
        ValueFailure::Value(cause) => crate::runtime::task::ExecutionFailure::from_domain(cause),
    })
}
#[derive(Debug)]
struct WriterRequiredValue {
    column: usize,
    row: Option<usize>,
    field: novarocks_failure_types::BoundedDetail,
}
impl std::fmt::Display for WriterRequiredValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "build table writer projected batch: Invalid argument error: Column '{}' (column={}, row={:?}) is declared as non-nullable but contains null values",
            self.field, self.column, self.row
        )
    }
}
impl std::error::Error for WriterRequiredValue {}
impl novarocks_failure_types::FailureProjection for WriterRequiredValue {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Data,
            crate::runtime::task::ExecutionReason::WriterRequiredValue.reason(),
        )
    }
}

#[cfg(test)]
mod required_value_source_properties {
    use super::*;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    fn assignment_owner(
        required: &novarocks_scalar_types::FunctionValueType,
    ) -> Box<dyn crate::exec::pipeline::operator::InputConstructionOwner> {
        tracked_assignment_owner(required).1
    }

    fn tracked_assignment_owner(
        required: &novarocks_scalar_types::FunctionValueType,
    ) -> (
        Arc<crate::runtime::layout_probe::LayoutProbe>,
        Box<dyn crate::exec::pipeline::operator::InputConstructionOwner>,
    ) {
        use arrow::datatypes::{Field, Schema};
        let tracker =
            crate::runtime::layout_probe::LayoutProbe::new("checked assignment materializer");
        tracker.reject_above(64 * 1024 * 1024);
        let factory=crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),tracker.clone(),
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        ).unwrap();
        let layout = crate::exec::chunk::typed_fixture::layout(
            Arc::new(Schema::new(vec![Field::new(
                "payload",
                required.data_type().clone(),
                required.nullable(),
            )])),
            &[novarocks_local_program::SlotId(1)],
            std::slice::from_ref(required),
        );
        let schema = factory.create_compiled_chunk_schema(&layout).unwrap();
        let owner = factory.begin_typed_construction(&schema).unwrap();
        (tracker, owner)
    }

    fn bound(
        source: &novarocks_scalar_types::FunctionValueType,
        requirement: &novarocks_scalar_types::FunctionValueType,
        storage: Option<&novarocks_scalar_types::FunctionValueType>,
        output: &novarocks_scalar_types::FunctionValueType,
    ) -> BoundAssignment {
        BoundAssignment::try_new(
            source.typed_binding(),
            requirement.typed_binding(),
            storage.map(|ty| ty.typed_binding()),
            output.typed_binding(),
        )
        .expect("related assignment declarations")
    }

    fn payload<'a>(
        output: &'a novarocks_scalar_types::FunctionValueType,
        input_rows: Option<&'a [usize]>,
    ) -> TargetColumn<'a> {
        TargetColumn {
            column: 0,
            name: "payload",
            output: output.typed_binding(),
            input_rows,
        }
    }

    #[test]
    fn checked_assignment_preserves_fixed_bytes_and_rejects_only_unlicensed_conversion() {
        use arrow::array::{BinaryArray, FixedSizeBinaryArray};
        use novarocks_scalar_types::FunctionValueType;
        let source = FunctionValueType::new(DataType::FixedSizeBinary(4), true);
        let input = FunctionValueType::new(DataType::Binary, true);
        let storage = FunctionValueType::new(DataType::FixedSizeBinary(8), true);
        let array: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some([0, 255, 128, 1]), None].into_iter(),
                4,
            )
            .unwrap(),
        );
        let owner = assignment_owner(&input);
        let mut context = novarocks_value_arrays::decode::ValueConversionContext::default();
        let output = bound(&source, &input, Some(&storage), &input)
            .materialize(
                &array,
                payload(&input, None),
                &mut context,
                owner.as_ref(),
                &mut |_| Ok(()),
            )
            .unwrap();
        let bytes = output.as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(bytes.value(0), &[0, 255, 128, 1]);
        assert!(bytes.is_null(1));
        assert_eq!(output.data_type(), input.data_type());
        assert!(
            BoundAssignment::try_new(
                source.typed_binding(),
                input.typed_binding(),
                None,
                input.typed_binding(),
            )
            .is_none()
        );
    }

    #[test]
    fn checked_assignment_uses_strict_w_before_global_nullable_event_output() {
        use arrow::array::{FixedSizeBinaryArray, StructArray};
        use arrow::buffer::NullBuffer;
        use arrow::datatypes::Field;
        use novarocks_scalar_types::FunctionValueType;
        let source = FunctionValueType::new(
            DataType::Struct(vec![Field::new("f", DataType::FixedSizeBinary(4), true)].into()),
            true,
        );
        let input = FunctionValueType::new(
            DataType::Struct(vec![Field::new("f", DataType::Binary, false)].into()),
            true,
        );
        let storage = FunctionValueType::new(
            DataType::Struct(vec![Field::new("f", DataType::FixedSizeBinary(8), false)].into()),
            true,
        );
        let build = |valid| -> ArrayRef {
            Arc::new(
                StructArray::try_new(
                    vec![Field::new("f", DataType::FixedSizeBinary(4), true)].into(),
                    vec![Arc::new(
                        FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                            [None::<[u8; 4]>].into_iter(),
                            4,
                        )
                        .unwrap(),
                    )],
                    Some(NullBuffer::from(vec![valid])),
                )
                .unwrap(),
            )
        };
        let owner = assignment_owner(&input);
        let mut context = novarocks_value_arrays::decode::ValueConversionContext::default();
        let assignment = bound(&source, &input, Some(&storage), &input);
        let failure = assignment
            .materialize(
                &build(true),
                payload(&input, Some(&[23])),
                &mut context,
                owner.as_ref(),
                &mut |_| Ok(()),
            )
            .unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Data);
        assert_eq!(failure.failure_fact().reason().code(), 498);
        assert!(failure.detail().contains("payload.f"), "{failure}");
        assert!(failure.detail().contains("row=Some(23)"), "{failure}");
        let output = assignment
            .materialize(
                &build(false),
                payload(&input, Some(&[23])),
                &mut context,
                owner.as_ref(),
                &mut |_| Ok(()),
            )
            .unwrap();
        let values = output.as_any().downcast_ref::<StructArray>().unwrap();
        assert!(values.is_null(0));
        assert_eq!(values.column(0).null_count(), 0);

        let source = FunctionValueType::new(DataType::FixedSizeBinary(4), true);
        let strict = FunctionValueType::new(DataType::Binary, false);
        let global = FunctionValueType::new(DataType::Binary, true);
        let storage = FunctionValueType::new(DataType::FixedSizeBinary(8), false);
        let null: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size([None::<[u8; 4]>].into_iter(), 4)
                .unwrap(),
        );
        let owner = assignment_owner(&global);
        let failure = bound(&source, &strict, Some(&storage), &global)
            .materialize(
                &null,
                payload(&global, Some(&[23])),
                &mut context,
                owner.as_ref(),
                &mut |_| Ok(()),
            )
            .unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Data);
        assert_eq!(failure.failure_fact().reason().code(), 498);
    }

    #[test]
    fn actual_required_value_failure_keeps_its_column_and_row_without_input_owners() {
        use arrow::array::{ArrayRef, Int32Array};
        use arrow::datatypes::{Field, Schema};
        let field = Arc::new(Field::new("ResourceExhausted", DataType::Int32, false));
        let field_owner = Arc::downgrade(&field);
        let schema = Schema::new(vec![field.clone()]);
        let column: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let column_owner = Arc::downgrade(&column);
        let required = novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false);
        let nullable = novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true);
        let failure = bound(&nullable, &required, None, &required)
            .check_tightened(
                &column,
                &TargetColumn {
                    column: 0,
                    name: field.name(),
                    output: required.typed_binding(),
                    input_rows: None,
                },
                &mut |_| Ok(()),
            )
            .unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Data);
        assert_eq!(failure.failure_fact().reason().code(), 498);
        let crate::runtime::task::ExecutionFailureCause::Domain(source) = failure.cause() else {
            panic!("writer value owner required")
        };
        let source = source.downcast_ref::<WriterRequiredValue>().unwrap();
        assert_eq!(source.column, 0);
        assert_eq!(source.row, Some(1));
        assert!(failure.detail().contains("Column 'ResourceExhausted'"));
        assert!(
            failure
                .detail()
                .contains("is declared as non-nullable but contains null values")
        );
        assert!(failure.detail().contains("column=0"));
        assert!(failure.detail().contains("row=Some(1)"));
        drop(column);
        drop(schema);
        drop(field);
        assert!(column_owner.upgrade().is_none());
        assert!(field_owner.upgrade().is_none());
    }

    fn requiredness(
        array: &ArrayRef,
        required: &novarocks_scalar_types::FunctionValueType,
        input_rows: Option<&[usize]>,
    ) -> crate::runtime::task::ExecutionResult<()> {
        let source =
            novarocks_scalar_types::FunctionValueType::new(array.data_type().clone(), true);
        bound(&source, required, None, required).check_tightened(
            array,
            &TargetColumn {
                column: 2,
                name: "payload",
                output: required.typed_binding(),
                input_rows,
            },
            &mut |_| Ok(()),
        )
    }

    #[test]
    fn nested_required_null_is_data_with_the_first_root_row_and_typed_child_path() {
        use arrow::array::{Int64Array, StructArray};
        use arrow::datatypes::Field;
        let source: ArrayRef = Arc::new(StructArray::new(
            vec![Field::new("child", DataType::Int64, true)].into(),
            vec![Arc::new(Int64Array::from(vec![Some(7), None, None]))],
            None,
        ));
        let required = novarocks_scalar_types::FunctionValueType::new(
            DataType::Struct(vec![Field::new("child", DataType::Int64, false)].into()),
            true,
        );
        let failure = requiredness(&source, &required, Some(&[3, 8, 12])).unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Data);
        assert_eq!(failure.failure_fact().reason().code(), 498);
        let crate::runtime::task::ExecutionFailureCause::Domain(cause) = failure.cause() else {
            panic!("original required-value cause");
        };
        let cause = cause.downcast_ref::<WriterRequiredValue>().unwrap();
        assert_eq!(cause.row, Some(8));
        assert_eq!(cause.column, 2);
        assert_eq!(cause.field.as_str(), "payload.child");
    }

    #[test]
    fn a_null_parent_masks_its_required_child_value() {
        use arrow::array::{Int64Array, StructArray};
        use arrow::buffer::NullBuffer;
        use arrow::datatypes::Field;
        let source: ArrayRef = Arc::new(StructArray::new(
            vec![Field::new("child", DataType::Int64, true)].into(),
            vec![Arc::new(Int64Array::from(vec![None::<i64>]))],
            Some(NullBuffer::from(vec![false])),
        ));
        let required = novarocks_scalar_types::FunctionValueType::new(
            DataType::Struct(vec![Field::new("child", DataType::Int64, false)].into()),
            true,
        );
        requiredness(&source, &required, None).unwrap();
    }

    #[test]
    fn sliced_list_requiredness_ignores_unreferenced_null_elements() {
        use arrow::array::{Int64Array, ListArray};
        use arrow::buffer::{OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::Field;
        let source: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::Int64, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 2, 3])),
            Arc::new(Int64Array::from(vec![None, Some(7), None])),
            None,
        ));
        let required = novarocks_scalar_types::FunctionValueType::new(
            DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
            true,
        );
        requiredness(&source.slice(1, 1), &required, None).unwrap();
        let failure = requiredness(&source, &required, None).unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Data);
        assert!(failure.detail().contains("payload.item"));
        assert!(failure.detail().contains("row=Some(0)"));
    }

    #[test]
    fn sliced_map_requiredness_ignores_unreferenced_null_values() {
        use arrow::array::{Int64Array, MapArray, StructArray};
        use arrow::buffer::{OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::Field;
        let entries = StructArray::new(
            vec![
                Field::new("key", DataType::Int64, false),
                Field::new("value", DataType::Int64, true),
            ]
            .into(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![None, Some(7), None])),
            ],
            None,
        );
        let source: ArrayRef = Arc::new(MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 2, 3])),
            entries,
            None,
            false,
        ));
        let required = novarocks_scalar_types::FunctionValueType::new(
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Int64, false),
                            Field::new("value", DataType::Int64, false),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            true,
        );
        requiredness(&source.slice(1, 1), &required, None).unwrap();
        let failure = requiredness(&source, &required, None).unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Data);
        assert!(failure.detail().contains("payload.value"));
        assert!(failure.detail().contains("row=Some(0)"));
    }

    /// Counts work requests, the only place where a repeated visit of
    /// already guaranteed rows is visible.
    #[test]
    fn only_a_tightened_position_that_may_hold_a_null_visits_rows() {
        use arrow::array::{Int64Array, StructArray};
        use arrow::datatypes::Field;
        use novarocks_scalar_types::FunctionValueType;
        let row_type = |left, right| {
            FunctionValueType::new(
                DataType::Struct(
                    vec![
                        Field::new("left", DataType::Int64, left),
                        Field::new("right", DataType::Int64, right),
                    ]
                    .into(),
                ),
                true,
            )
        };
        let build = |ty: &FunctionValueType, rows: usize| -> ArrayRef {
            let DataType::Struct(fields) = ty.data_type() else {
                unreachable!()
            };
            let children = (0..2)
                .map(|_| {
                    Arc::new(Int64Array::from_iter(
                        (0..rows as i64).map(|value| (value % 2 == 0).then_some(value)),
                    )) as ArrayRef
                })
                .collect();
            Arc::new(StructArray::new(
                fields.clone(),
                children,
                Some(NullBuffer::from_iter((0..rows).map(|row| row % 2 == 0))),
            ))
        };
        let strict = row_type(false, false);
        let half = row_type(false, true);
        // The same declaration, and a new requirement whose only NULLs are
        // below NULL parents.
        for source in [&strict, &half] {
            let owner = assignment_owner(&strict);
            let assignment = bound(source, &strict, None, &strict);
            let work = |rows| {
                let array = build(&strict, rows);
                let mut context = novarocks_value_arrays::decode::ValueConversionContext::default();
                let mut work = 0;
                let output = assignment
                    .materialize(
                        &array,
                        payload(&strict, None),
                        &mut context,
                        owner.as_ref(),
                        &mut |units| {
                            work += units;
                            Ok(())
                        },
                    )
                    .unwrap();
                assert!(Arc::ptr_eq(&output, &array));
                work
            };
            assert_eq!(work(4), work(4096));
        }
    }

    #[test]
    fn a_tightened_sibling_reports_its_own_path_and_first_assigned_row() {
        use arrow::array::{Int64Array, StructArray};
        use arrow::datatypes::Field;
        use novarocks_scalar_types::FunctionValueType;
        let fields: arrow::datatypes::Fields = vec![
            Field::new("kept", DataType::Int64, true),
            Field::new("strict", DataType::Int64, true),
        ]
        .into();
        let array: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![
                Arc::new(Int64Array::from(vec![None, None, None, Some(1)])),
                Arc::new(Int64Array::from(vec![Some(1), None, None, None])),
            ],
            Some(NullBuffer::from(vec![true, false, true, true])),
        ));
        let required = FunctionValueType::new(
            DataType::Struct(
                vec![
                    Field::new("kept", DataType::Int64, true),
                    Field::new("strict", DataType::Int64, false),
                ]
                .into(),
            ),
            true,
        );
        let failure = requiredness(&array, &required, Some(&[4, 5, 9, 11])).unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Data);
        assert!(failure.detail().contains("payload.strict"), "{failure}");
        assert!(failure.detail().contains("row=Some(9)"), "{failure}");
        requiredness(&array.slice(0, 2), &required, Some(&[4, 5])).unwrap();
    }

    #[test]
    fn tightening_uses_the_logical_null_of_dictionaries_and_unions() {
        use arrow::array::{DictionaryArray, Int32Array, Int64Array, StringArray, UnionArray};
        use arrow::buffer::ScalarBuffer;
        use arrow::datatypes::{Field, Int32Type, UnionFields, UnionMode};
        use novarocks_scalar_types::FunctionValueType;
        // Every key is valid, but the second one selects a NULL value.
        let dictionary = |keys: Vec<i32>| -> ArrayRef {
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(keys),
                    Arc::new(StringArray::from(vec![Some("kept"), None])),
                )
                .unwrap(),
            )
        };
        let nullable = FunctionValueType::new(DataType::Utf8, true);
        let required = FunctionValueType::new(DataType::Utf8, false);
        let assignment = bound(&nullable, &required, None, &required);
        let check = |assignment: &BoundAssignment,
                     required: &FunctionValueType,
                     array: &ArrayRef| {
            assignment.check_tightened(array, &payload(required, Some(&[6, 8])), &mut |_| Ok(()))
        };
        check(&assignment, &required, &dictionary(vec![0, 0])).unwrap();
        let failure = check(&assignment, &required, &dictionary(vec![0, 1])).unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Data);
        assert!(failure.detail().contains("row=Some(8)"), "{failure}");

        let fields =
            UnionFields::from_iter([(3, Arc::new(Field::new("n", DataType::Int64, true)))]);
        let union = |values: Vec<Option<i64>>| -> ArrayRef {
            Arc::new(
                UnionArray::try_new(
                    fields.clone(),
                    ScalarBuffer::from(vec![3_i8; values.len()]),
                    None,
                    vec![Arc::new(Int64Array::from(values))],
                )
                .unwrap(),
            )
        };
        let layout = DataType::Union(fields.clone(), UnionMode::Sparse);
        let nullable = FunctionValueType::new(layout.clone(), true);
        let required = FunctionValueType::new(layout, false);
        let assignment = bound(&nullable, &required, None, &required);
        check(&assignment, &required, &union(vec![Some(1), Some(2)])).unwrap();
        let failure = check(&assignment, &required, &union(vec![Some(1), None])).unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Data);
        assert!(failure.detail().contains("row=Some(8)"), "{failure}");
    }

    #[test]
    fn cancellation_stops_unchanged_values_and_the_row_visit_with_its_own_cause() {
        use arrow::array::Int64Array;
        use novarocks_scalar_types::FunctionValueType;
        let cancelled = crate::runtime::task::ExecutionFailure::from(
            novarocks_functions::KernelFailure::Cancelled,
        );
        let nullable = FunctionValueType::new(DataType::Int64, true);
        let required = FunctionValueType::new(DataType::Int64, false);
        let owner = assignment_owner(&required);
        let array: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), None]));
        // The first request precedes any value. Later ones are the row visit,
        // which must stop before it reaches the NULL in the last row.
        for (assignment, output, allowed) in [
            (bound(&nullable, &nullable, None, &nullable), &nullable, 0),
            (bound(&nullable, &required, None, &required), &required, 2),
        ] {
            let mut context = novarocks_value_arrays::decode::ValueConversionContext::default();
            let mut calls = 0;
            let failure = assignment
                .materialize(
                    &array,
                    payload(output, None),
                    &mut context,
                    owner.as_ref(),
                    &mut |_| {
                        calls += 1;
                        if calls > allowed {
                            Err(cancelled.clone())
                        } else {
                            Ok(())
                        }
                    },
                )
                .unwrap_err();
            assert!(failure.same_occurrence(&cancelled), "{failure}");
        }
    }

    #[test]
    fn a_refused_conversion_keeps_the_resource_failure() {
        use arrow::array::FixedSizeBinaryArray;
        use novarocks_scalar_types::FunctionValueType;
        let source = FunctionValueType::new(DataType::FixedSizeBinary(4), true);
        let input = FunctionValueType::new(DataType::Binary, false);
        let storage = FunctionValueType::new(DataType::FixedSizeBinary(4), false);
        let array: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_iter([[0, 255, 128, 1], [1, 2, 3, 4]].into_iter())
                .unwrap(),
        );
        let (tracker, owner) = tracked_assignment_owner(&input);
        tracker.reject_above(tracker.current());
        let mut context = novarocks_value_arrays::decode::ValueConversionContext::default();
        let failure = bound(&source, &input, Some(&storage), &input)
            .materialize(
                &array,
                payload(&input, None),
                &mut context,
                owner.as_ref(),
                &mut |_| Ok(()),
            )
            .unwrap_err();
        assert!(
            matches!(
                failure.cause(),
                crate::runtime::task::ExecutionFailureCause::Construction(
                    crate::exec::pipeline::operator::ConstructionFailure::Memory(_)
                )
            ),
            "{failure}"
        );
    }
}

/// The Worker supplies a fresh ledger for each physical writer. Only the
/// operator sees the binding port. The connector receives the ledger alone.
pub trait WriterResourceView: ConnectorResourceLedger {
    fn bind_memory(
        &self,
        context: &novarocks_memory::MemoryTrackingContext,
    ) -> crate::runtime::task::ExecutionResult<()>;
}

pub type WriterResourceFactory = fn() -> Arc<dyn WriterResourceView>;

/// Connector and attempt capabilities moved out of the transient decoder node.
/// A pure local program never owns any of these values.
pub struct TableWriterRuntimeBinding {
    pub(crate) resource_factory: Option<WriterResourceFactory>,
    pub(crate) write_effects:
        Option<novarocks_connector_api::connector::write_stack::ConnectorWriteEffects>,
    pub(crate) physical_written_bytes: Option<novarocks_connector_api::connector::ConnectorIoBytes>,
    pub(crate) position_shards: Option<Arc<PositionShardWriterSources>>,
    pub(crate) prepared: ConnectorPreparedWriter,
    pub(crate) execution: Arc<dyn ConnectorWriteExecution>,
    pub(crate) physical_template: TableWriterPhysicalContextTemplate,
    pub(crate) request_context: ConnectorRequestContext,
    pub(crate) fragment_encoder: Arc<dyn ConnectorCommitFragmentEncoder>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) aggregate_guard: Arc<dyn TableWriteAggregateFaultHook>,
}

impl TableWriterRuntimeBinding {
    /// One Task's write capability for one compiled writer: the decoded
    /// handle, the query-leased execution of the handle's own catalog, the
    /// attempt-local physical template, the request context and the
    /// commit-fragment encoder.
    pub fn try_new(
        prepared: ConnectorPreparedWriter,
        execution: Arc<dyn ConnectorWriteExecution>,
        physical_template: TableWriterPhysicalContextTemplate,
        request_context: ConnectorRequestContext,
        fragment_encoder: Arc<dyn ConnectorCommitFragmentEncoder>,
    ) -> Result<Self, ExecPlanBuildError> {
        if execution.catalog_handle() != prepared.handle().binding().catalog_handle() {
            return Err(ExecPlanBuildError::new(
                ExecPlanInvariant::Node,
                "table writer catalog handle does not match its query-leased write execution",
            ));
        }
        Ok(Self {
            resource_factory: None,
            write_effects: None,
            physical_written_bytes: None,
            position_shards: None,
            prepared,
            execution,
            physical_template,
            request_context,
            fragment_encoder,
            #[cfg(novarocks_dev_controls)]
            aggregate_guard: Arc::new(AllowTableWriteAggregates),
        })
    }

    pub fn with_physical_written_bytes(
        mut self,
        bytes: novarocks_connector_api::connector::ConnectorIoBytes,
    ) -> Self {
        self.physical_written_bytes = Some(bytes);
        self
    }

    pub fn with_position_shard_sources(
        mut self,
        group: ConnectorMutationContributionGroupId,
        receiver_node: i32,
        mut sources: Vec<(ExchangeSource, NonZeroU32)>,
    ) -> Self {
        sources.sort_unstable_by_key(|(source, _)| source.sender_ordinal());
        self.position_shards = Some(Arc::new(PositionShardWriterSources {
            group,
            receiver_node,
            sources,
        }));
        self
    }

    /// Bind the application-owned, query-scoped aggregate rejection guard.
    #[cfg(novarocks_dev_controls)]
    pub fn with_aggregate_guard(mut self, guard: Arc<dyn TableWriteAggregateFaultHook>) -> Self {
        self.aggregate_guard = guard;
        self
    }

    pub const fn handle(&self) -> &ConnectorWriterHandle {
        self.prepared.handle()
    }

    pub const fn physical_template(&self) -> TableWriterPhysicalContextTemplate {
        self.physical_template
    }
}

#[derive(Debug)]
pub(crate) struct PositionShardWriterSources {
    group: ConnectorMutationContributionGroupId,
    receiver_node: i32,
    sources: Vec<(ExchangeSource, NonZeroU32)>,
}

/// The receiver mints this sideband after matching the exact authenticated
/// source. Cloning a chunk retains the original roster without allocation.
#[derive(Clone, Debug)]
pub(crate) struct PositionShardChunkSource {
    roster: Arc<PositionShardWriterSources>,
    sender_ordinal: usize,
}

impl PartialEq for PositionShardChunkSource {
    fn eq(&self, other: &Self) -> bool {
        self.sender_ordinal == other.sender_ordinal && Arc::ptr_eq(&self.roster, &other.roster)
    }
}

impl PositionShardWriterSources {
    pub(crate) fn matches_receiver(
        &self,
        receiver_node: i32,
        group: ConnectorMutationContributionGroupId,
        expected_senders: usize,
    ) -> bool {
        self.receiver_node == receiver_node
            && self.group == group
            && self.sources.len() == expected_senders
    }

    pub(crate) fn authenticate(
        self: &Arc<Self>,
        source: ExchangeSource,
    ) -> crate::runtime::task::ExecutionResult<PositionShardChunkSource> {
        let sender_ordinal = source.sender_ordinal() as usize;
        if !self
            .sources
            .get(sender_ordinal)
            .is_some_and(|(expected, _)| *expected == source)
        {
            return Err(Self::invalid_source());
        }
        Ok(PositionShardChunkSource {
            roster: Arc::clone(self),
            sender_ordinal,
        })
    }

    pub(crate) fn bind(
        self: &Arc<Self>,
        source: Option<&PositionShardChunkSource>,
    ) -> crate::runtime::task::ExecutionResult<ConnectorPositionShardSource> {
        let &(source, width) = source
            .filter(|source| Arc::ptr_eq(&source.roster, self))
            .and_then(|source| self.sources.get(source.sender_ordinal))
            .ok_or_else(Self::invalid_source)?;
        let key = source.task().task_key();
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&key.high().to_be_bytes());
        bytes[8..].copy_from_slice(&key.low().to_be_bytes());
        Ok(ConnectorPositionShardSource::new(self.group, bytes, width))
    }

    fn invalid_source() -> crate::runtime::task::ExecutionFailure {
        crate::exec::fragment::error::program_binding_failure(
            crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
            "Position shard author is absent from the admitted exchange roster",
        )
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod runtime_projection_tests {

    use crate::exec::chunk::Chunk;
    use crate::exec::pipeline::operator::ConstructionFailure;
    use crate::runtime::runtime_state::RuntimeErrorState;
    use crate::runtime::task::ExecutionFailure;
    use arrow::array::{Array, ArrayRef, BooleanArray, LargeBinaryArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    use std::sync::Arc;

    #[test]
    fn typed_writer_projection_keeps_nominal_input_through_freeze_and_last_output_exit() {
        let tracker = crate::runtime::layout_probe::LayoutProbe::new(
            "typed compiled writer projection output",
        );
        let errors = Arc::new(RuntimeErrorState::default());
        let factory=crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),tracker.clone(),errors.clone(),
        ).unwrap();
        let ty = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            false,
            ValueLogicalType::Json,
        )
        .unwrap();
        let connector_schema = Arc::new(Schema::new(vec![Field::new(
            "document",
            DataType::LargeBinary,
            false,
        )]));
        let (frozen, projection, input_layout) =
            crate::exec::operators::table_writer::tests::compiled_projection(
                ty.clone(),
                connector_schema,
                errors.clone(),
            );
        let mut runtime = projection.create();

        runtime.prepare(Some(&factory)).unwrap();
        let source_schema = factory.create_compiled_chunk_schema(&input_layout).unwrap();
        assert!(source_schema.is_typed());
        assert_eq!(source_schema.slots()[0].typed_binding(), ty.typed_binding());
        let owner = factory.begin_typed_construction(&source_schema).unwrap();
        owner
            .request(std::alloc::Layout::array::<ArrayRef>(1).unwrap())
            .unwrap();
        let input = Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
            source_schema.clone(),
            vec![Arc::new(LargeBinaryArray::from(vec![
                b"\x02\x80\x01\x00".as_slice(),
                b"\x02\x60\x01\x00".as_slice(),
            ])) as ArrayRef],
            2,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        )
        .unwrap();
        drop(owner);
        let output = runtime.project(&input).unwrap();
        assert_eq!(
            output.chunk_schema().slots()[0].typed_binding(),
            ty.typed_binding()
        );
        assert!(
            output.chunk_schema().slots()[0]
                .field()
                .metadata()
                .as_arc()
                .is_none()
        );
        assert_eq!(
            output.columns()[0]
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(1),
            b"\x02\x60\x01\x00"
        );
        let weak = Arc::downgrade(&factory);
        let output = output.into_batch_projection();
        drop((
            runtime,
            projection,
            frozen,
            input_layout,
            source_schema,
            input,
            factory,
            errors,
            ty,
        ));
        assert!(weak.upgrade().is_none());
        assert!(tracker.current() > 0);
        assert_eq!(output.record_batch().num_rows(), 2);
        drop(output);
        assert_eq!(tracker.current(), 0);
    }

    #[test]
    fn static_writer_projection_binds_its_exact_fragment_stop_owner() {
        // A real compiled slot root observes RuntimeKernelControl/Frame entry
        // checkpoints. The retired SLEEP(0) arena was only a cancellation
        // stimulus; no new pure SLEEP owner is claimed here.
        let first = Arc::new(RuntimeErrorState::default());
        let sibling = Arc::new(RuntimeErrorState::default());
        let ty = FunctionValueType::new(DataType::Boolean, false);
        let connector_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Boolean,
            false,
        )]));
        let (_frozen, projection, input_layout) =
            crate::exec::operators::table_writer::tests::compiled_projection(
                ty.clone(),
                connector_schema.clone(),
                first.clone(),
            );
        let (_sibling_frozen, sibling_projection, _) =
            crate::exec::operators::table_writer::tests::compiled_projection(
                ty.clone(),
                connector_schema,
                sibling,
            );
        let tracker =
            crate::runtime::layout_probe::LayoutProbe::new("writer projection runtime fixture");
        let factory=crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),tracker.clone(),Arc::new(RuntimeErrorState::default()),
        ).unwrap();
        let mut projection = projection.create();
        let mut sibling_projection = sibling_projection.create();

        projection.prepare(Some(&factory)).unwrap();
        sibling_projection.prepare(Some(&factory)).unwrap();
        let batch = arrow::record_batch::RecordBatch::try_new(
            input_layout.schema().clone(),
            vec![Arc::new(BooleanArray::from(vec![true])) as ArrayRef],
        )
        .unwrap();
        let chunk = crate::exec::chunk::typed_fixture::chunk(batch, input_layout.slots(), &[ty]);
        assert!(projection.project(&chunk).is_ok());
        let cancelled = ExecutionFailure::from(novarocks_functions::KernelFailure::Cancelled);
        first.set_error(cancelled.clone());
        let actual = projection.project(&chunk).unwrap_err();
        assert_eq!(actual, cancelled);
        assert!(actual.same_occurrence(&cancelled));
        assert!(sibling_projection.project(&chunk).is_ok());
        // RuntimeBoundArena refusal to re-freeze protected only the removed
        // arena wrapper. It is not a compiled-program contract or this test's
        // fragment-stop/source property.
    }
}
