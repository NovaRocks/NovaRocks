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

//! Exact selected computation for the hidden value-domain conversions.
//! Shared-buffer metadata reconstruction and Arrow copy remain opaque library
//! work bracketed by the original control. No allocation grant is claimed.

use super::value_conversion_temporal as temporal;
use crate::temporal_output::extent;
use crate::{PreparedScalarKernel, ScalarKernelInstance};
#[path = "temporal_assignment.rs"]
pub(crate) mod temporal_assignment;

use super::value_conversion::{Conversion, operator_decimal_float_types};
use crate::{
    EvaluatedArgument, FunctionArgumentType, FunctionBindingSelection, KernelEvaluationControl,
    KernelFailure, ScalarCallContract, ScalarCallInput, SelectedValues, Selection,
    cast::{TrinoFloatWidth, decimal_overflow_error, trino_decimal_to_float_bits},
    kernel_control::{compile_failure, internal, invalid},
    kernel_input::{EvaluationCheckpoints, validate_argument_observed, validate_type_observed},
    largeint::{LARGEINT_BYTE_WIDTH, i128_to_be_bytes},
    selected_copy::{self, CopyError},
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, FixedSizeBinaryArray, FixedSizeListArray,
    LargeListArray, ListArray, MapArray, PrimitiveArray, StructArray, UInt64Array,
    builder::{FixedSizeBinaryBuilder, PrimitiveBuilder},
    new_empty_array,
    types::*,
};
use arrow_buffer::i256;
use arrow_schema::DataType;
use arrow_select::take::{TakeOptions, take};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, ExpressionEffectContext,
    PureCompileControl, arrow_data_types_exact_observed,
};
use num_traits::ToPrimitive;
use std::{ops::Range, sync::Arc};

#[derive(Clone, Copy, Debug)]
enum Signed {
    I8,
    I16,
    I32,
    I64,
}
impl Signed {
    fn from_type(ty: &DataType) -> Result<Self, KernelFailure> {
        match ty {
            DataType::Int8 => Ok(Self::I8),
            DataType::Int16 => Ok(Self::I16),
            DataType::Int32 => Ok(Self::I32),
            DataType::Int64 => Ok(Self::I64),
            _ => Err(invalid("conversion has a foreign frozen signed carrier")),
        }
    }
}
#[derive(Clone, Copy, Debug)]
enum Operation {
    SameShape,
    SignedLargeInt(Signed),
    NumericLargeInt(NumericLargeIntSource),
    LargeIntSigned(Signed),
    LargeIntDecimal(super::value_conversion::DecimalRecipe),
    LargeIntF32,
    LargeIntF64,
    LargeIntText,
    Utf8LargeInt,
    NullLift,
    ArrayCommon,
    Temporal(temporal::PreparedTemporalCast),
    TemporalWriteAssignment,
    OperatorDecimalFloat {
        precision_limit: u128,
        scale: u8,
        width: TrinoFloatWidth,
    },
}
#[derive(Clone, Copy, Debug)]
enum NumericLargeIntSource {
    Decimal128(i8),
    Decimal256(i8),
    Float32,
    Float64,
    Boolean,
}
#[derive(Clone, Copy, Debug)]
enum SameShapeKind {
    Keep,
    List,
    LargeList,
    FixedList,
    Struct,
    Map,
}
#[derive(Debug)]
struct SameShapeNode {
    kind: SameShapeKind,
    children: Range<usize>,
}

/// Algorithms and changed paths belong to the same canonical selected owner.
/// Shared selection backing remains owned by the immutable scalar contract.
#[derive(Debug)]
pub(super) struct ConversionRecipe {
    selected: Arc<FunctionBindingSelection>,
    context: ExpressionEffectContext,
    policy: DecimalOverflowPolicy,
    operation: Operation,
    // The inline root is counted by size_of::<Self>(); all actually created
    // recursive recipe/projection heap is counted by the original CAST author.
    array_common: Option<crate::PreparedCastRecipe>,
    nodes: Vec<SameShapeNode>,
    edges: Vec<usize>,
    retained: usize,
}
#[derive(Debug)]
struct PreparedConversion {
    contract: Arc<ScalarCallContract>,
    recipe: Arc<ConversionRecipe>,
    // Actual immutable recipe inline/graph backing, excluding the canonical
    // selected-contract backing and Arc allocation header. Formal host Account,
    // allocation grant and final-free integration remains a separate obligation.
    _recipe_retained_bytes: usize,
}
impl PreparedConversion {
    fn uses_host_allocator(&self) -> bool {
        self.contract.result_type().data_type() == &arrow_schema::DataType::Utf8View
            || self.recipe.uses_hosted_array_conversion()
    }
}

impl PreparedScalarKernel for PreparedConversion {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }
    fn invocation_resource_profile(&self) -> Option<crate::ScalarInvocationResourceProfile> {
        self.recipe.operator_decimal_float_resource_profile()
    }
    fn instance_retained_upper_bound(&self) -> usize {
        // Shared immutable preparation backing belongs to its preparation owner,
        // as for ScalarKernelInstanceHandle. This is the boxed instance handle,
        // not a MEM charge, allocation authorization or recipe backing invoice.
        if self.uses_host_allocator() {
            std::mem::size_of::<ScopedConversionInstance>()
        } else {
            std::mem::size_of::<ConversionInstance>()
        }
    }
    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        self.create_instance_with_allocator(None)
    }

    fn create_instance_with_allocator(
        &self,
        host: Option<Arc<dyn crate::AggregateStateAllocator>>,
    ) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        if self.uses_host_allocator() {
            Ok(Box::new(ScopedConversionInstance {
                recipe: Arc::clone(&self.recipe),
                host,
            }))
        } else {
            Ok(Box::new(ConversionInstance {
                recipe: Arc::clone(&self.recipe),
            }))
        }
    }
}

pub(crate) struct ConversionInstance {
    recipe: Arc<ConversionRecipe>,
}
impl ScalarKernelInstance for ConversionInstance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        self.recipe.evaluate(input, None, control)
    }
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

struct ScopedConversionInstance {
    recipe: Arc<ConversionRecipe>,
    host: Option<Arc<dyn crate::AggregateStateAllocator>>,
}
impl ScalarKernelInstance for ScopedConversionInstance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        self.recipe.evaluate(input, self.host.as_ref(), control)
    }
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

pub(crate) fn prepare(
    contract: Arc<ScalarCallContract>,
    control: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
    let recipe = ConversionRecipe::try_new(&contract, control)?;
    finish_recipe(contract, recipe)
}

/// The selected relation is checked by the authored binder. Only the four
/// structural or strict protocols may enter this preparation path.
impl crate::authoring::BatchScalarFactory for Conversion {
    fn prepare(
        &self,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        let recipe = ConversionRecipe::prepare_relation(&contract, control, || {
            if !matches!(
                self,
                Self::OpaqueBinary
                    | Self::NullLift
                    | Self::ArrayCommon
                    | Self::TemporalWriteAssignment
            ) || crate::authoring::ExactPattern::Conversion(*self)
                .identity()
                .map_err(|_| invalid("invalid conversion pattern"))?
                != contract.selected().overload
            {
                return Err(invalid("expected the selected structural conversion"));
            }
            Ok(*self)
        })?;
        finish_recipe(contract, recipe)
    }
}

fn finish_recipe(
    contract: Arc<ScalarCallContract>,
    recipe: ConversionRecipe,
) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
    let recipe_retained_bytes = recipe.retained_bytes();
    // Recipe data is immutable and shared. No instance compiles it again
    // or acquires a runtime capability; preparation retains no control.
    let prepared: Arc<dyn PreparedScalarKernel> = Arc::new(PreparedConversion {
        contract,
        recipe: Arc::new(recipe),
        _recipe_retained_bytes: recipe_retained_bytes,
    });
    Ok(prepared)
}

impl ConversionRecipe {
    pub(super) fn try_new(
        contract: &ScalarCallContract,
        control: &dyn PureCompileControl,
    ) -> Result<Self, KernelFailure> {
        Self::prepare_relation(contract, control, || {
            crate::value_conversion::legacy_conversion(contract.selected().overload.as_str())
                .ok_or_else(|| invalid("conversion has an unknown canonical overload"))
        })
    }

    fn prepare_relation(
        contract: &ScalarCallContract,
        control: &dyn PureCompileControl,
        selected_relation: impl FnOnce() -> Result<Conversion, KernelFailure>,
    ) -> Result<Self, KernelFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let outcome = (|| {
            let [FunctionArgumentType::Value(source)] = contract.selected().argument_types.as_ref()
            else {
                return Err(invalid("conversion requires one canonical value source"));
            };
            let target = contract.result_type();
            validate_type_observed(source, &mut work)?;
            validate_type_observed(target, &mut work)?;
            let operation = match selected_relation()? {
                Conversion::OpaqueBinary => Operation::SameShape,
                Conversion::SignedLargeInt => {
                    Operation::SignedLargeInt(Signed::from_type(source.data_type())?)
                }
                Conversion::Decimal128LargeInt | Conversion::Decimal256LargeInt => {
                    match source.data_type() {
                        DataType::Decimal128(_, scale) => {
                            Operation::NumericLargeInt(NumericLargeIntSource::Decimal128(*scale))
                        }
                        DataType::Decimal256(_, scale) => {
                            Operation::NumericLargeInt(NumericLargeIntSource::Decimal256(*scale))
                        }
                        _ => return Err(invalid("conversion has a foreign frozen Decimal source")),
                    }
                }
                Conversion::Float32LargeInt => {
                    Operation::NumericLargeInt(NumericLargeIntSource::Float32)
                }
                Conversion::Float64LargeInt => {
                    Operation::NumericLargeInt(NumericLargeIntSource::Float64)
                }
                Conversion::BooleanLargeInt => {
                    Operation::NumericLargeInt(NumericLargeIntSource::Boolean)
                }
                Conversion::LargeIntSigned => {
                    Operation::LargeIntSigned(Signed::from_type(target.data_type())?)
                }
                Conversion::LargeIntDecimal => Operation::LargeIntDecimal(
                    super::value_conversion::DecimalRecipe::try_new(target.data_type())
                        .ok_or_else(|| invalid("conversion has a foreign frozen Decimal target"))?,
                ),
                Conversion::LargeIntFloat => match target.data_type() {
                    DataType::Float32 => Operation::LargeIntF32,
                    DataType::Float64 => Operation::LargeIntF64,
                    _ => return Err(invalid("conversion has a foreign frozen float target")),
                },
                Conversion::LargeIntText => Operation::LargeIntText,
                Conversion::TextLargeInt => Operation::Utf8LargeInt,
                Conversion::NullLift => Operation::NullLift,
                Conversion::TemporalWriteAssignment => Operation::TemporalWriteAssignment,
                Conversion::OperatorDecimalFloat => {
                    let (precision, scale, width) = operator_decimal_float_types(source, target)
                        .ok_or_else(|| {
                            invalid("Operator decimal conversion has foreign carriers")
                        })?;
                    Operation::OperatorDecimalFloat {
                        precision_limit: 10_u128.pow(u32::from(precision)),
                        scale,
                        width,
                    }
                }
                Conversion::ArrayCommon => {
                    // Pure identity and NULL-promise widening reuse the original
                    // metadata reconstruction author, including UNKNOWN children.
                    // Root UNKNOWN identity remains the constructor's capability.
                    if source.data_type() != &DataType::Null
                        && source
                            .same_physical_binding_ignoring_nullability_observed(target, || {
                                work.step().map_err(compile_failure)
                            })?
                    {
                        Operation::SameShape
                    } else {
                        Operation::ArrayCommon
                    }
                }
                op if op.temporal_mode().is_some() => {
                    Operation::Temporal(temporal::PreparedTemporalCast::new(contract, source)?)
                }
                _ => return Err(invalid("conversion has an unknown canonical overload")),
            };
            work.step().map_err(compile_failure)?;
            let mut recipe = Self {
                selected: Arc::clone(contract.call().selected_owner()),
                context: contract.context(),
                policy: contract.decimal_overflow_policy(),
                operation,
                array_common: None,
                nodes: Vec::new(),
                edges: Vec::new(),
                retained: 0,
            };
            if matches!(operation, Operation::SameShape) {
                recipe.prepare_json(source.data_type(), target.data_type(), &mut work)?;
            }
            if matches!(operation, Operation::ArrayCommon) {
                work.flush().map_err(compile_failure)?;
                let common = crate::PreparedCastRecipe::prepare_array_common_coercion(
                    source, target, control,
                )
                .map_err(common_preparation_failure)?;
                work.flush().map_err(compile_failure)?;
                recipe.array_common = Some(common);
            }
            recipe.retained = std::mem::size_of::<Self>()
                .checked_add(
                    recipe
                        .nodes
                        .capacity()
                        .checked_mul(std::mem::size_of::<SameShapeNode>())
                        .ok_or(KernelFailure::ResourceExhausted)?,
                )
                .and_then(|bytes| {
                    bytes.checked_add(
                        recipe
                            .edges
                            .capacity()
                            .checked_mul(std::mem::size_of::<usize>())?,
                    )
                })
                .filter(|bytes| *bytes <= isize::MAX as usize)
                .ok_or(KernelFailure::ResourceExhausted)?;
            if let Some(common) = &recipe.array_common {
                let heap =
                    common.retained_heap_bytes_observed(|| work.step().map_err(compile_failure))?;
                recipe.retained = recipe
                    .retained
                    .checked_add(heap)
                    .filter(|bytes| *bytes <= isize::MAX as usize)
                    .ok_or(KernelFailure::ResourceExhausted)?;
            }
            Ok(recipe)
        })();
        work.finish_result(outcome, compile_failure)
    }
    pub(super) fn retained_bytes(&self) -> usize {
        self.retained
    }

    pub(super) fn operator_decimal_float_resource_profile(
        &self,
    ) -> Option<crate::ScalarInvocationResourceProfile> {
        use crate::scalar_resources::PrimitiveBuilderOutput;
        let Operation::OperatorDecimalFloat { width, .. } = self.operation else {
            return None;
        };
        let output = match width {
            TrinoFloatWidth::F32 => PrimitiveBuilderOutput::Real,
            TrinoFloatWidth::F64 => PrimitiveBuilderOutput::Double,
        };
        Some(crate::ScalarInvocationResourceProfile::primitive_builder(
            output, false,
        ))
    }
    fn prepare_json(
        &mut self,
        source: &DataType,
        target: &DataType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<usize, KernelFailure> {
        let same = arrow_data_types_exact_observed::<KernelFailure>(source, target, || {
            work.step().map_err(compile_failure)
        })?;
        let (kind, count) = if same {
            (SameShapeKind::Keep, 0)
        } else {
            match (source, target) {
                (DataType::List(_), DataType::List(_)) => (SameShapeKind::List, 1),
                (DataType::LargeList(_), DataType::LargeList(_)) => (SameShapeKind::LargeList, 1),
                (DataType::FixedSizeList(_, a), DataType::FixedSizeList(_, b)) if a == b => {
                    (SameShapeKind::FixedList, 1)
                }
                (DataType::Struct(a), DataType::Struct(b)) if a.len() == b.len() => {
                    (SameShapeKind::Struct, a.len())
                }
                (DataType::Map(_, a), DataType::Map(_, b)) if a == b => (SameShapeKind::Map, 1),
                _ => {
                    return Err(invalid(
                        "same-shape opaque conversion changed an unsupported structure",
                    ));
                }
            }
        };
        let node = self.nodes.len();
        let first = self.edges.len();
        let end = first
            .checked_add(count)
            .ok_or(KernelFailure::ResourceExhausted)?;
        let next = node
            .checked_add(1)
            .ok_or(KernelFailure::ResourceExhausted)?;
        extent(end, std::mem::size_of::<usize>())?;
        extent(next, std::mem::size_of::<SameShapeNode>())?;
        if next > self.nodes.capacity() {
            work.flush().map_err(compile_failure)?;
            let reserved = self
                .nodes
                .try_reserve(1)
                .map_err(|_| KernelFailure::ResourceExhausted);
            reserved?;
            work.flush().map_err(compile_failure)?;
        }
        if end > self.edges.capacity() {
            work.flush().map_err(compile_failure)?;
            let reserved = self
                .edges
                .try_reserve(count)
                .map_err(|_| KernelFailure::ResourceExhausted);
            reserved?;
            work.flush().map_err(compile_failure)?;
        }
        self.nodes.push(SameShapeNode {
            kind,
            children: first..end,
        });
        work.step().map_err(compile_failure)?;
        for _ in 0..count {
            self.edges.push(0);
            work.step().map_err(compile_failure)?;
        }
        for ordinal in 0..count {
            let child = self.prepare_json(
                child_type(source, ordinal)?,
                child_type(target, ordinal)?,
                work,
            )?;
            self.edges[first + ordinal] = child;
            work.step().map_err(compile_failure)?;
        }
        Ok(node)
    }
    pub(super) fn uses_hosted_array_conversion(&self) -> bool {
        self.array_common
            .as_ref()
            .is_some_and(crate::PreparedCastRecipe::uses_hosted_value_conversion)
    }

    pub(super) fn evaluate<'a>(
        &self,
        input: ScalarCallInput<'_, 'a>,
        host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        let same = Arc::ptr_eq(&self.selected, input.contract().call().selected_owner())
            && self.context == input.contract().context()
            && self.policy == input.contract().decimal_overflow_policy();
        work.step()?;
        if !same {
            work.finish()?;
            return Err(invalid(
                "conversion input belongs to a different canonical contract",
            ));
        }
        let [FunctionArgumentType::Value(source)] = self.selected.argument_types.as_ref() else {
            work.finish()?;
            return Err(invalid("conversion lost its canonical value source"));
        };
        let [argument] = input.arguments() else {
            work.finish()?;
            return Err(invalid("conversion requires one evaluated argument"));
        };
        // This shared owner flushes its own ordinary exits and returns callback
        // refusal directly; never add a tail callback after its error.
        work.flush()?;
        validate_argument_observed(*argument, input.selection(), source, control)?;
        if matches!(self.operation, Operation::ArrayCommon) {
            let result = (|| {
                let recipe = self.array_common.as_ref().ok_or_else(|| {
                    internal("ARRAY common conversion lost its prepared strict recipe")
                })?;
                let inherited = match argument {
                    EvaluatedArgument::SelectedColumn(values) => values.errors(),
                    _ => &[],
                };
                // The original eager/strict host has already excluded source
                // errors. Retain this exact slice identity, even when empty.
                if !inherited.is_empty() {
                    return Err(invalid(
                        "ARRAY common conversion received an unresolved source journal",
                    ));
                }
                work.flush()?;
                let output = recipe.evaluate_selected_scoped(
                    *argument,
                    input.selection(),
                    inherited,
                    control,
                    host,
                )?;
                work.flush()?;
                Ok(output)
            })();
            // All originating Outer failures stop here with no new footer.
            // Row Data remains the recipe's original successful journal value.
            return work.finish_result(result);
        }
        let outcome = (|| {
            let target = input.contract().result_type();
            let selection = input.selection();
            // Class heads are required even for empty/strict-NULL domains.
            check_classes(argument.array().as_ref(), &mut work)?;
            if matches!(self.operation, Operation::NullLift) && !selection.is_empty() {
                return Err(invalid(
                    "strict NULL lift received a nonempty active call domain",
                ));
            }
            let mut errors = Vec::new();
            let output = if selection.is_empty() {
                work.flush()?;
                let output = new_empty_array(target.data_type());
                work.flush()?;
                output
            } else {
                match self.operation {
                    Operation::SameShape => {
                        // Canonical classes are checked before opaque Arrow take,
                        // including unchanged encoded siblings and NULL parents.
                        let compact = compact(*argument, selection, &mut work)?;
                        self.rebind(0, &compact, target.data_type(), &mut work)?
                    }
                    Operation::SignedLargeInt(width) => {
                        signed_largeint(width, *argument, selection, &mut work)?
                    }
                    Operation::NumericLargeInt(source) => numeric_largeint(
                        source,
                        self.policy,
                        *argument,
                        selection,
                        &mut errors,
                        &mut work,
                    )?,
                    Operation::LargeIntSigned(width) => {
                        largeint_signed(width, *argument, selection, &mut work)?
                    }
                    Operation::LargeIntDecimal(recipe) => largeint_decimal(
                        recipe,
                        self.policy,
                        *argument,
                        selection,
                        &mut errors,
                        &mut work,
                    )?,
                    Operation::LargeIntF32 => {
                        largeint_float::<Float32Type>(*argument, selection, &mut work, |value| {
                            value as f32
                        })?
                    }
                    Operation::LargeIntF64 => {
                        largeint_float::<Float64Type>(*argument, selection, &mut work, |value| {
                            value as f64
                        })?
                    }
                    Operation::LargeIntText => largeint_text(*argument, selection, &mut work)?,
                    Operation::Utf8LargeInt => utf8_largeint(*argument, selection, &mut work)?,
                    Operation::Temporal(recipe) => recipe.evaluate(
                        *argument,
                        selection,
                        source.nullable(),
                        &mut errors,
                        &mut work,
                        host,
                    )?,
                    Operation::TemporalWriteAssignment => {
                        let compact = compact(*argument, selection, &mut work)?;
                        temporal_assignment::convert(
                            &compact,
                            source,
                            target,
                            &mut errors,
                            &mut work,
                        )?
                    }
                    Operation::NullLift => {
                        return Err(internal("NULL lift active domain was not excluded"));
                    }
                    Operation::ArrayCommon => {
                        return Err(internal(
                            "ARRAY common conversion bypassed its prepared selected port",
                        ));
                    }
                    Operation::OperatorDecimalFloat {
                        precision_limit,
                        scale,
                        width,
                    } => {
                        let source = argument
                            .array()
                            .as_any()
                            .downcast_ref::<Decimal128Array>()
                            .ok_or_else(|| {
                                internal("Operator decimal source cannot be downcast")
                            })?;
                        let bits = |coefficient: i128| {
                            if coefficient.unsigned_abs() >= precision_limit {
                                return Err(internal(
                                    "Operator decimal coefficient exceeds its declared precision",
                                ));
                            }
                            Ok(trino_decimal_to_float_bits(coefficient, scale, width))
                        };
                        match width {
                            TrinoFloatWidth::F32 => build_decimal_float::<Float32Type>(
                                *argument,
                                source,
                                selection,
                                &mut work,
                                |value| bits(value).map(|value| f32::from_bits(value as u32)),
                            )?,
                            TrinoFloatWidth::F64 => build_decimal_float::<Float64Type>(
                                *argument,
                                source,
                                selection,
                                &mut work,
                                |value| bits(value).map(f64::from_bits),
                            )?,
                        }
                    }
                }
            };
            SelectedValues::try_new_observed::<KernelFailure>(
                selection,
                target.data_type(),
                output,
                errors.into_boxed_slice(),
                || work.step(),
            )
        })();
        finish_evaluation(outcome, work)
    }
    fn rebind(
        &self,
        node: usize,
        array: &ArrayRef,
        target: &DataType,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let node = self
            .nodes
            .get(node)
            .ok_or_else(|| internal("same-shape recipe node is missing"))?;
        let child = |ordinal| {
            self.edges
                .get(node.children.start + ordinal)
                .copied()
                .ok_or_else(|| internal("same-shape recipe child is missing"))
        };
        let output: ArrayRef = match (node.kind, target) {
            (SameShapeKind::Keep, _) => super::value_conversion::share_same_structure_keep(array),
            (SameShapeKind::List, DataType::List(field)) => {
                let source: &ListArray = downcast(array)?;
                let values = self.rebind(child(0)?, source.values(), field.data_type(), work)?;
                work.flush()?;
                let output = ListArray::try_new(
                    Arc::clone(field),
                    source.offsets().clone(),
                    values,
                    source.nulls().cloned(),
                )
                .map_err(|_| internal("same-shape opaque list reconstruction failed"));
                work.flush()?;
                Arc::new(output?)
            }
            (SameShapeKind::LargeList, DataType::LargeList(field)) => {
                let source: &LargeListArray = downcast(array)?;
                let values = self.rebind(child(0)?, source.values(), field.data_type(), work)?;
                work.flush()?;
                let output = LargeListArray::try_new(
                    Arc::clone(field),
                    source.offsets().clone(),
                    values,
                    source.nulls().cloned(),
                )
                .map_err(|_| internal("same-shape opaque large-list reconstruction failed"));
                work.flush()?;
                Arc::new(output?)
            }
            (SameShapeKind::FixedList, DataType::FixedSizeList(field, width)) => {
                let source: &FixedSizeListArray = downcast(array)?;
                let values = self.rebind(child(0)?, source.values(), field.data_type(), work)?;
                work.flush()?;
                let output = FixedSizeListArray::try_new_with_length(
                    Arc::clone(field),
                    *width,
                    values,
                    source.nulls().cloned(),
                    source.len(),
                )
                .map_err(|_| internal("same-shape opaque fixed-list reconstruction failed"));
                work.flush()?;
                Arc::new(output?)
            }
            (SameShapeKind::Struct, DataType::Struct(fields)) => {
                let source: &StructArray = downcast(array)?;
                let mut columns = Vec::with_capacity(fields.len());
                for (ordinal, field) in fields.iter().enumerate() {
                    columns.push(self.rebind(
                        child(ordinal)?,
                        source.column(ordinal),
                        field.data_type(),
                        work,
                    )?);
                    work.step()?;
                }
                work.flush()?;
                let output = StructArray::try_new_with_length(
                    fields.clone(),
                    columns,
                    source.nulls().cloned(),
                    source.len(),
                )
                .map_err(|_| internal("same-shape opaque struct reconstruction failed"));
                work.flush()?;
                Arc::new(output?)
            }
            (SameShapeKind::Map, DataType::Map(field, sorted)) => {
                let source: &MapArray = downcast(array)?;
                // Map entries are concrete StructArray; only its immutable
                // shallow handles are copied before the changed-path walk.
                work.flush()?;
                let entries = Arc::new(source.entries().clone()) as ArrayRef;
                work.flush()?;
                let entries = self.rebind(child(0)?, &entries, field.data_type(), work)?;
                let entries: &StructArray = downcast(&entries)?;
                work.flush()?;
                let output = MapArray::try_new(
                    Arc::clone(field),
                    source.offsets().clone(),
                    entries.clone(),
                    source.nulls().cloned(),
                    *sorted,
                )
                .map_err(|_| internal("same-shape opaque map reconstruction failed"));
                work.flush()?;
                Arc::new(output?)
            }
            _ => {
                return Err(internal(
                    "same-shape recipe target differs from its frozen structure",
                ));
            }
        };
        work.step()?;
        Ok(output)
    }
}
fn primary<T>(result: &Result<T, KernelFailure>) -> bool {
    result.as_ref().is_err_and(KernelFailure::is_interruption)
}
fn finish_evaluation<'a>(
    result: Result<SelectedValues<'a>, KernelFailure>,
    work: EvaluationCheckpoints<'_>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    // Direct extent/reservation failures are primary even without a callback
    // latch. Do not replace them with a new tail control refusal.
    if primary(&result) {
        return result;
    }
    work.finish()?;
    result
}
fn child_type(ty: &DataType, ordinal: usize) -> Result<&DataType, KernelFailure> {
    match ty {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _)
            if ordinal == 0 =>
        {
            Ok(field.data_type())
        }
        DataType::Struct(fields) => fields
            .get(ordinal)
            .map(|field| field.data_type())
            .ok_or_else(|| invalid("same-shape opaque child type is missing")),
        _ => Err(invalid("same-shape opaque container type is missing")),
    }
}
fn downcast<T: 'static>(array: &ArrayRef) -> Result<&T, KernelFailure> {
    array
        .as_any()
        .downcast_ref()
        .ok_or_else(|| internal("conversion carrier has a foreign array implementation"))
}
fn compact(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    if matches!(argument, EvaluatedArgument::SelectedColumn(_))
        || matches!(argument, EvaluatedArgument::Column(_)) && selection.is_all()
    {
        work.step()?;
        return Ok(Arc::clone(argument.array()));
    }
    extent(selection.len(), std::mem::size_of::<Option<u64>>())?;
    let mut indices = Vec::with_capacity(selection.len());
    for (ordinal, row) in selection.iter().enumerate() {
        indices.push(Some(
            u64::try_from(argument.value_row(ordinal, row))
                .map_err(|_| KernelFailure::ResourceExhausted)?,
        ));
        work.step()?;
    }
    work.flush()?;
    selected_copy::preflight_take(argument.array().as_ref(), &indices, |boundary| {
        if boundary { work.flush() } else { work.step() }
    })
    .map_err(CopyError::into_kernel)?;
    work.flush()?;
    let indices = UInt64Array::from_iter(indices);
    work.flush()?;
    let result = take(
        argument.array().as_ref(),
        &indices,
        Some(TakeOptions { check_bounds: true }),
    )
    .map_err(|_| internal("conversion selected Arrow copy failed"));
    work.flush()?;
    result
}

fn large_source<'a>(
    argument: EvaluatedArgument<'a>,
) -> Result<&'a FixedSizeBinaryArray, KernelFailure> {
    let source: &FixedSizeBinaryArray = downcast(argument.array())?;
    if source.value_length() != 16 {
        return Err(internal("conversion LargeInt has a foreign fixed width"));
    }
    Ok(source)
}
fn large_value(source: &FixedSizeBinaryArray, row: usize) -> Result<i128, KernelFailure> {
    let bytes = source
        .value(row)
        .try_into()
        .map_err(|_| internal("conversion LargeInt value has a foreign fixed width"))?;
    Ok(i128::from_be_bytes(bytes))
}
fn signed_largeint(
    width: Signed,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    extent(selection.len(), 16)?;
    macro_rules! run {
        ($ty:ty) => {{
            let source: &PrimitiveArray<$ty> = downcast(argument.array())?;
            let mut output = FixedSizeBinaryBuilder::with_capacity(selection.len(), 16);
            for (ordinal, row) in selection.iter().enumerate() {
                let row = argument.value_row(ordinal, row);
                if source.is_null(row) {
                    output.append_null();
                } else {
                    output
                        .append_value(i128::from(source.value(row)).to_be_bytes())
                        .map_err(|_| {
                            internal("conversion LargeInt append violated its fixed width")
                        })?;
                }
                work.step()?;
            }
            Ok(Arc::new(output.finish()) as ArrayRef)
        }};
    }
    match width {
        Signed::I8 => run!(Int8Type),
        Signed::I16 => run!(Int16Type),
        Signed::I32 => run!(Int32Type),
        Signed::I64 => run!(Int64Type),
    }
}
fn numeric_largeint(
    source: NumericLargeIntSource,
    policy: DecimalOverflowPolicy,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    errors: &mut Vec<crate::RowDataError>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let report_decimal_overflow = matches!(
        source,
        NumericLargeIntSource::Decimal128(_) | NumericLargeIntSource::Decimal256(_)
    ) && policy == DecimalOverflowPolicy::ReportError;
    macro_rules! convert {
        ($value:expr) => {
            convert_numeric_largeint(
                argument,
                selection,
                report_decimal_overflow,
                errors,
                work,
                $value,
            )
        };
    }
    // Only decimal conversions consult the frozen SQL decimal overflow policy.
    match source {
        NumericLargeIntSource::Decimal128(scale) => {
            convert!(|array: &arrow_array::Decimal128Array, row, work| {
                decimal_largeint(i256::from_i128(array.value(row)), scale, work)
            })
        }
        NumericLargeIntSource::Decimal256(scale) => {
            convert!(|array: &arrow_array::Decimal256Array, row, work| {
                decimal_largeint(array.value(row), scale, work)
            })
        }
        NumericLargeIntSource::Float32 => {
            convert!(|array: &arrow_array::Float32Array, row, _| Ok(array.value(row).to_i128()))
        }
        NumericLargeIntSource::Float64 => {
            convert!(|array: &arrow_array::Float64Array, row, _| Ok(array.value(row).to_i128()))
        }
        NumericLargeIntSource::Boolean => {
            convert!(|array: &BooleanArray, row, _| Ok(Some(i128::from(array.value(row)))))
        }
    }
}

fn decimal_largeint(
    value: i256,
    scale: i8,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<i128>, KernelFailure> {
    crate::value_conversion::decimal_to_largeint(value, scale, || work.step())
}

fn convert_numeric_largeint<A: Array + 'static>(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    report_decimal_overflow: bool,
    errors: &mut Vec<crate::RowDataError>,
    work: &mut EvaluationCheckpoints<'_>,
    value: impl Fn(&A, usize, &mut EvaluationCheckpoints<'_>) -> Result<Option<i128>, KernelFailure>,
) -> Result<ArrayRef, KernelFailure> {
    let source: &A = downcast(argument.array())?;
    extent(selection.len(), LARGEINT_BYTE_WIDTH as usize)?;
    work.flush()?;
    let mut output = FixedSizeBinaryBuilder::with_capacity(selection.len(), LARGEINT_BYTE_WIDTH);
    work.flush()?;
    for (ordinal, logical_row) in selection.iter().enumerate() {
        let row = argument.value_row(ordinal, logical_row);
        work.step()?;
        if source.is_null(row) {
            output.append_null();
            continue;
        }
        if let Some(value) = value(source, row, work)? {
            output
                .append_value(i128_to_be_bytes(value))
                .map_err(|_| internal("conversion LargeInt append violated its fixed width"))?;
        } else {
            output.append_null();
            if report_decimal_overflow {
                errors.push(decimal_overflow_error(ordinal, work)?);
                work.flush()?;
            }
        }
    }
    work.flush()?;
    let output = Arc::new(output.finish()) as ArrayRef;
    work.flush()?;
    Ok(output)
}

fn largeint_decimal(
    recipe: super::value_conversion::DecimalRecipe,
    policy: DecimalOverflowPolicy,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    errors: &mut Vec<crate::RowDataError>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let source = large_source(argument)?;
    extent(
        selection.len(),
        if recipe.is_decimal128() { 16 } else { 32 },
    )?;
    macro_rules! convert {
        ($ty:ty, $extract:expr) => {{
            work.flush()?;
            let mut output = PrimitiveBuilder::<$ty>::with_capacity(selection.len())
                .with_precision_and_scale(recipe.precision(), recipe.scale())
                .map_err(|_| invalid("conversion Decimal output differs from its frozen parameters"))?;
            work.flush()?;
            for (ordinal, logical_row) in selection.iter().enumerate() {
                let row = argument.value_row(ordinal, logical_row);
                work.step()?;
                if source.is_null(row) {
                    output.append_null();
                    continue;
                }
                let value = recipe.convert(large_value(source, row)?);
                if let Some(value) = value {
                    output.append_value(($extract)(value)?);
                } else {
                    output.append_null();
                    if policy == DecimalOverflowPolicy::ReportError {
                        work.flush()?;
                        errors.push(crate::RowDataError::new(ordinal,
                            "Expr evaluate meet error: The numeric type cast involving decimal overflows"));
                        work.flush()?;
                    }
                }
                work.step()?;
            }
            work.flush()?;
            let output = Arc::new(output.finish()) as ArrayRef;
            work.flush()?;
            Ok(output)
        }};
    }
    if recipe.is_decimal128() {
        convert!(Decimal128Type, |value: arrow_buffer::i256| value
            .to_i128()
            .ok_or_else(|| internal(
                "conversion Decimal128 coefficient escaped its precision"
            )))
    } else {
        convert!(Decimal256Type, Ok::<_, KernelFailure>)
    }
}

fn utf8_largeint(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let source = crate::builtin::string_measure::SelectedStrings::bind(argument.array())?;
    extent(selection.len(), 16)?;
    work.flush()?;
    let mut output = FixedSizeBinaryBuilder::with_capacity(selection.len(), 16);
    work.flush()?;
    for (ordinal, row) in selection.iter().enumerate() {
        let row = argument.value_row(ordinal, row);
        work.step()?;
        let value = if source.is_null(row) {
            None
        } else {
            work.flush()?;
            let value = crate::largeint_text::parse_utf8(source.value(row));
            work.flush()?;
            value
        };
        if let Some(value) = value {
            output
                .append_value(value.to_be_bytes())
                .map_err(|_| internal("conversion LargeInt append violated its fixed width"))?;
        } else {
            output.append_null();
        }
        work.step()?;
    }
    work.flush()?;
    let output = Arc::new(output.finish()) as ArrayRef;
    work.flush()?;
    Ok(output)
}

fn largeint_text(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let source = large_source(argument)?;
    // Offset slots follow the exact selected rows. Text bytes are counted from
    // the ONE formatted result below, without a conservative per-row type cap.
    extent(
        selection
            .len()
            .checked_add(1)
            .ok_or(KernelFailure::ResourceExhausted)?,
        4,
    )?;
    let mut bytes = 0usize;
    work.flush()?;
    let mut output = arrow_array::builder::StringBuilder::new();
    work.flush()?;
    for (ordinal, row) in selection.iter().enumerate() {
        let row = argument.value_row(ordinal, row);
        work.step()?;
        if source.is_null(row) {
            output.append_null();
        } else {
            work.flush()?;
            let text = crate::largeint_text::value_text(source, row)
                .map_err(KernelFailure::from_domain)?;
            work.flush()?;
            bytes = bytes
                .checked_add(text.len())
                .ok_or(KernelFailure::ResourceExhausted)?;
            i32::try_from(bytes).map_err(|_| KernelFailure::ResourceExhausted)?;
            output.append_value(text);
        }
        work.step()?;
    }
    work.flush()?;
    let result = Arc::new(output.finish()) as ArrayRef;
    work.flush()?;
    Ok(result)
}

fn largeint_signed(
    width: Signed,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let source = large_source(argument)?;
    macro_rules! run {
        ($ty:ty,$native:ty) => {{
            extent(selection.len(), std::mem::size_of::<$native>())?;
            let mut output = PrimitiveBuilder::<$ty>::with_capacity(selection.len());
            for (ordinal, row) in selection.iter().enumerate() {
                let row = argument.value_row(ordinal, row);
                if source.is_null(row) {
                    output.append_null();
                } else {
                    output.append_option(<$native>::try_from(large_value(source, row)?).ok());
                }
                work.step()?;
            }
            Ok(Arc::new(output.finish()) as ArrayRef)
        }};
    }
    match width {
        Signed::I8 => run!(Int8Type, i8),
        Signed::I16 => run!(Int16Type, i16),
        Signed::I32 => run!(Int32Type, i32),
        Signed::I64 => run!(Int64Type, i64),
    }
}
fn largeint_float<T: ArrowPrimitiveType>(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    work: &mut EvaluationCheckpoints<'_>,
    cast: impl Fn(i128) -> T::Native,
) -> Result<ArrayRef, KernelFailure> {
    let source = large_source(argument)?;
    extent(selection.len(), std::mem::size_of::<T::Native>())?;
    let mut output = PrimitiveBuilder::<T>::with_capacity(selection.len());
    for (ordinal, row) in selection.iter().enumerate() {
        let row = argument.value_row(ordinal, row);
        if source.is_null(row) {
            output.append_null();
        } else {
            output.append_value(cast(large_value(source, row)?));
        }
        work.step()?;
    }
    Ok(Arc::new(output.finish()))
}

/// Opaque Arrow take may downcast every touched child. Check canonical concrete
/// classes without reading row payloads, including unchanged encoded siblings.
fn check_classes(
    array: &dyn Array,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    macro_rules! leaf {
        ($ty:ty) => {
            if !array.as_any().is::<$ty>() {
                return Err(internal(
                    "conversion carrier has a foreign array implementation",
                ));
            }
        };
    }
    macro_rules! primitive {
        ($ty:ty) => {
            leaf!(PrimitiveArray<$ty>)
        };
    }
    macro_rules! dictionary {
        ($ty:ty) => {{
            let array = array
                .as_any()
                .downcast_ref::<arrow_array::DictionaryArray<$ty>>()
                .ok_or_else(|| {
                    internal("conversion dictionary has a foreign array implementation")
                })?;
            check_classes(array.values().as_ref(), work)?;
        }};
    }
    macro_rules! run {
        ($ty:ty) => {{
            let array = array
                .as_any()
                .downcast_ref::<arrow_array::RunArray<$ty>>()
                .ok_or_else(|| internal("conversion run array has a foreign implementation"))?;
            check_classes(array.values().as_ref(), work)?;
        }};
    }
    match array.data_type() {
        DataType::Null => leaf!(arrow_array::NullArray),
        DataType::Boolean => leaf!(arrow_array::BooleanArray),
        DataType::Int8 => primitive!(Int8Type),
        DataType::Int16 => primitive!(Int16Type),
        DataType::Int32 => primitive!(Int32Type),
        DataType::Int64 => primitive!(Int64Type),
        DataType::UInt8 => primitive!(UInt8Type),
        DataType::UInt16 => primitive!(UInt16Type),
        DataType::UInt32 => primitive!(UInt32Type),
        DataType::UInt64 => primitive!(UInt64Type),
        DataType::Float16 => primitive!(Float16Type),
        DataType::Float32 => primitive!(Float32Type),
        DataType::Float64 => primitive!(Float64Type),
        DataType::Date32 => primitive!(Date32Type),
        DataType::Date64 => primitive!(Date64Type),
        DataType::Timestamp(unit, _) => match unit {
            arrow_schema::TimeUnit::Second => primitive!(TimestampSecondType),
            arrow_schema::TimeUnit::Millisecond => primitive!(TimestampMillisecondType),
            arrow_schema::TimeUnit::Microsecond => primitive!(TimestampMicrosecondType),
            arrow_schema::TimeUnit::Nanosecond => primitive!(TimestampNanosecondType),
        },
        DataType::Time32(arrow_schema::TimeUnit::Second) => primitive!(Time32SecondType),
        DataType::Time32(arrow_schema::TimeUnit::Millisecond) => primitive!(Time32MillisecondType),
        DataType::Time64(arrow_schema::TimeUnit::Microsecond) => primitive!(Time64MicrosecondType),
        DataType::Time64(arrow_schema::TimeUnit::Nanosecond) => primitive!(Time64NanosecondType),
        DataType::Duration(unit) => match unit {
            arrow_schema::TimeUnit::Second => primitive!(DurationSecondType),
            arrow_schema::TimeUnit::Millisecond => primitive!(DurationMillisecondType),
            arrow_schema::TimeUnit::Microsecond => primitive!(DurationMicrosecondType),
            arrow_schema::TimeUnit::Nanosecond => primitive!(DurationNanosecondType),
        },
        DataType::Interval(unit) => match unit {
            arrow_schema::IntervalUnit::YearMonth => primitive!(IntervalYearMonthType),
            arrow_schema::IntervalUnit::DayTime => primitive!(IntervalDayTimeType),
            arrow_schema::IntervalUnit::MonthDayNano => primitive!(IntervalMonthDayNanoType),
        },
        DataType::Decimal32(_, _) => primitive!(Decimal32Type),
        DataType::Decimal64(_, _) => primitive!(Decimal64Type),
        DataType::Decimal128(_, _) => primitive!(Decimal128Type),
        DataType::Decimal256(_, _) => primitive!(Decimal256Type),
        DataType::Utf8 => leaf!(arrow_array::StringArray),
        DataType::LargeUtf8 => leaf!(arrow_array::LargeStringArray),
        DataType::Binary => leaf!(arrow_array::BinaryArray),
        DataType::LargeBinary => leaf!(arrow_array::LargeBinaryArray),
        DataType::Utf8View => leaf!(arrow_array::StringViewArray),
        DataType::BinaryView => leaf!(arrow_array::BinaryViewArray),
        DataType::FixedSizeBinary(_) => leaf!(FixedSizeBinaryArray),
        DataType::List(_) => {
            let array = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| internal("conversion list has a foreign implementation"))?;
            check_classes(array.values().as_ref(), work)?;
        }
        DataType::LargeList(_) => {
            let array = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| internal("conversion large list has a foreign implementation"))?;
            check_classes(array.values().as_ref(), work)?;
        }
        DataType::FixedSizeList(_, _) => {
            let array = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| internal("conversion fixed list has a foreign implementation"))?;
            check_classes(array.values().as_ref(), work)?;
        }
        DataType::ListView(_) => {
            let array = array
                .as_any()
                .downcast_ref::<arrow_array::ListViewArray>()
                .ok_or_else(|| internal("conversion list view has a foreign implementation"))?;
            check_classes(array.values().as_ref(), work)?;
        }
        DataType::LargeListView(_) => {
            let array = array
                .as_any()
                .downcast_ref::<arrow_array::LargeListViewArray>()
                .ok_or_else(|| {
                    internal("conversion large list view has a foreign implementation")
                })?;
            check_classes(array.values().as_ref(), work)?;
        }
        DataType::Struct(_) => {
            let array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| internal("conversion struct has a foreign implementation"))?;
            for child in array.columns() {
                check_classes(child.as_ref(), work)?;
            }
        }
        DataType::Map(_, _) => {
            let array = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| internal("conversion map has a foreign implementation"))?;
            check_classes(array.entries(), work)?;
        }
        DataType::Union(fields, _) => {
            let array = array
                .as_any()
                .downcast_ref::<arrow_array::UnionArray>()
                .ok_or_else(|| internal("conversion union has a foreign implementation"))?;
            for (id, _) in fields.iter() {
                check_classes(array.child(id).as_ref(), work)?;
            }
        }
        DataType::Dictionary(key, _) => match key.as_ref() {
            DataType::Int8 => dictionary!(Int8Type),
            DataType::Int16 => dictionary!(Int16Type),
            DataType::Int32 => dictionary!(Int32Type),
            DataType::Int64 => dictionary!(Int64Type),
            DataType::UInt8 => dictionary!(UInt8Type),
            DataType::UInt16 => dictionary!(UInt16Type),
            DataType::UInt32 => dictionary!(UInt32Type),
            DataType::UInt64 => dictionary!(UInt64Type),
            _ => return Err(internal("conversion dictionary has a foreign key type")),
        },
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => run!(Int16Type),
            DataType::Int32 => run!(Int32Type),
            DataType::Int64 => run!(Int64Type),
            _ => return Err(internal("conversion run array has a foreign index type")),
        },
        _ => return Err(invalid("conversion has an invalid Arrow carrier")),
    }
    work.step()?;
    Ok(())
}

#[cfg(test)]
mod tests;

/// Preserve the actual preparation author's stable Unsupported/Invariant fact
/// and source chain. Existing Kernel/control failures stay exactly original.
#[derive(Debug)]
struct CommonPreparationFailure(crate::CastPrepareError);
impl std::fmt::Display for CommonPreparationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for CommonPreparationFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}
impl novarocks_failure_types::FailureProjection for CommonPreparationFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureProjection::failure_fact(&self.0)
    }
}
impl novarocks_failure_types::OuterFailureProjection for CommonPreparationFailure {}
fn build_decimal_float<T: ArrowPrimitiveType>(
    argument: EvaluatedArgument<'_>,
    source: &Decimal128Array,
    selection: Selection<'_>,
    work: &mut EvaluationCheckpoints<'_>,
    convert: impl Fn(i128) -> Result<T::Native, KernelFailure>,
) -> Result<ArrayRef, KernelFailure> {
    selection
        .len()
        .checked_mul(std::mem::size_of::<T::Native>())
        .filter(|bytes| *bytes <= isize::MAX as usize)
        .ok_or(KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let mut output = PrimitiveBuilder::<T>::with_capacity(selection.len());
    for (ordinal, row) in selection.iter().enumerate() {
        work.step()?;
        let row = argument.value_row(ordinal, row);
        if source.is_null(row) {
            output.append_null();
        } else {
            output.append_value(convert(source.value(row))?);
        }
    }
    work.flush()?;
    Ok(Arc::new(output.finish()))
}

fn common_preparation_failure(cause: crate::CastPrepareError) -> KernelFailure {
    match cause {
        crate::CastPrepareError::Control(source) => compile_failure(source),
        crate::CastPrepareError::Kernel(source) => source,
        other => KernelFailure::from_domain(CommonPreparationFailure(other)),
    }
}
