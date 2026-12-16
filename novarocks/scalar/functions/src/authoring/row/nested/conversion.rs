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

//! A structural conversion has a single prepared operation tree. The family
//! chooses the order in which to visit its reachable child columns.
use super::{Binding, Nested, NestedValue, NestedWriter, TemporaryColumn};
use crate::{
    EvaluatedArgument, FunctionBindingRequest, FunctionValueType, KernelFailure,
    PreparedCastRecipe, ScalarCallContract,
    authoring::row::{
        BigInt, Boolean, Decimal128, Double, Integer, Real, RowFailure, RowFunction, RowInputs,
        RowKernelFactory, RowOutput, RowResult, RowWork, SmallInt, Temporal, Text, TinyInt,
    },
    cast::{CastRowResult, map_mode},
    kernel_control::{compile_failure, invalid},
    temporal_cast::CastFailure,
    temporal_value::{ParsedTemporal, cast_precision},
    value_conversion::Conversion,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, KeyRelation, PureCompileControl, ValueKind, ValueLogicalType,
};
use novarocks_value_arrays::hash_eq::{KeyPreparationFailure, PreparedKeyOperations};
use std::{ops::Range, sync::Arc};

/// Implement one exact purpose in the conversion package. The framework
/// supplies the authorized source, target, leaf operations and key checks.
pub trait RecursiveConversion: Send + Sync + 'static {
    const PURPOSE: Conversion;
    fn convert(
        &self,
        plan: &ConversionNode,
        source: NestedValue<'_, '_>,
        target: &mut NestedWriter<'_, '_, Nested>,
        work: &RowWork<'_>,
    ) -> Result<(), RowFailure>;
}

struct Selected<C> {
    body: Arc<C>,
    plan: Arc<ConversionNode>,
}

impl<C: RecursiveConversion> RowFunction for Selected<C> {
    type Inputs = Nested;
    type Output = Nested;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn permits_selected_row_reuse(&self, _: &()) -> bool {
        !self.plan.json_keys
    }
    fn supports_scalar_broadcast(&self, _: &(), _: usize) -> bool {
        !self.plan.json_keys
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        source: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        target: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        self.body.convert(&self.plan, source, target, work)?;
        Ok(RowResult::Value(()))
    }
}
impl RowKernelFactory {
    pub fn recursive_conversion<C: RecursiveConversion>(body: C) -> Self {
        let body = Arc::new(body);
        Self {
            validate_layout: Box::new(|inputs, result, work| {
                use crate::authoring::row::runtime::{Inputs, Output};
                let [crate::FunctionArgumentType::Value(source)] = inputs else {
                    return Err(invalid("expected one conversion input"));
                };
                <Nested as Inputs>::validate(&mut std::iter::once(source), work)?;
                <Nested as Output>::validate_sources(inputs, result, work)
            }),
            prepare: Box::new(move |operations, contract, request, control| {
                if !operations.is_empty() {
                    return Err(invalid("ordinary operation supplied for exact conversion"));
                }
                crate::value_conversion_kernel::prepare_nested(
                    C::PURPOSE,
                    contract,
                    control,
                    |recipe, contract| {
                        let mut work = CompileCheckpoints::try_new(
                            control,
                            CompilePhase::FunctionSpecialization,
                        )
                        .map_err(compile_failure)?;
                        let source = contract
                            .value_argument_types()
                            .next()
                            .ok_or_else(|| invalid("missing conversion source"))?;
                        let plan = ConversionNode::prepare(
                            C::PURPOSE,
                            source.clone(),
                            contract.result_type().clone(),
                            recipe,
                            &mut work,
                        );
                        let plan = Arc::new(work.finish_result(plan, compile_failure)?);
                        RowKernelFactory::new(Selected {
                            body: Arc::clone(&body),
                            plan,
                        })
                        .prepare(contract, request, control)
                    },
                )
            }),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConversionStep {
    Copy,
    Array,
    Map,
    Row,
    Leaf,
}

pub struct ConversionNode {
    step: ConversionStep,
    source: FunctionValueType,
    target: FunctionValueType,
    children: Vec<ConversionNode>,
    cast: Option<PreparedCastRecipe>,
    keys: Option<PreparedKeyOperations>,
    json_keys: bool,
    nullable_key: Option<FunctionValueType>,
    byte_projection: bool,
}

impl ConversionNode {
    fn prepare(
        purpose: Conversion,
        source: FunctionValueType,
        target: FunctionValueType,
        mut cast: Option<PreparedCastRecipe>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        work.step().map_err(compile_failure)?;
        let same = source
            .same_physical_binding_ignoring_root_nullability_observed(&target, || {
                work.step().map_err(compile_failure)
            })?;
        let step = if same {
            ConversionStep::Copy
        } else {
            match (source.value_type().kind(), target.value_type().kind()) {
                (ValueKind::List(_), ValueKind::List(_)) => ConversionStep::Array,
                (ValueKind::Map { .. }, ValueKind::Map { .. }) => ConversionStep::Map,
                (ValueKind::Struct(_), ValueKind::Struct(_)) => ConversionStep::Row,
                _ => ConversionStep::Leaf,
            }
        };
        let mut children = Vec::new();
        let mut keys = None;
        let mut nullable_key = None;
        let mut json_keys = false;
        if matches!(
            step,
            ConversionStep::Array | ConversionStep::Map | ConversionStep::Row
        ) {
            let mut recipes = cast
                .take()
                .map(PreparedCastRecipe::into_nested_children)
                .unwrap_or_default()
                .into_iter();
            let count = target.value_type().child_count();
            if source.value_type().child_count() != count
                || (recipes.len() != 0 && recipes.len() != count)
            {
                return Err(invalid("inconsistent recursive conversion arity"));
            }
            for index in 0..count {
                work.step().map_err(compile_failure)?;
                let child = ConversionNode::prepare(
                    purpose,
                    source
                        .child_at(index)
                        .ok_or_else(|| invalid("missing child source"))?,
                    target
                        .child_at(index)
                        .ok_or_else(|| invalid("missing child target"))?,
                    recipes.next(),
                    work,
                )?;
                json_keys |= child.json_keys;
                children.push(child);
            }
            if step == ConversionStep::Map {
                let key = &children[0];
                let check = purpose == Conversion::ArrayCommon
                    || key.source.value_type() != key.target.value_type();
                if purpose == Conversion::ArrayCommon && key.target.data_type() != &DataType::Null {
                    nullable_key = Some(
                        key.target
                            .with_nullable(true)
                            .map_err(crate::kernel_control::type_failure)?,
                    );
                }
                if check
                    && key.source.data_type() != &DataType::Null
                    && key.target.data_type() != &DataType::Null
                {
                    let prepared = PreparedKeyOperations::prepare_observed(
                        &key.target,
                        KeyRelation::Identical,
                        &mut |units| {
                            for _ in 0..units {
                                work.step().map_err(compile_failure)?;
                            }
                            Ok::<_, KernelFailure>(())
                        },
                    )
                    .map_err(|cause| match cause {
                        KeyPreparationFailure::Caller(error) => error,
                        KeyPreparationFailure::Unsupported(_) => {
                            invalid("invalid converted key declaration")
                        }
                    })?;
                    json_keys |= prepared.has_json_leaves();
                    keys = Some(prepared);
                }
            }
        }
        let byte_projection = step == ConversionStep::Leaf
            && match &cast {
                Some(recipe) => recipe.copies_nested_bytes(),
                None => crate::cast::byte_projection(&source, &target, work)
                    .map_err(crate::value_conversion_kernel::common_preparation_failure)?,
            };
        Ok(Self {
            step,
            source,
            target,
            children,
            cast,
            keys,
            json_keys,
            byte_projection,
            nullable_key,
        })
    }

    pub fn step(&self) -> ConversionStep {
        self.step
    }
    pub fn target(&self) -> Binding<'_> {
        self.target.typed_binding().borrowed()
    }
    pub fn child(&self, index: usize) -> Result<&Self, KernelFailure> {
        self.children
            .get(index)
            .ok_or_else(|| invalid("invalid conversion child"))
    }
    /// Common coercion checks the entire key column for conversion errors
    /// before rejecting a converted NULL. The actual MAP key stays required.
    pub fn temporary_key_target(&self) -> Result<Binding<'_>, KernelFailure> {
        if self.step != ConversionStep::Map {
            return Err(invalid("missing converted map key"));
        }
        Ok(match &self.nullable_key {
            Some(key) => key.typed_binding().borrowed(),
            None => self.child(0)?.target(),
        })
    }
    pub fn checks_keys(&self) -> bool {
        self.keys.is_some()
    }
    pub fn check_keys(
        &self,
        keys: &TemporaryColumn<'_, '_>,
        range: Range<usize>,
    ) -> Result<(), RowFailure> {
        if range.is_empty() {
            return Ok(());
        }
        let Some(prepared) = &self.keys else {
            return Ok(());
        };
        let host = keys
            .work
            .host
            .ok_or_else(|| invalid("converted map keys require an allocation host"))?;
        keys.work.checkpoints.borrow_mut().flush()?;
        let allocator =
            crate::aggregate_host_allocator::HostAggregateAllocator::try_new(Arc::clone(host))?;
        let duplicate = map_mode::duplicate_with_prepared_keys(
            prepared,
            keys.node.column.array,
            range,
            &mut keys.work.checkpoints.borrow_mut(),
            &allocator,
        )
        .map_err(|error| allocator.take_recorded_failure().unwrap_or(error))?;
        if duplicate {
            return Err(RowFailure::Data(map_mode::duplicate_map_key_error(0)));
        }
        Ok(())
    }
    pub fn check_non_null_keys(
        &self,
        keys: &TemporaryColumn<'_, '_>,
        count: usize,
    ) -> Result<(), RowFailure> {
        for index in 0..count {
            if keys.get(index)?.is_null() {
                return Err(RowFailure::Data(map_mode::null_map_key_error(0)));
            }
        }
        Ok(())
    }
}

impl ConversionNode {
    /// Execute a leaf only after the family has established reachability.
    /// Container order, parent NULLs, and root error selection belong to the
    /// family. A byte projection does not invoke a SQL CAST.
    pub fn write_leaf(
        &self,
        source: NestedValue<'_, '_>,
        target: &mut NestedWriter<'_, '_, Nested>,
    ) -> Result<(), RowFailure> {
        let work = source.work;
        work.charge(1)?;
        if self.step == ConversionStep::Copy {
            return target.copy_from(source);
        }
        if self.step != ConversionStep::Leaf {
            return Err(invalid("expected a conversion leaf").into());
        }
        if !self
            .source
            .typed_binding()
            .borrowed()
            .same_physical_binding_ignoring_root_nullability_observed(source.binding(), || {
                work.charge(1)
            })?
            || !self
                .target()
                .same_physical_binding_ignoring_root_nullability_observed(
                    target.binding(),
                    || work.charge(1),
                )?
        {
            return Err(invalid("conversion reached a foreign leaf").into());
        }
        if source.is_null() {
            return target.null();
        }
        if let (Some(from), Some(to)) = (
            self.source.value_type().temporal(),
            self.target.value_type().temporal(),
        ) {
            let value = source
                .read::<Temporal>()?
                .ok_or_else(|| invalid("missing temporal conversion input"))?;
            let converted = if from.is_lossless_widening_to(to) {
                value
            } else {
                cast_precision(ParsedTemporal { ty: from, value }, to)
                    .map_err(|e| RowFailure::data(CastFailure(e)))?
                    .value
            };
            return target.typed::<Temporal>(|out| out.write(converted));
        }
        if self.byte_projection {
            return target.whole(|column, binding, ctx| {
                let writer = column
                    .bytes
                    .as_mut()
                    .ok_or_else(|| invalid("missing byte projection target"))?;
                writer.copy(
                    source.column.byte_source()?,
                    source.column.array,
                    source.position,
                    work,
                )?;
                Ok(column.close(binding, true, ctx)?)
            });
        }
        let cast = self
            .cast
            .as_ref()
            .ok_or_else(|| invalid("missing authorized CAST leaf"))?;
        let input = EvaluatedArgument::Column(source.column.array);
        work.checkpoints.borrow_mut().flush()?;
        let control = work.checkpoints.borrow().control();
        if self.target.logical_type() == ValueLogicalType::Number {
            let charge = work.json_charge()?;
            let mut steps = crate::kernel_input::EvaluationCheckpoints::new(control);
            let mut scoped = crate::json_sql_selected::RowWork::new(&mut steps, &charge);
            let result = cast.nested_number(input, source.position, &mut scoped);
            scoped.work.flush()?;
            let bytes = match result {
                Ok(Some(value)) => value,
                Ok(None) => return target.null(),
                Err(crate::json_sql_selected::RowFailure::Outer(error)) => return Err(error.into()),
                Err(crate::json_sql_selected::RowFailure::Data { reason, message }) => {
                    return Err(work.diagnostic(
                        crate::DataFailureReason::Domain(reason),
                        format_args!("{message}"),
                    ));
                }
            };
            return target.whole(|column, binding, ctx| {
                column
                    .bytes
                    .as_mut()
                    .ok_or_else(|| invalid("missing NUMBER target"))?
                    .bytes(work, |out| Ok(out.append(&bytes)?))?;
                Ok(column.close(binding, true, ctx)?)
            });
        }
        let _charge;
        let _space;
        if matches!(
            self.target.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            _charge = work.json_charge()?;
            _space = _charge.reserve_operation(crate::cast::varchar_row_temporary_extent(
                source.column.array,
                source.position,
            )?)?;
        }
        let invalid_result = || invalid("CAST leaf differs from the selected conversion output");
        match cast.evaluate_row(input, 0, source.position, control)? {
            CastRowResult::Null => target.null(),
            CastRowResult::RowError(error) => Err(RowFailure::Data(error)),
            CastRowResult::Text(value) => target.typed::<Text>(|out| out.append(&value)),
            CastRowResult::Boolean(value) => target.typed::<Boolean>(|out| out.write(value)),
            CastRowResult::Signed(value) => match self.target.data_type() {
                DataType::Int8 => target.typed::<TinyInt>(|out| {
                    out.write(value.try_into().map_err(|_| invalid_result())?)
                }),
                DataType::Int16 => target.typed::<SmallInt>(|out| {
                    out.write(value.try_into().map_err(|_| invalid_result())?)
                }),
                DataType::Int32 => target.typed::<Integer>(|out| {
                    out.write(value.try_into().map_err(|_| invalid_result())?)
                }),
                DataType::Int64 => target.typed::<BigInt>(|out| out.write(value)),
                _ => Err(invalid_result().into()),
            },
            CastRowResult::Float32(value) => target.typed::<Real>(|out| out.write(value)),
            CastRowResult::Float64(value) => target.typed::<Double>(|out| out.write(value)),
            CastRowResult::Decimal128(value) => target.typed::<Decimal128>(|out| out.write(value)),
            _ => Err(invalid_result().into()),
        }
    }
}
