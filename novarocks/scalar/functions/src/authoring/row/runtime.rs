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

use std::{alloc::Layout, cell::RefCell, fmt, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BooleanArray, PrimitiveArray,
    builder::{BooleanBuilder, PrimitiveBuilder},
    types::ArrowPrimitiveType,
};
use arrow_buffer::alloc::ALIGNMENT;
use arrow_schema::DataType;
use novarocks_scalar_types::{
    ArgumentControl, CompileCheckpoints, CompilePhase, FunctionInstanceState,
    FunctionIntrinsicRowError, FunctionNullBehavior, PureCompileControl, ValueLogicalType,
};
use novarocks_value_arrays::decode::PreparedTemporalArray;

use crate::{
    AggregateStateAllocator, EvaluatedArgument, EvaluationCheckpoints, FunctionBindingRequest,
    FunctionValueType, KernelEvaluationControl, KernelFailure, PreparedScalarKernel, RowDataError,
    ScalarCallContract, ScalarCallInput, ScalarInvocationResourceProfile, ScalarKernelInstance,
    SelectedValues,
    builtin::temporal_output::TemporalOutputBuilder,
    kernel_control::{compile_failure, internal, invalid},
    scalar_resources::PrimitiveBuilderOutput,
    temporal_cast::Type as TemporalCastType,
};

use super::{
    Boolean, Primitive, RowFailure, RowFunction, RowInputs, RowOutput, RowResult, RowWork, Temporal,
};

pub(super) type Arguments<'batch, 'types> =
    dyn Iterator<Item = (EvaluatedArgument<'batch>, &'types FunctionValueType)> + 'types;

pub trait Inputs: RowInputs + Sized {
    type Bound<'batch>;

    fn validate<'a>(
        types: &mut dyn Iterator<Item = &'a FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure>;

    fn bind<'batch, 'types>(
        args: &mut Arguments<'batch, 'types>,
    ) -> Result<Self::Bound<'batch>, KernelFailure>;

    fn read<'batch, 'row, 'control: 'row>(
        bound: &Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure>;
}

pub trait Output: RowOutput + Sized {
    type Buffer;

    fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure>;

    fn start(
        ty: &FunctionValueType,
        rows: usize,
        host: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Self::Buffer, KernelFailure>;

    fn null(output: &mut Self::Buffer, work: &RowWork<'_>) -> Result<(), KernelFailure>;

    fn write_row<'control>(
        output: &mut Self::Buffer,
        ordinal: usize,
        work: &RowWork<'control>,
        run: impl RowCall<Self>,
    ) -> Result<Option<RowDataError>, KernelFailure>;

    fn finish(output: Self::Buffer, work: &RowWork<'_>) -> Result<ArrayRef, KernelFailure>;

    fn profile(_ty: &FunctionValueType) -> Option<ScalarInvocationResourceProfile> {
        None
    }
}

pub trait RowCall<O: RowOutput> {
    fn invoke<'row, 'control: 'row>(
        self,
        work: &'row RowWork<'control>,
        writer: &mut O::Writer<'row, 'control>,
    ) -> Result<RowResult<O::Value>, RowFailure>;
}

struct InvokeRow<'invocation, 'batch, F: RowFunction> {
    body: &'invocation F,
    state: &'invocation F::State,
    bound: &'invocation <F::Inputs as Inputs>::Bound<'batch>,
    ordinal: usize,
    row: usize,
}

impl<F: RowFunction> RowCall<F::Output> for InvokeRow<'_, '_, F> {
    fn invoke<'row, 'control: 'row>(
        self,
        work: &'row RowWork<'control>,
        writer: &mut <F::Output as RowOutput>::Writer<'row, 'control>,
    ) -> Result<RowResult<<F::Output as RowOutput>::Value>, RowFailure> {
        let values = F::Inputs::read(self.bound, self.ordinal, self.row, work)?;
        self.body.evaluate(self.state, values, writer, work)
    }
}

pub(super) fn validate_input<'a>(
    types: &mut dyn Iterator<Item = &'a FunctionValueType>,
    work: &mut CompileCheckpoints<'_>,
    accepts: impl FnOnce(&FunctionValueType) -> bool,
) -> Result<(), KernelFailure> {
    work.step().map_err(compile_failure)?;
    match types.next() {
        Some(ty) if accepts(ty) => Ok(()),
        _ => Err(invalid("row input differs from its selected value type")),
    }
}

pub(super) fn next_argument<'batch, 'types>(
    args: &mut Arguments<'batch, 'types>,
) -> Result<(EvaluatedArgument<'batch>, &'types FunctionValueType), KernelFailure> {
    args.next()
        .ok_or_else(|| invalid("row input missing from selected call"))
}

pub(super) fn prepare<F: RowFunction>(
    body: Arc<F>,
    contract: Arc<ScalarCallContract>,
    request: FunctionBindingRequest<'_>,
    control: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
    if contract.effects().null_behavior == FunctionNullBehavior::ControlDefined
        || !matches!(
            contract.effects().argument_control,
            ArgumentControl::Eager | ArgumentControl::OrderedNull | ArgumentControl::NoArguments
        )
        || contract.effects().instance_state != FunctionInstanceState::None
        || contract.effects().observable_effects.controlled_wait
    {
        return Err(invalid(
            "row adapter requires a stateless ordinary scalar call",
        ));
    }
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
        .map_err(compile_failure)?;
    let mut types = contract.value_argument_types();
    F::Inputs::validate(&mut types, &mut work)?;
    if types.next().is_some() {
        return Err(invalid(
            "row function does not consume every exact argument",
        ));
    }
    drop(types);
    F::Output::validate(contract.result_type())?;
    work.flush().map_err(compile_failure)?;
    let state = body.prepare(&contract, request, control)?;
    Ok(Arc::new(Prepared {
        contract,
        body,
        state: Arc::new(state),
    }))
}

struct Prepared<F: RowFunction> {
    contract: Arc<ScalarCallContract>,
    body: Arc<F>,
    state: Arc<F::State>,
}

impl<F: RowFunction> fmt::Debug for Prepared<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedRowFunction")
            .field("function", self.contract.function_id())
            .finish_non_exhaustive()
    }
}

impl<F: RowFunction> PreparedScalarKernel for Prepared<F> {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }

    fn permits_selected_row_reuse(&self) -> bool {
        true
    }

    fn supports_scalar_broadcast(&self, ordinal: usize) -> bool {
        ordinal < self.contract.value_argument_types().len()
    }

    fn invocation_resource_profile(&self) -> Option<ScalarInvocationResourceProfile> {
        if self.contract.effects().own_row_error == FunctionIntrinsicRowError::NoRowError {
            F::Output::profile(self.contract.result_type())
        } else {
            None
        }
    }

    fn instance_retained_upper_bound(&self) -> usize {
        std::mem::size_of::<Instance<F>>()
    }

    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        self.create_instance_with_allocator(None)
    }

    fn create_instance_with_allocator(
        &self,
        host: Option<Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        Ok(Box::new(Instance {
            body: Arc::clone(&self.body),
            state: Arc::clone(&self.state),
            host,
        }))
    }
}

struct Instance<F: RowFunction> {
    body: Arc<F>,
    state: Arc<F::State>,
    host: Option<Arc<dyn AggregateStateAllocator>>,
}

impl<F: RowFunction> ScalarKernelInstance for Instance<F> {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let work = RowWork {
            checkpoints: RefCell::new(EvaluationCheckpoints::new(control)),
        };
        work.checkpoints.borrow_mut().flush()?;
        let result = self.evaluate_observed(input, &work);
        work.checkpoints.into_inner().finish_result(result)
    }

    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl<F: RowFunction> Instance<F> {
    fn evaluate_observed<'a>(
        &self,
        input: ScalarCallInput<'_, 'a>,
        work: &RowWork<'_>,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let arguments = input.arguments();
        let contract = input.contract();
        let selection = input.selection();
        let result_type = contract.result_type();
        let mut args = arguments
            .iter()
            .copied()
            .zip(contract.value_argument_types());
        let bound = F::Inputs::bind(&mut args)?;
        let mut output = F::Output::start(result_type, selection.len(), self.host.as_ref())?;
        let null_behavior = &contract.effects().null_behavior;
        let mut errors = Vec::new();
        for (ordinal, row) in selection.iter().enumerate() {
            work.charge(1)?;
            let mut skip = false;
            for (position, (&argument, ty)) in arguments
                .iter()
                .zip(contract.value_argument_types())
                .enumerate()
            {
                let value_row = argument.value_row(ordinal, row);
                let array = argument.array();
                if array.is_null(value_row) {
                    if !ty.nullable() {
                        return Err(internal("non-null row input contains selected SQL NULL"));
                    }
                    skip |= null_behavior.rejects_null_at(position);
                }
            }
            if skip {
                F::Output::null(&mut output, work)?;
                continue;
            }
            let call = InvokeRow {
                body: self.body.as_ref(),
                state: self.state.as_ref(),
                bound: &bound,
                ordinal,
                row,
            };
            if let Some(error) = F::Output::write_row(&mut output, ordinal, work, call)? {
                errors
                    .try_reserve(1)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                errors.push(error);
            }
        }
        let array = F::Output::finish(output, work)?;
        SelectedValues::try_new_observed(
            selection,
            result_type.data_type(),
            array,
            errors.into_boxed_slice(),
            || work.charge(1),
        )
    }
}

pub struct Located<'batch, T> {
    pub(super) arg: EvaluatedArgument<'batch>,
    pub(super) reader: T,
}

impl<T> Located<'_, T> {
    pub(super) fn at(&self, ordinal: usize, row: usize) -> usize {
        self.arg.value_row(ordinal, row)
    }
}

impl Inputs for () {
    type Bound<'batch> = ();

    fn validate<'a>(
        _: &mut dyn Iterator<Item = &'a FunctionValueType>,
        _: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn bind<'batch, 'types>(_: &mut Arguments<'batch, 'types>) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn read<'batch, 'row, 'control: 'row>(
        _: &(),
        _: usize,
        _: usize,
        _: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        Ok(())
    }
}

impl<A: Inputs, B: Inputs> Inputs for (A, B) {
    type Bound<'batch> = (A::Bound<'batch>, B::Bound<'batch>);

    fn validate<'a>(
        types: &mut dyn Iterator<Item = &'a FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        A::validate(types, work)?;
        B::validate(types, work)
    }

    fn bind<'batch, 'types>(
        args: &mut Arguments<'batch, 'types>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        Ok((A::bind(args)?, B::bind(args)?))
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        Ok((
            A::read(&bound.0, ordinal, row, work)?,
            B::read(&bound.1, ordinal, row, work)?,
        ))
    }
}

fn physical_primitive<T: ArrowPrimitiveType>(ty: &FunctionValueType) -> bool {
    ty.logical_type() == ValueLogicalType::Physical
        && (T::DATA_TYPE == *ty.data_type()
            || matches!(
                (&T::DATA_TYPE, ty.data_type()),
                (DataType::Decimal128(..), DataType::Decimal128(..))
                    | (DataType::Decimal256(..), DataType::Decimal256(..))
            ))
}

impl<T: ArrowPrimitiveType> Inputs for Primitive<T> {
    type Bound<'batch> = Located<'batch, &'batch PrimitiveArray<T>>;

    fn validate<'a>(
        types: &mut dyn Iterator<Item = &'a FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        validate_input(types, work, physical_primitive::<T>)
    }

    fn bind<'batch, 'types>(
        args: &mut Arguments<'batch, 'types>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        let (arg, _) = next_argument(args)?;
        let reader = arg
            .array()
            .as_any()
            .downcast_ref::<PrimitiveArray<T>>()
            .ok_or_else(|| internal("primitive reader received a foreign selected carrier"))?;
        Ok(Located { arg, reader })
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        _: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let row = bound.at(ordinal, row);
        Ok(bound.reader.is_valid(row).then(|| bound.reader.value(row)))
    }
}

fn fixed_result<T>(
    result: Result<RowResult<T>, RowFailure>,
    ordinal: usize,
    work: &RowWork<'_>,
) -> Result<(Option<T>, Option<RowDataError>), KernelFailure> {
    work.charge(0)?;
    match result {
        Ok(RowResult::Value(value)) => Ok((Some(value), None)),
        Ok(RowResult::Null) => Ok((None, None)),
        Err(RowFailure::Call(cause)) => Err(cause),
        Err(RowFailure::Data(cause)) => Ok((None, Some(cause.with_selected_ordinal(ordinal)))),
    }
}

fn buffer_extent(bytes: usize) -> Result<(), KernelFailure> {
    // Arrow MutableBuffer rounds capacity to 64 bytes before applying its layout.
    let rounded = bytes
        .checked_next_multiple_of(64)
        .ok_or(KernelFailure::ResourceExhausted)?;
    Layout::from_size_align(rounded, ALIGNMENT).map_err(|_| KernelFailure::ResourceExhausted)?;
    Ok(())
}

fn bitmap_extent(rows: usize) -> Result<(), KernelFailure> {
    buffer_extent(rows.div_ceil(8))
}

fn fixed_extent(rows: usize, width: usize) -> Result<(), KernelFailure> {
    let values = rows
        .checked_mul(width)
        .ok_or(KernelFailure::ResourceExhausted)?;
    buffer_extent(values)?;
    bitmap_extent(rows)
}

impl<T: ArrowPrimitiveType> Output for Primitive<T> {
    type Buffer = PrimitiveBuilder<T>;

    fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure> {
        if physical_primitive::<T>(ty) {
            Ok(())
        } else {
            Err(invalid(
                "primitive writer differs from the exact selected result",
            ))
        }
    }

    fn start(
        ty: &FunctionValueType,
        rows: usize,
        _: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Self::Buffer, KernelFailure> {
        fixed_extent(rows, std::mem::size_of::<T::Native>())?;
        Ok(PrimitiveBuilder::with_capacity(rows).with_data_type(ty.data_type().clone()))
    }

    fn null(output: &mut Self::Buffer, _: &RowWork<'_>) -> Result<(), KernelFailure> {
        output.append_null();
        Ok(())
    }

    fn write_row<'control>(
        output: &mut Self::Buffer,
        ordinal: usize,
        work: &RowWork<'control>,
        run: impl RowCall<Self>,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let (value, error) = fixed_result(run.invoke(work, &mut ()), ordinal, work)?;
        output.append_option(value);
        Ok(error)
    }

    fn finish(mut output: Self::Buffer, _: &RowWork<'_>) -> Result<ArrayRef, KernelFailure> {
        Ok(Arc::new(output.finish()))
    }

    fn profile(ty: &FunctionValueType) -> Option<ScalarInvocationResourceProfile> {
        let output = match ty.data_type() {
            DataType::Int8 => PrimitiveBuilderOutput::Int8,
            DataType::Int16 => PrimitiveBuilderOutput::Int16,
            DataType::Int32 => PrimitiveBuilderOutput::Int32,
            DataType::Int64 => PrimitiveBuilderOutput::Int64,
            DataType::Float32 => PrimitiveBuilderOutput::Real,
            DataType::Float64 => PrimitiveBuilderOutput::Double,
            DataType::Decimal128(..) => PrimitiveBuilderOutput::Decimal128,
            DataType::Decimal256(..) => PrimitiveBuilderOutput::Decimal256,
            _ => return None,
        };
        Some(ScalarInvocationResourceProfile::primitive_builder(
            output, false,
        ))
    }
}

fn is_boolean(ty: &FunctionValueType) -> bool {
    ty.logical_type() == ValueLogicalType::Physical && ty.data_type() == &DataType::Boolean
}

impl Inputs for Boolean {
    type Bound<'batch> = Located<'batch, &'batch BooleanArray>;

    fn validate<'a>(
        types: &mut dyn Iterator<Item = &'a FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        validate_input(types, work, is_boolean)
    }

    fn bind<'batch, 'types>(
        args: &mut Arguments<'batch, 'types>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        let (arg, _) = next_argument(args)?;
        let reader = arg
            .array()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| internal("boolean reader received a foreign selected carrier"))?;
        Ok(Located { arg, reader })
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        _: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let row = bound.at(ordinal, row);
        Ok(bound.reader.is_valid(row).then(|| bound.reader.value(row)))
    }
}

impl Output for Boolean {
    type Buffer = BooleanBuilder;

    fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure> {
        if is_boolean(ty) {
            Ok(())
        } else {
            Err(invalid(
                "boolean writer differs from the exact selected result",
            ))
        }
    }

    fn start(
        _: &FunctionValueType,
        rows: usize,
        _: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Self::Buffer, KernelFailure> {
        bitmap_extent(rows)?;
        Ok(BooleanBuilder::with_capacity(rows))
    }

    fn null(output: &mut Self::Buffer, _: &RowWork<'_>) -> Result<(), KernelFailure> {
        output.append_null();
        Ok(())
    }

    fn write_row<'control>(
        output: &mut Self::Buffer,
        ordinal: usize,
        work: &RowWork<'control>,
        run: impl RowCall<Self>,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let (value, error) = fixed_result(run.invoke(work, &mut ()), ordinal, work)?;
        output.append_option(value);
        Ok(error)
    }

    fn finish(mut output: Self::Buffer, _: &RowWork<'_>) -> Result<ArrayRef, KernelFailure> {
        Ok(Arc::new(output.finish()))
    }

    fn profile(_: &FunctionValueType) -> Option<ScalarInvocationResourceProfile> {
        Some(ScalarInvocationResourceProfile::primitive_builder(
            PrimitiveBuilderOutput::Boolean,
            false,
        ))
    }
}

fn temporal_type(ty: &FunctionValueType) -> Option<novarocks_scalar_types::TemporalType> {
    let temporal = ty.value_type().temporal()?;
    (temporal.carrier() == *ty.data_type()).then_some(temporal)
}

impl Inputs for Temporal {
    type Bound<'batch> = Located<'batch, PreparedTemporalArray<'batch>>;

    fn validate<'a>(
        types: &mut dyn Iterator<Item = &'a FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        validate_input(types, work, |ty| temporal_type(ty).is_some())
    }

    fn bind<'batch, 'types>(
        args: &mut Arguments<'batch, 'types>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        let (arg, ty) = next_argument(args)?;
        let temporal = temporal_type(ty)
            .ok_or_else(|| invalid("row reader requires a temporal declaration"))?;
        let reader = PreparedTemporalArray::bind(temporal, arg.array().as_ref(), ty.nullable())
            .map_err(|_| invalid("row reader received a foreign temporal carrier"))?;
        Ok(Located { arg, reader })
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        _: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        bound
            .reader
            .value(bound.at(ordinal, row))
            .map_err(|_| invalid("row reader rejected a frozen temporal value"))
    }
}

pub struct TemporalBuffer {
    ty: novarocks_scalar_types::TemporalType,
    values: TemporalOutputBuilder,
}

impl Output for Temporal {
    type Buffer = TemporalBuffer;

    fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure> {
        if temporal_type(ty).is_some() {
            Ok(())
        } else {
            Err(invalid(
                "temporal writer differs from the exact selected result",
            ))
        }
    }

    fn start(
        ty: &FunctionValueType,
        rows: usize,
        _: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Self::Buffer, KernelFailure> {
        let width = match ty.data_type() {
            DataType::FixedSizeBinary(width) => usize::try_from(*width).ok(),
            data_type => data_type.primitive_width(),
        }
        .ok_or_else(|| invalid("temporal output has a foreign result carrier"))?;
        fixed_extent(rows, width)?;
        let ty = temporal_type(ty)
            .ok_or_else(|| invalid("row writer requires a temporal declaration"))?;
        let values = TemporalOutputBuilder::new(TemporalCastType::Temporal(ty), rows)?;
        Ok(TemporalBuffer { ty, values })
    }

    fn null(output: &mut Self::Buffer, _: &RowWork<'_>) -> Result<(), KernelFailure> {
        output.values.null();
        Ok(())
    }

    fn write_row<'control>(
        output: &mut Self::Buffer,
        ordinal: usize,
        work: &RowWork<'control>,
        run: impl RowCall<Self>,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let (value, error) = fixed_result(run.invoke(work, &mut ()), ordinal, work)?;
        match value {
            Some(value) => output.values.temporal(output.ty, value)?,
            None => output.values.null(),
        }
        Ok(error)
    }

    fn finish(output: Self::Buffer, _: &RowWork<'_>) -> Result<ArrayRef, KernelFailure> {
        Ok(output.values.finish())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn primitive_geometry_refuses_unrepresentable_backing_before_construction() {
        let width = std::mem::size_of::<f64>();
        let boundary = ALIGNMENT.max(64);
        let max = (isize::MAX as usize / boundary) * boundary / width;
        assert!(fixed_extent(max, width).is_ok());
        assert!(matches!(
            fixed_extent(max + 1, width),
            Err(KernelFailure::ResourceExhausted)
        ));
        assert!(matches!(
            fixed_extent(usize::MAX, width),
            Err(KernelFailure::ResourceExhausted)
        ));
    }
}
