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

//! Fixed row values keep the logical type alongside the exact Arrow carrier.

use std::{any::TypeId, sync::Arc};

use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray,
    builder::FixedSizeBinaryBuilder,
    types::{
        ArrowPrimitiveType, Date32Type, Decimal128Type, Decimal256Type, DecimalType, Float32Type,
        Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    },
};
use arrow_schema::DataType;
use novarocks_scalar_types::{CompileCheckpoints, ValueLogicalType};

use crate::{
    FunctionValueType, KernelFailure, RowDataError, ScalarCallInput,
    aggregate_host_allocator::HostAggregateAllocator,
    arrow_result_custody::retain_result_backing_direct,
    kernel_control::{internal, invalid},
    opaque_memory::{OpaqueReservation, OpaqueRetainedCharge},
    scalar_output_resources::flat_arrow_output_peak,
    scalar_resources::{PrimitiveBuilderOutput, RowInput},
    selected_copy::preflight_fixed_binary_constructor_extent,
};

use super::{
    Integer, RowInputs, RowOutput, RowWork, private,
    runtime::{
        Arguments, InputStorage, Inputs, Located, Output, RowCall, bitmap_extent, fixed_result,
        next_argument, validate_input,
    },
};

/// Numeric and date markers supported by the typed primitive reader and writer.
pub trait ScalarPrimitive: ArrowPrimitiveType {
    #[doc(hidden)]
    fn check(_: Self::Native, _: &DataType) -> Result<(), KernelFailure> {
        Ok(())
    }
}

impl ScalarPrimitive for Int8Type {}
impl ScalarPrimitive for Int16Type {}
impl ScalarPrimitive for Int32Type {}
impl ScalarPrimitive for Int64Type {}
impl ScalarPrimitive for Float32Type {}
impl ScalarPrimitive for Float64Type {}
impl ScalarPrimitive for Date32Type {}

macro_rules! decimal {
    ($arrow:ty, $variant:ident) => {
        impl ScalarPrimitive for $arrow {
            fn check(value: Self::Native, ty: &DataType) -> Result<(), KernelFailure> {
                match ty {
                    DataType::$variant(precision, _)
                        if Self::is_valid_decimal_precision(value, *precision) =>
                    {
                        Ok(())
                    }
                    _ => Err(internal("row value exceeds its declared decimal precision")),
                }
            }
        }
    };
}
decimal!(Decimal128Type, Decimal128);
decimal!(Decimal256Type, Decimal256);

/// A nominal COLOR uses the primitive Int32 storage path, with a checked
/// domain at binding time and a checked payload at every selected position.
pub struct Color;

impl Color {
    fn accepts(ty: &FunctionValueType) -> bool {
        ty.logical_type() == ValueLogicalType::Color && ty.data_type() == &DataType::Int32
    }
}

impl private::Inputs for Color {}
impl private::Output for Color {}
impl RowInputs for Color {
    type Values<'batch, 'work, 'control: 'work> = Option<novarocks_scalar_types::Color>;
}
impl RowOutput for Color {
    type Value = novarocks_scalar_types::Color;
    type Writer<'row, 'control: 'row> = ();
}

impl Inputs for Color {
    const READER: RowInput = <Integer as Inputs>::READER;
    type Bound<'batch> = <Integer as Inputs>::Bound<'batch>;

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, Self::accepts)
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        Integer::bind(args, work)
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        work: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        Integer::read(bound, ordinal, row, work)?
            .map(|raw| {
                novarocks_scalar_types::Color::from_raw(raw)
                    .ok_or_else(|| internal("invalid COLOR payload"))
            })
            .transpose()
    }
}

impl Output for Color {
    type Buffer = <Integer as Output>::Buffer;

    fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure> {
        if Self::accepts(ty) {
            Ok(())
        } else {
            Err(invalid("COLOR writer requires a nominal COLOR result"))
        }
    }

    fn start(
        ty: &FunctionValueType,
        rows: usize,
        bytes: Option<usize>,
        work: &RowWork<'_>,
    ) -> Result<Self::Buffer, KernelFailure> {
        Integer::start(ty, rows, bytes, work)
    }

    fn null(output: &mut Self::Buffer, work: &RowWork<'_>) -> Result<(), KernelFailure> {
        Integer::null(output, work)
    }

    fn write_row<'control>(
        output: &mut Self::Buffer,
        ordinal: usize,
        work: &RowWork<'control>,
        run: impl RowCall<Self>,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let (value, error) = fixed_result(run.invoke(work, &mut ()), ordinal, work)?;
        output
            .0
            .append_option(value.map(novarocks_scalar_types::Color::raw));
        Ok(error)
    }

    fn finish(
        output: Self::Buffer,
        input: ScalarCallInput<'_, '_>,
        work: &RowWork<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        Integer::finish(output, input, work)
    }

    fn profile(ty: &FunctionValueType) -> Option<PrimitiveBuilderOutput> {
        Integer::profile(ty)
    }
}

pub struct Uuid;
pub struct IpAddress;
pub struct LargeInt;

pub trait FixedValue: 'static {
    const DOMAIN: ValueLogicalType;
    type Native;
    fn read(bytes: [u8; 16]) -> Self::Native;
    fn write(value: Self::Native) -> [u8; 16];

    fn accepts(ty: novarocks_scalar_types::BorrowedTypedValueBinding<'_>) -> bool {
        ty.value_type().domain() == Some(Self::DOMAIN)
            && ty.data_type() == &DataType::FixedSizeBinary(16)
    }
}

impl FixedValue for Uuid {
    const DOMAIN: ValueLogicalType = ValueLogicalType::Uuid;
    type Native = [u8; 16];
    fn read(bytes: Self::Native) -> Self::Native {
        bytes
    }
    fn write(value: Self::Native) -> Self::Native {
        value
    }
}

impl FixedValue for IpAddress {
    const DOMAIN: ValueLogicalType = ValueLogicalType::IpAddress;
    type Native = [u8; 16];
    fn read(bytes: Self::Native) -> Self::Native {
        bytes
    }
    fn write(value: Self::Native) -> Self::Native {
        value
    }
}

impl FixedValue for LargeInt {
    const DOMAIN: ValueLogicalType = ValueLogicalType::LargeInt;
    type Native = i128;
    fn read(bytes: [u8; 16]) -> Self::Native {
        i128::from_be_bytes(bytes)
    }
    fn write(value: Self::Native) -> [u8; 16] {
        value.to_be_bytes()
    }
}

impl<T: FixedValue> private::Inputs for T {}
impl<T: FixedValue> private::Output for T {}
impl<T: FixedValue> RowInputs for T {
    type Values<'batch, 'work, 'control: 'work> = Option<T::Native>;
}
impl<T: FixedValue> RowOutput for T {
    type Value = T::Native;
    type Writer<'row, 'control: 'row> = ();
}

impl<T: FixedValue> Inputs for T {
    type Bound<'batch> = Located<'batch, &'batch FixedSizeBinaryArray>;
    const READER: RowInput = RowInput::Exact(TypeId::of::<FixedSizeBinaryArray>());

    fn validate(
        types: &mut dyn Iterator<Item = &FunctionValueType>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<InputStorage, KernelFailure> {
        validate_input(types, work, |ty| T::accepts(ty.typed_binding().borrowed()))
    }

    fn bind<'batch>(
        args: &mut Arguments<'batch>,
        work: &super::RowWork<'_>,
    ) -> Result<Self::Bound<'batch>, KernelFailure> {
        work.charge(1)?;
        let (arg, _) = next_argument(args)?;
        let reader = arg
            .array()
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .filter(|reader| reader.value_length() == 16)
            .ok_or_else(|| internal("expected a fixed 16-byte row input"))?;
        Ok(Located { arg, reader })
    }

    fn read<'batch, 'row, 'control: 'row>(
        bound: &'row Self::Bound<'batch>,
        ordinal: usize,
        row: usize,
        _: &'row RowWork<'control>,
    ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
        let position = bound.at(ordinal, row);
        if bound.reader.is_null(position) {
            return Ok(None);
        }
        let bytes = bound
            .reader
            .value(position)
            .try_into()
            .map_err(|_| internal("fixed row input lost its 16-byte width"))?;
        Ok(Some(T::read(bytes)))
    }
}

fn check_fixed_bytes(rows: usize) -> Result<(), KernelFailure> {
    preflight_fixed_binary_constructor_extent(16, rows).map_err(|error| error.into_kernel())?;
    bitmap_extent(rows)
}

impl<T: FixedValue> Output for T {
    type Buffer = FixedSizeBinaryBuilder;

    fn validate(ty: &FunctionValueType) -> Result<(), KernelFailure> {
        if !T::accepts(ty.typed_binding().borrowed()) {
            return Err(invalid(
                "fixed byte output differs from its exact logical domain",
            ));
        }
        Ok(())
    }

    fn start(
        _: &FunctionValueType,
        rows: usize,
        _: Option<usize>,
        _: &RowWork<'_>,
    ) -> Result<Self::Buffer, KernelFailure> {
        check_fixed_bytes(rows)?;
        Ok(FixedSizeBinaryBuilder::with_capacity(rows, 16))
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
        match value {
            Some(value) => output
                .append_value(T::write(value))
                .map_err(|_| internal("fixed row output lost its 16-byte width"))?,
            None => output.append_null(),
        }
        Ok(error)
    }

    fn finish(
        mut output: Self::Buffer,
        _: ScalarCallInput<'_, '_>,
        _: &RowWork<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        Ok(Arc::new(output.finish()))
    }

    fn profile(_: &FunctionValueType) -> Option<PrimitiveBuilderOutput> {
        Some(PrimitiveBuilderOutput::FixedSizeBinary16)
    }
}

/// Variable diagnostics do not have the fixed row journal's invocation
/// estimate. In that case fund the flat Arrow result directly at the host.
pub(super) struct Funding {
    allocator: HostAggregateAllocator,
    charge: OpaqueRetainedCharge,
    reservation: OpaqueReservation,
}

impl Funding {
    pub(super) fn prepare(
        layout: Option<PrimitiveBuilderOutput>,
        rows: usize,
        work: &RowWork<'_>,
    ) -> Result<Option<Self>, KernelFailure> {
        let (Some(layout), Some(host)) = (layout, work.host) else {
            return Ok(None);
        };
        let (width, _) = layout
            .layout()
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        let rounded = match width {
            Some(width) => super::runtime::rounded_extent(rows, width)?,
            None => super::runtime::rounded_extent(rows.div_ceil(8), 1)?,
        };
        let bytes = flat_arrow_output_peak(rounded, rows)?;
        work.checkpoints.borrow_mut().flush()?;
        let charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
        let reservation = charge.reserve_operation(bytes)?;
        let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
        work.checkpoints.borrow_mut().flush()?;
        Ok(Some(Self {
            allocator,
            charge,
            reservation,
        }))
    }

    pub(super) fn finish(
        mut self,
        array: ArrayRef,
        work: &RowWork<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        Ok(retain_result_backing_direct(
            array,
            self.charge,
            &mut self.reservation,
            self.allocator,
            &mut work.checkpoints.borrow_mut(),
        )?
        .values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Observe the writer's constructor extent without allocating a giant result.
    #[test]
    #[cfg(target_pointer_width = "64")]
    fn fixed_value_width_does_not_limit_total_payload_to_i32() {
        assert!(check_fixed_bytes(134_217_728).is_ok());
        assert!(check_fixed_bytes(isize::MAX as usize / 16 + 1).is_err());
        assert!(check_fixed_bytes(usize::MAX).is_err());
    }
}
