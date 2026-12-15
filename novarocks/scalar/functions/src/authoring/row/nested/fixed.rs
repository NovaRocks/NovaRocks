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

//! Aligned, truncatable native values for nested leaves.

use arrow_array::{
    ArrayRef, BooleanArray, FixedSizeBinaryArray, NullArray, PrimitiveArray, downcast_primitive,
    types::{Decimal128Type, Decimal256Type},
};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, MutableBuffer, NullBuffer, ScalarBuffer};
use arrow_schema::DataType;
use novarocks_scalar_types::{TemporalCarrier, TemporalValue};

use super::super::{
    Boolean, Primitive, RowFailure, ScalarPrimitive, Temporal, fixed::FixedValue,
    runtime::temporal_type,
};
use super::{
    Binding, Element, NestedValue,
    input::carrier,
    output::{Column, Context, NestedWriter, Publication},
};
use crate::{
    KernelFailure, kernel_control::invalid,
    selected_copy::preflight_fixed_binary_constructor_extent,
};

pub(super) fn supported(ty: &DataType) -> bool {
    macro_rules! supported_primitive {
        ($t:ty) => {
            true
        };
    }
    downcast_primitive!(ty => (supported_primitive),
        DataType::Null | DataType::Boolean | DataType::FixedSizeBinary(0..)=>true,
        _=>false,
    )
}

impl Column {
    fn append_native<T: ArrowNativeType>(
        &mut self,
        value: T,
        ctx: Context<'_, '_>,
    ) -> Result<(), KernelFailure> {
        ctx.reserve(&mut self.data, size_of::<T>())?;
        self.data.push(value);
        Ok(())
    }

    fn binary_width(&self, ty: &DataType) -> Result<usize, KernelFailure> {
        let DataType::FixedSizeBinary(width) = ty else {
            return Err(invalid("expected fixed binary output"));
        };
        let next = self
            .len()
            .checked_add(1)
            .ok_or(KernelFailure::ResourceExhausted)?;
        preflight_fixed_binary_constructor_extent(*width, next)
            .map_err(|error| error.into_kernel())?;
        Ok(*width as usize)
    }

    fn append_binary(
        &mut self,
        ty: &DataType,
        value: &[u8],
        ctx: Context<'_, '_>,
    ) -> Result<(), KernelFailure> {
        if self.binary_width(ty)? != value.len() {
            return Err(invalid("fixed binary output width differs"));
        }
        ctx.reserve(&mut self.data, value.len())?;
        ctx.work.charge(value.len())?;
        ctx.work.opaque(|| self.data.extend_from_slice(value))
    }

    fn append_temporal(
        &mut self,
        binding: Binding<'_>,
        value: TemporalValue,
        ctx: Context<'_, '_>,
    ) -> Result<(), KernelFailure> {
        let wrong = || invalid("temporal value differs from its selected output");
        let ty = temporal_type(binding).ok_or_else(wrong)?;
        match value.to_carrier(ty).map_err(|_| wrong())? {
            TemporalCarrier::I32(value) => self.append_native(value, ctx),
            TemporalCarrier::I64(value) | TemporalCarrier::TimestampMicros(value) => {
                self.append_native(value, ctx)
            }
            TemporalCarrier::Wide(bytes) => self.append_binary(binding.data_type(), &bytes, ctx),
            TemporalCarrier::ZonedTime(bytes) => {
                self.append_binary(binding.data_type(), &bytes, ctx)
            }
            TemporalCarrier::ZonedTimestamp(bytes) => {
                self.append_binary(binding.data_type(), &bytes, ctx)
            }
        }
    }

    pub(super) fn fixed_null(
        &mut self,
        ty: &DataType,
        ctx: Context<'_, '_>,
    ) -> Result<(), KernelFailure> {
        let index = self.len();
        let width = match ty {
            DataType::Null => return Ok(()),
            DataType::Boolean => return ctx.bit(&mut self.data, index, false),
            DataType::FixedSizeBinary(_) => self.binary_width(ty)?,
            _ => ty
                .primitive_width()
                .ok_or_else(|| invalid("unsupported fixed output"))?,
        };
        ctx.reserve(&mut self.data, width)?;
        ctx.work.charge(width)?;
        self.data.resize(self.data.len() + width, 0);
        Ok(())
    }

    pub(super) fn copy_fixed(
        &mut self,
        binding: Binding<'_>,
        value: NestedValue<'_, '_>,
        ctx: Context<'_, '_>,
    ) -> Result<(), KernelFailure> {
        if temporal_type(binding).is_some() {
            let native = <Temporal as Element>::read(value)?
                .ok_or_else(|| invalid("missing temporal value"))?;
            return self.append_temporal(binding, native, ctx);
        }
        let ty = binding.data_type();
        let array = value.column.array;
        let position = value.position;
        let index = self.len();
        match ty {
            DataType::Boolean => ctx.bit(
                &mut self.data,
                index,
                carrier::<BooleanArray>(array)?.value(position),
            ),
            DataType::FixedSizeBinary(_) => self.append_binary(
                ty,
                carrier::<FixedSizeBinaryArray>(array)?.value(position),
                ctx,
            ),
            DataType::Decimal128(..) => {
                let native = carrier::<PrimitiveArray<Decimal128Type>>(array)?.value(position);
                Decimal128Type::check(native, ty)?;
                self.append_native(native, ctx)
            }
            DataType::Decimal256(..) => {
                let native = carrier::<PrimitiveArray<Decimal256Type>>(array)?.value(position);
                Decimal256Type::check(native, ty)?;
                self.append_native(native, ctx)
            }
            _ => {
                macro_rules! copy_native {
                    ($t:ty) => {
                        self.append_native(
                            carrier::<PrimitiveArray<$t>>(array)?.value(position),
                            ctx,
                        )
                    };
                }
                downcast_primitive!(ty => (copy_native), _=>Err(invalid("unsupported fixed output carrier")),)
            }
        }
    }
}

impl<T: ScalarPrimitive> NestedWriter<'_, '_, Primitive<T>> {
    pub fn write(&mut self, value: T::Native) -> Result<(), RowFailure> {
        self.whole(|column, binding, ctx| {
            T::check(value, binding.data_type())?;
            column.append_native(value, ctx)?;
            Ok(column.close(binding, true, ctx)?)
        })
    }
}
impl<T: FixedValue> NestedWriter<'_, '_, T> {
    pub fn write(&mut self, value: T::Native) -> Result<(), RowFailure> {
        self.whole(|column, binding, ctx| {
            column.append_binary(binding.data_type(), &T::write(value), ctx)?;
            Ok(column.close(binding, true, ctx)?)
        })
    }
}
impl NestedWriter<'_, '_, Boolean> {
    pub fn write(&mut self, value: bool) -> Result<(), RowFailure> {
        self.whole(|column, binding, ctx| {
            let index = column.len();
            ctx.bit(&mut column.data, index, value)?;
            Ok(column.close(binding, true, ctx)?)
        })
    }
}
impl NestedWriter<'_, '_, Temporal> {
    pub fn write(&mut self, value: TemporalValue) -> Result<(), RowFailure> {
        self.whole(|column, binding, ctx| {
            column.append_temporal(binding, value, ctx)?;
            Ok(column.close(binding, true, ctx)?)
        })
    }
}

pub(super) fn publish(
    data: MutableBuffer,
    ty: &DataType,
    len: usize,
    nulls: Option<NullBuffer>,
    out: &mut Publication<'_, '_>,
) -> Result<ArrayRef, KernelFailure> {
    if ty == &DataType::Null {
        return out.array(|| Ok(NullArray::new(len)));
    }
    out.buffer(&data)?;
    macro_rules! primitive {
        ($t:ty) => {
            out.array(|| {
                let values = ScalarBuffer::new(data.into(), 0, len);
                Ok(PrimitiveArray::<$t>::try_new(values, nulls)?.with_data_type(ty.clone()))
            })
        };
    }
    downcast_primitive!(ty => (primitive),
        DataType::Boolean=>out.array(||Ok(BooleanArray::new(BooleanBuffer::new(data.into(),0,len),nulls))),
        DataType::FixedSizeBinary(width)=>out.array(||FixedSizeBinaryArray::try_new_with_len(*width,data.into(),nulls,len)),
        _=>Err(invalid("unsupported fixed output carrier")),
    )
}
