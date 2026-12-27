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

//! Selected fixed columns share the existing construction-aware Arrow copy
//! author. This owns key values, not join rows or aggregate state.

use super::{KeySpec, PreparedKeyBatch, checkpoint_at, invariant};
use crate::{
    exec::pipeline::operator::InputConstructionOwner,
    runtime::task::{ExecutionFailure, ExecutionResult},
};
#[cfg(test)]
use arrow::array::Array;
use arrow::array::ArrayRef;
#[cfg(test)]
use novarocks_functions::{AggregateStateAllocator, KernelEvaluationControl};
use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
use novarocks_value_arrays::ValueViolation;
use std::sync::Arc;

pub(super) struct OwnedFixedColumn {
    array: ArrayRef,
    binding: FunctionValueType,
    spec: KeySpec,
    column: usize,
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Retains the real fixed-column creator; preserve field order and actual alias lifetime."
        )
    )]
    storage: ValueTypeStorageLifetime,
}
impl OwnedFixedColumn {
    pub(super) fn from_page(
        array: ArrayRef,
        binding: FunctionValueType,
        construction: &super::tail::Construction<'_>,
    ) -> ExecutionResult<Self> {
        let checkpoint = || {
            construction
                .control
                .checkpoint(0)
                .map_err(ExecutionFailure::from)
        };
        checkpoint()?;
        super::owned_batch::validate_binding(
            construction.spec,
            construction.column,
            &binding,
            &checkpoint,
        )?;
        if !super::prepared::is_fixed(binding.data_type())
            || binding.data_type() != array.data_type()
        {
            return Err(invariant(ValueViolation::Carrier));
        }
        if !binding.nullable() && array.logical_null_count() != 0 {
            return Err(invariant(ValueViolation::RequiredNull));
        }
        let storage = construction.storage.clone();
        let array = super::store::retain_created_array(
            array,
            &binding,
            &storage,
            Arc::clone(&construction.host),
            construction.control,
        )?;
        checkpoint()?;
        Ok(Self {
            array,
            binding,
            spec: construction.spec.clone(),
            column: construction.column,
            storage,
        })
    }
    #[cfg(test)]
    pub(super) fn copy_selected(
        input: &PreparedKeyBatch<'_>,
        column: usize,
        rows: &[usize],
        owner: &dyn InputConstructionOwner,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<Self> {
        let construction = super::tail::Construction {
            spec: &input.spec,
            column,
            owner,
            host,
            control,
            storage: &owner.storage_lifetime(),
        };
        let checkpoint = || control.checkpoint(0).map_err(ExecutionFailure::from);
        checkpoint()?;
        let array = append_fixed(None, input, column, rows, owner, &mut false, &checkpoint)?;
        Self::from_page(
            array,
            input.component_binding(column)?.clone(),
            &construction,
        )
    }
    pub(super) fn len(&self) -> usize {
        self.array.len()
    }
    pub(super) fn array_ref(&self) -> &ArrayRef {
        &self.array
    }
    #[cfg(test)]
    pub(super) fn array(&self) -> &dyn Array {
        self.array.as_ref()
    }
    pub(super) fn binding(&self) -> &FunctionValueType {
        &self.binding
    }
    #[cfg(test)]
    pub(super) fn storage(&self) -> &ValueTypeStorageLifetime {
        &self.storage
    }
    pub(super) fn compare_pairs(
        &self,
        input: &PreparedKeyBatch<'_>,
        column: usize,
        input_rows: &[usize],
        page_rows: &[usize],
        output: &mut [u8],
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        checkpoint()?;
        if column != self.column
            || !self.spec.same_instance(&input.spec)
            || input_rows.len() != page_rows.len()
            || output.len() != input_rows.len()
        {
            return Err(invariant(ValueViolation::Layout));
        }
        for (i, ((&input_row, &stored_row), out)) in input_rows
            .iter()
            .zip(page_rows)
            .zip(output.iter_mut())
            .enumerate()
        {
            checkpoint_at(i, checkpoint)?;
            if !input.input.selected().contains(input_row) || stored_row >= self.len() {
                return Err(invariant(ValueViolation::UndefinedRow));
            }
            *out = 1;
        }
        let (source, mapping) = input.tuples().physical_component(column)?;
        super::pairs::compare_fixed_pairs(
            source,
            mapping,
            input_rows,
            &self.array,
            None,
            page_rows,
            self.spec.nulls()[column],
            self.spec.equalities()[column],
            &self.spec.types()[column],
            output,
            checkpoint,
        )?;
        checkpoint()
    }
}

/// Extend an unpublished fixed Arrow page. Only the writer can own these
/// buffers. Before any read can lend them out the page becomes immutable.
pub(super) fn append_fixed(
    previous: Option<ArrayRef>,
    input: &PreparedKeyBatch<'_>,
    column: usize,
    rows: &[usize],
    owner: &dyn InputConstructionOwner,
    grew: &mut bool,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<ArrayRef> {
    use crate::exec::shared_stage::arithmetic;
    use arrow::{
        array::{ArrayData, NullArray, make_array},
        datatypes::DataType,
    };
    use arrow_buffer::{BooleanBuffer, Buffer, MutableBuffer, NullBuffer, bit_util};
    let (source, mapping) = input.tuples().physical_component(column)?;
    let old = previous.as_ref().map_or(0, |array| array.len());
    let len = old.checked_add(rows.len()).ok_or_else(arithmetic)?;
    if source.data_type() == &DataType::Null {
        return Ok(Arc::new(NullArray::new(len)));
    }
    let reclaim = |buffer: Buffer| {
        buffer
            .into_mutable()
            .map_err(|_| invariant(ValueViolation::RowTransaction))
    };
    let (mut values, mut validity) = if let Some(array) = previous {
        let (_, _, nulls, _, mut buffers, _) = array.to_data().into_parts();
        drop(array);
        let values = buffers
            .pop()
            .ok_or_else(|| invariant(ValueViolation::Carrier))?;
        (
            reclaim(values)?,
            nulls
                .map(|nulls| reclaim(nulls.into_inner().into_inner()))
                .transpose()?,
        )
    } else {
        (MutableBuffer::new(0), None)
    };
    let mut ensure = |data: &mut MutableBuffer, needed: usize| -> ExecutionResult<()> {
        if needed > data.capacity() {
            // MutableBuffer grows to the greater of double capacity and
            // the required byte length rounded up to a multiple of 64.
            let target = needed
                .checked_next_multiple_of(64)
                .ok_or_else(arithmetic)?
                .max(data.capacity().saturating_mul(2));
            owner.request(
                std::alloc::Layout::from_size_align(target, arrow_buffer::alloc::ALIGNMENT)
                    .map_err(|_| arithmetic())?,
            )?;
            *grew = true;
            data.try_reserve(needed - data.len()).map_err(|error| {
                ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Arrow(
                    arrow::error::ArrowError::MemoryError(error.to_string()),
                ))
            })?;
        }
        Ok(())
    };
    let width = fixed_width(source.data_type())?;
    let bits = source.data_type() == &DataType::Boolean;
    let bytes = if bits {
        len.div_ceil(8)
    } else {
        len.checked_mul(width).ok_or_else(arithmetic)?
    };
    ensure(&mut values, bytes)?;
    if bits {
        values.resize(bytes, 0);
    }
    if validity.is_some() || source.null_count() != 0 {
        let bitmap = validity.get_or_insert_with(|| MutableBuffer::new(0));
        ensure(bitmap, len.div_ceil(8))?;
        bitmap.resize(len.div_ceil(8), 0xff);
    }
    let data = source.to_data();
    let buffer = data
        .buffers()
        .first()
        .ok_or_else(|| invariant(ValueViolation::Carrier))?;
    for (i, &row) in rows.iter().enumerate() {
        checkpoint_at(i, checkpoint)?;
        let from = super::pairs::physical_row(mapping, row)?;
        if from >= source.len() {
            return Err(invariant(ValueViolation::Bounds));
        }
        let target = old + i;
        let pos = data.offset().checked_add(from).ok_or_else(arithmetic)?;
        if let Some(bitmap) = &mut validity {
            if source.is_null(from) {
                bit_util::unset_bit(bitmap.as_slice_mut(), target);
            } else {
                bit_util::set_bit(bitmap.as_slice_mut(), target);
            }
        }
        if bits {
            if bit_util::get_bit(buffer.as_slice(), pos) {
                bit_util::set_bit(values.as_slice_mut(), target);
            }
        } else {
            let start = pos.checked_mul(width).ok_or_else(arithmetic)?;
            let end = start.checked_add(width).ok_or_else(arithmetic)?;
            let value = buffer
                .as_slice()
                .get(start..end)
                .ok_or_else(|| invariant(ValueViolation::Bounds))?;
            if width <= super::tail::PAGE_TARGET {
                values.extend_from_slice(value);
            } else {
                for part in value.chunks(super::tail::PAGE_TARGET) {
                    checkpoint()?;
                    values.extend_from_slice(part);
                }
            }
        }
    }
    let nulls = validity.map(|bitmap| NullBuffer::new(BooleanBuffer::new(bitmap.into(), 0, len)));
    let data = ArrayData::builder(source.data_type().clone())
        .len(len)
        .add_buffer(values.into())
        .nulls(nulls)
        .build()
        .map_err(|error| {
            ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Arrow(error))
        })?;
    checkpoint()?;
    Ok(make_array(data))
}

pub(super) fn fixed_width(ty: &arrow::datatypes::DataType) -> ExecutionResult<usize> {
    use arrow::datatypes::DataType;
    match ty {
        DataType::Boolean | DataType::Null => Ok(1),
        DataType::FixedSizeBinary(len) => {
            usize::try_from(*len).map_err(|_| invariant(ValueViolation::Layout))
        }
        _ => ty
            .primitive_width()
            .ok_or_else(|| invariant(ValueViolation::Carrier)),
    }
}
