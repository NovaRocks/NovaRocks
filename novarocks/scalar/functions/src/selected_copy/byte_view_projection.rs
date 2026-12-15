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

//! Borrowed layout projection and independently owned UTF-8 view publication.

use crate::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelEvaluationControl, KernelFailure,
    SourceBackingOwner, kernel_control::invalid, opaque_memory::OpaqueRetainedCharge,
    retain_source_backing,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, LargeBinaryArray, LargeStringArray, StringArray,
    StringViewArray,
};
use arrow_schema::DataType;
use novarocks_value_arrays::{
    ByteLayout, ValueFailure,
    build::{ValueBuilder, WriteFailure, check_single_output_extent},
    control::ValueStructure,
};
use std::{alloc::Layout, cell::Cell, sync::Arc};

fn failure(cause: ValueFailure<KernelFailure>) -> KernelFailure {
    match cause {
        ValueFailure::Caller(cause) => cause,
        ValueFailure::Value(cause) => KernelFailure::from_domain(cause),
    }
}

pub(crate) fn byte_view_write_failure(error: WriteFailure<KernelFailure>) -> KernelFailure {
    match error {
        WriteFailure::Failure(error) => failure(error),
        WriteFailure::Full => KernelFailure::ResourceExhausted,
    }
}

/// Allocation authority for byte-view construction. The builder admits its
/// peak requests before allocating. Once it publishes, the actual live buffers
/// and publication owners retain the charge. Borrowed regions keep their source
/// custody without an additional payload charge.
pub(crate) struct ByteViewOutputCharge {
    host: Option<Arc<dyn AggregateStateAllocator>>,
    retained: Cell<Option<OpaqueRetainedCharge>>,
}

impl ByteViewOutputCharge {
    pub(crate) fn new(
        host: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Self, KernelFailure> {
        let retained = host
            .cloned()
            .map(OpaqueRetainedCharge::try_new)
            .transpose()?;
        Ok(Self {
            host: host.cloned(),
            retained: Cell::new(retained),
        })
    }

    fn reserve(&self, bytes: usize) -> Result<(), KernelFailure> {
        if bytes == 0 || self.host.is_none() {
            return Ok(());
        }
        // No borrow may span an allocator callback. A recursive request
        // cannot acquire the same operation's admission twice.
        let mut retained = self
            .retained
            .take()
            .ok_or_else(|| invalid("recursive byte output reservation"))?;
        let result = (|| {
            let total = retained
                .bytes()
                .checked_add(bytes)
                .ok_or(KernelFailure::ResourceExhausted)?;
            let mut admitted = retained.reserve_operation(bytes)?;
            retained.reconcile_under_reservation(total, &mut admitted)
        })();
        self.retained.set(Some(retained));
        result
    }

    pub(crate) fn grow(&self, layout: Layout) -> Result<(), KernelFailure> {
        self.reserve(layout.size())
    }

    pub(crate) fn finish(
        self,
        output: ValueBuilder,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let mut live = if self.host.is_some() {
            output
                .owned_backing_bytes_observed(&mut |units| observe_byte_view_work(work, units))
                .map_err(failure)?
        } else {
            0
        };
        let mut growth = |layout| self.grow(layout);
        let result = output
            .finish_structured_observed(
                &mut growth,
                &mut |units| observe_byte_view_work(work, units),
                &mut |event| {
                    let bytes = view_structure_bytes(event)?;
                    live = live
                        .checked_add(bytes)
                        .ok_or(KernelFailure::ResourceExhausted)?;
                    self.reserve(bytes)
                },
            )
            .map_err(failure)?
            .array;
        self.finish_array(result, live, work)
    }

    /// Settle only the backing admitted by this owner. Children published
    /// with their own receipts retain those receipts independently.
    pub(crate) fn finish_array(
        self,
        result: ArrayRef,
        live: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        match self.host.zip(self.retained.into_inner()) {
            Some((host, mut retained)) => {
                work.flush()?;
                // The builder's temporary tables, unmounted validity backing,
                // and replaced buffers have dropped. Transfer only the live
                // part of the already admitted peak.
                {
                    let mut no_growth = retained.reserve_operation(0)?;
                    retained.reconcile_under_reservation(live, &mut no_growth)?;
                }
                let control = work.control();
                let custody = SourceBackingOwner::try_from_owned(retained, host, control)?;
                retain_source_backing(result, &custody, control)
            }
            None => Ok(result),
        }
    }
}

fn view_structure_bytes(event: ValueStructure) -> Result<usize, KernelFailure> {
    let (layout, new_buffer_owners) = match event {
        ValueStructure::SharedOwner(layout) => return Ok(layout.size()),
        ValueStructure::ByteArray {
            layout,
            new_buffer_owners,
        } => (layout, new_buffer_owners),
    };
    let headers = crate::arrow_result_custody::original_buffer_header_upper_bound()?
        .checked_mul(new_buffer_owners)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let payload = match layout {
        ByteLayout::Utf8 => Layout::new::<StringArray>(),
        ByteLayout::LargeUtf8 => Layout::new::<LargeStringArray>(),
        ByteLayout::Utf8View => Layout::new::<StringViewArray>(),
        ByteLayout::Binary => Layout::new::<BinaryArray>(),
        ByteLayout::LargeBinary => Layout::new::<LargeBinaryArray>(),
        ByteLayout::BinaryView => Layout::new::<BinaryViewArray>(),
    };
    let array = novarocks_scalar_types::owned_resources::layout::arc_layout(payload)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    array
        .size()
        .checked_add(headers)
        .ok_or(KernelFailure::ResourceExhausted)
}

/// Borrowed values for an independently owned byte-array copy. Text borrows a
/// valid string; arbitrary bytes require a binary result layout.
#[derive(Clone, Copy)]
pub enum ByteCopyValue<'a> {
    Null,
    Text(&'a str),
    Binary(&'a [u8]),
}

/// Copy exactly the supplied rows through the original result author and Work
/// scope. Large values use the same bounded builder as ordinary scalar calls.
pub fn copy_owned_byte_rows_in<'a>(
    carrier: &DataType,
    rows: impl ExactSizeIterator<Item = ByteCopyValue<'a>> + Clone,
    host: Option<&Arc<dyn AggregateStateAllocator>>,
    control: &dyn KernelEvaluationControl,
) -> Result<ArrayRef, KernelFailure> {
    let layout = ByteLayout::from_data_type(carrier)
        .ok_or_else(|| invalid("independent byte copy requires a byte carrier"))?;
    let mut work = EvaluationCheckpoints::new(control);
    work.flush()?;
    // The iterator describes the physical output. In particular, a cached
    // dictionary value contributes once per selected occurrence on expansion.
    let payload = if layout.is_view() {
        // No cumulative offset. The writer checks each value as it arrives.
        0
    } else {
        let mut total = 0u128;
        for row in rows.clone() {
            work.step()?;
            let len = match row {
                ByteCopyValue::Text(value) => value.len(),
                ByteCopyValue::Binary(value) => value.len(),
                ByteCopyValue::Null => 0,
            };
            check_single_output_extent(layout, 0, len as u128)
                .map_err(KernelFailure::from_domain)?;
            total += len as u128;
        }
        work.flush()?;
        check_single_output_extent(layout, total, 0).map_err(KernelFailure::from_domain)?;
        usize::try_from(total).map_err(|_| KernelFailure::ResourceExhausted)?
    };
    let charge = ByteViewOutputCharge::new(host)?;
    let mut output = ValueBuilder::new(layout).single_output();
    let mut growth = |layout| charge.grow(layout);
    let mut observe = |units| observe_byte_view_work(&mut work, units);
    output
        .reserve_planned_observed(rows.len(), payload, 0, &mut growth, &mut observe)
        .map_err(failure)?;
    for row in rows {
        observe(1)?;
        match row {
            ByteCopyValue::Text(value) => output.append_str(value, &mut growth, &mut observe),
            ByteCopyValue::Binary(value) => output.append_bytes(value, &mut growth, &mut observe),
            ByteCopyValue::Null => output.append_null(&mut growth, &mut observe),
        }
        .map_err(byte_view_write_failure)?;
    }
    let result = charge.finish(output, &mut work);
    work.finish_result(result)
}

pub(crate) fn observe_byte_view_work(
    work: &mut EvaluationCheckpoints<'_>,
    units: usize,
) -> Result<(), KernelFailure> {
    if units == 0 {
        return work.flush();
    }
    for _ in 0..units {
        work.step()?;
    }
    Ok(())
}

/// Project only the supplied bottom coordinates. Long string views borrow
/// offsets backing from the actual source, while the produced descriptor and
/// validity backing retain their own allocation receipts.
pub fn selected_utf8_offsets_as_view(
    values: &ArrayRef,
    rows: impl ExactSizeIterator<Item = usize>,
    host: Option<&Arc<dyn AggregateStateAllocator>>,
    control: &dyn KernelEvaluationControl,
) -> Result<ArrayRef, KernelFailure> {
    if values.data_type() != &DataType::Utf8 {
        return Err(invalid(
            "view projection requires exact Utf8 dictionary bottom values",
        ));
    }
    let charge = ByteViewOutputCharge::new(host)?;
    let mut growth = |layout| charge.grow(layout);
    let mut control_work = EvaluationCheckpoints::new(control);
    let mut work = |units| observe_byte_view_work(&mut control_work, units);
    let mut output = ValueBuilder::new(ByteLayout::Utf8View).single_output();
    let count = rows.len();
    // All 32-bit offsets address one values buffer, including on a slice.
    // Repeated bottom coordinates need descriptors but no extra regions.
    output
        .reserve_planned_observed(count, 0, usize::from(count != 0), &mut growth, &mut work)
        .map_err(failure)?;
    for row in rows {
        output
            .append_array_value(values.as_ref(), row, &mut growth, &mut work)
            .map_err(byte_view_write_failure)?;
    }
    let result = charge.finish(output, &mut control_work);
    control_work.finish_result(result)
}

/// Copy a proved one-row Utf8View result into independent backing. The
/// descriptor and any long payload are authored under the result host, so
/// neither the source wrapper nor its variadic buffers escape with the result.
pub fn copy_single_utf8_view_in(
    source: ArrayRef,
    host: &Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> Result<ArrayRef, KernelFailure> {
    let mut control_work = EvaluationCheckpoints::new(control);
    control_work.flush()?;
    let value = source
        .as_any()
        .downcast_ref::<StringViewArray>()
        .filter(|value| value.len() == 1)
        .ok_or_else(|| invalid("owned UTF-8 view copy requires exactly one Utf8View row"))?;
    let charge = ByteViewOutputCharge::new(Some(host))?;
    let mut growth = |layout| charge.grow(layout);
    let mut work = |units| observe_byte_view_work(&mut control_work, units);
    let mut output = ValueBuilder::new(ByteLayout::Utf8View).single_output();
    if value.is_null(0) {
        output.append_null(&mut growth, &mut work)
    } else {
        output.append_str(value.value(0), &mut growth, &mut work)
    }
    .map_err(byte_view_write_failure)?;
    drop(source);
    let result = charge.finish(output, &mut control_work);
    control_work.finish_result(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testkit::{CallbackControl, CountingAllocator};

    #[test]
    fn abandoned_growth_is_settled_before_publishing_only_the_borrowed_region() {
        let control = CallbackControl::new(KernelFailure::Cancelled, 0);
        let payload = "x".repeat(128 * 1024);
        let source_account = Arc::new(CountingAllocator::new(usize::MAX));
        let source_host: Arc<dyn AggregateStateAllocator> = source_account.clone();
        let source = copy_owned_byte_rows_in(
            &DataType::Utf8,
            [ByteCopyValue::Text(&payload)].into_iter(),
            Some(&source_host),
            &control,
        )
        .unwrap();

        let output_account = Arc::new(CountingAllocator::new(usize::MAX));
        let output_host: Arc<dyn AggregateStateAllocator> = output_account.clone();
        let charge = ByteViewOutputCharge::new(Some(&output_host)).unwrap();
        let mut builder = ValueBuilder::new(ByteLayout::Utf8View).single_output();
        let mut work = EvaluationCheckpoints::new(&control);
        {
            let mut growth = |layout| charge.grow(layout);
            let mut observe = |units| observe_byte_view_work(&mut work, units);
            let mut draft = builder.begin_row();
            draft
                .write_str(&payload, &mut growth, &mut observe)
                .unwrap();
            draft.abort();
            assert!(output_account.outstanding() >= payload.len());
            builder
                .append_array_value(source.as_ref(), 0, &mut growth, &mut observe)
                .unwrap();
        }
        drop(source);
        assert!(source_account.outstanding() >= payload.len());
        let result = charge.finish(builder, &mut work).unwrap();
        assert!((1..payload.len()).contains(&output_account.outstanding()));
        let alias = result.slice(0, 1);
        drop(result);
        let view = alias.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(view.data_buffers().len(), 1);
        assert_eq!(view.value(0), payload);
        assert!(source_account.outstanding() >= payload.len());
        assert!(output_account.outstanding() > 0);
        drop(alias);
        assert_eq!(source_account.outstanding(), 0);
        assert_eq!(output_account.outstanding(), 0);
    }
}
