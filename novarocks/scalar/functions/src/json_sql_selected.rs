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

//! Selected SQL JSON operations with original host custody.

use std::sync::Arc;

use arrow_array::{ArrayRef, GenericBinaryArray, GenericStringArray, OffsetSizeTrait};
use arrow_buffer::{BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer};
use arrow_schema::DataType;
use novarocks_failure_types::FailureReason;
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};

use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::arrow_result_custody::retain_result_backing_direct;
use crate::json_value::{self, JsonWork};
use crate::kernel_control::{internal, invalid};
use crate::kernel_input::EvaluationCheckpoints;
use crate::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use crate::selected_copy::ByteViewOutputCharge;
use crate::selected_copy::{
    byte_view_write_failure as view_write_failure, observe_byte_view_work as observe_view_work,
};
use crate::{
    AggregateStateAllocator, DataFailureReason, KernelFailure, RowDataError, SelectedValues,
};

pub(crate) struct RowWork<'a, 'c> {
    pub(crate) work: &'a mut EvaluationCheckpoints<'c>,
    charge: &'a OpaqueRetainedCharge,
    output: Option<OpaqueReservation>,
}

impl<'a, 'c> RowWork<'a, 'c> {
    pub(crate) fn new(
        work: &'a mut EvaluationCheckpoints<'c>,
        charge: &'a OpaqueRetainedCharge,
    ) -> Self {
        Self {
            work,
            charge,
            output: None,
        }
    }
}

impl JsonWork for RowWork<'_, '_> {
    type Reservation = OpaqueReservation;

    fn step(&mut self) -> Result<(), KernelFailure> {
        self.work.step()
    }

    fn reserve(&mut self, bytes: usize) -> Result<Self::Reservation, KernelFailure> {
        self.work.flush()?;
        self.charge.reserve_operation(bytes)
    }

    fn reserve_output(&mut self, bytes: usize) -> Result<(), KernelFailure> {
        if self.output.is_some() {
            return Err(invalid(
                "SQL JSON row still owns a previous output reservation",
            ));
        }
        let reservation = self.reserve(bytes)?;
        self.output = Some(reservation);
        Ok(())
    }
}

use crate::json_sql::{add, reserve_vec, size};
pub(crate) fn assemble_bytes<'a, O: OffsetSizeTrait, T: AsRef<[u8]>>(
    ty: &DataType,
    selection: crate::Selection<'a>,
    inherited: &[RowDataError],
    suppress_own_data: bool,
    allocator: &HostAggregateAllocator,
    host: &Arc<dyn AggregateStateAllocator>,
    work: &mut EvaluationCheckpoints<'_>,
    evaluate: impl FnMut(usize, usize, &mut RowWork<'_, '_>) -> Result<Option<T>, RowFailure>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let offset_count = add(selection.len(), 1)?;
    let mut charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    let mut journal_charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    let row_charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    work.flush()?;
    let mut base =
        charge.reserve_operation(crate::scalar_output_resources::flat_arrow_output_peak(
            size::<O>(offset_count)?,
            selection.len(),
        )?)?;
    let mut offsets = reserve_vec::<O>(offset_count)?;
    let mut validity = BooleanBufferBuilder::new(selection.len());
    let mut payload = Vec::new();
    let mut null_count = 0;
    offsets.push(O::usize_as(0));

    let errors = evaluate_rows(
        selection,
        inherited,
        suppress_own_data,
        &row_charge,
        &mut journal_charge,
        work,
        evaluate,
        |result, work| {
            if let Some(bytes) = result.as_ref() {
                let bytes = bytes.as_ref();
                if ty == &DataType::Utf8 {
                    validate_output_utf8(bytes, work)?;
                }
                let next = add(payload.len(), bytes.len())?;
                O::from_usize(next).ok_or(KernelFailure::ResourceExhausted)?;
                if next > payload.capacity() {
                    let target = payload.capacity().checked_mul(2).unwrap_or(next).max(next);
                    work.flush()?;
                    let mut growth = charge.reserve_operation(target)?;
                    payload
                        .try_reserve_exact(target - payload.len())
                        .map_err(|_| KernelFailure::ResourceExhausted)?;
                    charge.reconcile_under_reservation(payload.capacity(), &mut growth)?;
                }
                for chunk in bytes.chunks(1024) {
                    work.step()?;
                    payload.extend_from_slice(chunk);
                }
                validity.append(true);
            } else {
                null_count += 1;
                validity.append(false);
            }
            offsets.push(O::from_usize(payload.len()).ok_or(KernelFailure::ResourceExhausted)?);
            Ok(())
        },
    )?;
    work.flush()?;
    // SAFETY: offsets begin at zero and each selected row appends a
    // representable payload length. Lengths never decrease.
    let offsets = unsafe { OffsetBuffer::new_unchecked(offsets.into()) };
    let payload = Buffer::from(payload);
    // SAFETY: the assembly increments null_count exactly when appending false.
    let nulls = (null_count != 0)
        .then(|| unsafe { NullBuffer::new_unchecked(validity.finish(), null_count) });
    let output: ArrayRef = if ty == &DataType::Utf8 {
        // SAFETY: each row starts at the previous checked payload extent,
        // contains validated UTF-8, and appended one matching validity bit.
        Arc::new(unsafe { GenericStringArray::<O>::new_unchecked(offsets, payload, nulls) })
    } else {
        // SAFETY: each row appends one checked extent and validity bit.
        Arc::new(unsafe { GenericBinaryArray::<O>::new_unchecked(offsets, payload, nulls) })
    };
    let output = retain_result_backing_direct(output, charge, &mut base, allocator.clone(), work)?;
    finish_rows(selection, ty, output.values, errors, &journal_charge, work)
}

fn finish_rows<'a>(
    selection: crate::Selection<'a>,
    ty: &DataType,
    output: ArrayRef,
    errors: Vec<RowDataError>,
    journal_charge: &OpaqueRetainedCharge,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let _compact_grant = if errors.len() != errors.capacity() {
        Some(journal_charge.reserve_operation(size::<RowDataError>(errors.len())?)?)
    } else {
        None
    };
    SelectedValues::try_new_observed(selection, ty, output, errors.into_boxed_slice(), || {
        work.step()
    })
}

pub(crate) fn assemble_view<'a, T: AsRef<[u8]>>(
    ty: &DataType,
    selection: crate::Selection<'a>,
    inherited: &[RowDataError],
    suppress_own_data: bool,
    host: &Arc<dyn AggregateStateAllocator>,
    work: &mut EvaluationCheckpoints<'_>,
    evaluate: impl FnMut(usize, usize, &mut RowWork<'_, '_>) -> Result<Option<T>, RowFailure>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let layout = ByteLayout::from_data_type(ty)
        .filter(|layout| layout.is_view())
        .ok_or_else(|| invalid("SQL JSON operation has an unexpected view result carrier"))?;
    let output_charge = ByteViewOutputCharge::new(Some(host))?;
    let row_charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    let mut journal_charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    let mut output = ValueBuilder::new(layout);
    let mut grow = |layout| output_charge.grow(layout);
    let errors = evaluate_rows(
        selection,
        inherited,
        suppress_own_data,
        &row_charge,
        &mut journal_charge,
        work,
        evaluate,
        |result, work| {
            match result {
                None => output.append_null(&mut grow, &mut |units| observe_view_work(work, units)),
                Some(bytes) if layout.is_utf8() => {
                    let bytes = bytes.as_ref();
                    validate_output_utf8(bytes, work)?;
                    // SAFETY: the original controlled UTF-8 validator just
                    // checked these immutable bytes.
                    let value = unsafe { std::str::from_utf8_unchecked(bytes) };
                    output.append_str(value, &mut grow, &mut |units| {
                        observe_view_work(work, units)
                    })
                }
                Some(bytes) => output.append_bytes(bytes.as_ref(), &mut grow, &mut |units| {
                    observe_view_work(work, units)
                }),
            }
            .map_err(view_write_failure)
        },
    )?;
    let output = output_charge.finish(output, work)?;
    finish_rows(selection, ty, output, errors, &journal_charge, work)
}

fn validate_output_utf8(
    bytes: &[u8],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    match json_value::validate_utf8(bytes, &mut || work.step()) {
        Ok(()) => Ok(()),
        Err(json_value::ObservedError::Control(cause)) => Err(cause),
        Err(json_value::ObservedError::Value(_)) => {
            Err(internal("SQL JSON renderer returned invalid UTF-8"))
        }
    }
}

fn evaluate_rows<T>(
    selection: crate::Selection<'_>,
    inherited: &[RowDataError],
    suppress_own_data: bool,
    charge: &OpaqueRetainedCharge,
    journal_charge: &mut OpaqueRetainedCharge,
    work: &mut EvaluationCheckpoints<'_>,
    mut evaluate: impl FnMut(usize, usize, &mut RowWork<'_, '_>) -> Result<Option<T>, RowFailure>,
    mut append: impl FnMut(Option<T>, &mut EvaluationCheckpoints<'_>) -> Result<(), KernelFailure>,
) -> Result<Vec<RowDataError>, KernelFailure> {
    let mut errors = Vec::new();
    let mut diagnostic_bytes = 0usize;
    let mut inherited = inherited.iter().peekable();
    for (ordinal, batch_row) in selection.iter().enumerate() {
        let mut row = RowWork::new(work, charge);
        row.step()?;
        let inherited_error = if inherited
            .peek()
            .is_some_and(|error| error.selected_ordinal() == ordinal)
        {
            inherited.next()
        } else {
            None
        };
        let mut own_error = None;
        let result = if inherited_error.is_some() {
            None
        } else {
            match evaluate(ordinal, batch_row, &mut row) {
                Ok(value) => value,
                Err(RowFailure::Outer(cause)) => return Err(cause),
                Err(RowFailure::Data { .. }) if suppress_own_data => None,
                Err(RowFailure::Data { reason, message }) => {
                    own_error = Some((reason, message));
                    None
                }
            }
        };
        let message_bytes = inherited_error
            .map(|error| error.message().len())
            .or_else(|| own_error.map(|(_, message)| message.len()));
        if let Some(message_bytes) = message_bytes {
            let message_bytes = message_bytes.min(crate::MAX_ROW_ERROR_MESSAGE_BYTES);
            let next_capacity = if errors.len() == errors.capacity() {
                errors
                    .capacity()
                    .checked_mul(2)
                    .ok_or(KernelFailure::ResourceExhausted)?
                    .max(1)
            } else {
                errors.capacity()
            };
            let growing = next_capacity > errors.capacity();
            // The previous stock stays charged while the new journal or
            // diagnostic is being allocated.
            let request = if growing {
                add(size::<RowDataError>(next_capacity)?, message_bytes)?
            } else {
                message_bytes
            };
            row.work.flush()?;
            let mut grant = journal_charge.reserve_operation(request)?;
            if growing {
                errors
                    .try_reserve_exact(next_capacity - errors.len())
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
            }
            if let Some(error) = inherited_error {
                errors.push(error.clone());
            }
            if let Some((reason, message)) = own_error {
                errors.push(RowDataError::with_reason(
                    ordinal,
                    DataFailureReason::Domain(reason),
                    message,
                ));
            }
            diagnostic_bytes = add(diagnostic_bytes, message_bytes)?;
            let stock = add(size::<RowDataError>(errors.capacity())?, diagnostic_bytes)?;
            journal_charge.reconcile_under_reservation(stock, &mut grant)?;
        }
        let _output_charge = row.output.take();
        append(result, row.work)?;
    }

    if inherited.next().is_some() {
        return Err(invalid("SQL JSON row journal exceeds the selected input"));
    }
    Ok(errors)
}

pub(crate) enum RowFailure {
    Data {
        reason: FailureReason,
        message: &'static str,
    },
    Outer(KernelFailure),
}

impl From<KernelFailure> for RowFailure {
    fn from(value: KernelFailure) -> Self {
        Self::Outer(value)
    }
}

impl From<json_value::JsonValueError> for RowFailure {
    fn from(value: json_value::JsonValueError) -> Self {
        Self::Outer(KernelFailure::from_domain(value))
    }
}
