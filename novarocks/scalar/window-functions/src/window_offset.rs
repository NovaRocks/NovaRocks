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

//! LEAD/LAG positions on retained segments and single-partition inputs.
//! Offsets come from the exact BIGINT argument or the default of one.

use crate::window_selection::{
    MissingPosition, NonNullPositions, OFFSET, VALUE, non_null_positions,
};
use arrow_array::{Array, ArrayRef, Int64Array, UInt64Array};
use novarocks_functions::control_values::{
    AssemblyPlan, assemble_indexed_values_in, assemble_values, normalize_indexed_value_in,
    visit_indexed_value_offsets,
};
use novarocks_functions::kernel_control::{
    KernelControlObservation, internal, invalid, invalid_function_argument,
};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use novarocks_functions::{
    AggregateStateAllocator, EvaluatedArgument, KernelEvaluationControl, KernelFailure,
    PreparedWindowKernel, SelectedValues, Selection, WindowArgument, WindowCallContract,
    WindowClass, WindowEvaluationFailure, WindowHistory, WindowInputView, WindowInvocationContext,
    WindowKernelPartition, WindowPartitionInput, WindowPartitionRetention, WindowProgress,
    WindowRow, WindowRowCursor, WindowRowResult, WindowWork,
};
use std::{alloc::Layout, ops::Range, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OffsetOperation {
    Lead,
    Lag,
}

#[derive(Debug)]
pub(super) struct PreparedOffset {
    pub(super) contract: Arc<WindowCallContract>,
    pub(super) operation: OffsetOperation,
    pub(super) offset: Option<i64>,
}

fn checked_offset(array: &ArrayRef, address: usize) -> Result<i64, KernelFailure> {
    let values = array
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| invalid("LEAD/LAG offset requires its selected BIGINT carrier"))?;
    if values.is_null(address) {
        return Err(invalid_function_argument(
            "LEAD/LAG offset must not be NULL",
        ));
    }
    let offset = values.value(address);
    if offset < 0 {
        return Err(invalid_function_argument(
            "LEAD/LAG offset must be non-negative",
        ));
    }
    Ok(offset)
}

impl OffsetOperation {
    fn target(
        self,
        row: usize,
        offset: i64,
        rows: usize,
        non_null: Option<&[usize]>,
    ) -> Option<usize> {
        let offset = usize::try_from(offset).ok()?;
        if offset == 0 {
            return Some(row);
        }
        if let Some(positions) = non_null {
            let rank = match self {
                Self::Lag => positions
                    .partition_point(|&p| p < row)
                    .checked_sub(offset)?,
                Self::Lead => positions
                    .partition_point(|&p| p <= row)
                    .checked_add(offset - 1)?,
            };
            positions.get(rank).copied()
        } else {
            match self {
                Self::Lag => row.checked_sub(offset),
                Self::Lead => row.checked_add(offset).filter(|&p| p < rows),
            }
        }
    }
}

struct OffsetCursor {
    prepared: Arc<PreparedOffset>,
    missing: MissingPosition,
    positions: Option<NonNullPositions>,
    pending_offset: Option<i64>,
    next: usize,
    _body: OpaqueReservation,
}

impl WindowRowCursor for OffsetCursor {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        control.checkpoint(1)?;
        let offset = match self.pending_offset.or(self.prepared.offset) {
            Some(n) => n,
            None => {
                let (array, address) = input.value(OFFSET, row.position)?;
                checked_offset(array, address)?
            }
        };
        let positions = if offset != 0
            && let Some(index) = &mut self.positions
        {
            match index.advance(input, visits, control)? {
                WindowProgress::Complete(positions) => Some(positions),
                WindowProgress::Pending => {
                    self.pending_offset = Some(offset);
                    return Ok(WindowProgress::Pending);
                }
            }
        } else {
            None
        };
        self.pending_offset = None;
        self.next = row.position + 1;
        let result =
            match self
                .prepared
                .operation
                .target(row.position, offset, input.rows(), positions)
            {
                Some(position) => WindowRowResult::Source {
                    channel: VALUE,
                    position,
                },
                None if self.prepared.contract.logical_argument_types().len() == 3 => {
                    WindowRowResult::Source {
                        channel: WindowArgument::Logical(2),
                        position: row.position,
                    }
                }
                None => self.missing.result(input, row.position, control)?,
            };
        Ok(WindowProgress::Complete(result))
    }

    fn history(&self, channel: WindowArgument) -> WindowHistory {
        if channel != VALUE {
            return WindowHistory::default();
        }
        let from = match self.prepared.access() {
            novarocks_functions::WindowAccess::Lag(n) if n > 0 => Some(
                self.next
                    .saturating_sub(usize::try_from(n).unwrap_or(usize::MAX)),
            ),
            novarocks_functions::WindowAccess::Partition => Some(0),
            _ => None,
        };
        WindowHistory {
            from,
            selected: None,
        }
    }
}

struct OffsetChannel {
    array: ArrayRef,
    broadcast_row: Option<usize>,
}

impl OffsetChannel {
    fn new(argument: EvaluatedArgument<'_>) -> Self {
        let broadcast_row = match argument {
            EvaluatedArgument::Column(_) | EvaluatedArgument::SelectedColumn(_) => None,
            EvaluatedArgument::Scalar(_)
            | EvaluatedArgument::Constant(_)
            | EvaluatedArgument::ConstantView(_) => Some(argument.value_row(0, 0)),
        };
        Self {
            array: Arc::clone(argument.array()),
            broadcast_row,
        }
    }

    fn value_row(&self, row: usize) -> usize {
        self.broadcast_row.unwrap_or(row)
    }
}

struct OffsetPartition {
    prepared: Arc<PreparedOffset>,
    source: OffsetChannel,
    default: Option<OffsetChannel>,
    distance: Option<OffsetChannel>,
    positions: Option<Vec<usize>>,
    rows: usize,
    allocator: Option<Arc<dyn AggregateStateAllocator>>,
    _position_reservation: Option<OpaqueReservation>,
    retained: usize,
    closed: bool,
}

fn reserve<T>(rows: usize, work: &mut EvaluationCheckpoints<'_>) -> Result<Vec<T>, KernelFailure> {
    Layout::array::<T>(rows).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let mut values = Vec::new();
    values
        .try_reserve_exact(rows)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    Ok(values)
}

fn copy_plan(
    input: &ArrayRef,
    indices: &[Option<u64>],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    // These are actual delegated take-plan scratch and UInt64 values/bitmap
    // representations. They do not authorize the Arrow copy's host MEM scope.
    Layout::array::<Range<usize>>(indices.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
    Layout::array::<u64>(indices.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
    let bitmap = indices
        .len()
        .checked_add(7)
        .ok_or(KernelFailure::ResourceExhausted)?
        / 8;
    Layout::array::<u8>(bitmap).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    match novarocks_functions::selected_copy::preflight_take(input.as_ref(), indices, |opaque| {
        if opaque { work.flush() } else { work.step() }
    }) {
        Ok(()) => work.flush(),
        Err(source) => Err(source.into_kernel()),
    }
}

impl PreparedWindowKernel for PreparedOffset {
    fn start_stream(
        self: Arc<Self>,
        _: WindowInvocationContext,
        _: WindowClass,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
        control.checkpoint(0)?;
        Ok(Box::new(OffsetCursor {
            _body: crate::window_selection::reserve_body::<OffsetCursor>(allocator.clone())?,
            missing: MissingPosition::new(&self.contract),
            positions: self
                .contract
                .options()
                .ignore_nulls()
                .then(|| NonNullPositions::new(allocator)),
            prepared: self,
            pending_offset: None,
            next: 0,
        }))
    }

    fn access(&self) -> novarocks_functions::WindowAccess {
        use novarocks_functions::WindowAccess;
        match (
            self.contract.options().ignore_nulls(),
            self.offset.and_then(|n| u64::try_from(n).ok()),
        ) {
            (false, Some(n)) => match self.operation {
                OffsetOperation::Lead => WindowAccess::Lead(n),
                OffsetOperation::Lag => WindowAccess::Lag(n),
            },
            _ => WindowAccess::Partition,
        }
    }

    fn contract(&self) -> &Arc<WindowCallContract> {
        &self.contract
    }
    fn partition_retained_upper_bound(&self, rows: usize) -> Result<usize, KernelFailure> {
        let layout = Layout::array::<usize>(rows).map_err(|_| KernelFailure::ResourceExhausted)?;
        let heap = if self.contract.options().ignore_nulls() {
            layout.size()
        } else {
            0
        };
        size_of::<OffsetPartition>()
            .checked_add(heap)
            .ok_or(KernelFailure::ResourceExhausted)
    }
    fn partition_retention(&self, rows: usize) -> Result<WindowPartitionRetention, KernelFailure> {
        if self.supports_owned_partition() {
            Ok(WindowPartitionRetention::AllocationTracked)
        } else {
            self.partition_retained_upper_bound(rows)
                .map(|bytes| WindowPartitionRetention::RowBounded { bytes })
        }
    }
    fn supports_owned_partition(&self) -> bool {
        self.contract.logical_argument_types().len() == 3
    }
    fn begin_owned_partition_evaluated(
        self: Arc<Self>,
        input: WindowPartitionInput<'_>,
        _context: WindowInvocationContext,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition>, WindowEvaluationFailure> {
        Ok(self.begin_offset_partition(input, Some(allocator), control)?)
    }
    fn begin_partition_evaluated<'input>(
        self: Arc<Self>,
        input: WindowPartitionInput<'input>,
        _context: WindowInvocationContext,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'input>, WindowEvaluationFailure> {
        let allocator = if self.supports_owned_partition() {
            Some(allocator.ok_or_else(|| {
                invalid("three-argument LEAD/LAG requires its original host allocator")
            })?)
        } else {
            None
        };
        Ok(self.begin_offset_partition(input, allocator, control)?)
    }
    fn begin_partition<'a>(
        self: Arc<Self>,
        input: WindowPartitionInput<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'a>, KernelFailure> {
        self.begin_offset_partition(input, None, control)
    }
}

impl PreparedOffset {
    fn begin_offset_partition(
        self: Arc<Self>,
        input: WindowPartitionInput<'_>,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition>, KernelFailure> {
        let three_arguments = self.supports_owned_partition();
        let observation = KernelControlObservation::new(control);
        let control: &dyn KernelEvaluationControl = &observation;
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        let result = (|| {
            let same = std::ptr::eq(input.full_input().contract(), self.contract.as_ref());
            work.step()?;
            if !same {
                return Err(invalid(
                    "window offset partition differs from its original prepared contract",
                ));
            }
            let rows = input.full_input().partition_rows();
            let retained = self.partition_retained_upper_bound(rows)?;
            let charge = allocator
                .as_ref()
                .map(|host| OpaqueRetainedCharge::try_new(Arc::clone(host)))
                .transpose()?;
            let position_reservation = charge
                .as_ref()
                .map(|charge| charge.reserve_operation(retained))
                .transpose()?;
            let arguments = input.full_input().logical_arguments();
            let mut source = OffsetChannel::new(arguments[0]);
            let mut default = arguments.get(2).copied().map(OffsetChannel::new);
            let distance = if self.offset.is_none() {
                Some(OffsetChannel::new(arguments[1]))
            } else {
                None
            };
            let positions = self
                .contract
                .options()
                .ignore_nulls()
                .then(|| non_null_positions(arguments[0], rows, &mut work))
                .transpose()?;
            // The complete-input contract checks errors for every row, even
            // with sparse output. A repeated address has no cumulative layout
            // until the actual output page is chosen.
            let mut missing = false;
            for row in 0..rows {
                let offset = if let Some(channel) = &distance {
                    checked_offset(&channel.array, channel.value_row(row))?
                } else {
                    self.offset.expect("prepared default or constant offset")
                };
                missing |= self
                    .operation
                    .target(row, offset, rows, positions.as_deref())
                    .is_none();
                work.step()?;
            }
            if missing && default.is_none() {
                copy_plan(&source.array, &[None], &mut work)?;
            }
            if let (Some(default), Some(allocator)) = (&mut default, &allocator) {
                let result = self.contract.result_type().data_type();
                source.array = normalize_indexed_value_in(
                    &source.array,
                    result,
                    Arc::clone(allocator),
                    control,
                )?;
                default.array = normalize_indexed_value_in(
                    &default.array,
                    result,
                    Arc::clone(allocator),
                    control,
                )?;
            }
            work.flush()?;
            let partition = Box::new(OffsetPartition {
                prepared: self,
                source,
                default,
                distance,
                positions,
                rows,
                allocator,
                _position_reservation: position_reservation,
                retained,
                closed: false,
            }) as Box<dyn WindowKernelPartition>;
            work.flush()?;
            Ok(partition)
        })();
        if three_arguments {
            observation.finish(work.finish_result(result))
        } else {
            if result.as_ref().is_err_and(KernelFailure::is_interruption) {
                return result;
            }
            work.finish()?;
            observation.finish(result)
        }
    }
}

impl OffsetPartition {
    fn result_source(
        &self,
        row: usize,
    ) -> Result<Option<(usize, &ArrayRef, usize)>, KernelFailure> {
        if row >= self.rows {
            return Err(invalid(
                "window offset result row differs from its partition",
            ));
        }
        let offset = if let Some(channel) = &self.distance {
            checked_offset(&channel.array, channel.value_row(row))?
        } else {
            self.prepared
                .offset
                .expect("prepared default or constant offset")
        };
        if let Some(position) =
            self.prepared
                .operation
                .target(row, offset, self.rows, self.positions.as_deref())
        {
            return Ok(Some((
                0,
                &self.source.array,
                self.source.value_row(position),
            )));
        }
        Ok(self
            .default
            .as_ref()
            .map(|default| (1, &default.array, default.value_row(row))))
    }
}

impl WindowKernelPartition for OffsetPartition {
    fn visit_output_row_offsets(
        &self,
        row: usize,
        visit: &mut dyn FnMut(usize, usize) -> Result<(), KernelFailure>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        if let Some((_, source, index)) = self.result_source(row)? {
            visit_indexed_value_offsets(source.as_ref(), index, 0, visit, control)?;
        }
        Ok(())
    }
    fn evaluate<'s>(
        &mut self,
        selection: Selection<'s>,
        row_capacity: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'s>, KernelFailure> {
        if self.closed {
            return Err(KernelFailure::InstanceFailed);
        }
        let observation = KernelControlObservation::new(control);
        let control: &dyn KernelEvaluationControl = &observation;
        let result = (|| {
            control.checkpoint(0)?;
            let mut work = EvaluationCheckpoints::new(control);
            let result = (|| {
                let shape = selection.batch_rows() == self.rows && selection.len() <= row_capacity;
                work.step()?;
                if !shape {
                    return Err(invalid(
                        "window offset output differs from its partition or host row grant",
                    ));
                }
                let result_type = self.prepared.contract.result_type().data_type();
                let copied = if let Some(default) = &self.default {
                    let choice_bytes = Layout::array::<Option<(usize, usize)>>(selection.len())
                        .map_err(|_| KernelFailure::ResourceExhausted)?
                        .size();
                    let _choice_reservation = self
                        .allocator
                        .as_ref()
                        .map(|host| {
                            OpaqueRetainedCharge::try_new(Arc::clone(host))?
                                .reserve_operation(choice_bytes)
                        })
                        .transpose()?;
                    let mut choices =
                        reserve::<Option<(usize, usize)>>(selection.len(), &mut work)?;
                    for row in selection.iter() {
                        choices.push(
                            self.result_source(row)?
                                .map(|(source, _, index)| (source, index)),
                        );
                        work.step()?;
                    }
                    work.flush()?;
                    let sources = [Some(&self.source.array), Some(&default.array)];
                    let copied = if let Some(allocator) = &self.allocator {
                        assemble_indexed_values_in(
                            result_type,
                            &sources,
                            &choices,
                            Arc::clone(allocator),
                            control,
                        )?
                    } else {
                        assemble_values(
                            AssemblyPlan::Indexed {
                                result_type,
                                sources: &sources,
                                choices: &choices,
                            },
                            control,
                        )
                        .map_err(|error| error.into_kernel())?
                    };
                    work.flush()?;
                    copied
                } else {
                    let mut indices = reserve::<Option<u64>>(selection.len(), &mut work)?;
                    for row in selection.iter() {
                        indices.push(
                            self.result_source(row)?
                                .map(|(_, _, index)| u64::try_from(index))
                                .transpose()
                                .map_err(|_| KernelFailure::ResourceExhausted)?,
                        );
                        work.step()?;
                    }
                    copy_plan(&self.source.array, &indices, &mut work)?;
                    work.flush()?;
                    let indices = UInt64Array::from(indices);
                    work.flush()?;
                    let copied =
                        arrow_select::take::take(self.source.array.as_ref(), &indices, None);
                    work.flush()?;
                    copied.map_err(|_| internal("window offset Arrow take failed"))?
                };
                SelectedValues::try_new_observed::<KernelFailure>(
                    selection,
                    result_type,
                    copied,
                    Box::default(),
                    || work.step(),
                )
            })();
            if self.default.is_some() {
                work.finish_result(result)
            } else {
                if result.as_ref().is_err_and(KernelFailure::is_interruption) {
                    return result;
                }
                work.finish()?;
                result
            }
        })();
        let result = observation.finish(result);
        if result.is_err() {
            self.closed = true;
        }
        result
    }

    fn finish(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        if self.closed {
            return Err(KernelFailure::InstanceFailed);
        }
        self.closed = true;
        control.checkpoint(0)?;
        EvaluationCheckpoints::new(control).finish()
    }

    fn retained_bytes(&self) -> usize {
        self.retained
    }
}

#[cfg(test)]
#[path = "window_offset_tests.rs"]
mod tests;
