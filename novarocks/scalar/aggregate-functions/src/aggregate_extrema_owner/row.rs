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

//! A ROW extremum owns a position. The input owner keeps that position
//! addressable until the cursor reports another winner or drops its history.

use super::{ExtremaOperation, PreparedExtrema};
use crate::aggregate_window_adapter::stream::Fold;
use arrow_array::{Array, ArrayRef, UInt64Array};
use novarocks_functions::aggregate_scalar::ExtremaDirection;
use novarocks_functions::control_values::visit_indexed_value_offsets;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, PureCompileControl, WindowFrameExclusion,
};
use std::sync::Arc;

const VALUE: WindowArgument = WindowArgument::Logical(0);

#[derive(Debug)]
pub(crate) struct RowSelection {
    pub(crate) contract: Arc<AggregateCallContract>,
    order: ExtremaOrder,
    direction: ExtremaDirection,
}

pub(super) fn selection(
    source: &FunctionValueType,
    contract: Arc<AggregateCallContract>,
    operation: ExtremaOperation,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Arc<PreparedExtrema>, KernelFailure> {
    if contract.phase() != AggregateKernelPhase::Single
        || contract.state_input_type().is_some()
        || contract.distinct()
        || !contract.order_keys().is_empty()
    {
        return Err(invalid(
            "ROW MIN/MAX requires one unordered Single window argument",
        ));
    }
    if !contract.final_type().nullable()
        || !source.same_physical_binding_ignoring_root_nullability_observed(
            contract.final_type(),
            || work.step().map_err(compile_failure),
        )?
    {
        return Err(invalid(
            "ROW MIN/MAX result differs from its declared source",
        ));
    }
    let order = ExtremaOrder::prepare_row_window(source, || work.step().map_err(compile_failure))?
        .ok_or_else(|| invalid("ROW MIN/MAX requires a recursively orderable value"))?;
    let direction = match operation {
        ExtremaOperation::Min => ExtremaDirection::Minimum,
        ExtremaOperation::Max => ExtremaDirection::Maximum,
    };
    Ok(Arc::new(PreparedExtrema::Row(Arc::new(RowSelection {
        contract,
        order,
        direction,
    }))))
}

pub(super) fn prepare(
    selection: Arc<RowSelection>,
    contract: Arc<WindowCallContract>,
    control: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
    control
        .checkpoint(CompilePhase::FunctionSpecialization, 1)
        .map_err(compile_failure)?;
    if !contract
        .aggregate()
        .is_some_and(|source| Arc::ptr_eq(source, &selection.contract))
        || contract.options().ignore_nulls()
    {
        return Err(invalid(
            "ROW MIN/MAX requires its original Single aggregate and NULL rule",
        ));
    }
    Ok(Arc::new(RowWindow {
        selection,
        contract,
    }))
}

#[derive(Debug)]
struct RowWindow {
    selection: Arc<RowSelection>,
    contract: Arc<WindowCallContract>,
}

struct Winner {
    selection: Arc<RowSelection>,
    position: Option<usize>,
}

impl Winner {
    fn consider(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let (array, row) = input.value(VALUE, position)?;
        work.step()?;
        if array.is_null(row) {
            return Ok(());
        }
        if let Some(previous) = self.position {
            let (other, index) = input.value(VALUE, previous)?;
            let direction = self.selection.direction;
            let order = self.selection.order.compare(
                (array.as_ref(), row),
                (other.as_ref(), index),
                direction,
                work,
            )?;
            let replace = match direction {
                ExtremaDirection::Minimum => order.is_lt(),
                ExtremaDirection::Maximum => order.is_gt(),
            };
            if !replace {
                return Ok(());
            }
        }
        self.position = Some(position);
        Ok(())
    }
}

impl WindowAccumulator for Winner {
    fn reset(&mut self, _: &dyn KernelEvaluationControl) -> Result<(), WindowEvaluationFailure> {
        self.position = None;
        Ok(())
    }
    fn add(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let result = self.consider(input, position, &mut work);
        work.finish_result(result).map_err(Into::into)
    }
    fn finish(
        &mut self,
        _: &dyn WindowInputView,
        _: WindowRow,
        _: &dyn KernelEvaluationControl,
    ) -> Result<WindowRowResult, WindowEvaluationFailure> {
        Ok(match self.position {
            Some(position) => WindowRowResult::Source {
                channel: VALUE,
                position,
            },
            None => WindowRowResult::Null,
        })
    }
}

impl RowWindow {
    fn state(&self) -> Winner {
        Winner {
            selection: self.selection.clone(),
            position: None,
        }
    }
}

impl PreparedWindowKernel for RowWindow {
    fn access(&self) -> WindowAccess {
        WindowAccess::Frame
    }
    fn finalization(&self) -> WindowFinalization {
        WindowFinalization::Reusable
    }
    fn contract(&self) -> &Arc<WindowCallContract> {
        &self.contract
    }

    fn start_stream(
        self: Arc<Self>,
        _: WindowInvocationContext,
        class: WindowClass,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
        control.checkpoint(0)?;
        Ok(Fold::boxed(self.state(), self.as_ref(), class, allocator)?)
    }

    fn partition_retained_upper_bound(&self, _: usize) -> Result<usize, KernelFailure> {
        Ok(size_of::<Partition<'_>>())
    }

    fn begin_partition<'a>(
        self: Arc<Self>,
        input: WindowPartitionInput<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'a>, KernelFailure> {
        control.checkpoint(1)?;
        if !std::ptr::eq(input.full_input().contract(), self.contract.as_ref()) {
            return Err(invalid(
                "ROW MIN/MAX partition differs from its prepared window",
            ));
        }
        Ok(Box::new(Partition {
            window: self,
            input,
            closed: false,
        }))
    }
}

/// Complete, borrowed input also uses the winner and the frame fold. Only the
/// selected output page contributes to the Arrow take geometry.
struct Partition<'a> {
    window: Arc<RowWindow>,
    input: WindowPartitionInput<'a>,
    closed: bool,
}

impl Partition<'_> {
    fn address(
        &self,
        row: usize,
        cursor: &mut WindowFoldCursor,
        winner: &mut Winner,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<usize>, KernelFailure> {
        let raw = *self
            .input
            .frames()
            .get(row)
            .ok_or_else(|| invalid("ROW MIN/MAX output row outside partition"))?;
        let peers = self.input.peers();
        let ordinal = peers.partition_point(|peer| peer.end <= row);
        let peer = peers[ordinal];
        let exclusion = self
            .window
            .contract
            .options()
            .frame()
            .map_or(WindowFrameExclusion::NoOthers, |f| f.exclusion);
        let current = WindowRow {
            position: row,
            peer,
            peer_ordinal: ordinal,
            frame: WindowFrameRows::resolve(raw, peer, row, exclusion),
        };
        let input = self.input.full_input();
        match cursor.advance(
            winner,
            WindowFinalization::Reusable,
            &input,
            current,
            &mut WindowWork::new(&mut |n| n),
            control,
        ) {
            Ok(WindowProgress::Complete(WindowRowResult::Source { position, .. })) => Ok(Some(
                input.logical_arguments()[0].value_row(position, position),
            )),
            Ok(WindowProgress::Complete(WindowRowResult::Null)) => Ok(None),
            Err(WindowEvaluationFailure::Kernel(cause)) => Err(cause),
            _ => Err(internal(
                "ROW MIN/MAX did not produce a borrowed row or NULL",
            )),
        }
    }
}

impl WindowKernelPartition for Partition<'_> {
    fn visit_output_row_offsets(
        &self,
        row: usize,
        visit: &mut dyn FnMut(usize, usize) -> Result<(), KernelFailure>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let index = self.address(
            row,
            &mut WindowFoldCursor::default(),
            &mut self.window.state(),
            control,
        )?;
        if let Some(index) = index {
            let array = self.input.full_input().logical_arguments()[0].array();
            visit_indexed_value_offsets(array.as_ref(), index, 0, visit, control)?;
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
        let mut work = EvaluationCheckpoints::new(control);
        let result = (|| {
            let input = self.input.full_input();
            input.validate_output_selection(selection)?;
            if selection.len() > row_capacity {
                return Err(invalid("ROW MIN/MAX output exceeds its row grant"));
            }
            let source = input.logical_arguments()[0].array();
            let mut indices = Vec::new();
            work.flush()?;
            indices
                .try_reserve_exact(selection.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            let mut cursor = WindowFoldCursor::default();
            let mut winner = self.window.state();
            for row in selection.iter() {
                let address = self.address(row, &mut cursor, &mut winner, control)?;
                indices.push(address.map(|p| p as u64));
                work.step()?;
            }
            selected_copy::preflight_take(source.as_ref(), &indices, |opaque| {
                if opaque { work.flush() } else { work.step() }
            })
            .map_err(|e| e.into_kernel())?;
            work.flush()?;
            let array: ArrayRef =
                arrow_select::take::take(source.as_ref(), &UInt64Array::from(indices), None)
                    .map_err(|_| internal("ROW MIN/MAX selected copy failed"))?;
            work.flush()?;
            SelectedValues::try_new_observed::<KernelFailure>(
                selection,
                self.window.contract.result_type().data_type(),
                array,
                Box::default(),
                || work.step(),
            )
        })();
        let result = work.finish_result(result);
        self.closed = result.is_err();
        result
    }

    fn finish(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        if self.closed {
            return Err(KernelFailure::InstanceFailed);
        }
        self.closed = true;
        control.checkpoint(0)
    }

    fn retained_bytes(&self) -> usize {
        size_of::<Self>()
    }
}
