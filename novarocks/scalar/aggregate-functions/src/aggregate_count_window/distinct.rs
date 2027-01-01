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

//! Exact window counts consume the projected input once on entry and once on
//! retraction. Only the distinct cardinality is visible after a complete step.

use super::observed;
use crate::aggregate_window_adapter::stream::{Retention, reserve_body};
use crate::aggregate_window_distinct::{Change, Contribution, Distinct};
use novarocks_functions::aggregate_distinct_key;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_values::aggregate_basic::{BasicValue, read_basic_value};
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::kernel_input::{EvaluationCheckpoints, logical_is_null};
use novarocks_functions::opaque_memory::OpaqueReservation;
use novarocks_functions::*;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use novarocks_value_arrays::hash_eq::PreparedKeyOperations;
use std::sync::Arc;

#[derive(Debug)]
struct Prepared {
    contract: Arc<WindowCallContract>,
    // COUNT_IF needs just the multiplicity of TRUE.
    key: Option<PreparedKeyOperations>,
}

pub(crate) fn prepare(
    source: &Arc<AggregateCallContract>,
    contract: Arc<WindowCallContract>,
    conditional: bool,
    control: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
        .map_err(compile_failure)?;
    let result = (|| {
        if !contract
            .aggregate()
            .is_some_and(|original| Arc::ptr_eq(original, source))
            || source.phase() != AggregateKernelPhase::Single
            || !source.order_keys().is_empty()
            || source.logical_argument_types().len() != 1
            || contract.options().ignore_nulls()
        {
            return Err(invalid(
                "DISTINCT window count requires one Single input without ordering channels",
            ));
        }
        let key = if conditional {
            None
        } else {
            Some(aggregate_distinct_key::prepare(
                source
                    .logical_argument_types()
                    .next()
                    .expect("one count input"),
                &mut work,
            )?)
        };
        Ok(Arc::new(Prepared { contract, key }) as Arc<dyn PreparedWindowKernel>)
    })();
    work.finish_result(result, compile_failure)
}

// EXCLUDE TIES leaves at most a prefix, the current row and a suffix.
// A contiguous move needs only a removal and an addition.
struct Pending {
    ranges: [(Change, WindowRowRange); 3],
    index: usize,
    clearing: bool,
    first: bool,
}
impl Pending {
    fn new() -> Self {
        Self {
            ranges: [(Change::Add, WindowRowRange { start: 0, end: 0 }); 3],
            index: 0,
            clearing: false,
            first: true,
        }
    }

    fn schedule(old: Option<WindowFrameRows>, frame: WindowFrameRows) -> Self {
        let mut pending = Self::new();
        match WindowFrameUpdate::between(old, frame, false) {
            WindowFrameUpdate::Unchanged => {}
            WindowFrameUpdate::Append(range) => pending.ranges[0].1 = range,
            WindowFrameUpdate::Rebuild => {
                // Retraction is exact for counts. Visit neither the intersection
                // nor the gap between disjoint frames. An empty target needs
                // no old input: retire the owned keys instead.
                if let Some(previous) = old
                    && !previous.has_exclusion()
                    && !frame.has_exclusion()
                {
                    let (a, b) = (previous.raw(), frame.raw());
                    if b.start < b.end && a.start <= b.start && a.end <= b.end {
                        pending.ranges[0] = (
                            Change::Remove,
                            WindowRowRange {
                                start: a.start,
                                end: a.end.min(b.start),
                            },
                        );
                        pending.ranges[1].1 = WindowRowRange {
                            start: a.end.max(b.start),
                            end: b.end,
                        };
                        return pending;
                    }
                }
                pending.clearing = old.is_some();
                for (step, range) in pending.ranges.iter_mut().zip(frame.segments()) {
                    step.1 = range;
                }
            }
        }
        pending
    }

    fn visit(&mut self, work: &mut WindowWork<'_>) -> bool {
        std::mem::take(&mut self.first) || work.visit()
    }
}

struct Cursor {
    prepared: Arc<Prepared>,
    retention: Retention,
    keys: Option<Distinct>,
    total: i64,
    last: Option<WindowFrameRows>,
    pending: Option<Pending>,
    _body: OpaqueReservation,
}

impl Cursor {
    fn new(
        prepared: Arc<Prepared>,
        class: WindowClass,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        control.checkpoint(0)?;
        let keys = if prepared.key.is_some() {
            Some(Distinct::new(HostAggregateAllocator::try_new(
                host.clone(),
            )?))
        } else {
            None
        };
        Ok(Self {
            retention: Retention::new(&prepared.contract, class),
            prepared,
            keys,
            total: 0,
            last: None,
            pending: None,
            _body: reserve_body::<Self>(host)?,
        })
    }

    fn update(
        &mut self,
        input: &dyn WindowInputView,
        p: usize,
        change: Change,
        checks: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let (array, row) = input.value(WindowArgument::Logical(0), p)?;
        if let Some(keys) = &mut self.keys {
            if logical_is_null(array.as_ref(), row, 1, checks)? {
                return Ok(());
            }
            if keys.update(
                self.prepared.key.as_slice(),
                |_| Ok((array, row)),
                change,
                checks,
            )? == Contribution::Repeated
            {
                return Ok(());
            }
        } else {
            match read_basic_value(array.as_ref(), row, checks)? {
                Some(BasicValue::Boolean(true)) => {}
                Some(BasicValue::Boolean(false)) | None => return Ok(()),
                _ => return Err(internal("COUNT_IF requires a boolean input")),
            }
        }
        self.total = match change {
            Change::Add => self
                .total
                .checked_add(1)
                .ok_or(KernelFailure::ResourceExhausted)?,
            Change::Remove if self.total > 0 => self.total - 1,
            Change::Remove => return Err(internal("missing DISTINCT window contribution")),
        };
        Ok(())
    }

    fn advance_frame(
        &mut self,
        input: &dyn WindowInputView,
        frame: WindowFrameRows,
        work: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<i64>, KernelFailure> {
        control.checkpoint(0)?;
        let mut pending = if let Some(pending) = self.pending.take() {
            pending
        } else {
            let pending = Pending::schedule(self.last, frame);
            if pending.clearing {
                self.total = 0;
                if let Some(keys) = &mut self.keys {
                    keys.begin_clear();
                }
            }
            pending
        };
        let mut checks = EvaluationCheckpoints::new(control);
        if pending.clearing
            && let Some(keys) = &mut self.keys
        {
            loop {
                if !pending.visit(work) {
                    self.pending = Some(pending);
                    checks.flush()?;
                    return Ok(WindowProgress::Pending);
                }
                checks.step()?;
                if keys.clear_step() {
                    break;
                }
            }
            pending.clearing = false;
        }
        while pending.index < pending.ranges.len() {
            let (change, range) = pending.ranges[pending.index];
            if range.start == range.end {
                pending.index += 1;
                continue;
            }
            if !pending.visit(work) {
                self.pending = Some(pending);
                checks.flush()?;
                return Ok(WindowProgress::Pending);
            }
            work.with_contribution(range.start, || {
                self.update(input, range.start, change, &mut checks)
            })?;
            pending.ranges[pending.index].1.start += 1;
        }
        checks.flush()?;
        self.last = Some(frame);
        Ok(WindowProgress::Complete(if self.keys.is_some() {
            self.total
        } else {
            i64::from(self.total > 0)
        }))
    }
}

impl WindowRowCursor for Cursor {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        work: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        Ok(match self.advance_frame(input, row.frame, work, control)? {
            WindowProgress::Pending => WindowProgress::Pending,
            WindowProgress::Complete(n) => WindowProgress::Complete(WindowRowResult::Int64(n)),
        })
    }
    fn history(&self, _: WindowArgument) -> WindowHistory {
        self.last.map_or_else(WindowHistory::default, |frame| {
            self.retention.history(frame)
        })
    }
}

impl PreparedWindowKernel for Prepared {
    fn contract(&self) -> &Arc<WindowCallContract> {
        &self.contract
    }
    fn access(&self) -> WindowAccess {
        WindowAccess::Frame
    }
    fn finalization(&self) -> WindowFinalization {
        WindowFinalization::Reusable
    }
    fn start_stream(
        self: Arc<Self>,
        _: WindowInvocationContext,
        class: WindowClass,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
        Ok(Box::new(Cursor::new(self, class, host, control)?))
    }
    fn partition_retention(&self, _: usize) -> Result<WindowPartitionRetention, KernelFailure> {
        Ok(WindowPartitionRetention::AllocationTracked)
    }
    fn partition_retained_upper_bound(&self, _: usize) -> Result<usize, KernelFailure> {
        Err(invalid("DISTINCT count requires a host allocator"))
    }
    fn begin_partition<'a>(
        self: Arc<Self>,
        _: WindowPartitionInput<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'a>, KernelFailure> {
        control.checkpoint(0)?;
        Err(invalid("DISTINCT count requires a host allocator"))
    }
    fn begin_partition_evaluated<'a>(
        self: Arc<Self>,
        input: WindowPartitionInput<'a>,
        _: WindowInvocationContext,
        host: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'a>, WindowEvaluationFailure> {
        let host = host.ok_or_else(|| invalid("DISTINCT count requires a host allocator"))?;
        let full = input.full_input();
        if !std::ptr::eq(full.contract(), self.contract.as_ref()) {
            return Err(invalid("DISTINCT count partition contract differs").into());
        }
        let mut values = WindowInvocationScratch::try_with_capacity(
            full.partition_rows(),
            host.clone(),
            control,
        )?;
        let mut cursor = Cursor::new(self, WindowClass::Partition, host.clone(), control)?;
        let mut grant = |n| n;
        let mut work = WindowWork::new(&mut grant);
        for frame in input.retained_frames() {
            let WindowProgress::Complete(n) =
                cursor.advance_frame(&full, frame, &mut work, control)?
            else {
                return Err(internal("unlimited window count work was exhausted").into());
            };
            values.try_push(n, control)?;
        }
        Ok(Box::new(Partition {
            values,
            closed: false,
            _body: reserve_body::<Partition>(host)?,
        }))
    }
}

struct Partition {
    values: WindowInvocationScratch<i64>,
    closed: bool,
    _body: OpaqueReservation,
}
impl WindowKernelPartition for Partition {
    fn evaluate<'a>(
        &mut self,
        selection: Selection<'a>,
        capacity: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        if self.closed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = observed(control, |checks, _| {
            if selection.batch_rows() != self.values.len() || selection.len() > capacity {
                return Err(invalid(
                    "DISTINCT count output differs from its partition or row grant",
                ));
            }
            let mut values = super::reserve(selection.len(), checks)?;
            for row in selection.iter() {
                values.push(self.values[row]);
                checks.step()?;
            }
            let result = Arc::new(arrow_array::Int64Array::from(values));
            SelectedValues::try_new_observed(
                selection,
                &arrow_schema::DataType::Int64,
                result,
                Box::default(),
                || checks.step(),
            )
        });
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
        control.checkpoint(0)
    }
    fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.values.retained_bytes()
    }
}

#[cfg(test)]
mod tests;
