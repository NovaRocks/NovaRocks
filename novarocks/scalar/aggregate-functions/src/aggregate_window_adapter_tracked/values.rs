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
//! Selected value owners receive contributions in final encounter order.
//! Retained sources and checked results have separate lifetimes.

use super::*;
use novarocks_functions::selected_copy::{ByteCopyValue, ExtendSegment, copy_owned_byte_rows_in};

pub(super) fn start(
    prepared: Arc<PreparedTrackedWindow<TrackedWindowOwner>>,
    class: WindowClass,
    host: Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
    control.checkpoint(0)?;
    match &prepared.owner {
        TrackedWindowOwner::Utf8Extrema(kernel) => {
            let state = Extrema {
                kernel: kernel.clone(),
                winner: None,
            };
            stream::start(prepared, class, host, state)
        }
        TrackedWindowOwner::Array(_) => {
            let allocator = HostAggregateAllocator::try_new_with_journal(host.clone())?;
            let mut extents = scratch(prepared.offsets, &allocator)?;
            extents.resize(prepared.offsets, 0usize);
            let state = Elements {
                contract: prepared.contract.clone(),
                extents,
                positions: scratch(0, &allocator)?,
                allocator,
                host: host.clone(),
            };
            stream::start(prepared, class, host, state)
        }
        TrackedWindowOwner::Listagg(_) => {
            let allocator = HostAggregateAllocator::try_new_with_journal(host.clone())?;
            let state = Listagg {
                contract: prepared.contract.clone(),
                emission: listagg_emission::WindowListagg::new(allocator),
                host: host.clone(),
            };
            stream::start(prepared, class, host, state)
        }
    }
}

struct Extrema {
    kernel: Arc<PreparedExtrema>,
    winner: Option<usize>,
}

impl WindowAccumulator for Extrema {
    fn reset(&mut self, _: &dyn KernelEvaluationControl) -> Result<(), WindowEvaluationFailure> {
        self.winner = None;
        Ok(())
    }
    fn add(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        let PreparedExtrema::Bytes(kernel) = self.kernel.as_ref() else {
            return Err(internal("VARCHAR window uses a foreign extrema owner").into());
        };
        let channel = WindowArgument::Logical(0);
        let candidate = input.value(channel, position)?;
        let current = self
            .winner
            .map(|row| input.value(channel, row))
            .transpose()?;
        if observed(control, |work, _| {
            kernel.window_wins(candidate, current, work)
        })? {
            self.winner = Some(position);
        }
        Ok(())
    }
    fn finish(
        &mut self,
        _: &dyn WindowInputView,
        _: WindowRow,
        _: &dyn KernelEvaluationControl,
    ) -> Result<WindowRowResult, WindowEvaluationFailure> {
        Ok(match self.winner {
            Some(position) => WindowRowResult::Source {
                channel: WindowArgument::Logical(0),
                position,
            },
            None => WindowRowResult::Null,
        })
    }
}

struct Listagg {
    contract: Arc<WindowCallContract>,
    emission: listagg_emission::WindowListagg<HostAggregateAllocator>,
    host: Arc<dyn AggregateStateAllocator>,
}

impl WindowAccumulator for Listagg {
    fn reset(&mut self, _: &dyn KernelEvaluationControl) -> Result<(), WindowEvaluationFailure> {
        self.emission.reset();
        Ok(())
    }
    fn add(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        observed(control, |work, _| {
            self.emission
                .add(input, position, &mut ScalarWork::new(Some(work)))
        })?;
        Ok(())
    }
    fn finish(
        &mut self,
        input: &dyn WindowInputView,
        _: WindowRow,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowRowResult, WindowEvaluationFailure> {
        Ok(observed(control, |work, control| {
            let Some(text) = self
                .emission
                .result(input, &mut ScalarWork::new(Some(work)))?
            else {
                return Ok(WindowRowResult::Null);
            };
            let ty = self.contract.result_type().data_type();
            if ty == &DataType::Utf8 {
                checked_utf8_output_offset(text.len())?;
            }
            let value = copy_owned_byte_rows_in(
                ty,
                std::iter::once(ByteCopyValue::Text(text)),
                Some(&self.host),
                control,
            )?;
            Ok(WindowRowResult::Value(value))
        })?)
    }
}

struct Elements {
    contract: Arc<WindowCallContract>,
    extents: WindowVec<usize>,
    // Logical encounter runs, independent of the current segment layout.
    positions: WindowVec<WindowRowRange>,
    allocator: HostAggregateAllocator,
    host: Arc<dyn AggregateStateAllocator>,
}

impl Elements {
    fn push(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let (array, start) = input.value(WindowArgument::Logical(0), position)?;
        self.extents[0] += 1;
        visit_indexed_value_offsets(
            array.as_ref(),
            start,
            1,
            &mut |index, bytes| {
                let total = self
                    .extents
                    .get_mut(index)
                    .ok_or_else(|| internal("window ARRAY element offset shape changed"))?;
                *total = total
                    .checked_add(bytes)
                    .ok_or(KernelFailure::ResourceExhausted)?;
                Ok(())
            },
            work.control(),
        )?;
        if let Some(last) = self.positions.last_mut()
            && last.end == position
        {
            last.end += 1;
        } else {
            self.positions
                .try_reserve(1)
                .map_err(|_| self.allocator.take_failure())?;
            self.positions.push(WindowRowRange {
                start: position,
                end: position + 1,
            });
        }
        work.step()
    }

    // The copy author borrows the arrays only for this output. The next
    // advance can see a different segment boundary or a compact origin.
    fn output(
        &self,
        input: &dyn WindowInputView,
        field: &arrow_schema::FieldRef,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let mut sources = scratch(0, &self.allocator)?;
        let mut segments = scratch(self.positions.len(), &self.allocator)?;
        let mut index =
            HashMap::with_hasher_in(DefaultHashBuilder::default(), self.allocator.clone());
        for run in &self.positions {
            let mut position = run.start;
            while position < run.end {
                work.step()?;
                let segment = input.segment(WindowArgument::Logical(0), position)?;
                let (array, start) = segment.value(position)?;
                let source = if let Some(&id) = index.get(&segment.rows.start) {
                    id
                } else {
                    let id = sources.len();
                    work.flush()?;
                    let values = normalize_indexed_value_in(
                        array,
                        field.data_type(),
                        self.host.clone(),
                        work.control(),
                    )?;
                    sources
                        .try_reserve(1)
                        .map_err(|_| self.allocator.take_failure())?;
                    index
                        .try_reserve(1)
                        .map_err(|_| self.allocator.take_failure())?;
                    sources.push(values);
                    index.insert(segment.rows.start, id);
                    id
                };
                let end = segment.rows.end.min(run.end);
                let count = end - position;
                let (len, repeats) = match segment.argument {
                    EvaluatedArgument::Column(_) | EvaluatedArgument::SelectedColumn(_) => {
                        (count, 1)
                    }
                    _ => (1, count),
                };
                segments
                    .try_reserve(1)
                    .map_err(|_| self.allocator.take_failure())?;
                segments.push(ExtendSegment {
                    source,
                    start,
                    len,
                    repeats,
                    nulls: 0,
                });
                position = end;
            }
        }
        list_from_segments_in(
            field,
            &sources,
            &segments,
            &[Some(self.extents[0])],
            &self.host,
            &self.allocator,
            work,
        )
    }
}

impl WindowAccumulator for Elements {
    fn reset(&mut self, _: &dyn KernelEvaluationControl) -> Result<(), WindowEvaluationFailure> {
        self.positions.clear();
        self.extents.fill(0);
        Ok(())
    }
    fn add(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        observed(control, |work, _| self.push(input, position, work))?;
        Ok(())
    }
    fn finish(
        &mut self,
        input: &dyn WindowInputView,
        _: WindowRow,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowRowResult, WindowEvaluationFailure> {
        if self.extents[0] == 0 {
            return Ok(WindowRowResult::Null);
        }
        let ty = self.contract.result_type().data_type();
        let DataType::List(field) = ty else {
            return Err(internal("ARRAY window result is not a list").into());
        };
        let value = observed(control, |work, _| {
            for (index, &units) in self.extents.iter().enumerate() {
                work.step()?;
                if units > i32::MAX as usize {
                    return Err(window_i32_offset_failure(ty, index, units));
                }
            }
            self.output(input, field, work)
        })?;
        Ok(WindowRowResult::Value(value))
    }
}
