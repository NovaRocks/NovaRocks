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

//! Resumable frame-local searches and partition-coordinate value selection.

use super::*;
use crate::window_selection::{MissingPosition, NonNullPositions};
use novarocks_functions::opaque_memory::OpaqueReservation;
use novarocks_functions::{
    WindowArgument, WindowHistory, WindowProgress, WindowRow, WindowRowResult, WindowSegment,
    WindowWork,
};
use novarocks_scalar_types::WindowBound;

pub(super) fn begin(
    prepared: &PreparedValue,
    class: WindowClass,
    allocator: Arc<dyn AggregateStateAllocator>,
) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
    let ignore = prepared.contract.options().ignore_nulls();
    let prefix = prepared
        .contract
        .options()
        .frame()
        .is_none_or(|f| matches!(f.start, WindowBound::UnboundedPreceding));
    Ok(Box::new(ValueCursor {
        _body: crate::window_selection::reserve_body::<ValueCursor>(allocator.clone())?,
        operation: prepared.operation,
        missing: MissingPosition::new(&prepared.contract),
        class,
        prefix,
        ignore,
        positions: (prepared.operation == ValueOperation::Nth && ignore)
            .then(|| NonNullPositions::new(allocator)),
        pending_index: None,
        search: None,
        previous: None,
    }))
}

struct ValueCursor {
    operation: ValueOperation,
    missing: MissingPosition,
    class: WindowClass,
    prefix: bool,
    ignore: bool,
    positions: Option<NonNullPositions>,
    pending_index: Option<usize>,
    search: Option<EdgeSearch>,
    previous: Option<(WindowFrameRows, Option<usize>)>,
    _body: OpaqueReservation,
}

/// Only visit retained frame members. The initial visit is part of ordinary
/// row work; every subsequent candidate, including after a pause, costs one.
struct EdgeSearch {
    frame: WindowFrameRows,
    segment: usize,
    offset: usize,
    fallback: Option<usize>,
    started: bool,
}

impl EdgeSearch {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        last: bool,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<Option<usize>>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let mut current: Option<WindowSegment<'_>> = None;
        loop {
            let span = if last {
                self.frame.segments().rev().nth(self.segment)
            } else {
                self.frame.segments().nth(self.segment)
            };
            let Some(span) = span else {
                work.finish()?;
                return Ok(WindowProgress::Complete(self.fallback));
            };
            while self.offset < span.end - span.start {
                if self.started && !visits.visit() {
                    work.finish()?;
                    return Ok(WindowProgress::Pending);
                }
                self.started = true;
                let position = if last {
                    span.end - 1 - self.offset
                } else {
                    span.start + self.offset
                };
                let segment = match current {
                    Some(segment) if (segment.rows.start..segment.rows.end).contains(&position) => {
                        segment
                    }
                    _ => input.segment(VALUE, position)?,
                };
                let (array, index) = segment.value(position)?;
                current = Some(segment);
                work.step()?;
                if !logical_is_null(array.as_ref(), index, 1, &mut work)? {
                    work.finish()?;
                    return Ok(WindowProgress::Complete(Some(position)));
                }
                self.offset += 1;
            }
            self.offset = 0;
            self.segment += 1;
        }
    }
}

impl ValueCursor {
    fn edge(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<Option<usize>>, KernelFailure> {
        let last = self.operation == ValueOperation::Last;
        if self.search.is_none() {
            let mut frame = row.frame;
            let mut fallback = None;
            if let Some((previous, selected)) = self.previous {
                if previous == frame {
                    return Ok(WindowProgress::Complete(selected));
                }
                // Only classified streaming bounds advance monotonically.
                // The retained winner represents the previously searched
                // prefix, even when the input columns have been retired.
                if self.class != WindowClass::Partition {
                    let raw = frame.raw();
                    let winner = selected.filter(|&p| (raw.start..raw.end).contains(&p));
                    if !last && winner.is_some() {
                        return Ok(WindowProgress::Complete(winner));
                    }
                    if last || selected.is_none() {
                        fallback = winner;
                        let start = raw.start.max(previous.raw().end).min(raw.end);
                        frame = WindowFrameRows::resolve(
                            WindowRowRange {
                                start,
                                end: raw.end,
                            },
                            row.peer,
                            row.position,
                            WindowFrameExclusion::NoOthers,
                        );
                    }
                }
            }
            self.search = Some(EdgeSearch {
                frame,
                segment: 0,
                offset: 0,
                fallback,
                started: false,
            });
        }
        let result = self
            .search
            .as_mut()
            .expect("initialized edge search")
            .advance(input, last, visits, control)?;
        if matches!(result, WindowProgress::Complete(_)) {
            self.search = None;
        }
        Ok(result)
    }

    fn select(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<Option<usize>>, KernelFailure> {
        if self.ignore && self.operation != ValueOperation::Nth {
            return self.edge(input, row, visits, control);
        }
        let index = match self.pending_index {
            Some(index) => index,
            None => {
                let Some(index) = requested_index(self.operation, input, row.position, row.frame)?
                else {
                    return Ok(WindowProgress::Complete(None));
                };
                index
            }
        };
        let positions = if let Some(indexer) = &mut self.positions {
            match indexer.advance(input, visits, control)? {
                WindowProgress::Pending => {
                    self.pending_index = Some(index);
                    return Ok(WindowProgress::Pending);
                }
                WindowProgress::Complete(positions) => Some(positions),
            }
        } else {
            None
        };
        self.pending_index = None;
        Ok(WindowProgress::Complete(selected_position(
            self.operation,
            row.frame,
            index,
            positions,
        )))
    }
}

impl WindowRowCursor for ValueCursor {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        control.checkpoint(1)?;
        let WindowProgress::Complete(selected) = self.select(input, row, visits, control)? else {
            return Ok(WindowProgress::Pending);
        };
        let result = match selected {
            Some(position) => WindowRowResult::Source {
                channel: VALUE,
                position,
            },
            None => self.missing.result(input, row.position, control)?,
        };
        self.previous = Some((row.frame, selected));
        Ok(WindowProgress::Complete(result))
    }

    fn history(&self, channel: WindowArgument) -> WindowHistory {
        if channel != VALUE {
            return WindowHistory::default();
        }
        let Some((frame, selected)) = self.previous else {
            return WindowHistory::default();
        };
        if self.class == WindowClass::Partition {
            return WindowHistory {
                from: Some(0),
                selected: None,
            };
        }
        if self.prefix {
            // A PRECEDING end can lag behind the current output row. Keep
            // positions not yet examined as well as the actual winner.
            let first_known = self.operation == ValueOperation::First && selected.is_some();
            WindowHistory {
                from: (!first_known).then_some(frame.raw().end),
                selected,
            }
        } else {
            WindowHistory {
                from: Some(frame.raw().start),
                selected: None,
            }
        }
    }
}
