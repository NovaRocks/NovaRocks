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

//! Loans from the driver last for a single advance. A partition cursor owns
//! only its progress and retained values, never a reference to an input page.

use crate::{
    EvaluatedArgument, FullPartitionWindowInput, KernelEvaluationControl, KernelFailure,
    WindowEvaluationFailure, WindowFrameRows, WindowRowRange, kernel_control::internal,
};
use arrow_array::ArrayRef;
use novarocks_scalar_types::{WindowBound, WindowFrame, WindowFrameExclusion, WindowFrameUnits};

/// Successful suspension is distinct from cancellation and evaluation errors.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub enum WindowProgress<T> {
    Pending,
    Complete(T),
}

/// Borrow the current driver step's remaining visits. The lender charges
/// at most the requested number and returns the number actually granted.
pub struct WindowWork<'a> {
    take: &'a mut dyn FnMut(usize) -> usize,
    contribution: Option<usize>,
}

impl<'a> WindowWork<'a> {
    pub fn new(take: &'a mut dyn FnMut(usize) -> usize) -> Self {
        Self {
            take,
            contribution: None,
        }
    }

    /// The failing update's partition position, if any. A successful update
    /// clears its position before any finalization or output operation.
    pub fn contribution(&self) -> Option<usize> {
        self.contribution
    }

    /// Scope the contribution address to one update, including callbacks
    /// and inverse updates. Do not attach an earlier row to a later failure.
    pub fn with_contribution<T, E>(
        &mut self,
        position: usize,
        update: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        self.contribution = Some(position);
        let result = update()?;
        self.contribution = None;
        Ok(result)
    }

    pub fn take(&mut self, requested: usize) -> usize {
        (self.take)(requested)
    }

    pub fn visit(&mut self) -> bool {
        self.take(1) != 0
    }
}

/// Apply defaults only to the operator's frame. Absence remains observable
/// to the selected specialization, including calls that reject an explicit frame.
pub fn effective_window_frame<T>(frame: Option<WindowFrame<T>>, ordered: bool) -> WindowFrame<T> {
    frame.unwrap_or(WindowFrame {
        units: if ordered {
            WindowFrameUnits::Range
        } else {
            WindowFrameUnits::Rows
        },
        start: WindowBound::UnboundedPreceding,
        end: if ordered {
            WindowBound::CurrentRow
        } else {
            WindowBound::UnboundedFollowing
        },
        exclusion: WindowFrameExclusion::NoOthers,
    })
}

/// Declared by the selected overload after validating modifiers and constants.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowAccess {
    Position,
    Lag(u64),
    Lead(u64),
    Frame,
    Partition,
}

/// Information needed before a call can advance. Distances are coordinates,
/// never reservation sizes. Peer and partition closure also settle lookahead.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowClass {
    Row { following: u64 },
    Peer,
    Partition,
}

impl WindowAccess {
    /// A distance is present only for a proven constant ROWS root. Zero is
    /// distinct from an unknown distance, even for a broadcast runtime array.
    pub fn classify(
        self,
        ordered: bool,
        options: &crate::WindowCallOptions,
        distances: [Option<u64>; 2],
    ) -> WindowClass {
        use WindowBound::*;
        use WindowClass::*;
        let frame = effective_window_frame(options.frame().copied(), ordered);
        if frame.exclusion != WindowFrameExclusion::NoOthers
            || frame.units == WindowFrameUnits::Groups
            || [frame.start, frame.end]
                .into_iter()
                .zip(distances)
                .any(|(bound, n)| {
                    matches!(bound, Preceding(_) | Following(_))
                        && (frame.units == WindowFrameUnits::Range || n.is_none())
                })
        {
            return Partition;
        }
        match self {
            Self::Partition => Partition,
            Self::Lead(following) => Row { following },
            Self::Position | Self::Lag(_) => Row { following: 0 },
            Self::Frame => match (frame.units, frame.start, frame.end) {
                (WindowFrameUnits::Rows, _, CurrentRow | Preceding(_)) => Row { following: 0 },
                (WindowFrameUnits::Rows, _, Following(_)) => match distances[1] {
                    Some(following) => Row { following },
                    None => Partition,
                },
                (WindowFrameUnits::Range, UnboundedPreceding | CurrentRow, CurrentRow)
                    if ordered =>
                {
                    Peer
                }
                _ => Partition,
            },
        }
    }
}

/// Whether another logical row may reuse a checked result. A mutating
/// finalizer must run even when its accumulator received no new inputs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowFinalization {
    Reusable,
    PerRow,
}

/// Function ORDER BY arguments are independent of the OVER keys used to
/// construct peer groups. The index is local to this call and channel kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowArgument {
    Logical(usize),
    Order(usize),
}

/// Original operator input location. Compact copies and broadcasts can have
/// entirely different Arrow addresses.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WindowSourceRow {
    pub batch: usize,
    pub row: usize,
}

/// A contiguous loan from one retained column. The two offsets identify
/// the first selected ordinal and the first physical row of the loan.
#[derive(Clone, Copy, Debug)]
pub struct WindowSegment<'a> {
    pub rows: WindowRowRange,
    pub argument: EvaluatedArgument<'a>,
    pub ordinal: usize,
    pub batch_row: usize,
}

impl<'a> WindowSegment<'a> {
    pub fn value(self, position: usize) -> Result<(&'a ArrayRef, usize), KernelFailure> {
        if !(self.rows.start..self.rows.end).contains(&position) {
            return Err(internal("window position outside retained segment"));
        }
        let offset = position - self.rows.start;
        Ok((
            self.argument.array(),
            self.argument
                .value_row(self.ordinal + offset, self.batch_row + offset),
        ))
    }
}

/// A call-local borrow of the current partition. Accessors return only
/// positions still retained by the operator. Logical positions never shift
/// when an old segment is retired.
pub trait WindowInputView {
    /// Number of positions seen, including retired history.
    fn rows(&self) -> usize;
    fn source(&self, position: usize) -> Result<WindowSourceRow, KernelFailure>;
    fn segment(
        &self,
        channel: WindowArgument,
        position: usize,
    ) -> Result<WindowSegment<'_>, KernelFailure>;

    fn value(
        &self,
        channel: WindowArgument,
        position: usize,
    ) -> Result<(&ArrayRef, usize), KernelFailure> {
        self.segment(channel, position)?.value(position)
    }
}

impl WindowInputView for FullPartitionWindowInput<'_, '_> {
    fn rows(&self) -> usize {
        self.partition_rows()
    }
    fn source(&self, position: usize) -> Result<WindowSourceRow, KernelFailure> {
        if position >= self.partition_rows() {
            return Err(internal("window position outside partition"));
        }
        Ok(WindowSourceRow {
            batch: 0,
            row: position,
        })
    }
    fn segment(
        &self,
        channel: WindowArgument,
        position: usize,
    ) -> Result<WindowSegment<'_>, KernelFailure> {
        self.source(position)?;
        let argument = match channel {
            WindowArgument::Logical(i) => self.logical_arguments().get(i),
            WindowArgument::Order(i) => self.order_arguments().get(i),
        }
        .ok_or_else(|| internal("window channel outside prepared call"))?;
        Ok(WindowSegment {
            rows: WindowRowRange {
                start: 0,
                end: self.partition_rows(),
            },
            argument: *argument,
            ordinal: 0,
            batch_row: 0,
        })
    }
}

/// Zero-based partition and peer coordinates for one ready output row.
/// A running rank needs only the peer start; users of the peer end and
/// partition size must have waited for the corresponding closure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WindowRow {
    pub position: usize,
    pub peer: WindowRowRange,
    pub peer_ordinal: usize,
    pub frame: WindowFrameRows,
}

/// A source position keeps even a real SQL NULL distinct from a missing
/// position. The output owner takes its own loan before releasing history.
#[derive(Clone, Debug)]
pub enum WindowRowResult {
    Source {
        channel: WindowArgument,
        position: usize,
    },
    Null,
    Int64(i64),
    Float64(f64),
    /// One independent checked value at index zero.
    Value(ArrayRef),
}

/// Besides the unconsumed input suffix, a call may need a sliding range
/// and one older representative (for example a prefix FIRST_VALUE).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Default)]
pub struct WindowHistory {
    pub from: Option<usize>,
    pub selected: Option<usize>,
}

impl WindowHistory {
    pub fn intersects(self, rows: WindowRowRange) -> bool {
        self.from.is_some_and(|n| n < rows.end)
            || self
                .selected
                .is_some_and(|n| (rows.start..rows.end).contains(&n))
    }
}

/// A partition-private body. Advance receives the same row until Complete.
/// It must not borrow the incoming view or work allowance across calls.
pub trait WindowRowCursor: Send {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        work: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure>;

    /// Additional positions required after the most recent complete row.
    /// The caller retains unconsumed rows separately.
    fn history(&self, channel: WindowArgument) -> WindowHistory;
}

/// Reuse of a contiguous frame is independent of reusing its final value.
/// Owners supporting exact removal may refine Rebuild into a delta update.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowFrameUpdate {
    Unchanged,
    Append(WindowRowRange),
    Rebuild,
}

impl WindowFrameUpdate {
    pub fn between(
        previous: Option<WindowFrameRows>,
        next: WindowFrameRows,
        ordered: bool,
    ) -> Self {
        let Some(old) = previous else {
            return Self::Rebuild;
        };
        if old.has_exclusion() || next.has_exclusion() {
            return Self::Rebuild;
        }
        let (old, next) = (old.raw(), next.raw());
        if old == next {
            Self::Unchanged
        } else if !ordered && old.start == next.start && old.end < next.end {
            Self::Append(WindowRowRange {
                start: old.end,
                end: next.end,
            })
        } else {
            Self::Rebuild
        }
    }

    pub fn reuse_result(self, finalization: WindowFinalization) -> bool {
        self == Self::Unchanged && finalization == WindowFinalization::Reusable
    }
}

/// Original-order accumulators retain their own typed state. The driver
/// below handles position and result lifetimes, including state changed by
/// finish. Ordered folds and inverse updates have their own traversal.
pub trait WindowAccumulator {
    fn reset(
        &mut self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure>;
    fn add(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure>;
    /// Reborrow any retained positions here. Compaction between updates
    /// may have changed their physical array addresses and offsets.
    fn finish(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowRowResult, WindowEvaluationFailure>;
}

#[derive(Default)]
pub struct WindowFoldCursor {
    last: Option<(WindowRow, WindowRowResult)>,
    traversal: Option<Traversal>,
}

struct Traversal {
    range: usize,
    next: usize,
    first: bool,
}

impl WindowFoldCursor {
    pub fn advance(
        &mut self,
        state: &mut impl WindowAccumulator,
        finalization: WindowFinalization,
        input: &dyn WindowInputView,
        row: WindowRow,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        control.checkpoint(0)?;
        if self.traversal.is_none() {
            let previous = self.last.as_ref().map(|(r, _)| r.frame);
            let change = WindowFrameUpdate::between(previous, row.frame, false);
            if let Some((last, value)) = self.last.as_mut()
                && (last.position == row.position || change.reuse_result(finalization))
            {
                *last = row;
                return Ok(WindowProgress::Complete(value.clone()));
            }
            let next = match change {
                WindowFrameUpdate::Rebuild => {
                    state.reset(control)?;
                    row.frame.raw().start
                }
                WindowFrameUpdate::Append(range) => range.start,
                WindowFrameUpdate::Unchanged => row.frame.raw().end,
            };
            self.last = None;
            self.traversal = Some(Traversal {
                range: 0,
                next,
                first: true,
            });
        }
        let cursor = self.traversal.as_mut().expect("started window traversal");
        for range in row.frame.segments().skip(cursor.range) {
            cursor.next = cursor.next.max(range.start);
            while cursor.next < range.end {
                // The output row already paid for one ordinary contribution.
                if !cursor.first && !visits.visit() {
                    return Ok(WindowProgress::Pending);
                }
                cursor.first = false;
                visits.with_contribution(cursor.next, || state.add(input, cursor.next, control))?;
                cursor.next += 1;
            }
            cursor.range += 1;
        }
        let value = state.finish(input, row, control)?;
        self.last = Some((row, value.clone()));
        self.traversal = None;
        Ok(WindowProgress::Complete(value))
    }
}
