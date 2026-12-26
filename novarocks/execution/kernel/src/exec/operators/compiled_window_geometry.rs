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

//! Partition-local window geometry of the compiled Analytic operator.
//!
//! Coordinates are half-open row ranges within one complete partition. Peer
//! groups are maximal runs of rows whose ORDER BY keys are equal; without
//! ORDER BY every row of the partition is one peer group. A frame table holds
//! one range per row, computed from the call's explicit frozen frame:
//!
//! - ROWS counts rows: `n PRECEDING` starts `n` rows before the current row
//!   and `n FOLLOWING` ends `n` rows after it, both clamped to the partition.
//! - GROUPS counts whole peer runs.
//! - RANGE searches the projected comparison key for each typed boundary.
//!
//! Exclusion is applied to these raw ranges by the shared invocation view.

use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use arrow::array::{Array, ArrayRef, Int64Array};
use novarocks_functions::{KernelEvaluationControl, WindowRowRange};
use novarocks_local_program::{WindowBoundary, WindowFrame, WindowOffset, WindowType};
use novarocks_scalar_types::TemporalType;
use novarocks_value_arrays::decode::PreparedTemporalArray;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WindowGeometryError {
    NegativeOffset { value: i64 },
    RangeOffset,
}
impl std::fmt::Display for WindowGeometryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NegativeOffset { value } => write!(f, "window frame offset {value} is negative"),
            Self::RangeOffset => {
                f.write_str("window frame inputs do not match their declared geometry")
            }
        }
    }
}
impl std::error::Error for WindowGeometryError {}
impl novarocks_failure_types::FailureProjection for WindowGeometryError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        let reason = match self {
            Self::NegativeOffset { .. } => ExecutionReason::WindowNegativeOffset,
            Self::RangeOffset => ExecutionReason::WindowRangeOffset,
        };
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            reason.reason(),
        )
    }
}
impl From<WindowGeometryError> for crate::runtime::task::ExecutionFailure {
    fn from(cause: WindowGeometryError) -> Self {
        Self::from_domain(cause)
    }
}

/// Peer groups of one partition of `rows` rows. `peer(row)` states whether
/// `row` (at least 1) has the same ORDER BY keys as `row - 1`.
#[cfg(test)]
pub(super) fn peer_groups(rows: usize, peer: impl Fn(usize) -> bool) -> Vec<WindowRowRange> {
    let mut groups = Vec::new();
    if rows == 0 {
        return groups;
    }
    let mut start = 0;
    for row in 1..rows {
        if !peer(row) {
            groups.push(WindowRowRange { start, end: row });
            start = row;
        }
    }
    groups.push(WindowRowRange { start, end: rows });
    groups
}

pub(crate) fn admit_frame(frame: &WindowFrame) -> Result<(), WindowGeometryError> {
    for offset in frame.offsets() {
        if matches!(offset, WindowOffset::Range { .. }) != (frame.window_type == WindowType::Range)
        {
            return Err(WindowGeometryError::RangeOffset);
        }
    }
    Ok(())
}

/// A partition can borrow a slice of the original invocation's roots. Never
/// copy a boundary array or include it in the function argument list.
pub(crate) struct FrameInputs<'a> {
    pub arrays: &'a [ArrayRef],
    pub base: usize,
    pub temporal: [Option<TemporalType>; 2],
}

pub(crate) fn frame_table(
    frame: &WindowFrame,
    peers: &[WindowRowRange],
    inputs: FrameInputs<'_>,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Vec<WindowRowRange>> {
    let mut out = Vec::with_capacity(peers.last().map_or(0, |p| p.end));
    frame_table_authored(frame, peers, inputs, control, |range| {
        out.push(range);
        Ok(())
    })?;
    Ok(out)
}

pub(crate) fn frame_table_tracked(
    frame: &WindowFrame,
    peers: &[WindowRowRange],
    inputs: FrameInputs<'_>,
    host: std::sync::Arc<dyn novarocks_functions::AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<novarocks_functions::WindowInvocationScratch<WindowRowRange>> {
    let rows = peers.last().map_or(0, |p| p.end);
    let mut out =
        novarocks_functions::WindowInvocationScratch::try_with_capacity(rows, host, control)?;
    frame_table_authored(frame, peers, inputs, control, |range| {
        Ok(out.try_push(range, control)?)
    })?;
    Ok(out)
}

struct RangeCursor<'a> {
    key: &'a dyn Array,
    boundary: &'a dyn Array,
    temporal: Option<TemporalType>,
    ascending: bool,
    recent: usize,
    base: usize,
}

impl RangeCursor<'_> {
    fn compare(&self, pos: usize, row: usize) -> ExecutionResult<std::cmp::Ordering> {
        use arrow::array::*;
        use arrow::datatypes::DataType;
        let (a, b) = (self.base + pos, self.base + row);
        if let Some(ty) = self.temporal {
            let left = PreparedTemporalArray::bind(ty, self.key, true)
                .map_err(ExecutionFailure::from_domain)?
                .relation_key(a)
                .map_err(ExecutionFailure::from_domain)?;
            let right = PreparedTemporalArray::bind(ty, self.boundary, true)
                .map_err(ExecutionFailure::from_domain)?
                .relation_key(b)
                .map_err(ExecutionFailure::from_domain)?;
            return Ok(left.cmp(&right));
        }
        macro_rules! values {
            ($ty:ty) => {{
                let x = self
                    .key
                    .as_any()
                    .downcast_ref::<$ty>()
                    .ok_or(WindowGeometryError::RangeOffset)?;
                let y = self
                    .boundary
                    .as_any()
                    .downcast_ref::<$ty>()
                    .ok_or(WindowGeometryError::RangeOffset)?;
                (x.value(a), y.value(b))
            }};
        }
        macro_rules! compare {
            ($ty:ty) => {{
                let (x, y) = values!($ty);
                x.cmp(&y)
            }};
        }
        Ok(match self.key.data_type() {
            DataType::Int8 => compare!(Int8Array),
            DataType::Int16 => compare!(Int16Array),
            DataType::Int32 => compare!(Int32Array),
            DataType::Int64 => compare!(Int64Array),
            DataType::Decimal128(..) => compare!(Decimal128Array),
            DataType::Decimal256(..) => compare!(Decimal256Array),
            DataType::Date32 => compare!(Date32Array),
            DataType::Float32 => {
                let (x, y) = values!(Float32Array);
                super::analytic_shared::cmp_f64(x.into(), y.into())
            }
            DataType::Float64 => {
                let (x, y) = values!(Float64Array);
                super::analytic_shared::cmp_f64(x, y)
            }
            _ => return Err(WindowGeometryError::RangeOffset.into()),
        })
    }

    // Follow the previous inclusive boundary in both directions. A binary
    // search would change results for non-monotone floating comparisons.
    fn seek(
        &mut self,
        row: usize,
        peer: WindowRowRange,
        rows: usize,
        start: bool,
        preceding: bool,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<usize> {
        let null = |p| self.key.is_null(self.base + p);
        if null(row) {
            self.recent = if start { peer.start } else { peer.end - 1 };
            return Ok(self.recent + usize::from(!start));
        }
        if self.boundary.is_null(self.base + row) {
            return Err(WindowGeometryError::RangeOffset.into());
        }
        let mut pos = self.recent;
        if null(pos) {
            if start && preceding {
                self.recent = row;
                return Ok(row);
            }
            // NULLs form one run at an edge. Resume at the nearest
            // non-NULL key, or at the current row after the leading run.
            if start && pos != 0 {
                while null(pos) {
                    control.checkpoint(1)?;
                    pos = pos.checked_sub(1).ok_or(WindowGeometryError::RangeOffset)?;
                }
            } else if !start && preceding {
                while pos < rows && null(pos) {
                    control.checkpoint(1)?;
                    pos += 1;
                }
                if pos == rows {
                    return Err(WindowGeometryError::RangeOffset.into());
                }
            } else {
                pos = row;
            }
        }
        let qualifies = |p| -> ExecutionResult<bool> {
            control.checkpoint(1)?;
            let cmp = self.compare(p, row)?;
            Ok(if self.ascending == start {
                !cmp.is_lt()
            } else {
                !cmp.is_gt()
            })
        };
        let next = |p: usize, forward: bool| {
            if forward {
                p.checked_add(1).filter(|&n| n < rows)
            } else {
                p.checked_sub(1)
            }
        };
        while !qualifies(pos)? {
            let n = next(pos, start);
            if n.is_none_or(null) {
                // The outer sides cannot normally cross a NULL. A NaN
                // boundary may do so when the sort uses unordered-first.
                if start == preceding && n.is_some() {
                    return Err(novarocks_functions::invalid_function_argument(
                        "A never null argument is null",
                    )
                    .into());
                }
                self.recent = n.unwrap_or(pos);
                return Ok(pos + usize::from(start));
            }
            pos = n.ok_or(WindowGeometryError::RangeOffset)?;
        }
        while let Some(n) = next(pos, !start).filter(|&n| !null(n)) {
            if !qualifies(n)? {
                break;
            }
            pos = n;
        }
        self.recent = pos;
        Ok(pos + usize::from(!start))
    }
}

enum BoundInput<'a> {
    Unbounded,
    Current,
    Count(&'a Int64Array, bool),
    Range(RangeCursor<'a>, bool),
}

fn frame_table_authored(
    frame: &WindowFrame,
    peers: &[WindowRowRange],
    inputs: FrameInputs<'_>,
    control: &dyn KernelEvaluationControl,
    mut push: impl FnMut(WindowRowRange) -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    admit_frame(frame)?;
    let rows = peers.last().map_or(0, |p| p.end);
    let mut arrays = inputs.arrays.iter();
    let mut take = || {
        arrays
            .next()
            .filter(|v| v.len().saturating_sub(inputs.base) >= rows)
            .ok_or(WindowGeometryError::RangeOffset)
    };
    let mut prepare = |bound, start: bool, index: usize| -> ExecutionResult<_> {
        let (offset, preceding) = match bound {
            None => return Ok(BoundInput::Unbounded),
            Some(WindowBoundary::CurrentRow) => return Ok(BoundInput::Current),
            Some(WindowBoundary::Preceding(o)) => (o, true),
            Some(WindowBoundary::Following(o)) => (o, false),
        };
        Ok(match offset {
            WindowOffset::Count(_) => BoundInput::Count(
                take()?
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or(WindowGeometryError::RangeOffset)?,
                preceding,
            ),
            WindowOffset::Range { ascending, .. } => {
                let boundary = take()?;
                let key = take()?;
                let recent = if start {
                    0
                } else {
                    peers.first().map_or(0, |p| p.end - 1)
                };
                BoundInput::Range(
                    RangeCursor {
                        key: key.as_ref(),
                        boundary: boundary.as_ref(),
                        temporal: inputs.temporal[index],
                        ascending,
                        recent,
                        base: inputs.base,
                    },
                    preceding,
                )
            }
        })
    };
    let mut left = prepare(frame.start, true, 0)?;
    let mut right = prepare(frame.end, false, 1)?;
    if arrays.next().is_some() {
        return Err(WindowGeometryError::RangeOffset.into());
    }
    for (group, &peer) in peers.iter().enumerate() {
        for row in peer.start..peer.end {
            control.checkpoint(1)?;
            let position = |bound: &mut BoundInput<'_>, start: bool| -> ExecutionResult<usize> {
                let after = usize::from(!start);
                match bound {
                    BoundInput::Unbounded => Ok(if start { 0 } else { rows }),
                    BoundInput::Current if frame.window_type == WindowType::Rows => Ok(row + after),
                    BoundInput::Current => Ok(if start { peer.start } else { peer.end }),
                    BoundInput::Count(values, preceding) => {
                        let index = inputs.base + row;
                        if values.is_null(index) {
                            return Err(WindowGeometryError::RangeOffset.into());
                        }
                        let value = values.value(index);
                        let n = u64::try_from(value)
                            .map_err(|_| WindowGeometryError::NegativeOffset { value })?;
                        let n = usize::try_from(n).unwrap_or(usize::MAX);
                        let groups = frame.window_type == WindowType::Groups;
                        let here = if groups { group } else { row } + after;
                        let target = if *preceding {
                            here.saturating_sub(n)
                        } else {
                            here.saturating_add(n)
                        };
                        Ok(if groups {
                            peers.get(target).map_or(rows, |p| p.start)
                        } else {
                            target.min(rows)
                        })
                    }
                    BoundInput::Range(cursor, preceding) => {
                        cursor.seek(row, peer, rows, start, *preceding, control)
                    }
                }
            };
            let first = position(&mut left, true)?;
            let last = position(&mut right, false)?;
            push(WindowRowRange {
                start: first.min(last),
                end: last,
            })?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Control;
    impl KernelEvaluationControl for Control {
        fn checkpoint(&self, _: u32) -> Result<(), novarocks_functions::KernelFailure> {
            Ok(())
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), novarocks_functions::KernelFailure> {
            unreachable!()
        }
    }
    fn root(i: u32) -> novarocks_local_program::ProgramRootRef {
        novarocks_local_program::ProgramRootRef::new(
            novarocks_local_program::ProgramUnitId::new(0),
            novarocks_expression_types::RootOrdinal::new(i),
        )
    }
    fn count(n: i64) -> WindowOffset {
        WindowOffset::Count(root(if n == i64::MAX { 4 } else { n as u32 }))
    }
    fn frame_table(
        frame: &WindowFrame,
        peers: &[WindowRowRange],
    ) -> ExecutionResult<Vec<WindowRowRange>> {
        let arrays = frame
            .roots()
            .map(|id| {
                let value = match id.root.get() {
                    4 => i64::MAX,
                    u32::MAX => -1,
                    x => x as i64,
                };
                std::sync::Arc::new(Int64Array::from(vec![value; 5])) as ArrayRef
            })
            .collect::<Vec<_>>();
        super::frame_table(
            frame,
            peers,
            FrameInputs {
                arrays: &arrays,
                base: 0,
                temporal: [None; 2],
            },
            &Control,
        )
    }
    fn ranges(values: &[(usize, usize)]) -> Vec<WindowRowRange> {
        values
            .iter()
            .map(|&(start, end)| WindowRowRange { start, end })
            .collect()
    }

    fn frame(
        window_type: WindowType,
        start: Option<WindowBoundary>,
        end: Option<WindowBoundary>,
    ) -> WindowFrame {
        WindowFrame {
            start,
            end,
            window_type,
            exclusion: novarocks_scalar_types::WindowFrameExclusion::NoOthers,
        }
    }

    /// Order keys `[1, 1, 2, 3, 3]`: peers `[0,2) [2,3) [3,5)`.
    fn peers() -> Vec<WindowRowRange> {
        let keys = [1, 1, 2, 3, 3];
        peer_groups(keys.len(), |row| keys[row] == keys[row - 1])
    }

    #[test]
    fn peer_groups_are_maximal_equal_runs() {
        assert_eq!(peers(), ranges(&[(0, 2), (2, 3), (3, 5)]));
        assert_eq!(peer_groups(3, |_| true), ranges(&[(0, 3)]));
        assert_eq!(peer_groups(3, |_| false), ranges(&[(0, 1), (1, 2), (2, 3)]));
        assert!(peer_groups(0, |_| true).is_empty());
    }

    #[test]
    fn range_current_row_frames_extend_over_peers() {
        use WindowBoundary::CurrentRow;
        // The SQL default with ORDER BY: UNBOUNDED PRECEDING .. CURRENT ROW.
        assert_eq!(
            frame_table(&frame(WindowType::Range, None, Some(CurrentRow)), &peers()).unwrap(),
            ranges(&[(0, 2), (0, 2), (0, 3), (0, 5), (0, 5)])
        );
        // CURRENT ROW .. UNBOUNDED FOLLOWING starts at the row's first peer
        // and always reaches the partition's end.
        assert_eq!(
            frame_table(&frame(WindowType::Range, Some(CurrentRow), None), &peers()).unwrap(),
            ranges(&[(0, 5), (0, 5), (2, 5), (3, 5), (3, 5)])
        );
        assert_eq!(
            frame_table(
                &frame(WindowType::Range, Some(CurrentRow), Some(CurrentRow)),
                &peers()
            )
            .unwrap(),
            ranges(&[(0, 2), (0, 2), (2, 3), (3, 5), (3, 5)])
        );
        assert_eq!(
            frame_table(&frame(WindowType::Range, None, None), &peers()).unwrap(),
            ranges(&[(0, 5); 5])
        );
    }

    #[test]
    fn rows_frames_count_rows_and_clamp_to_the_partition() {
        use WindowBoundary::{CurrentRow, Following, Preceding};
        let rows = |start, end| frame_table(&frame(WindowType::Rows, start, end), &peers());
        assert_eq!(
            rows(Some(Preceding(count(1))), Some(Following(count(1)))).unwrap(),
            ranges(&[(0, 2), (0, 3), (1, 4), (2, 5), (3, 5)])
        );
        // ROWS CURRENT ROW never extends over peers.
        assert_eq!(
            rows(Some(CurrentRow), Some(CurrentRow)).unwrap(),
            ranges(&[(0, 1), (1, 2), (2, 3), (3, 4), (4, 5)])
        );
        assert_eq!(
            rows(Some(CurrentRow), None).unwrap(),
            ranges(&[(0, 5), (1, 5), (2, 5), (3, 5), (4, 5)])
        );
        // Frames entirely before or after the partition are empty.
        assert_eq!(
            rows(Some(Preceding(count(3))), Some(Preceding(count(2)))).unwrap(),
            ranges(&[(0, 0), (0, 0), (0, 1), (0, 2), (1, 3)])
        );
        assert_eq!(
            rows(Some(Following(count(2))), Some(Following(count(3)))).unwrap(),
            ranges(&[(2, 4), (3, 5), (4, 5), (5, 5), (5, 5)])
        );
        assert_eq!(
            rows(
                Some(Preceding(count(i64::MAX))),
                Some(Following(count(i64::MAX)))
            )
            .unwrap(),
            ranges(&[(0, 5); 5])
        );
    }

    #[test]
    fn mismatched_range_channels_and_unchecked_negative_distances_are_refused() {
        use WindowBoundary::{CurrentRow, Preceding};
        assert!(
            frame_table(
                &frame(
                    WindowType::Range,
                    Some(Preceding(count(1))),
                    Some(CurrentRow)
                ),
                &peers()
            )
            .is_err()
        );
        assert!(
            frame_table(
                &frame(
                    WindowType::Rows,
                    Some(Preceding(count(-1))),
                    Some(CurrentRow)
                ),
                &peers()
            )
            .is_err()
        );
    }

    #[test]
    fn dynamic_groups_use_peer_ordinals_and_both_offsets_can_retreat() {
        use WindowBoundary::{Following, Preceding};
        let arrays: [ArrayRef; 2] = [
            std::sync::Arc::new(Int64Array::from(vec![99, 0, 1, 0, 2, 0])),
            std::sync::Arc::new(Int64Array::from(vec![99, 2, 0, 1, 0, 3])),
        ];
        let f = frame(
            WindowType::Groups,
            Some(Preceding(count(0))),
            Some(Following(count(1))),
        );
        let got = super::frame_table(
            &f,
            &peers(),
            FrameInputs {
                arrays: &arrays,
                base: 1,
                temporal: [None; 2],
            },
            &Control,
        )
        .unwrap();
        assert_eq!(got, ranges(&[(0, 5), (0, 2), (2, 5), (0, 5), (3, 5)]));
    }

    #[test]
    fn floating_range_follows_previous_boundaries_in_all_sort_orders() {
        let inf = f64::INFINITY;
        let values = [
            None,
            Some(-0.0),
            Some(0.0),
            Some(f64::NAN),
            Some(-inf),
            Some(inf),
            Some(3.0),
        ];
        for (asc, first, order, finite, infinite) in [
            (
                true,
                true,
                [0, 3, 4, 1, 2, 6, 5],
                [1, 4, 4, 6, 2, 6, 5],
                Some([1, 6, 6, 6, 6, 6, 6]),
            ),
            (
                true,
                false,
                [4, 1, 2, 6, 5, 3, 0],
                [1, 2, 2, 1, 1, 1, 1],
                Some([1, 5, 5, 1, 6, 0, 5]),
            ),
            (
                false,
                true,
                [0, 5, 6, 1, 2, 4, 3],
                [1, 2, 2, 6, 2, 1, 1],
                None,
            ),
            (
                false,
                false,
                [3, 5, 6, 1, 2, 4, 0],
                [1, 2, 2, 1, 1, 1, 1],
                Some([1, 5, 5, 1, 6, 0, 5]),
            ),
        ] {
            let key = order.map(|i| values[i]);
            let peers = peer_groups(7, |i| key[i] == key[i - 1]);
            let offset = |i| WindowOffset::Range {
                boundary: root(i),
                comparison_key: root(i + 1),
                ascending: asc,
                nulls_first: first,
            };
            let frame = frame(
                WindowType::Range,
                Some(WindowBoundary::Preceding(offset(0))),
                Some(WindowBoundary::Following(offset(2))),
            );
            for (distance, expected) in [(1.0, Some(finite)), (inf, infinite)] {
                let d = if asc { distance } else { -distance };
                let array = |a: [Option<f64>; 7]| {
                    std::sync::Arc::new(arrow::array::Float64Array::from(a.to_vec())) as ArrayRef
                };
                let arrays = [
                    array(key.map(|x| x.map(|x| x - d))),
                    array(key),
                    array(key.map(|x| x.map(|x| x + d))),
                    array(key),
                ];
                let got = super::frame_table(
                    &frame,
                    &peers,
                    FrameInputs {
                        arrays: &arrays,
                        base: 0,
                        temporal: [None; 2],
                    },
                    &Control,
                );
                if let Some(expected) = expected {
                    let mut lengths = [0; 7];
                    for (i, range) in order.into_iter().zip(got.unwrap()) {
                        lengths[i] = range.end - range.start;
                    }
                    assert_eq!(
                        lengths, expected,
                        "asc={asc} first={first} offset={distance}"
                    );
                } else {
                    assert!(got.unwrap_err().to_string().contains("never null"));
                }
            }
        }
    }

    #[test]
    fn an_empty_partition_has_no_frames() {
        assert!(
            frame_table(&frame(WindowType::Rows, None, None), &[])
                .unwrap()
                .is_empty()
        );
    }
}
