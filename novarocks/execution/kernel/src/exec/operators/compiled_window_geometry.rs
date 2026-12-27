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
//! Coordinates are half-open row ranges within one partition. Peer
//! groups are maximal runs of rows whose ORDER BY keys are equal; without
//! ORDER BY every row of the partition is one peer group. The cursor resolves
//! one range per ready row from the call's frozen frame:
//!
//! - ROWS counts rows: `n PRECEDING` starts `n` rows before the current row
//!   and `n FOLLOWING` ends `n` rows after it, both clamped to the partition.
//! - GROUPS counts whole peer runs.
//! - RANGE searches the projected comparison key for each typed boundary.
//!
//! Exclusion is applied to these raw ranges by the shared invocation view.

use crate::runtime::task::{ExecutionFailure, ExecutionResult};
#[cfg(test)]
use arrow::array::ArrayRef;
use arrow::array::{Array, Int64Array};
use novarocks_functions::{KernelEvaluationControl, WindowProgress, WindowRowRange, WindowWork};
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

#[cfg(test)]
/// A partition can borrow a slice of the original invocation's roots. Never
/// copy a boundary array or include it in the function argument list.
pub(crate) struct FrameInputs<'a> {
    pub arrays: &'a [ArrayRef],
    pub base: usize,
    pub temporal: [Option<TemporalType>; 2],
}

#[cfg(test)]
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

/// The projected root number is local to one call's frame. A boundary and
/// a comparison key may be borrowed from different input segments.
pub(super) trait FrameColumns {
    fn get(&self, column: usize, position: usize) -> ExecutionResult<(&dyn Array, usize)>;
}

#[cfg(test)]
impl FrameColumns for FrameInputs<'_> {
    fn get(&self, column: usize, position: usize) -> ExecutionResult<(&dyn Array, usize)> {
        Ok((self.arrays[column].as_ref(), self.base + position))
    }
}

pub(super) struct FramePosition<'a> {
    pub row: usize,
    pub rows: usize,
    pub group: usize,
    pub peer: WindowRowRange,
    pub groups: &'a dyn Fn(usize) -> Option<WindowRowRange>,
    pub temporal: [Option<TemporalType>; 2],
}

/// Separate cursors are necessary because the two boundary expressions can
/// have different comparison domains and can move in opposite directions.
#[derive(Default)]
pub(super) struct FrameCursor {
    bounds: [RangeCursor; 2],
    first: Option<usize>,
}

#[derive(Default)]
struct RangeCursor {
    recent: Option<usize>,
    seek: Option<Seek>,
}

#[derive(Clone, Copy)]
enum Seek {
    SkipNull { pos: usize, forward: bool },
    Find(usize),
    Extend(usize),
}

fn compare_range(
    (key, a): (&dyn Array, usize),
    (boundary, b): (&dyn Array, usize),
    temporal: Option<TemporalType>,
) -> ExecutionResult<std::cmp::Ordering> {
    use arrow::array::*;
    use arrow::datatypes::DataType;
    if let Some(ty) = temporal {
        let left = PreparedTemporalArray::bind(ty, key, true)
            .map_err(ExecutionFailure::from_domain)?
            .relation_key(a)
            .map_err(ExecutionFailure::from_domain)?;
        let right = PreparedTemporalArray::bind(ty, boundary, true)
            .map_err(ExecutionFailure::from_domain)?
            .relation_key(b)
            .map_err(ExecutionFailure::from_domain)?;
        return Ok(left.cmp(&right));
    }
    macro_rules! values {
        ($ty:ty) => {{
            let x = key
                .as_any()
                .downcast_ref::<$ty>()
                .ok_or(WindowGeometryError::RangeOffset)?;
            let y = boundary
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
    Ok(match key.data_type() {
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

impl RangeCursor {
    fn seek(
        &mut self,
        columns: &dyn FrameColumns,
        position: &FramePosition<'_>,
        column: usize,
        start: bool,
        preceding: bool,
        ascending: bool,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<WindowProgress<usize>> {
        use WindowProgress::{Complete, Pending};
        let row = position.row;
        let key = |p| columns.get(column + 1, p);
        let null = |p| -> ExecutionResult<bool> {
            let (array, index) = key(p)?;
            Ok(array.is_null(index))
        };
        let after = usize::from(!start);
        if self.seek.is_none() && null(row)? {
            let pos = if start {
                position.peer.start
            } else {
                position.peer.end - 1
            };
            self.recent = Some(pos);
            return Ok(Complete(pos + after));
        }
        let boundary = columns.get(column, row)?;
        if boundary.0.is_null(boundary.1) {
            return Err(WindowGeometryError::RangeOffset.into());
        }
        if self.seek.is_none() {
            let pos = match self.recent {
                Some(p) => p,
                None if start => 0,
                None => {
                    (position.groups)(0)
                        .ok_or(WindowGeometryError::RangeOffset)?
                        .end
                        - 1
                }
            };
            self.seek = Some(if !null(pos)? {
                Seek::Find(pos)
            } else if start && preceding {
                self.recent = Some(row);
                return Ok(Complete(row));
            } else if start && pos != 0 {
                Seek::SkipNull {
                    pos,
                    forward: false,
                }
            } else if !start && preceding {
                Seek::SkipNull { pos, forward: true }
            } else {
                Seek::Find(row)
            });
        }
        let qualifies = |p| -> ExecutionResult<bool> {
            let cmp = compare_range(key(p)?, boundary, position.temporal[after])?;
            Ok(if ascending == start {
                !cmp.is_lt()
            } else {
                !cmp.is_gt()
            })
        };
        let next = |p: usize, forward: bool| {
            if forward {
                p.checked_add(1).filter(|n| *n < position.rows)
            } else {
                p.checked_sub(1)
            }
        };
        // Follow the prior inclusive position. Binary search changes the
        // original floating-point behavior around unordered keys.
        let (recent, result) = loop {
            let phase = self.seek.expect("started boundary search");
            if let Seek::Extend(pos) = phase
                && next(pos, !start).is_none()
            {
                break (pos, pos + after);
            }
            if !visits.visit() {
                return Ok(Pending);
            }
            control.checkpoint(1)?;
            self.seek = Some(match phase {
                Seek::SkipNull { pos, forward } => {
                    let n = next(pos, forward).ok_or(WindowGeometryError::RangeOffset)?;
                    if null(n)? {
                        Seek::SkipNull { pos: n, forward }
                    } else {
                        Seek::Find(n)
                    }
                }
                Seek::Find(pos) if qualifies(pos)? => Seek::Extend(pos),
                Seek::Find(pos) => {
                    let n = next(pos, start);
                    if let Some(n) = n {
                        if null(n)? {
                            if start == preceding {
                                return Err(novarocks_functions::invalid_function_argument(
                                    "A never null argument is null",
                                )
                                .into());
                            }
                            break (n, pos + usize::from(start));
                        }
                        Seek::Find(n)
                    } else {
                        break (pos, pos + usize::from(start));
                    }
                }
                Seek::Extend(pos) => {
                    let n = next(pos, !start).ok_or(WindowGeometryError::RangeOffset)?;
                    if null(n)? || !qualifies(n)? {
                        break (pos, pos + after);
                    }
                    Seek::Extend(n)
                }
            });
        };
        self.seek = None;
        self.recent = Some(recent);
        Ok(Complete(result))
    }
}

impl FrameCursor {
    pub(super) fn advance(
        &mut self,
        frame: &WindowFrame,
        columns: &dyn FrameColumns,
        position: &FramePosition<'_>,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<WindowProgress<WindowRowRange>> {
        use WindowProgress::{Complete, Pending};
        let mut column = 0;
        for (index, bound) in [frame.start, frame.end].into_iter().enumerate() {
            let start = index == 0;
            let width = match bound {
                Some(WindowBoundary::Preceding(offset) | WindowBoundary::Following(offset)) => {
                    if matches!(offset, WindowOffset::Range { .. }) {
                        2
                    } else {
                        1
                    }
                }
                _ => 0,
            };
            if start && self.first.is_some() {
                column += width;
                continue;
            }
            let row = position.row;
            let rows = position.rows;
            let endpoint = match bound {
                None => {
                    if start {
                        0
                    } else {
                        rows
                    }
                }
                Some(WindowBoundary::CurrentRow) if frame.window_type == WindowType::Rows => {
                    row + index
                }
                Some(WindowBoundary::CurrentRow) => {
                    if start {
                        position.peer.start
                    } else {
                        position.peer.end
                    }
                }
                Some(WindowBoundary::Preceding(offset) | WindowBoundary::Following(offset)) => {
                    let preceding = matches!(bound, Some(WindowBoundary::Preceding(_)));
                    match offset {
                        WindowOffset::Count(_) => {
                            let (array, i) = columns.get(column, row)?;
                            let values = array
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .ok_or(WindowGeometryError::RangeOffset)?;
                            if values.is_null(i) {
                                return Err(WindowGeometryError::RangeOffset.into());
                            }
                            let value = values.value(i);
                            let n = u64::try_from(value)
                                .map_err(|_| WindowGeometryError::NegativeOffset { value })?;
                            let n = usize::try_from(n).unwrap_or(usize::MAX);
                            let groups = frame.window_type == WindowType::Groups;
                            let here = if groups { position.group } else { row } + index;
                            let target = if preceding {
                                here.saturating_sub(n)
                            } else {
                                here.saturating_add(n)
                            };
                            if groups {
                                (position.groups)(target).map_or(rows, |p| p.start)
                            } else {
                                target.min(rows)
                            }
                        }
                        WindowOffset::Range { ascending, .. } => {
                            let Complete(p) = self.bounds[index].seek(
                                columns, position, column, start, preceding, ascending, visits,
                                control,
                            )?
                            else {
                                return Ok(Pending);
                            };
                            p
                        }
                    }
                }
            };
            if start {
                self.first = Some(endpoint);
                column += width;
            } else {
                let first = self.first.take().expect("resolved frame start");
                return Ok(Complete(WindowRowRange {
                    start: first.min(endpoint),
                    end: endpoint,
                }));
            }
        }
        unreachable!("frame always has two boundaries")
    }
}

#[cfg(test)]
fn frame_table_authored(
    frame: &WindowFrame,
    peers: &[WindowRowRange],
    inputs: FrameInputs<'_>,
    control: &dyn KernelEvaluationControl,
    mut push: impl FnMut(WindowRowRange) -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    admit_frame(frame)?;
    let rows = peers.last().map_or(0, |p| p.end);
    if frame.roots().count() != inputs.arrays.len()
        || inputs
            .arrays
            .iter()
            .any(|v| v.len().saturating_sub(inputs.base) < rows)
    {
        return Err(WindowGeometryError::RangeOffset.into());
    }
    let mut cursor = FrameCursor::default();
    let mut all = |n| n;
    let mut visits = WindowWork::new(&mut all);
    for (group, &peer) in peers.iter().enumerate() {
        for row in peer.start..peer.end {
            control.checkpoint(1)?;
            let pos = FramePosition {
                row,
                rows,
                group,
                peer,
                groups: &|i| peers.get(i).copied(),
                temporal: inputs.temporal,
            };
            let WindowProgress::Complete(range) =
                cursor.advance(frame, &inputs, &pos, &mut visits, control)?
            else {
                unreachable!("unlimited frame traversal")
            };
            push(range)?;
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

    // Inspect suspension of both endpoints. The lower bound retreats from
    // 2 to 0 and the upper one from 6 to 3, across the segment split.
    #[test]
    fn range_search_resumes_with_separate_channels_and_previous_boundaries() {
        struct Columns([Vec<ArrayRef>; 2]);
        impl FrameColumns for Columns {
            fn get(&self, channel: usize, p: usize) -> ExecutionResult<(&dyn Array, usize)> {
                let segment = usize::from(p >= 2);
                Ok((self.0[segment][channel].as_ref(), p - segment * 2))
            }
        }
        let column =
            |data: Vec<Option<i64>>| std::sync::Arc::new(Int64Array::from(data)) as ArrayRef;
        let keys = column(vec![None, Some(1), Some(3), Some(5), Some(7)]);
        let arrays = [
            column(vec![None, Some(0), Some(2), Some(0), Some(7)]),
            keys.clone(),
            column(vec![None, Some(6), Some(3), Some(5), Some(10)]),
            keys,
        ];
        let columns = Columns(
            [(0, 2), (2, 3)].map(|(start, n)| arrays.iter().map(|a| a.slice(start, n)).collect()),
        );
        let offset = |i| WindowOffset::Range {
            boundary: root(i),
            comparison_key: root(i + 1),
            ascending: true,
            nulls_first: true,
        };
        let frame = frame(
            WindowType::Range,
            Some(WindowBoundary::Preceding(offset(0))),
            Some(WindowBoundary::Following(offset(2))),
        );
        let peers = peer_groups(5, |_| false);
        let expected = ranges(&[(0, 1), (1, 4), (2, 3), (1, 4), (4, 5)]);
        let run = |quantum: usize| {
            let mut cursor = FrameCursor::default();
            let mut writes = 0usize;
            let mut yielded_after_start = false;
            for (row, &peer) in peers.iter().enumerate() {
                let position = FramePosition {
                    row,
                    rows: 5,
                    group: row,
                    peer,
                    groups: &|i| peers.get(i).copied(),
                    temporal: [None; 2],
                };
                loop {
                    let mut units = quantum;
                    let progress = cursor
                        .advance(
                            &frame,
                            &columns,
                            &position,
                            &mut WindowWork::new(&mut |requested| {
                                let n = requested.min(units);
                                units -= n;
                                writes += n;
                                n
                            }),
                            &Control,
                        )
                        .unwrap();
                    if let WindowProgress::Complete(raw) = progress {
                        assert_eq!(raw, expected[row]);
                        break;
                    }
                    assert_eq!(units, 0);
                    yielded_after_start |= cursor.first.is_some();
                }
            }
            (writes, yielded_after_start)
        };
        let (full, paused) = run(usize::MAX);
        assert!(!paused);
        assert_eq!(run(1), (full, true));
    }

    #[test]
    fn window_range_retreats_to_the_first_row_without_replaying_a_probe() {
        const ROWS: usize = 1024;
        let keys: ArrayRef = std::sync::Arc::new(Int64Array::from_iter_values(1..=ROWS as i64));
        let boundaries: ArrayRef =
            std::sync::Arc::new(Int64Array::from_iter_values((1..ROWS as i64).chain([1])));
        let input = FrameInputs {
            arrays: &[boundaries, keys],
            base: 0,
            temporal: [None; 2],
        };
        let frame = frame(
            WindowType::Range,
            Some(WindowBoundary::Preceding(WindowOffset::Range {
                boundary: root(0),
                comparison_key: root(1),
                ascending: true,
                nulls_first: false,
            })),
            Some(WindowBoundary::CurrentRow),
        );
        let peers = peer_groups(ROWS, |_| false);
        let mut cursor = FrameCursor::default();
        let mut probes = Vec::new();
        for (row, &peer) in peers.iter().enumerate() {
            let pos = FramePosition {
                row,
                rows: ROWS,
                group: row,
                peer,
                groups: &|i| peers.get(i).copied(),
                temporal: [None; 2],
            };
            loop {
                let mut remaining = 256;
                let progress = cursor
                    .advance(
                        &frame,
                        &input,
                        &pos,
                        &mut WindowWork::new(&mut |n| {
                            let used = n.min(remaining);
                            remaining -= used;
                            used
                        }),
                        &Control,
                    )
                    .unwrap();
                if row + 1 == ROWS {
                    probes.push(256 - remaining);
                }
                if let WindowProgress::Complete(actual) = progress {
                    assert_eq!(actual.end, row + 1);
                    assert_eq!(actual.start, if row + 1 == ROWS { 0 } else { row });
                    break;
                }
                assert_eq!(row, ROWS - 1);
                assert_eq!(remaining, 0);
                let Some(Seek::Extend(last)) = cursor.bounds[0].seek else {
                    panic!("lost the previous comparison position")
                };
                assert_eq!(last, ROWS - 1 - 256 * probes.len());
            }
        }
        // Start at the preceding frame's first key (1023) and visit each
        // position back to key 1 exactly once.
        assert_eq!(probes, [256, 256, 256, 255]);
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
