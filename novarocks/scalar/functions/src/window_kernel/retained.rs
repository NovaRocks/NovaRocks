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

//! Borrowed frame geometry. Peer groups and raw ranges have already been
//! validated in the same coordinate system by the input constructor.

use super::{WindowCallOptions, WindowRowRange};
use novarocks_scalar_types::WindowFrameExclusion;

/// The original frame and its intersection with the exclusion. TIES can
/// preserve one row inside that intersection. A frame can have no retained
/// rows and still require validation of a value function's offset.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WindowFrameRows {
    raw: WindowRowRange,
    removed: WindowRowRange,
    keep: Option<usize>,
}

impl WindowFrameRows {
    /// Resolve a single already located row, without materializing future frames.
    pub fn resolve(
        raw: WindowRowRange,
        peer: WindowRowRange,
        row: usize,
        exclusion: WindowFrameExclusion,
    ) -> Self {
        use WindowFrameExclusion::*;
        let (start, end) = match exclusion {
            NoOthers => (raw.end, raw.end),
            CurrentRow => (row, row + 1),
            Group | Ties => (peer.start, peer.end),
        };
        let keep = (exclusion == Ties && (raw.start..raw.end).contains(&row)).then_some(row);
        let start = start.max(raw.start);
        let end = end.min(raw.end);
        if end.saturating_sub(start) <= usize::from(keep.is_some()) {
            return Self {
                raw,
                removed: WindowRowRange {
                    start: raw.end,
                    end: raw.end,
                },
                keep: None,
            };
        }
        Self {
            raw,
            removed: WindowRowRange { start, end },
            keep,
        }
    }

    pub fn raw(self) -> WindowRowRange {
        self.raw
    }

    /// True only when at least one original frame member was actually removed.
    pub fn has_exclusion(self) -> bool {
        self.removed.start < self.removed.end
    }

    /// Actual removed contributions, excluding the retained TIES row.
    pub fn excluded(self) -> impl DoubleEndedIterator<Item = WindowRowRange> + Clone {
        let end = self.keep.unwrap_or(self.removed.end);
        [
            WindowRowRange {
                start: self.removed.start,
                end,
            },
            WindowRowRange {
                start: self.keep.map_or(self.removed.end, |p| p + 1),
                end: self.removed.end,
            },
        ]
        .into_iter()
        .filter(|r| r.start < r.end)
    }

    pub fn segments(self) -> impl DoubleEndedIterator<Item = WindowRowRange> + Clone {
        [
            Some(WindowRowRange {
                start: self.raw.start,
                end: self.removed.start,
            }),
            self.keep.map(|row| WindowRowRange {
                start: row,
                end: row + 1,
            }),
            Some(WindowRowRange {
                start: self.removed.end,
                end: self.raw.end,
            }),
        ]
        .into_iter()
        .flatten()
        .filter(|r| r.start < r.end)
    }
}

/// One monotone peer cursor per traversal. Frame bounds may move in either
/// direction, including when the current row is outside its own frame.
pub struct WindowFrames<'a> {
    frames: std::iter::Enumerate<std::slice::Iter<'a, WindowRowRange>>,
    peers: &'a [WindowRowRange],
    exclusion: WindowFrameExclusion,
}

impl<'a> WindowFrames<'a> {
    pub(crate) fn new(
        frames: &'a [WindowRowRange],
        peers: &'a [WindowRowRange],
        options: &WindowCallOptions,
    ) -> Self {
        Self {
            frames: frames.iter().enumerate(),
            peers,
            exclusion: options
                .frame()
                .map_or(WindowFrameExclusion::NoOthers, |f| f.exclusion),
        }
    }
}
impl Iterator for WindowFrames<'_> {
    type Item = WindowFrameRows;

    fn next(&mut self) -> Option<Self::Item> {
        let (row, &raw) = self.frames.next()?;
        if self.peers[0].end == row {
            self.peers = &self.peers[1..];
        }
        Some(WindowFrameRows::resolve(
            raw,
            self.peers[0],
            row,
            self.exclusion,
        ))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.frames.size_hint()
    }
}
impl ExactSizeIterator for WindowFrames<'_> {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_segments_match_row_membership_in_a_later_partition() {
        use WindowFrameExclusion::*;
        let peer = WindowRowRange { start: 6, end: 9 };
        for start in 4..=11 {
            for end in start..=11 {
                for row in peer.start..peer.end {
                    for mode in [NoOthers, CurrentRow, Ties, Group] {
                        let raw = WindowRowRange { start, end };
                        let frame = WindowFrameRows::resolve(raw, peer, row, mode);
                        let expected: Vec<_> = (start..end)
                            .filter(|p| match mode {
                                NoOthers => true,
                                CurrentRow => *p != row,
                                Group => !(peer.start..peer.end).contains(p),
                                Ties => *p == row || !(peer.start..peer.end).contains(p),
                            })
                            .collect();
                        let actual: Vec<_> =
                            frame.segments().flat_map(|s| s.start..s.end).collect();
                        assert_eq!(actual, expected);
                        let excluded: Vec<_> =
                            frame.excluded().flat_map(|s| s.start..s.end).collect();
                        let complement: Vec<_> =
                            (start..end).filter(|p| !expected.contains(p)).collect();
                        assert_eq!(excluded, complement);
                        assert_eq!(frame.raw(), raw);
                        assert_eq!(frame.has_exclusion(), actual.len() != end - start);
                    }
                }
            }
        }
    }
}
