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

//! Merge immutable ordered positions. The caller owns the batches and any
//! readiness subscriptions. On NeedHead it may flush a nonempty page under
//! prompt, then subscribe and recheck the missing source. On Yield it keeps
//! the page and resumes with fresh work. Only accept releases positions.

use super::fragment::error::{FragmentBindingErrorKind, program_binding_failure};
use super::pipeline::driver_step::StepWork;
use crate::runtime::task::ExecutionResult;
use novarocks_functions::KernelFailure;
use std::cmp::Ordering;

pub(crate) enum Head<'a> {
    Key(&'a [u8], &'a [u8]),
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Local runs are complete at EOF. Streaming sources can pause between heads."
        )
    )]
    Pending,
    End,
}

/// A lookup never fetches another batch. Ready keys stay available until
/// accepted. Positions continue across batches and End is permanent.
pub(crate) trait Sources {
    fn head(&self, source: usize, position: usize) -> Head<'_>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MergePoll {
    Winner {
        source: usize,
        start: usize,
        count: usize,
    },
    NeedHead(usize),
    Yield,
    End,
}

/// Each visit covers at most one machine word, with the resume offset
/// expressed in bytes. Neither length nor arrival order is a peer key.
#[derive(Default)]
pub(crate) struct Comparison {
    suffix: bool,
    offset: usize,
}
impl Comparison {
    pub(crate) fn compare(
        &mut self,
        left: (&[u8], &[u8]),
        right: (&[u8], &[u8]),
        work: &mut StepWork,
        limit: usize,
    ) -> Option<Ordering> {
        loop {
            let (a, b) = if self.suffix {
                (left.1, right.1)
            } else {
                (left.0, right.0)
            };
            let common = a.len().min(b.len());
            if self.offset < common {
                let width = size_of::<usize>();
                let visits = work.take(limit, (common - self.offset).div_ceil(width));
                if visits == 0 {
                    return None;
                }
                let end = common.min(self.offset + visits * width);
                let order = a[self.offset..end].cmp(&b[self.offset..end]);
                self.offset = end;
                if order != Ordering::Equal {
                    *self = Self::default();
                    return Some(order);
                }
                if end < common {
                    return None;
                }
            }
            let order = a.len().cmp(&b.len());
            if self.suffix || order != Ordering::Equal {
                *self = Self::default();
                return Some(order);
            }
            self.suffix = true;
            self.offset = 0;
        }
    }
}

type Key<'a> = (&'a [u8], &'a [u8]);

#[derive(Clone, Copy)]
struct Cursor {
    source: usize,
    position: usize,
}

impl Cursor {
    fn key(self, sources: &impl Sources) -> Key<'_> {
        let Head::Key(p, o) = sources.head(self.source, self.position) else {
            unreachable!("unaccepted merge key must stay ready")
        };
        (p, o)
    }
}

impl Comparison {
    /// The source ordinal breaks ties only after both semantic keys match.
    fn before(
        &mut self,
        left: (usize, Key<'_>),
        right: Cursor,
        sources: &impl Sources,
        work: &mut StepWork,
        limit: usize,
    ) -> Option<bool> {
        if work.remaining(limit) == 0 {
            return None;
        }
        let start = work.visits();
        let order = self.compare(left.1, right.key(sources), work, limit)?;
        if work.visits() == start {
            work.take(limit, 1);
        }
        Some(order.then(left.0.cmp(&right.source)).is_lt())
    }
}

/// During a sift the comparison may pause either between siblings or
/// between the smaller child and its parent.
#[derive(Default)]
struct Sift {
    parent: usize,
    child: Option<usize>,
}

impl Sift {
    fn finish(
        &mut self,
        heap: &mut [Cursor],
        comparison: &mut Comparison,
        sources: &impl Sources,
        work: &mut StepWork,
        limit: usize,
    ) -> Option<()> {
        while self.parent < heap.len() / 2 {
            let left = self.parent * 2 + 1;
            let right = left + 1;
            let child = if let Some(child) = self.child {
                child
            } else if right < heap.len()
                && comparison.before(
                    (heap[right].source, heap[right].key(sources)),
                    heap[left],
                    sources,
                    work,
                    limit,
                )?
            {
                right
            } else {
                left
            };
            self.child = Some(child);
            if comparison.before(
                (heap[self.parent].source, heap[self.parent].key(sources)),
                heap[child],
                sources,
                work,
                limit,
            )? {
                break;
            }
            heap.swap(self.parent, child);
            self.parent = child;
            self.child = None;
        }
        Some(())
    }
}

/// Keep one candidate outside the heap. The smallest competing head is
/// always at the root, so a winning run needs no heap updates. A single
/// source never allocates a heap.
pub(crate) struct OrderedMerge {
    unseen: std::ops::Range<usize>,
    heap: Vec<Cursor>,
    parents: usize,
    sift: Option<Sift>,
    candidate: Option<Cursor>,
    comparison: Comparison,
    switch: bool,
    offered: usize,
    remaining: Option<usize>,
    #[cfg(debug_assertions)]
    previous: (Vec<u8>, Vec<u8>),
}

impl OrderedMerge {
    pub(crate) fn allocation_bytes(sources: usize) -> usize {
        sources
            .saturating_sub(1)
            .saturating_mul(size_of::<Cursor>())
    }

    /// Each declaration describes the full partition and order tuples,
    /// including logical types, directions and null placement. Sources with
    /// separately authored declarations must agree before any head is read.
    /// The enumeration order fixes the tie break.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Local runs share one binding. Streaming sources declare their own keys."
        )
    )]
    pub(crate) fn new<D: Eq>(
        mut declarations: impl ExactSizeIterator<Item = D>,
        remaining: Option<usize>,
    ) -> ExecutionResult<Self> {
        let count = declarations.len();
        if let Some(first) = declarations.next() {
            for (index, declaration) in declarations.enumerate() {
                if declaration != first {
                    return Err(program_binding_failure(
                        FragmentBindingErrorKind::ExpressionMismatch,
                        format_args!(
                            "ordered merge source {} has a different key declaration",
                            index + 1
                        ),
                    ));
                }
            }
        }
        Self::shared(count, remaining)
    }

    /// Every source was encoded with the one binding the caller holds, so
    /// there is no second declaration to compare.
    pub(crate) fn shared(count: usize, remaining: Option<usize>) -> ExecutionResult<Self> {
        let mut heap = Vec::new();
        heap.try_reserve_exact(count.saturating_sub(1))
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        Ok(Self {
            unseen: 0..count,
            heap,
            parents: 0,
            sift: None,
            candidate: None,
            comparison: Comparison::default(),
            switch: false,
            offered: 0,
            remaining,
            #[cfg(debug_assertions)]
            previous: Default::default(),
        })
    }

    pub(crate) fn accept(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        assert!(
            count <= self.offered,
            "accepted beyond the offered merge range"
        );
        self.candidate.as_mut().expect("offered candidate").position += count;
        self.offered -= count;
        if let Some(remaining) = &mut self.remaining {
            *remaining -= count;
        }
    }

    fn winner(&self) -> MergePoll {
        let cursor = self.candidate.expect("offered candidate");
        MergePoll::Winner {
            source: cursor.source,
            start: cursor.position,
            count: self.offered,
        }
    }

    pub(crate) fn poll(
        &mut self,
        sources: &impl Sources,
        work: &mut StepWork,
        limit: usize,
    ) -> MergePoll {
        if self.remaining == Some(0) {
            return MergePoll::End;
        }
        if self.offered > 0 {
            return self.winner();
        }
        while !self.unseen.is_empty() {
            if work.take(limit, 1) == 0 {
                return MergePoll::Yield;
            }
            let source = self.unseen.start;
            match sources.head(source, 0) {
                Head::Pending => return MergePoll::NeedHead(source),
                Head::End => (),
                Head::Key(..) => {
                    let cursor = Cursor {
                        source,
                        position: 0,
                    };
                    if self.candidate.is_none() {
                        self.candidate = Some(cursor);
                    } else {
                        self.heap.push(cursor);
                    }
                }
            }
            self.unseen.start += 1;
            if self.unseen.is_empty() {
                self.parents = self.heap.len() / 2;
            }
        }
        let Some(mut cursor) = self.candidate else {
            return MergePoll::End;
        };
        if work.remaining(limit) == 0 {
            return MergePoll::Yield;
        }
        // A completed comparison can outlive a short acceptance. Exchange
        // heads only once the whole winning prefix is committed.
        if self.switch {
            std::mem::swap(&mut cursor, &mut self.heap[0]);
            self.switch = false;
            self.sift = Some(Sift::default());
            self.offered = 1;
        }
        while self.remaining != Some(self.offered) && work.remaining(limit) > 0 {
            if !self.repair(sources, work, limit) || work.remaining(limit) == 0 {
                break;
            }
            let position = cursor.position + self.offered;
            match sources.head(cursor.source, position) {
                Head::Pending if self.offered == 0 => return MergePoll::NeedHead(cursor.source),
                Head::End if self.offered == 0 => {
                    work.take(limit, 1);
                    if self.heap.is_empty() {
                        self.candidate = None;
                        return MergePoll::End;
                    }
                    cursor = self.heap.swap_remove(0);
                    self.sift = Some(Sift::default());
                    self.offered = 1;
                }
                Head::Pending | Head::End => break,
                Head::Key(p, o) => {
                    let wins = if let Some(&rival) = self.heap.first() {
                        let Some(wins) = self.comparison.before(
                            (cursor.source, (p, o)),
                            rival,
                            sources,
                            work,
                            limit,
                        ) else {
                            break;
                        };
                        wins
                    } else {
                        work.take(limit, 1);
                        true
                    };
                    #[cfg(debug_assertions)]
                    self.assert_ordered(sources, cursor, (p, o));
                    if !wins {
                        if self.offered > 0 {
                            self.switch = true;
                            break;
                        }
                        std::mem::swap(&mut cursor, &mut self.heap[0]);
                        self.sift = Some(Sift::default());
                    }
                    self.offered += 1;
                }
            }
        }
        self.candidate = Some(cursor);
        if self.offered == 0 {
            return MergePoll::Yield;
        }
        #[cfg(debug_assertions)]
        {
            // Retain only the boundary key across a provider batch change.
            let last = Cursor {
                position: cursor.position + self.offered - 1,
                ..cursor
            }
            .key(sources);
            self.previous.0.clear();
            self.previous.0.extend_from_slice(last.0);
            self.previous.1.clear();
            self.previous.1.extend_from_slice(last.1);
        }
        self.winner()
    }

    #[cfg(debug_assertions)]
    fn assert_ordered(&self, sources: &impl Sources, cursor: Cursor, key: Key<'_>) {
        let position = cursor.position + self.offered;
        if position > 0 {
            let previous = if self.offered > 0 {
                Cursor {
                    position: position - 1,
                    ..cursor
                }
                .key(sources)
            } else {
                (self.previous.0.as_slice(), self.previous.1.as_slice())
            };
            debug_assert!(previous <= key, "ordered merge source moved backwards");
        }
    }

    /// Build bottom-up once, then repair only the path from a replaced root.
    fn repair(&mut self, sources: &impl Sources, work: &mut StepWork, limit: usize) -> bool {
        loop {
            if let Some(sift) = &mut self.sift {
                if sift
                    .finish(&mut self.heap, &mut self.comparison, sources, work, limit)
                    .is_none()
                {
                    return false;
                }
                self.sift = None;
            }
            if self.parents == 0 {
                return true;
            }
            self.parents -= 1;
            self.sift = Some(Sift {
                parent: self.parents,
                child: None,
            });
        }
    }
}

#[cfg(test)]
mod tests;
