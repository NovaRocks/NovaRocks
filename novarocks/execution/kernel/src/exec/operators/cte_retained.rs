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

//! A producer lane's retained CTE data. Readers share immutable batches and
//! acknowledge their positions independently. Cleanup remains lane-local and
//! releases actual owners outside the lane lock, even after Work has stopped.

// Design: ADR-0286 (docs/adr/ADR-0286-retained-cte-output-breaks-structural-waits.md)

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

use novarocks_functions::{KernelDiagnostic, KernelFailure};
use novarocks_memory::Account;

use crate::{
    exec::{
        chunk::Chunk,
        pipeline::{
            driver_step::{DriverStep, run_work},
            operator::InputConstructionFactory,
        },
    },
    runtime::{
        observable::Observable,
        task::{ExecutionFailure, ExecutionResult},
    },
};

// Fixed blocks amortize the directory and keep every individual block release
// bounded. Neither this geometry nor the turn budget limits admitted data.
const SEGMENT_BATCHES: usize = 32;
const INITIAL_DIRECTORY_CAPACITY: usize = 4;
const WITHDRAWN: usize = usize::MAX;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RetainedPosition(usize);

pub(crate) enum RetainedRead {
    Batch {
        position: RetainedPosition,
        chunk: Chunk,
    },
    Pending {
        generation: u64,
    },
    End,
    Stopped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CleanupProgress {
    Idle,
    Runnable,
    Busy { generation: u64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CleanupTurn {
    pub(crate) progress: CleanupProgress,
    pub(crate) removed_batches: usize,
    pub(crate) released_metadata: bool,
    pub(crate) queued_batches: usize,
    pub(crate) directory_capacity: usize,
    pub(crate) cursor_capacity: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RetainedLaneSnapshot {
    pub(crate) queued_batches: usize,
    pub(crate) queued_rows: u128,
    pub(crate) published_rows: u128,
    pub(crate) segment_slots: usize,
    pub(crate) directory_capacity: usize,
    pub(crate) cursor_capacity: usize,
    pub(crate) reader_lag: Option<usize>,
}

pub(crate) struct RetainedLane {
    cleanup_rows: std::num::NonZeroUsize,
    state: Mutex<LaneState>,
    events: Arc<Observable>,
    demand_events: Arc<Observable>,
    cleanup_events: Arc<Observable>,
}

struct Segment {
    chunks: Vec<Option<Chunk>>,
}

impl Segment {
    fn new() -> ExecutionResult<Self> {
        let mut chunks = Vec::new();
        chunks
            .try_reserve_exact(SEGMENT_BATCHES)
            .map_err(|source| allocation::<Option<Chunk>>(SEGMENT_BATCHES, source))?;
        chunks.resize_with(SEGMENT_BATCHES, || None);
        Ok(Self { chunks })
    }
}

/// The leaves store cursor positions, the internal nodes store minima. A slow
/// or withdrawn reader can advance the collectible prefix without scanning
/// every other reader or allocating a new entry. WITHDRAWN is the identity
/// element, and is never a valid position.
struct Cursors {
    reader_count: usize,
    leaf_start: usize,
    nodes: Vec<usize>,
}

impl Cursors {
    fn new(reader_count: usize) -> ExecutionResult<Self> {
        if reader_count == 0 {
            return Err(invalid("retained output requires at least one reader"));
        }
        let leaf_start = reader_count
            .checked_next_power_of_two()
            .ok_or(KernelFailure::ResourceExhausted)?;
        let len = leaf_start
            .checked_mul(2)
            .ok_or(KernelFailure::ResourceExhausted)?;
        let mut nodes = Vec::new();
        nodes
            .try_reserve_exact(len)
            .map_err(|source| allocation::<usize>(len, source))?;
        nodes.resize(len, WITHDRAWN);
        nodes[leaf_start..leaf_start + reader_count].fill(0);
        for parent in (1..leaf_start).rev() {
            nodes[parent] = nodes[parent * 2].min(nodes[parent * 2 + 1]);
        }
        Ok(Self {
            reader_count,
            leaf_start,
            nodes,
        })
    }

    fn least(&self) -> usize {
        self.nodes.get(1).copied().unwrap_or(WITHDRAWN)
    }

    fn position(&self, reader: usize) -> ExecutionResult<usize> {
        if reader >= self.reader_count {
            return Err(invalid("retained output reader is outside the bound lane"));
        }
        Ok(self
            .nodes
            .get(self.leaf_start + reader)
            .copied()
            .unwrap_or(WITHDRAWN))
    }

    fn set(&mut self, reader: usize, position: usize) {
        let mut node = self.leaf_start + reader;
        self.nodes[node] = position;
        while node > 1 {
            node /= 2;
            let least = self.nodes[node * 2].min(self.nodes[node * 2 + 1]);
            if least == self.nodes[node] {
                break;
            }
            self.nodes[node] = least;
        }
    }
}

struct LaneState {
    cursors: Cursors,
    segments: VecDeque<Segment>,
    first: usize,
    next: usize,
    queued_rows: u128,
    published_rows: u128,
    segment_slots: usize,
    sealed: bool,
    stopped: bool,
    cleaning: bool,
}

enum Retired {
    Batch {
        chunk: Chunk,
        emptied_segment: Option<Segment>,
    },
    Directory(VecDeque<Segment>),
    Cursors(Vec<usize>),
}

impl Retired {
    fn release(self) -> usize {
        match self {
            Self::Batch {
                chunk,
                emptied_segment,
            } => {
                drop(chunk);
                drop(emptied_segment);
                1
            }
            Self::Directory(directory) => {
                drop(directory);
                0
            }
            Self::Cursors(cursors) => {
                drop(cursors);
                0
            }
        }
    }
}

impl LaneState {
    fn has_demand(&self) -> bool {
        !self.stopped && self.cursors.least() != WITHDRAWN
    }

    fn retained_before(&self) -> usize {
        if self.has_demand() {
            self.cursors.least()
        } else {
            self.next
        }
    }

    fn reclaim_directory(&self) -> bool {
        self.first == self.next
            && self.segments.capacity() != 0
            && (self.sealed
                || !self.has_demand()
                || self.segments.capacity() > INITIAL_DIRECTORY_CAPACITY)
    }

    fn reclaim_cursors(&self) -> bool {
        !self.has_demand() && !self.cursors.nodes.is_empty()
    }

    fn can_cleanup(&self) -> bool {
        self.first < self.retained_before() || self.reclaim_directory() || self.reclaim_cursors()
    }

    fn take_retired(&mut self) -> Option<Retired> {
        if self.first < self.retained_before() {
            let segment = self
                .segments
                .front_mut()
                .expect("published retained segment");
            let chunk = segment.chunks[self.first % SEGMENT_BATCHES]
                .take()
                .expect("published retained batch");
            self.first += 1;
            self.queued_rows -= chunk.len() as u128;
            let emptied_segment = if self.first.is_multiple_of(SEGMENT_BATCHES) {
                let segment = self
                    .segments
                    .pop_front()
                    .expect("completed retained segment");
                self.segment_slots -= segment.chunks.capacity();
                Some(segment)
            } else {
                None
            };
            return Some(Retired::Batch {
                chunk,
                emptied_segment,
            });
        }
        if self.reclaim_directory() {
            // A consumed prefix retires segments individually. The only
            // possible remaining segment is the empty current, partial block.
            self.segment_slots = 0;
            return Some(Retired::Directory(std::mem::take(&mut self.segments)));
        }
        if self.reclaim_cursors() {
            // The table consists only of integer positions. Releasing its
            // allocation does not walk or destroy individual reader entries.
            return Some(Retired::Cursors(std::mem::take(&mut self.cursors.nodes)));
        }
        None
    }
}

impl RetainedLane {
    /// Called within the producer's Work before any driver
    /// can publish a batch or claim a cursor.
    pub(crate) fn new(
        reader_count: usize,
        cleanup_rows: std::num::NonZeroUsize,
    ) -> ExecutionResult<Arc<Self>> {
        Ok(Arc::new(Self {
            cleanup_rows,
            state: Mutex::new(LaneState {
                cursors: Cursors::new(reader_count)?,
                segments: VecDeque::new(),
                first: 0,
                next: 0,
                queued_rows: 0,
                published_rows: 0,
                segment_slots: 0,
                sealed: false,
                stopped: false,
                cleaning: false,
            }),
            events: Arc::new(Observable::new()),
            demand_events: Arc::new(Observable::new()),
            cleanup_events: Arc::new(Observable::new()),
        }))
    }

    pub(crate) fn events(&self) -> Arc<Observable> {
        Arc::clone(&self.events)
    }

    pub(crate) fn demand_events(&self) -> Arc<Observable> {
        Arc::clone(&self.demand_events)
    }

    pub(crate) fn cleanup_events(&self) -> Arc<Observable> {
        Arc::clone(&self.cleanup_events)
    }

    pub(crate) fn has_demand(&self) -> bool {
        self.state.lock().expect("retained lane lock").has_demand()
    }

    pub(crate) fn append(
        &self,
        source: &Chunk,
        root_ordinals: &[usize],
        factory: Option<&dyn InputConstructionFactory>,
        step: &mut DriverStep<'_>,
    ) -> ExecutionResult<bool> {
        step.checkpoint()?;
        if !self.has_demand() {
            return Ok(false);
        }
        let account = step.delivery_account();
        let chunk = run_work(account, || {
            let projected = source.try_retained_projection(root_ordinals, || step.checkpoint())?;
            super::retained_views::compact_growing_chunk(projected, factory, &step.kernel_control())
        })
        .map_err(|error| step.locate(error))?;
        self.append_prepared(chunk, account, || step.check_publication())
            .map_err(|error| step.locate(error))
    }

    fn append_prepared(
        &self,
        chunk: Chunk,
        account: Option<&Account>,
        check_publication: impl FnOnce() -> ExecutionResult<()>,
    ) -> ExecutionResult<bool> {
        // Prepared values and replaced storage outlive the lock guard, even
        // if the Work refuses publication or a reader withdraws concurrently.
        let mut segment = None;
        let mut replacement = None;
        let mut state = self.state.lock().expect("retained lane lock");
        if !state.has_demand() {
            return Ok(false);
        }
        if state.sealed {
            return Err(invalid("retained output received a batch after seal"));
        }
        let position = state.next;
        let next = position
            .checked_add(1)
            .filter(|next| *next != WITHDRAWN)
            .ok_or_else(|| invalid("retained output position exhausted"))?;
        let offset = position % SEGMENT_BATCHES;
        if offset == 0 || state.segments.is_empty() {
            segment = Some(run_work(account, Segment::new)?);
            if state.segments.len() == state.segments.capacity() {
                let capacity = state
                    .segments
                    .len()
                    .checked_mul(2)
                    .ok_or(KernelFailure::ResourceExhausted)?
                    .max(INITIAL_DIRECTORY_CAPACITY);
                replacement = Some(run_work(account, || {
                    let mut directory = VecDeque::new();
                    directory
                        .try_reserve_exact(capacity)
                        .map_err(|source| allocation::<Segment>(capacity, source))?;
                    Ok(directory)
                })?);
            }
        }
        // Check the original Task after preparing new storage and before
        // changing the published prefix, even for a zero-copy projection.
        check_publication()?;
        if let Some(directory) = replacement.as_mut() {
            std::mem::swap(&mut state.segments, directory);
            state.segments.append(directory);
        }
        if let Some(segment) = segment {
            state.segment_slots += segment.chunks.capacity();
            state.segments.push_back(segment);
        }
        state.published_rows += chunk.len() as u128;
        state.queued_rows += chunk.len() as u128;
        state
            .segments
            .back_mut()
            .expect("prepared retained segment")
            .chunks[offset] = Some(chunk);
        state.next = next;
        drop(state);
        drop(replacement);
        self.events.notify_observers();
        Ok(true)
    }

    pub(crate) fn observe_drain(
        &self,
        reader: usize,
    ) -> ExecutionResult<crate::exec::pipeline::shape::SourceDrain> {
        use crate::exec::pipeline::{
            shape::SourceDrain,
            step::{WaitFact, WaitReason},
        };
        let observed_generation = self.events.generation();
        let cleanup_generation = self.cleanup_events.generation();
        let state = self.state.lock().expect("retained lane lock");
        let position = state.cursors.position(reader)?;
        if state.cleaning {
            return Ok(SourceDrain::Wait {
                fact: WaitFact {
                    reason: WaitReason::Output,
                    observable: self.cleanup_events.clone(),
                    observed_generation: cleanup_generation,
                    deadline: None,
                },
                retained_work: true,
            });
        }
        if state.can_cleanup() {
            return Ok(SourceDrain::Settle);
        }
        Ok(
            if position == WITHDRAWN || state.stopped || (position == state.next && state.sealed) {
                SourceDrain::Finished
            } else if position == state.next {
                SourceDrain::Wait {
                    fact: WaitFact {
                        reason: WaitReason::Input,
                        observable: self.events.clone(),
                        observed_generation,
                        deadline: None,
                    },
                    retained_work: false,
                }
            } else {
                SourceDrain::Intake
            },
        )
    }

    pub(crate) fn read(&self, reader: usize) -> ExecutionResult<RetainedRead> {
        // Sampling before the state is inspected permits the original driver
        // wait protocol to detect both an early and a concurrent notification.
        let generation = self.events.generation();
        let state = self.state.lock().expect("retained lane lock");
        let position = state.cursors.position(reader)?;
        if position == WITHDRAWN || state.stopped {
            return Ok(RetainedRead::Stopped);
        }
        if position == state.next {
            return Ok(if state.sealed {
                RetainedRead::End
            } else {
                RetainedRead::Pending { generation }
            });
        }
        let segment = position / SEGMENT_BATCHES - state.first / SEGMENT_BATCHES;
        let chunk = state.segments[segment].chunks[position % SEGMENT_BATCHES]
            .as_ref()
            .expect("reader still owns the retained position")
            .clone();
        Ok(RetainedRead::Batch {
            position: RetainedPosition(position),
            chunk,
        })
    }

    pub(crate) fn acknowledge(
        &self,
        reader: usize,
        position: RetainedPosition,
    ) -> ExecutionResult<()> {
        let mut state = self.state.lock().expect("retained lane lock");
        let current = state.cursors.position(reader)?;
        if current == WITHDRAWN || state.stopped {
            // Exit already closed this demand, including the pending handoff.
            return Ok(());
        }
        if current != position.0 || current >= state.next {
            return Err(invalid("retained output acknowledged a different position"));
        }
        state.cursors.set(reader, current + 1);
        Ok(())
    }

    pub(crate) fn seal(&self) {
        let changed = {
            let mut state = self.state.lock().expect("retained lane lock");
            !std::mem::replace(&mut state.sealed, true)
        };
        if changed {
            self.events.notify_observers();
        }
    }

    pub(crate) fn withdraw(&self, reader: usize) -> ExecutionResult<()> {
        let last = {
            let mut state = self.state.lock().expect("retained lane lock");
            if state.cursors.position(reader)? == WITHDRAWN || state.stopped {
                return Ok(());
            }
            state.cursors.set(reader, WITHDRAWN);
            !state.has_demand()
        };
        self.events.notify_observers();
        if last {
            self.demand_events.notify_observers();
        }
        Ok(())
    }

    pub(crate) fn stop(&self) {
        let changed = {
            let mut state = self.state.lock().expect("retained lane lock");
            !std::mem::replace(&mut state.stopped, true)
        };
        if changed {
            self.events.notify_observers();
            self.demand_events.notify_observers();
        }
    }

    /// Runs only the already-authorized cleanup. A detached item still counts
    /// as in progress until its destructor returns. Other callers observe Busy
    /// rather than treating detachment as proof of actual exit.
    pub(crate) fn cleanup_turn(&self) -> CleanupTurn {
        let generation = self.cleanup_events.generation();
        {
            let mut state = self.state.lock().expect("retained lane lock");
            if state.cleaning || !state.can_cleanup() {
                return CleanupTurn {
                    progress: if state.cleaning {
                        CleanupProgress::Busy { generation }
                    } else {
                        CleanupProgress::Idle
                    },
                    removed_batches: 0,
                    released_metadata: false,
                    queued_batches: state.next - state.first,
                    directory_capacity: state.segments.capacity(),
                    cursor_capacity: state.cursors.nodes.capacity(),
                };
            }
            state.cleaning = true;
        }

        let mut removed_batches = 0;
        let mut released_metadata = false;
        // Count detached items, including independent metadata and batches
        // whose payload has no logical bytes.
        for _ in 0..self.cleanup_rows.get() {
            let item = self
                .state
                .lock()
                .expect("retained lane lock")
                .take_retired();
            let Some(item) = item else { break };
            let batches = item.release();
            released_metadata |= batches == 0;
            removed_batches += batches;
        }
        let turn = {
            let mut state = self.state.lock().expect("retained lane lock");
            state.cleaning = false;
            CleanupTurn {
                progress: if state.can_cleanup() {
                    CleanupProgress::Runnable
                } else {
                    CleanupProgress::Idle
                },
                removed_batches,
                released_metadata,
                queued_batches: state.next - state.first,
                directory_capacity: state.segments.capacity(),
                cursor_capacity: state.cursors.nodes.capacity(),
            }
        };
        self.cleanup_events.notify_observers();
        turn
    }

    pub(crate) fn snapshot(&self, reader: Option<usize>) -> ExecutionResult<RetainedLaneSnapshot> {
        let state = self.state.lock().expect("retained lane lock");
        let reader_lag = match reader {
            Some(reader) => {
                let position = state.cursors.position(reader)?;
                if position == WITHDRAWN || state.stopped {
                    None
                } else {
                    Some(state.next - position)
                }
            }
            None => None,
        };
        Ok(RetainedLaneSnapshot {
            queued_batches: state.next - state.first,
            queued_rows: state.queued_rows,
            published_rows: state.published_rows,
            segment_slots: state.segment_slots,
            directory_capacity: state.segments.capacity(),
            cursor_capacity: state.cursors.nodes.capacity(),
            reader_lag,
        })
    }
}

fn invalid(detail: &'static str) -> ExecutionFailure {
    KernelFailure::InvalidProgram(KernelDiagnostic::new(detail)).into()
}

fn allocation<T>(count: usize, source: std::collections::TryReserveError) -> ExecutionFailure {
    ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Allocation {
        requested: count.saturating_mul(size_of::<T>()),
        source,
    })
}

#[cfg(test)]
mod tests;
