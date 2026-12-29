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

//! The credit window and Unit queue of one receive endpoint.

// Design: ADR-0311 (docs/adr/ADR-0311-fund-complete-exchange-unit-byte-ranges.md)

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::Ordering;

use novarocks_execution_types::exchange_stream::{
    ExchangeBacklog, ExchangeCreditPrefix, ExchangeEnd, ExchangeReceiptError, ExchangeStreamFacts,
    ExchangeUnitCloseDisposition, ExchangeUnitRange, ExchangeUnitSequence,
};
use novarocks_execution_types::{ExchangeInputOrder, ExchangeSource, ExchangeStreamIdentity};

use super::exchange::endpoint::{
    Admission, EndpointState, ExchangeReceiveEndpoint, ExchangeRefusal, Gate, Intake, MergeHead,
};
use super::exchange::online_unit::AlignedExchangeUnit;
use super::exchange::{ExchangeFailure, exchange_contract, exchange_stopped};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExchangeSlotError {
    ListenerAlreadyInstalled,
    Receipt(ExchangeReceiptError),
}

impl From<ExchangeReceiptError> for ExchangeSlotError {
    fn from(error: ExchangeReceiptError) -> Self {
        Self::Receipt(error)
    }
}

impl fmt::Display for ExchangeSlotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ListenerAlreadyInstalled => {
                f.write_str("exchange slot state listener is already installed")
            }
            Self::Receipt(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for ExchangeSlotError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Receipt(source) => Some(source),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for ExchangeSlotError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact};
        match self {
            Self::Receipt(source) => source.failure_fact(),
            _ => FailureFact::new(
                FailureClass::Invariant,
                super::task::ExecutionReason::ExchangeStreamContract.reason(),
            ),
        }
    }
}

enum UnitPhase {
    Reserved,
    Preparing,
    Ready(AlignedExchangeUnit),
    Claimed(u64),
}

struct Unit {
    range: ExchangeUnitRange,
    phase: UnitPhase,
}

#[derive(Default)]
struct Stream {
    facts: ExchangeStreamFacts,
    credit: ExchangeCreditPrefix,
    end: Option<ExchangeEnd>,
    advertised: VecDeque<ExchangeUnitRange>,
    units: VecDeque<Unit>,
    // Scratch for validating one interleaved merge publication under the
    // window lock. Always zero between publications, including on error.
    publication_index: usize,
    drained: bool,
}

impl Stream {
    fn next_grant(&self) -> u64 {
        self.credit.next().get()
    }

    fn publish_end(&mut self, end: ExchangeEnd) -> Result<(), ExchangeReceiptError> {
        if let Some(original) = self.end {
            return if original == end {
                Ok(())
            } else {
                Err(ExchangeReceiptError::EndConflict)
            };
        }
        self.credit.check_end(end)?;
        for range in &self.advertised {
            end.check_data_before(*range)?;
        }
        self.end = Some(end);
        self.facts.observed_end_sequence = Some(end.sequence);
        self.advance_custody();
        Ok(())
    }

    fn advance_custody(&mut self) {
        while let Some(next) = self.facts.custody_through.checked_add(1) {
            if self.end.is_some_and(|end| end.sequence.get() == next) {
                self.facts.custody_through = next;
                break;
            }
            let ready = self
                .units
                .binary_search_by_key(&next, |unit| unit.range.sequence.get())
                .is_ok_and(|index| matches!(self.units[index].phase, UnitPhase::Ready(_)));
            if !ready {
                break;
            }
            self.facts.custody_through = next;
        }
    }

    fn register(
        &mut self,
        backlog: &ExchangeBacklog,
        max_bytes: u64,
    ) -> Result<(), ExchangeReceiptError> {
        let ranges = backlog.checked_ranges()?;
        let next_grant = self.next_grant();
        let mut known = self
            .advertised
            .iter()
            .map(|range| (range.sequence, *range))
            .collect::<BTreeMap<_, _>>();
        for range in ranges {
            if range.wire_bytes > max_bytes {
                return Err(ExchangeReceiptError::UnitTooLarge {
                    requested: range.wire_bytes,
                    limit: max_bytes,
                });
            }
            if let Some(end) = self.end {
                end.check_data_before(range)?;
            }
            let seq = range.sequence.get();
            if seq < next_grant {
                if self
                    .units
                    .iter()
                    .find(|unit| unit.range.sequence == range.sequence)
                    .is_some_and(|unit| unit.range != range)
                {
                    return Err(ExchangeReceiptError::DemandConflict);
                }
                continue;
            }
            if (seq == next_grant && range.start_offset != self.facts.credit_end_offset)
                || (seq > next_grant && range.start_offset <= self.facts.credit_end_offset)
                || known
                    .insert(range.sequence, range)
                    .is_some_and(|original| original != range)
            {
                return Err(ExchangeReceiptError::DemandConflict);
            }
        }
        let mut prior: Option<ExchangeUnitRange> = None;
        for range in known.values().copied() {
            if let Some(previous) = prior {
                let adjacent = previous.sequence.get() + 1 == range.sequence.get();
                let end = previous.end_offset()?;
                if (adjacent && end != range.start_offset)
                    || (!adjacent && end >= range.start_offset)
                {
                    return Err(ExchangeReceiptError::DemandConflict);
                }
            }
            prior = Some(range);
        }
        self.advertised = known.into_values().collect();
        Ok(())
    }

    fn head(&self) -> Option<ExchangeUnitRange> {
        if self.facts.receiver_closed.is_some() {
            return None;
        }
        self.advertised.front().copied().filter(|range| {
            range.sequence.get() == self.next_grant()
                && range.start_offset == self.facts.credit_end_offset
        })
    }

    // Merge claims always form a prefix held by one consumer. A page of
    // short Units need not rescan all earlier claims for each new cursor.
    fn merge_ready_index(&self) -> Option<usize> {
        let index = self
            .units
            .partition_point(|unit| matches!(unit.phase, UnitPhase::Claimed(_)));
        let unit = self.units.get(index)?;
        (unit.range.sequence.get() <= self.facts.custody_through
            && matches!(unit.phase, UnitPhase::Ready(_)))
        .then_some(index)
    }

    fn ready_index(&self, consumer: u64, order: ExchangeInputOrder) -> Option<usize> {
        if order == ExchangeInputOrder::MergeSorted {
            if self.units.front().is_some_and(
                |unit| matches!(unit.phase, UnitPhase::Claimed(owner) if owner != consumer),
            ) {
                return None;
            }
            return self.merge_ready_index();
        }
        if order != ExchangeInputOrder::Unordered
            && self
                .units
                .iter()
                .any(|unit| matches!(unit.phase, UnitPhase::Claimed(owner) if owner != consumer))
        {
            return None;
        }
        self.units.iter().position(|unit| {
            unit.range.sequence.get() <= self.facts.custody_through
                && matches!(unit.phase, UnitPhase::Ready(_))
        })
    }

    fn copying_index(&self, range: ExchangeUnitRange) -> Option<usize> {
        self.units
            .iter()
            .position(|unit| unit.range == range && matches!(unit.phase, UnitPhase::Preparing))
    }

    fn contiguous_end(&self) -> bool {
        self.end
            .is_some_and(|end| self.facts.custody_through == end.sequence.get())
    }

    fn consumed(&self) -> bool {
        self.units.is_empty() && self.contiguous_end()
    }

    /// The caller has spent its cursor. Earlier claims may still belong to
    /// its unaccepted page. Only an actual handoff can settle those claims.
    fn merge_head(&self, consumer: u64) -> MergeHead {
        if self
            .ready_index(consumer, ExchangeInputOrder::MergeSorted)
            .is_some()
        {
            return MergeHead::Ready;
        }
        let all_claimed = self.units.back().is_none_or(
            |unit| matches!(unit.phase, UnitPhase::Claimed(owner) if owner == consumer),
        );
        if all_claimed && self.contiguous_end() {
            return MergeHead::End;
        }
        MergeHead::Pending {
            handoff_needed: all_claimed && !self.units.is_empty(),
        }
    }
}

#[derive(Default)]
pub(super) struct Window {
    streams: BTreeMap<ExchangeStreamIdentity, Stream>,
    last_grant: Option<ExchangeStreamIdentity>,
    last_claim: Option<ExchangeStreamIdentity>,
    ready_streams: Vec<ExchangeStreamIdentity>,
    ready_units: usize,
    drained_streams: usize,
    retained_head: Option<ExchangeStreamIdentity>,
    granted_bytes: u64,
    queued_bytes: u64,
    granting: bool,
    refill_continuation: Option<RefillContinuation>,
    refused: Option<crate::runtime::task::ExecutionFailure>,
}

pub(super) struct WindowPolicy {
    order: ExchangeInputOrder,
}

impl WindowPolicy {
    pub(super) fn for_order(order: ExchangeInputOrder) -> Self {
        Self { order }
    }

    pub(super) fn merging(&self) -> bool {
        self.order == ExchangeInputOrder::MergeSorted
    }
}

#[derive(Clone, Copy)]
enum RefillContinuation {
    Retry(ExchangeStreamIdentity, ExchangeUnitRange),
    Recheck,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum RefillCaller {
    Service,
    DataClaim,
    DataContinuation,
}

impl RefillCaller {
    fn ends_data_step(self) -> bool {
        !matches!(self, Self::Service)
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum RefillProgress {
    Continue,
    EndDataStep,
}

struct Candidate {
    stream: ExchangeStreamIdentity,
    head: ExchangeUnitRange,
    count: usize,
    records: usize,
    capacity: usize,
    necessary: bool,
    occupied_bytes: u64,
}

impl Window {
    #[cfg(novarocks_dev_controls)]
    pub(super) fn initial_occupancy(&self) -> (u64, u64) {
        (self.granted_bytes, self.queued_bytes)
    }

    pub(super) fn new(streams: Vec<ExchangeStreamIdentity>) -> Self {
        Self {
            ready_streams: Vec::with_capacity(streams.len()),
            streams: streams
                .into_iter()
                .map(|stream| (stream, Stream::default()))
                .collect(),
            ..Self::default()
        }
    }

    /// The caller matched the stream against the roster and holds the queue.
    pub(super) fn facts(&self, stream: ExchangeStreamIdentity) -> ExchangeStreamFacts {
        self.streams[&stream].facts
    }

    pub(super) fn stream_facts(
        &self,
    ) -> impl Iterator<Item = (ExchangeStreamIdentity, ExchangeStreamFacts)> {
        self.streams
            .iter()
            .map(|(stream, flow)| (*stream, flow.facts))
    }

    /// Bytes granted but not received, and bytes received but not claimed.
    pub(super) fn held_bytes(&self) -> (u64, u64) {
        (self.granted_bytes, self.queued_bytes)
    }

    pub(super) fn ready_units(&self) -> usize {
        self.ready_units
    }

    pub(super) fn drained_streams(&self) -> usize {
        self.drained_streams
    }

    pub(super) fn pending_demands(&self) -> usize {
        self.streams
            .values()
            .filter(|flow| !flow.advertised.is_empty())
            .count()
    }

    /// Close every stream that has no conclusion yet and copy the final facts
    /// into roster order.
    pub(super) fn settle_finals(
        &mut self,
        finals: &mut [ExchangeStreamFacts],
    ) -> Vec<(ExchangeStreamIdentity, ExchangeStreamFacts)> {
        self.streams
            .iter_mut()
            .map(|(stream, flow)| {
                flow.facts
                    .receiver_closed
                    .get_or_insert(ExchangeUnitCloseDisposition::Withdrawn);
                finals[stream.source().sender_ordinal() as usize] = flow.facts;
                (*stream, flow.facts)
            })
            .collect()
    }

    /// Move the queue out for destruction outside the endpoint lock. Copies in
    /// progress keep their window bytes until each one ends.
    pub(super) fn take_queue(&mut self) -> Self {
        let copying = self
            .streams
            .values()
            .flat_map(|flow| &flow.units)
            .filter(|unit| matches!(unit.phase, UnitPhase::Preparing))
            .map(|unit| unit.range.wire_bytes)
            .sum();
        std::mem::replace(
            self,
            Self {
                granted_bytes: copying,
                ..Self::default()
            },
        )
    }

    fn occupied_bytes(&self) -> u64 {
        self.granted_bytes + self.queued_bytes
    }

    /// Called outside the lock on the detached queue, once per exit step.
    pub(super) fn release_one(&mut self) -> bool {
        if let Some(mut entry) = self.streams.first_entry() {
            let flow = entry.get_mut();
            flow.units.pop_front();
            if flow.units.is_empty() {
                entry.remove();
            }
        }
        self.streams.is_empty()
    }

    fn choose_head(
        &self,
        eligible: impl Fn(&Stream, ExchangeUnitRange) -> bool,
    ) -> Option<ExchangeStreamIdentity> {
        self.streams
            .iter()
            .filter(|(_, flow)| flow.head().is_some_and(|head| eligible(flow, head)))
            .min_by_key(|(stream, _)| {
                (
                    self.last_grant.is_some_and(|last| **stream <= last),
                    **stream,
                )
            })
            .map(|(stream, _)| *stream)
    }

    // Design: ADR-0438 (docs/adr/ADR-0438-merge-ordered-exchange-inputs-before-the-final-window.md)
    /// An outstanding grant, copy, queued Unit or claim already covers this
    /// stream. Only publication of the last claim can make it eligible again.
    fn required_head(&self) -> Option<Candidate> {
        let stream = self.choose_head(|flow, _| flow.units.is_empty())?;
        let flow = &self.streams[&stream];
        Some(Candidate {
            stream,
            head: flow.head().expect("required head"),
            count: 1,
            records: 0,
            capacity: flow.units.capacity(),
            necessary: true,
            occupied_bytes: self.occupied_bytes(),
        })
    }

    fn candidate(
        &mut self,
        cap: u64,
        policy: &WindowPolicy,
        continuation: Option<RefillContinuation>,
    ) -> Option<Candidate> {
        let merging = policy.merging();
        if merging && let Some(head) = self.required_head() {
            return Some(head);
        }
        let occupied_bytes = self.occupied_bytes();
        let available = cap.saturating_sub(occupied_bytes);
        let necessary = !merging && occupied_bytes == 0;
        let fits = |range: ExchangeUnitRange| !merging || range.wire_bytes <= available;
        let retry = match continuation {
            Some(RefillContinuation::Retry(stream, range))
                if fits(range) && self.streams[&stream].head() == Some(range) =>
            {
                Some(stream)
            }
            _ => None,
        };
        let stream = retry
            .or_else(|| {
                self.retained_head
                    .filter(|stream| !merging && self.streams[stream].head().is_some())
            })
            .or_else(|| self.choose_head(|_, head| fits(head)))?;
        let flow = &self.streams[&stream];
        let head = flow.head().expect("chosen stream has a head");
        if head.wire_bytes > available && !necessary {
            self.retained_head = Some(stream);
            return None;
        }
        // Recompute the share each round. An idle or oversized stream
        // lends its unused share, but never grants past its own head.
        let active = self
            .streams
            .values()
            .filter(|stream| stream.head().is_some_and(fits))
            .count() as u64;
        let budget = (available / active).max(head.wire_bytes);
        let mut prefix_bytes = 0_u64;
        let mut end = head.start_offset;
        let mut next = head.sequence.get();
        let count = flow
            .advertised
            .iter()
            .copied()
            .take_while(|range| {
                if range.sequence.get() != next
                    || range.start_offset != end
                    || range.wire_bytes > budget - prefix_bytes
                {
                    return false;
                }
                prefix_bytes += range.wire_bytes;
                end += range.wire_bytes;
                next += 1;
                true
            })
            .count();
        Some(Candidate {
            stream,
            head,
            count,
            records: flow.units.len(),
            capacity: flow.units.capacity(),
            necessary,
            occupied_bytes,
        })
    }

    pub(super) fn refill_pending(&self) -> bool {
        self.refill_continuation.is_some()
    }

    pub(super) fn check_refusal(&self) -> Result<(), ExchangeFailure> {
        match &self.refused {
            Some(failure) => Err(ExchangeFailure::Execution(failure.clone())),
            None => Ok(()),
        }
    }

    pub(super) fn merge_head(
        &self,
        consumer: u64,
        stream: ExchangeStreamIdentity,
    ) -> Result<MergeHead, ExchangeFailure> {
        self.streams
            .get(&stream)
            .map(|flow| flow.merge_head(consumer))
            .ok_or_else(|| exchange_contract("merge source is outside the input roster"))
    }

    /// A merge page can cover many short Units from interleaved streams.
    /// Check each claimed prefix once, without allocating under the lock.
    fn retire_merge_prefixes(
        &mut self,
        consumer: u64,
        through: &[(ExchangeStreamIdentity, ExchangeUnitSequence)],
    ) -> Result<(), ExchangeSlotError> {
        for (index, (stream, sequence)) in through.iter().enumerate() {
            if let Some(flow) = self.streams.get_mut(stream)
                && let Some(unit) = flow.units.get(flow.publication_index)
                && unit.range.sequence == *sequence
                && matches!(unit.phase, UnitPhase::Claimed(owner) if owner == consumer)
            {
                flow.publication_index += 1;
                continue;
            }
            for (stream, _) in &through[..index] {
                self.flow(*stream).publication_index = 0;
            }
            return Err(ExchangeReceiptError::HandoffGap.into());
        }
        for (stream, _) in through {
            let flow = self.flow(*stream);
            let count = std::mem::take(&mut flow.publication_index);
            if count != 0 {
                flow.units.drain(..count);
                self.refresh_stream(*stream, ExchangeInputOrder::MergeSorted);
            }
        }
        Ok(())
    }

    /// Validate the entire publication before retiring any of its claims.
    pub(super) fn retire_handoffs(
        &mut self,
        consumer: u64,
        order: ExchangeInputOrder,
        through: &[(ExchangeStreamIdentity, ExchangeUnitSequence)],
    ) -> Result<(), ExchangeSlotError> {
        if order == ExchangeInputOrder::MergeSorted {
            return self.retire_merge_prefixes(consumer, through);
        }
        for (index, (stream, seq)) in through.iter().enumerate() {
            if through[..index].contains(&(*stream, *seq)) {
                return Err(ExchangeReceiptError::HandoffGap.into());
            }
            let flow = self
                .streams
                .get(stream)
                .ok_or(ExchangeReceiptError::HandoffGap)?;
            let mut earlier = false;
            let mut found = false;
            for unit in &flow.units {
                if unit.range.sequence == *seq {
                    found = matches!(unit.phase, UnitPhase::Claimed(owner) if owner == consumer);
                    break;
                }
                if order != ExchangeInputOrder::Unordered
                    && !through[..index].contains(&(*stream, unit.range.sequence))
                {
                    earlier = true;
                }
            }
            if !found || earlier {
                return Err(ExchangeReceiptError::HandoffGap.into());
            }
        }
        for (stream, seq) in through {
            let flow = self.flow(*stream);
            let index = flow
                .units
                .iter()
                .position(|unit| unit.range.sequence == *seq)
                .expect("validated claim");
            flow.units.remove(index);
            self.refresh_stream(*stream, order);
        }
        Ok(())
    }

    /// The caller matched the stream against the roster and holds the queue.
    fn flow(&mut self, stream: ExchangeStreamIdentity) -> &mut Stream {
        self.streams
            .get_mut(&stream)
            .expect("installed Exchange roster")
    }

    /// Mark one granted Unit as being copied. `false` when it needs no copy.
    fn begin_copy(
        &mut self,
        stream: ExchangeStreamIdentity,
        range: ExchangeUnitRange,
        payload_bytes: usize,
    ) -> Result<bool, ExchangeFailure> {
        if let Some(failure) = &self.refused {
            return Err(ExchangeFailure::Execution(failure.clone()));
        }
        if range.wire_bytes != payload_bytes as u64 {
            return Err(ExchangeSlotError::Receipt(ExchangeReceiptError::InvalidWireBytes).into());
        }
        let flow = self.flow(stream);
        if flow.end.is_some_and(|end| range.sequence >= end.sequence) {
            return Err(ExchangeSlotError::Receipt(ExchangeReceiptError::EndConflict).into());
        }
        if range.sequence.get() <= flow.facts.custody_through {
            return Ok(false);
        }
        let unit = flow
            .units
            .iter_mut()
            .find(|unit| unit.range.sequence == range.sequence)
            .ok_or(ExchangeSlotError::Receipt(
                ExchangeReceiptError::MissingGrant,
            ))?;
        if unit.range != range {
            return Err(ExchangeSlotError::Receipt(ExchangeReceiptError::UnitConflict).into());
        }
        if !matches!(unit.phase, UnitPhase::Reserved) {
            return Ok(false);
        }
        unit.phase = UnitPhase::Preparing;
        Ok(true)
    }

    /// Return the window bytes of a copy that will not become custody. After
    /// closing, the queue is gone and only the bytes are left to return.
    fn abandon_copy(&mut self, stream: ExchangeStreamIdentity, range: ExchangeUnitRange) {
        if let Some(flow) = self.streams.get_mut(&stream) {
            let Some(index) = flow.copying_index(range) else {
                return;
            };
            flow.units.remove(index);
        }
        self.granted_bytes -= range.wire_bytes;
    }

    fn refresh_stream(&mut self, stream: ExchangeStreamIdentity, order: ExchangeInputOrder) {
        let flow = self
            .streams
            .get_mut(&stream)
            .expect("installed Exchange roster");
        let ready = if order == ExchangeInputOrder::MergeSorted {
            flow.merge_ready_index().is_some()
        } else {
            flow.units.iter().any(|unit| {
                unit.range.sequence.get() <= flow.facts.custody_through
                    && matches!(unit.phase, UnitPhase::Ready(_))
            })
        };
        match (
            self.ready_streams
                .iter()
                .position(|identity| *identity == stream),
            ready,
        ) {
            (None, true) => self.ready_streams.push(stream),
            (Some(index), false) => {
                self.ready_streams.swap_remove(index);
            }
            _ => {}
        }
        if flow.consumed() && !flow.drained {
            flow.drained = true;
            self.drained_streams += 1;
        }
    }

    fn choose_ready(
        &self,
        consumer: u64,
        order: ExchangeInputOrder,
        source: Option<ExchangeSource>,
    ) -> Option<(ExchangeStreamIdentity, usize)> {
        self.ready_streams
            .iter()
            .filter(|stream| source.is_none_or(|source| source == stream.source()))
            .filter_map(|stream| {
                self.streams[stream]
                    .ready_index(consumer, order)
                    .map(|index| (*stream, index))
            })
            .min_by_key(|(stream, _)| {
                (self.last_claim.is_some_and(|last| *stream <= last), *stream)
            })
    }
}

pub(super) struct ClaimedUnit {
    pub stream: ExchangeStreamIdentity,
    pub sequence: ExchangeUnitSequence,
    pub payload: AlignedExchangeUnit,
}

fn record_allocation_refused(error: &ExchangeFailure) -> bool {
    matches!(error, ExchangeFailure::Source(source) if matches!(
        source.downcast_ref::<ExchangeSlotError>(),
        Some(ExchangeSlotError::Receipt(ExchangeReceiptError::RecordStorageAllocation { .. }))
    ))
}

#[cfg(test)]
pub(super) struct ReceiverTestSnapshot {
    pub held_units: usize,
    pub decoding: usize,
    pub preparing: usize,
}

fn prepare_records(intake: &Intake, capacity: usize) -> Result<VecDeque<Unit>, ExchangeFailure> {
    use std::alloc::Layout;
    let layout = Layout::array::<Unit>(capacity).map_err(|_| {
        ExchangeSlotError::Receipt(ExchangeReceiptError::RecordStorageAllocation {
            bytes: u64::MAX,
        })
    })?;
    let mut records = VecDeque::new();
    let allocated = intake.in_task_memory(|| records.try_reserve_exact(capacity).is_ok())?;
    if !allocated {
        return Err(
            ExchangeSlotError::Receipt(ExchangeReceiptError::RecordStorageAllocation {
                bytes: layout.size() as u64,
            })
            .into(),
        );
    }
    Ok(records)
}

impl ExchangeReceiveEndpoint {
    fn refill(&self) -> Result<(), ExchangeFailure> {
        self.refill_for(RefillCaller::Service).map(|_| ())
    }

    fn refill_for(&self, caller: RefillCaller) -> Result<RefillProgress, ExchangeFailure> {
        self.refill_with(caller, prepare_records)
    }

    fn finish_data_refill(
        &self,
        mut state: std::sync::MutexGuard<'_, EndpointState>,
        continuation: Option<RefillContinuation>,
    ) -> RefillProgress {
        state.window.refill_continuation = continuation;
        state.window.granting = false;
        drop(state);
        if continuation.is_some() {
            self.observable.defer_notify().arm();
        }
        RefillProgress::EndDataStep
    }

    fn refill_with(
        &self,
        caller: RefillCaller,
        mut prepare_records: impl FnMut(&Intake, usize) -> Result<VecDeque<Unit>, ExchangeFailure>,
    ) -> Result<RefillProgress, ExchangeFailure> {
        // The refill allocates for the Task, so it keeps the Task's memory
        // binding until it returns even when the endpoint closes meanwhile.
        let (intake, mut continuation) = {
            let mut state = self.state();
            let Some(intake) = state.open_intake() else {
                return Ok(RefillProgress::Continue);
            };
            let state = &mut state.window;
            if state.granting
                || state.refused.is_some()
                || match caller {
                    RefillCaller::DataContinuation => state.refill_continuation.is_none(),
                    RefillCaller::DataClaim => state.refill_continuation.is_some(),
                    RefillCaller::Service => false,
                }
            {
                return Ok(RefillProgress::Continue);
            }
            state.granting = true;
            let continuation = if caller == RefillCaller::DataContinuation
                || (self.policy.merging() && caller == RefillCaller::Service)
            {
                state.refill_continuation.take()
            } else {
                None
            };
            (intake, continuation)
        };
        // After an optional allocation refusal, service newly eligible
        // heads without retrying the refused optional allocation in a loop.
        let mut required_only =
            self.policy.merging() && matches!(continuation, Some(RefillContinuation::Recheck));
        loop {
            let candidate = {
                let mut state = self.state();
                let open = state.gate == Gate::Open;
                let state = &mut state.window;
                let reserved = state.retained_head;
                let candidate = if !open
                    || state.refused.is_some()
                    || (self.policy.merging() && intake.control.is_stopped())
                {
                    None
                } else if required_only {
                    state.required_head()
                } else {
                    state.candidate(self.window_bytes, &self.policy, continuation.take())
                };
                if state.retained_head.is_some() && state.retained_head != reserved {
                    self.count(|factory| {
                        factory.reserved_heads.fetch_add(1, Ordering::Relaxed);
                    });
                }
                if candidate.is_none() {
                    state.granting = false;
                }
                candidate
            };
            let Some(candidate) = candidate else {
                return Ok(RefillProgress::Continue);
            };
            // Concurrent registrations may only extend the proven prefix.
            // The single refiller can therefore use its length, without a
            // second allocation proportional to the number of grants.
            let mut granted = candidate.count;
            let records = candidate.records;
            let capacity = candidate.capacity;
            let prepared = loop {
                let needed = records.saturating_add(granted);
                if needed <= capacity {
                    break Ok(None);
                }
                let preferred = needed.max(capacity.saturating_mul(2));
                let mut prepared = prepare_records(&intake, preferred);
                if matches!(&prepared, Err(error) if record_allocation_refused(error))
                    && preferred > needed
                {
                    prepared = prepare_records(&intake, needed);
                }
                match prepared {
                    Ok(replacement) => break Ok(Some(replacement)),
                    Err(error) if granted == 1 || !record_allocation_refused(&error) => {
                        break Err(error);
                    }
                    Err(_) => {
                        granted = granted.div_ceil(2);
                    }
                }
            };
            let mut state = self.state();
            // A Task limit failure remains authoritative even if a consumer
            // freed records or the sender stopped during preparation.
            let prepared = match prepared {
                Err(error) if !record_allocation_refused(&error) => {
                    state.window.granting = false;
                    let original = state
                        .window
                        .refused
                        .get_or_insert_with(|| error.into_execution());
                    return Err(ExchangeFailure::Execution(original.clone()));
                }
                result => result,
            };
            if self.policy.merging() && state.gate == Gate::Open {
                if let Some(failure) = state
                    .window
                    .refused
                    .clone()
                    .or_else(|| intake.control.error())
                {
                    state.window.granting = false;
                    drop(state);
                    drop(prepared);
                    return Err(ExchangeFailure::Execution(failure));
                }
                if intake.control.is_stopped() {
                    state.window.granting = false;
                    return Ok(RefillProgress::Continue);
                }
            }
            if state.gate != Gate::Open
                || state.window.refused.is_some()
                || state.window.streams[&candidate.stream].head() != Some(candidate.head)
            {
                if caller.ends_data_step() && prepared.is_err() {
                    drop(state);
                    drop(prepared);
                    let state = self.state();
                    let continuation = (state.gate == Gate::Open && state.window.refused.is_none())
                        .then_some(RefillContinuation::Recheck);
                    return Ok(self.finish_data_refill(state, continuation));
                }
                drop(state);
                drop(prepared);
                continue;
            }
            let mut replacement = match prepared {
                Ok(replacement) => replacement,
                Err(failure) => {
                    // A different stream may have advertised its first Unit
                    // while we prepared records. The registrar saw granting
                    // and returned, even if no window bytes were released.
                    if self.policy.merging()
                        && !candidate.necessary
                        && state.window.required_head().is_some()
                    {
                        if caller.ends_data_step() {
                            return Ok(
                                self.finish_data_refill(state, Some(RefillContinuation::Recheck))
                            );
                        }
                        required_only = true;
                        drop(state);
                        continue;
                    }
                    let released_records = state.window.occupied_bytes() < candidate.occupied_bytes
                        || state.window.streams[&candidate.stream].units.len() < records;
                    if caller.ends_data_step() && (!candidate.necessary || released_records) {
                        let continuation = released_records.then(|| {
                            let range = state.window.streams[&candidate.stream]
                                .head()
                                .expect("checked stream head");
                            RefillContinuation::Retry(candidate.stream, range)
                        });
                        return Ok(self.finish_data_refill(state, continuation));
                    }
                    if released_records {
                        drop(state);
                        continue;
                    }
                    state.window.granting = false;
                    if candidate.necessary {
                        let failure = failure.into_execution();
                        state.window.refused = Some(failure.clone());
                        return Err(ExchangeFailure::Execution(failure));
                    }
                    return Ok(RefillProgress::Continue);
                }
            };
            let window = &mut state.window;
            #[cfg(novarocks_dev_controls)]
            let (granted_before, queued_before) = (window.granted_bytes, window.queued_bytes);
            let flow = window
                .streams
                .get_mut(&candidate.stream)
                .expect("candidate roster");
            let credit = flow
                .credit
                .extend(flow.advertised.iter().take(granted).copied())
                .expect("the chosen prefix is contiguous");
            #[cfg(novarocks_dev_controls)]
            let first = flow.advertised[0];
            let growth = credit.end_offset() - flow.facts.credit_end_offset;
            if growth > u64::MAX - window.granted_bytes - window.queued_bytes {
                window.granting = false;
                let failure = ExchangeFailure::from(ExchangeSlotError::Receipt(
                    ExchangeReceiptError::OffsetOverflow,
                ))
                .into_execution();
                window.refused = Some(failure.clone());
                drop(state);
                drop(replacement);
                return Err(ExchangeFailure::Execution(failure));
            }
            if let Some(new) = &mut replacement {
                new.append(&mut flow.units);
                std::mem::swap(&mut flow.units, new);
            }
            flow.units
                .extend(flow.advertised.drain(..granted).map(|range| Unit {
                    range,
                    phase: UnitPhase::Reserved,
                }));
            flow.credit = credit;
            flow.facts.credit_end_offset = credit.end_offset();
            #[cfg(novarocks_dev_controls)]
            let progress = self.observed_at().map(|at| {
                (
                    at,
                    flow.units
                        .back()
                        .expect("newly granted unit")
                        .range
                        .sequence,
                )
            });
            let facts = flow.facts;
            window.granted_bytes += growth;
            window.last_grant = Some(candidate.stream);
            window.retained_head = None;
            drop(state);
            self.count(|factory| {
                if candidate.necessary {
                    factory.floor_grants.fetch_add(1, Ordering::Relaxed);
                }
                factory.credit_publications.fetch_add(1, Ordering::Relaxed);
            });
            drop(replacement);
            self.publish(candidate.stream, facts);
            #[cfg(novarocks_dev_controls)]
            if let Some((at, sequence)) = progress {
                self.observe_unit(
                    novarocks_observation_markers::EXCHANGE_CREDIT_ADVANCED,
                    candidate.stream,
                    sequence,
                    || {
                        format!(
                            " previous_credit_end_offset={} credit_end_offset={} at_ns={at} head_sequence={} head_offset={} head_bytes={} window_bytes={} selected_occupancy={} granted_before={granted_before} queued_before={queued_before}",
                            facts.credit_end_offset - growth,
                            facts.credit_end_offset,first.sequence.get(),first.start_offset,first.wire_bytes,self.window_bytes,candidate.occupied_bytes
                        )
                    },
                );
            }
        }
    }

    /// Record announced data and grant what the window allows. An endpoint
    /// that closed meanwhile records nothing.
    pub(super) fn register_backlog(
        &self,
        stream: ExchangeStreamIdentity,
        backlog: ExchangeBacklog,
    ) -> Result<(), ExchangeRefusal> {
        let intake = {
            let state = self.state();
            match self.admit(&state, stream)? {
                Admission::Closed(_) => return Ok(()),
                Admission::Open(intake) => intake,
            }
        };
        intake
            .in_task_memory(|| {
                let mut state = self.state();
                if state.gate != Gate::Open {
                    return Ok(());
                }
                if let Some(failure) = &state.window.refused {
                    return Err(ExchangeFailure::Execution(failure.clone()));
                }
                let flow = state.window.flow(stream);
                if flow.facts.receiver_closed.is_none() {
                    flow.register(&backlog, self.max_unit_bytes)
                        .map_err(ExchangeSlotError::from)?;
                }
                Ok(())
            })
            .and_then(|result| result)
            .and_then(|()| self.refill())
            .map_err(|failure| intake.refuse_announcement(failure))
    }

    pub(super) fn observe_end(
        &self,
        stream: ExchangeStreamIdentity,
        end: ExchangeEnd,
    ) -> Result<(), ExchangeRefusal> {
        let mut state = self.state();
        let intake = match self.admit(&state, stream)? {
            Admission::Closed(_) => return Ok(()),
            Admission::Open(intake) => intake,
        };
        let flow = state.window.flow(stream);
        let original = flow.facts;
        let published = flow.publish_end(end);
        let facts = flow.facts;
        state.window.refresh_stream(stream, self.policy.order);
        drop(state);
        published
            .map_err(|error| intake.refuse_announcement(ExchangeSlotError::from(error).into()))?;
        if facts != original {
            self.publish(stream, facts);
        }
        Ok(())
    }

    /// Copy one granted Unit into Task memory. `false` when there was nothing
    /// left to take: it is already here, being copied, or no longer wanted.
    pub(super) fn take_custody(
        &self,
        stream: ExchangeStreamIdentity,
        range: ExchangeUnitRange,
        payload: &[u8],
    ) -> Result<bool, ExchangeRefusal> {
        self.take_custody_with(stream, range, payload.len(), |intake| {
            AlignedExchangeUnit::copy_from(payload, &intake.recipe)
        })
    }

    fn take_custody_with(
        &self,
        stream: ExchangeStreamIdentity,
        range: ExchangeUnitRange,
        bytes: usize,
        copy: impl FnOnce(&Intake) -> Result<AlignedExchangeUnit, ExchangeFailure>,
    ) -> Result<bool, ExchangeRefusal> {
        let intake = {
            let mut state = self.state();
            let intake = match self.admit(&state, stream)? {
                Admission::Closed(_) => return Ok(false),
                Admission::Open(intake) => intake,
            };
            match state.window.begin_copy(stream, range, bytes) {
                Ok(true) => {
                    self.preparing.fetch_add(1, Ordering::Release);
                }
                Ok(false) => {
                    drop(state);
                    self.count(|factory| {
                        factory.replayed_items.fetch_add(1, Ordering::Relaxed);
                    });
                    return Ok(false);
                }
                Err(failure) => {
                    drop(state);
                    return Err(intake.refuse(failure));
                }
            }
            intake
        };
        let obligation = CustodyObligation {
            endpoint: self,
            stream,
            range,
            settled: false,
        };
        let backing = intake
            .in_task_memory(|| copy(&intake))
            .and_then(|result| result);
        obligation
            .complete(backing, &intake)
            .map_err(|failure| intake.refuse(failure))
    }

    pub(super) fn claim(
        &self,
        consumer: u64,
        source: Option<ExchangeSource>,
    ) -> Result<Option<ClaimedUnit>, ExchangeFailure> {
        self.claim_with(consumer, source, RefillCaller::Service)
            .map(|(unit, _)| unit)
    }

    pub(super) fn claim_for_data_step(
        &self,
        consumer: u64,
        source: Option<ExchangeSource>,
        first_poll: bool,
    ) -> Result<(Option<ClaimedUnit>, bool), ExchangeFailure> {
        if first_poll
            && self.refill_for(RefillCaller::DataContinuation)? == RefillProgress::EndDataStep
        {
            return Ok((None, true));
        }
        self.claim_with(consumer, source, RefillCaller::DataClaim)
            .map(|(unit, progress)| (unit, progress == RefillProgress::EndDataStep))
    }

    fn claim_with(
        &self,
        consumer: u64,
        source: Option<ExchangeSource>,
        caller: RefillCaller,
    ) -> Result<(Option<ClaimedUnit>, RefillProgress), ExchangeFailure> {
        let mut state = self.state();
        if state.gate != Gate::Open {
            return Err(exchange_stopped());
        }
        let window = &mut state.window;
        if let Some(failure) = &window.refused {
            return Err(ExchangeFailure::Execution(failure.clone()));
        }
        let Some((stream, index)) = window.choose_ready(consumer, self.policy.order, source) else {
            return Ok((None, RefillProgress::Continue));
        };
        let unit = &mut window.flow(stream).units[index];
        let range = unit.range;
        let UnitPhase::Ready(payload) =
            std::mem::replace(&mut unit.phase, UnitPhase::Claimed(consumer))
        else {
            unreachable!("the selected Unit is ready");
        };
        window.queued_bytes -= range.wire_bytes;
        window.ready_units -= 1;
        window.last_claim = Some(stream);
        window.refresh_stream(stream, self.policy.order);
        drop(state);
        let progress = self.refill_for(caller).inspect_err(|_| {
            self.observable.defer_notify().arm();
        })?;
        Ok((
            Some(ClaimedUnit {
                stream,
                sequence: range.sequence,
                payload,
            }),
            progress,
        ))
    }

    pub(super) fn publish_handoffs(
        &self,
        consumer: u64,
        through: &[(ExchangeStreamIdentity, ExchangeUnitSequence)],
    ) -> Result<(), ExchangeFailure> {
        let mut state = self.state();
        if state.gate == Gate::Closed {
            return Ok(());
        }
        if self.policy.merging() {
            state.check_consumer()?;
        } else if state.gate != Gate::Open {
            return Ok(());
        }
        state
            .window
            .retire_handoffs(consumer, self.policy.order, through)?;
        drop(state);
        self.observable.defer_notify().arm();
        if self.policy.merging() {
            // Returning a claim can make a head necessary without freeing
            // any bytes. Do not wait for another claim or announcement.
            self.refill_for(RefillCaller::DataClaim)?;
        }
        Ok(())
    }

    pub(super) fn resume_merge_refill(&self) -> Result<bool, ExchangeFailure> {
        self.state().check_consumer()?;
        self.refill_for(RefillCaller::DataContinuation)
            .map(|progress| progress == RefillProgress::EndDataStep)
    }

    pub(super) fn status(&self, consumer: u64) -> (usize, usize, bool, bool) {
        let state = self.state();
        let window = &state.window;
        let ready = window
            .choose_ready(consumer, self.policy.order, None)
            .is_some();
        (
            window.ready_units,
            window.drained_streams,
            ready,
            state.gate != Gate::Open || window.refused.is_some(),
        )
    }

    #[cfg(test)]
    pub(super) fn custody_snapshot(&self) -> ReceiverTestSnapshot {
        let state = self.state();
        let held_units = state
            .window
            .streams
            .values()
            .flat_map(|flow| &flow.units)
            .filter(|unit| !matches!(unit.phase, UnitPhase::Claimed(_)))
            .count();
        ReceiverTestSnapshot {
            held_units,
            decoding: self.decoding.load(Ordering::Acquire),
            preparing: self.preparing.load(Ordering::Acquire),
        }
    }

    /// The source operator exhausted every stream to its End.
    pub(super) fn settle_consumed(&self) -> Result<(), ExchangeFailure> {
        let mut state = self.state();
        if self.policy.merging() {
            state.check_consumer()?;
        }
        let open = state.gate == Gate::Open;
        let window = &mut state.window;
        if !open || window.refused.is_some() || !window.streams.values().all(Stream::consumed) {
            return Err(ExchangeSlotError::Receipt(ExchangeReceiptError::InputNotConsumed).into());
        }
        let mut changed = Vec::new();
        for (stream, flow) in &mut window.streams {
            let close = ExchangeUnitCloseDisposition::Consumed {
                final_sequence: flow.end.expect("consumed stream has End").sequence,
            };
            if flow.facts.receiver_closed != Some(close) {
                flow.facts.receiver_closed = Some(close);
                changed.push((*stream, flow.facts));
            }
        }
        drop(state);
        for (stream, facts) in changed {
            self.publish(stream, facts);
        }
        Ok(())
    }
}

/// The sole copier settles its original grant after the copy returns.
struct CustodyObligation<'a> {
    endpoint: &'a ExchangeReceiveEndpoint,
    stream: ExchangeStreamIdentity,
    range: ExchangeUnitRange,
    settled: bool,
}

impl CustodyObligation<'_> {
    fn complete(
        mut self,
        backing: Result<AlignedExchangeUnit, ExchangeFailure>,
        intake: &Intake,
    ) -> Result<bool, ExchangeFailure> {
        let mut state = self.endpoint.state();
        self.settled = true;
        if state.gate != Gate::Open {
            // Only the window bytes come back; the copy is not custody.
            state.window.abandon_copy(self.stream, self.range);
            return Ok(false);
        }
        let window = &mut state.window;
        if let Some(failure) = window.refused.clone() {
            window.abandon_copy(self.stream, self.range);
            return Err(ExchangeFailure::Execution(failure));
        }
        let backing = match backing {
            Ok(backing) => backing,
            Err(error) => {
                window.abandon_copy(self.stream, self.range);
                let failure = error.into_execution();
                window.refused = Some(failure.clone());
                return Err(ExchangeFailure::Execution(failure));
            }
        };
        let flow = window.flow(self.stream);
        let index = flow
            .copying_index(self.range)
            .ok_or(ExchangeSlotError::Receipt(
                ExchangeReceiptError::InvalidCustodyObligation,
            ))?;
        flow.units[index].phase = UnitPhase::Ready(backing);
        flow.advance_custody();
        let facts = flow.facts;
        window.granted_bytes -= self.range.wire_bytes;
        window.queued_bytes += self.range.wire_bytes;
        window.ready_units += 1;
        window.refresh_stream(self.stream, self.endpoint.policy.order);
        if let Some(measurements) = intake.control.execution_measurements() {
            measurements.record_exchange_bytes(self.range.wire_bytes);
        }
        #[cfg(novarocks_dev_controls)]
        let observed_at = self.endpoint.observed_at();
        drop(state);
        self.endpoint.publish(self.stream, facts);
        #[cfg(novarocks_dev_controls)]
        if let Some(at) = observed_at {
            self.endpoint.observe_unit(
                novarocks_observation_markers::EXCHANGE_UNIT_APPLIED,
                self.stream,
                self.range.sequence,
                || {
                    format!(
                        " wire_bytes={} start_offset={} at_ns={at}",
                        self.range.wire_bytes, self.range.start_offset
                    )
                },
            );
        }
        Ok(true)
    }
}

impl Drop for CustodyObligation<'_> {
    fn drop(&mut self) {
        self.endpoint.preparing.fetch_sub(1, Ordering::Release);
        if !self.settled {
            self.endpoint
                .state()
                .window
                .abandon_copy(self.stream, self.range);
        }
    }
}

#[cfg(test)]
mod tests;
