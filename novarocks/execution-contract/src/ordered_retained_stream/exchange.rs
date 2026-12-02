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

//! Receiver transitions for the ordered Exchange unit domain.
//!
//! The composing receiver owns slots and storage. Custody authorizes the
//! sender to retire replay storage. Claim returns a queue position, while
//! handoff records that a source actually published the complete unit.

use std::alloc::Layout;
use std::collections::VecDeque;
use std::fmt;
use std::num::{NonZeroU64, NonZeroUsize};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ExchangeUnitSequence(NonZeroU64);

impl ExchangeUnitSequence {
    pub const FIRST: Self = Self(NonZeroU64::MIN);

    pub fn try_new(value: u64) -> Result<Self, ExchangeReceiptError> {
        NonZeroU64::new(value)
            .map(Self)
            .ok_or(ExchangeReceiptError::ZeroSequence)
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    pub fn checked_next(self) -> Result<Self, ExchangeReceiptError> {
        Self::try_new(
            self.get()
                .checked_add(1)
                .ok_or(ExchangeReceiptError::SequenceOverflow)?,
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeUnitDemand {
    pub sequence: ExchangeUnitSequence,
    pub wire_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangeUnitItem {
    Unit {
        demand: ExchangeUnitDemand,
        end_after_unit: bool,
    },
    End(ExchangeUnitSequence),
}

impl ExchangeUnitItem {
    pub const fn sequence(self) -> ExchangeUnitSequence {
        match self {
            Self::Unit { demand, .. } => demand.sequence,
            Self::End(sequence) => sequence,
        }
    }
}

/// Authored by actual input exhaustion, not inferred from Task status or ACK.
/// Consumed covers every item through the stream's final End sequence, including
/// data carried by the end-after-unit case.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangeUnitCloseDisposition {
    Consumed {
        final_sequence: ExchangeUnitSequence,
    },
    Withdrawn,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExchangeStreamFacts {
    pub custody_through: u64,
    pub granted_through: u64,
    pub sender_stopped: bool,
    pub receiver_closed: Option<ExchangeUnitCloseDisposition>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangeDemandOutcome {
    Registered,
    Idempotent,
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangeAdmissionVerdict {
    Applied,
    Idempotent,
}

/// The preparing owner must complete or abandon this obligation exactly once.
/// Its private generation is checked at settlement. It has no Drop check.
#[derive(Debug, Eq, PartialEq)]
pub struct ExchangeCustodyObligation {
    sequence: ExchangeUnitSequence,
    generation: u64,
}

impl ExchangeCustodyObligation {
    pub const fn sequence(&self) -> ExchangeUnitSequence {
        self.sequence
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum ExchangeAdmissionStart {
    Prepare(ExchangeCustodyObligation),
    Observed(ExchangeAdmissionVerdict),
    Rejected,
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangeCustodyCommit {
    Committed,
    /// The receiver retired while storage preparation was outside its lock.
    /// The preparing owner returns the queue position when it settles.
    Discarded,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum UnitPhase {
    Reserved,
    Preparing(u64),
    Admitted,
    Rejected,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct UnitRecord {
    demand: ExchangeUnitDemand,
    end_after_unit: Option<bool>,
    phase: UnitPhase,
}

/// The new allocation needed to insert one more replay record. The existing
/// backing can still be live while the caller funds and prepares this one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeReceiptStorageRequest {
    capacity: usize,
    layout: Layout,
}

impl ExchangeReceiptStorageRequest {
    pub const fn layout(self) -> Layout {
        self.layout
    }

    pub fn try_allocate(self) -> Result<ExchangeReceiptStorage, ExchangeReceiptError> {
        let mut records = VecDeque::new();
        records.try_reserve_exact(self.capacity).map_err(|_| {
            ExchangeReceiptError::RecordStorageAllocation {
                bytes: self.layout.size() as u64,
            }
        })?;
        Ok(ExchangeReceiptStorage { records })
    }
}

/// New or displaced backing for one stream's replay records. The instance
/// installs a funded replacement and returns the old allocation to its owner.
#[derive(Debug)]
pub struct ExchangeReceiptStorage {
    records: VecDeque<UnitRecord>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExchangeReceiptError {
    ZeroSequence,
    SequenceOverflow,
    InvalidPositionLimit,
    PositionLimit,
    InvalidWireBytes,
    UnitTooLarge { requested: u64, limit: u64 },
    DemandGap,
    DemandConflict,
    MissingGrant,
    UnitConflict,
    EndConflict,
    InvalidCustodyObligation,
    HandoffGap,
    NotAdmitted,
    InputNotConsumed,
    CloseConflict,
    RecordStorageLayout,
    RecordStorageAllocation { bytes: u64 },
    RecordStorageNotPrepared,
}

impl fmt::Display for ExchangeReceiptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroSequence => f.write_str("exchange unit sequence must be nonzero"),
            Self::SequenceOverflow => f.write_str("exchange unit sequence domain is exhausted"),
            Self::InvalidPositionLimit => {
                f.write_str("exchange receipt position limit must be positive")
            }
            Self::PositionLimit => f.write_str("exchange receipt has no free unit position"),
            Self::InvalidWireBytes => f.write_str("exchange data unit must contain wire bytes"),
            Self::UnitTooLarge { requested, limit } => write!(
                f,
                "exchange unit requires {requested} wire bytes; grantable limit is {limit}"
            ),
            Self::DemandGap => f.write_str("exchange demand crosses an unregistered unit"),
            Self::DemandConflict => {
                f.write_str("exchange demand conflicts with its registered unit")
            }
            Self::MissingGrant => f.write_str("exchange data unit has no live reservation"),
            Self::UnitConflict => {
                f.write_str("exchange unit conflicts with its registered evidence")
            }
            Self::EndConflict => {
                f.write_str("exchange End conflicts with the data prefix or existing End")
            }
            Self::InvalidCustodyObligation => {
                f.write_str("exchange custody completion has no matching preparation")
            }
            Self::HandoffGap => f.write_str("exchange handoff crosses an unconsumed unit"),
            Self::NotAdmitted => {
                f.write_str("exchange unit has not entered the required receiver prefix")
            }
            Self::InputNotConsumed => {
                f.write_str("exchange input has not actually consumed its End")
            }
            Self::CloseConflict => {
                f.write_str("exchange receiver close conflicts with its first close")
            }
            Self::RecordStorageLayout => {
                f.write_str("exchange replay record allocation is not representable")
            }
            Self::RecordStorageAllocation { bytes } => {
                write!(
                    f,
                    "could not allocate {bytes} bytes of exchange replay storage"
                )
            }
            Self::RecordStorageNotPrepared => {
                f.write_str("exchange grant has no prepared replay record position")
            }
        }
    }
}

impl std::error::Error for ExchangeReceiptError {}
impl novarocks_failure_contract::FailureProjection for ExchangeReceiptError {
    fn failure_fact(&self) -> novarocks_failure_contract::FailureFact {
        use novarocks_failure_contract::*;
        // Exchange receipt transitions own 200..=218 in the Exchange domain.
        // A full owner position is control, never authorization to fail a
        // legitimate backpressured query as a resource or capability error.
        let (class, code) = match self {
            Self::ZeroSequence => (FailureClass::Data, 200),
            Self::SequenceOverflow => (FailureClass::Representation, 201),
            Self::InvalidPositionLimit => (FailureClass::Invariant, 202),
            Self::PositionLimit => (FailureClass::Control, 203),
            Self::InvalidWireBytes => (FailureClass::Data, 204),
            Self::UnitTooLarge { .. } => (FailureClass::Resource, 205),
            Self::DemandGap => (FailureClass::Data, 206),
            Self::DemandConflict => (FailureClass::Data, 207),
            Self::MissingGrant => (FailureClass::Data, 208),
            Self::UnitConflict => (FailureClass::Data, 209),
            Self::EndConflict => (FailureClass::Data, 210),
            Self::InvalidCustodyObligation => (FailureClass::Invariant, 211),
            Self::HandoffGap => (FailureClass::Invariant, 212),
            Self::NotAdmitted => (FailureClass::Invariant, 213),
            Self::InputNotConsumed => (FailureClass::Invariant, 214),
            Self::CloseConflict => (FailureClass::Invariant, 215),
            Self::RecordStorageLayout => (FailureClass::Representation, 216),
            Self::RecordStorageAllocation { .. } => (FailureClass::Resource, 217),
            Self::RecordStorageNotPrepared => (FailureClass::Invariant, 218),
        };
        let fact = FailureFact::new(
            class,
            FailureReason::new(domain::EXCHANGE, std::num::NonZeroU16::new(code).unwrap()),
        );
        match self {
            Self::UnitTooLarge { requested, limit } => fact.with_resource(ResourceFacts {
                request_scope: Some(ResourceScope::Request),
                constraint_scope: Some(ResourceScope::Request),
                dimension: ResourceDimension::Bytes,
                requested: Some(*requested),
                required_growth: None,
                limit: Some(*limit),
                live: None,
                committed: None,
            }),
            Self::RecordStorageAllocation { bytes } => fact.with_resource(ResourceFacts {
                request_scope: Some(ResourceScope::Request),
                constraint_scope: None,
                dimension: ResourceDimension::Bytes,
                requested: Some(*bytes),
                required_growth: Some(*bytes),
                limit: None,
                live: None,
                committed: None,
            }),
            Self::SequenceOverflow => fact.with_representation(RepresentationFacts {
                boundary: RepresentationBoundary::MinimumUnit,
                layout: RepresentationLayout {
                    domain: domain::EXCHANGE,
                    code: std::num::NonZeroU16::new(1003).unwrap(),
                },
                required: None,
                extent_limit: Some(u64::MAX),
                representable_prefix: None,
            }),
            _ => fact,
        }
    }
}

/// Pure metadata for one exact stream. The caller serializes transitions with
/// the instance's slot and queue changes. A record stays in the same owner
/// from grant through handoff; claimed records no longer occupy queue positions.
#[derive(Debug)]
pub struct ExchangeStreamReceiverState {
    custody: u64,
    claimed: u64,
    handed_off: u64,
    granted: u64,
    units: VecDeque<UnitRecord>,
    demand: Option<ExchangeUnitDemand>,
    end: Option<ExchangeUnitSequence>,
    sender_stopped: bool,
    receiver_closed: Option<ExchangeUnitCloseDisposition>,
    receiver_failed: bool,
    admission_sealed: bool,
    next_admission_generation: u64,
    position_limit: NonZeroUsize,
}

impl ExchangeStreamReceiverState {
    pub fn try_new(position_limit: usize) -> Result<Self, ExchangeReceiptError> {
        Ok(Self {
            custody: 0,
            claimed: 0,
            handed_off: 0,
            granted: 0,
            units: VecDeque::new(),
            demand: None,
            end: None,
            sender_stopped: false,
            receiver_closed: None,
            receiver_failed: false,
            admission_sealed: false,
            next_admission_generation: 0,
            position_limit: NonZeroUsize::new(position_limit)
                .ok_or(ExchangeReceiptError::InvalidPositionLimit)?,
        })
    }

    pub const fn facts(&self) -> ExchangeStreamFacts {
        ExchangeStreamFacts {
            custody_through: self.custody,
            granted_through: self.granted,
            sender_stopped: self.sender_stopped,
            receiver_closed: self.receiver_closed,
        }
    }

    pub const fn handed_off_through(&self) -> u64 {
        self.handed_off
    }

    pub const fn claimed_through(&self) -> u64 {
        self.claimed
    }

    pub const fn observed_end(&self) -> Option<ExchangeUnitSequence> {
        self.end
    }

    pub const fn pending_demand(&self) -> Option<ExchangeUnitDemand> {
        self.demand
    }

    pub fn occupied_positions(&self) -> usize {
        self.units
            .iter()
            .rev()
            .take_while(|record| record.demand.sequence.get() > self.claimed)
            .filter(|record| record.phase != UnitPhase::Rejected)
            .count()
    }

    pub fn preparing_positions(&self) -> usize {
        self.units
            .iter()
            .rev()
            .take_while(|record| record.demand.sequence.get() > self.claimed)
            .filter(|record| matches!(record.phase, UnitPhase::Preparing(_)))
            .count()
    }

    /// The granted data prefix still owed to the source, in sequence order.
    pub fn outstanding_demands(&self) -> impl Iterator<Item = ExchangeUnitDemand> + '_ {
        self.units
            .iter()
            .filter(|record| record.phase != UnitPhase::Rejected)
            .map(|record| record.demand)
    }

    fn unit_index(&self, sequence: u64) -> Option<usize> {
        self.units
            .binary_search_by_key(&sequence, |record| record.demand.sequence.get())
            .ok()
    }

    fn unit(&self, sequence: u64) -> Option<&UnitRecord> {
        self.unit_index(sequence).map(|index| &self.units[index])
    }

    fn accepts_new_work(&self) -> bool {
        !self.sender_stopped && !self.receiver_retired() && !self.admission_sealed
    }

    fn receiver_retired(&self) -> bool {
        self.receiver_failed || self.receiver_closed.is_some()
    }

    pub fn register_demand(
        &mut self,
        demand: ExchangeUnitDemand,
        grantable_wire_bytes: u64,
    ) -> Result<ExchangeDemandOutcome, ExchangeReceiptError> {
        if !self.accepts_new_work() {
            return Ok(ExchangeDemandOutcome::Closed);
        }
        self.check_data_boundary(demand.sequence)?;
        if demand.wire_bytes == 0 {
            return Err(ExchangeReceiptError::InvalidWireBytes);
        }
        if demand.wire_bytes > grantable_wire_bytes {
            return Err(ExchangeReceiptError::UnitTooLarge {
                requested: demand.wire_bytes,
                limit: grantable_wire_bytes,
            });
        }
        if let Some(record) = self.unit(demand.sequence.get()) {
            return if record.demand == demand {
                Ok(ExchangeDemandOutcome::Idempotent)
            } else {
                Err(ExchangeReceiptError::DemandConflict)
            };
        }
        // Evidence is retired at handoff; the sender still owes immutable replay.
        if demand.sequence.get() <= self.custody {
            return Ok(ExchangeDemandOutcome::Idempotent);
        }
        if let Some(pending) = self.demand {
            return if pending == demand {
                Ok(ExchangeDemandOutcome::Idempotent)
            } else {
                Err(ExchangeReceiptError::DemandConflict)
            };
        }
        let next = self
            .granted
            .checked_add(1)
            .ok_or(ExchangeReceiptError::SequenceOverflow)?;
        if demand.sequence.get() != next {
            return Err(ExchangeReceiptError::DemandGap);
        }
        self.demand = Some(demand);
        Ok(ExchangeDemandOutcome::Registered)
    }

    /// Describe the fresh allocation required for the next grant. The caller
    /// can supply the allocator's minimum attributed allocation size.
    pub fn grant_storage_request(
        &self,
        minimum_allocation_bytes: usize,
    ) -> Result<Option<ExchangeReceiptStorageRequest>, ExchangeReceiptError> {
        if self.units.len() < self.units.capacity() {
            return Ok(None);
        }
        let minimum_capacity = minimum_allocation_bytes.div_ceil(size_of::<UnitRecord>());
        let capacity = self
            .units
            .capacity()
            .checked_mul(2)
            .ok_or(ExchangeReceiptError::RecordStorageLayout)?
            .max(1)
            .max(minimum_capacity);
        let layout = Layout::array::<UnitRecord>(capacity)
            .map_err(|_| ExchangeReceiptError::RecordStorageLayout)?;
        Ok(Some(ExchangeReceiptStorageRequest { capacity, layout }))
    }

    /// Install the new backing after validating the proposed grant under the
    /// instance lock. Keep the returned allocation until that lock is released.
    pub fn install_grant_storage(
        &mut self,
        mut replacement: ExchangeReceiptStorage,
    ) -> ExchangeReceiptStorage {
        assert!(replacement.records.is_empty());
        assert!(replacement.records.capacity() > self.units.len());
        replacement.records.append(&mut self.units);
        std::mem::swap(&mut replacement.records, &mut self.units);
        replacement
    }

    /// Return the allocation when this stream can no longer prepare data.
    /// The cumulative receipt remains available to late observers. A live
    /// custody obligation still needs its original record and backing.
    pub fn take_finished_replay_storage(&mut self) -> Option<ExchangeReceiptStorage> {
        if self.units.capacity() == 0
            || !self.units.is_empty()
            || !(self.receiver_retired()
                || self.end.is_some_and(|end| self.handed_off == end.get()))
        {
            return None;
        }
        Some(ExchangeReceiptStorage {
            records: std::mem::take(&mut self.units),
        })
    }

    /// Consume the exact slot and previously prepared replay record position.
    /// This transition performs no allocation.
    pub fn grant_next(&mut self) -> Result<Option<ExchangeUnitDemand>, ExchangeReceiptError> {
        if !self.accepts_new_work() || self.demand.is_none() {
            return Ok(None);
        }
        if self.occupied_positions() >= self.position_limit.get() {
            return Err(ExchangeReceiptError::PositionLimit);
        }
        if self.units.len() == self.units.capacity() {
            return Err(ExchangeReceiptError::RecordStorageNotPrepared);
        }
        let demand = self.demand.take().expect("demand checked above");
        self.units.push_back(UnitRecord {
            demand,
            end_after_unit: None,
            phase: UnitPhase::Reserved,
        });
        self.granted = demand.sequence.get();
        Ok(Some(demand))
    }

    fn check_data_boundary(
        &self,
        sequence: ExchangeUnitSequence,
    ) -> Result<(), ExchangeReceiptError> {
        if self.end.is_some_and(|end| sequence >= end) {
            return Err(ExchangeReceiptError::EndConflict);
        }
        Ok(())
    }

    fn check_end(&self, sequence: ExchangeUnitSequence) -> Result<(), ExchangeReceiptError> {
        if let Some(end) = self.end {
            return if end == sequence {
                Ok(())
            } else {
                Err(ExchangeReceiptError::EndConflict)
            };
        }
        let next = self
            .granted
            .checked_add(1)
            .ok_or(ExchangeReceiptError::SequenceOverflow)?;
        if sequence.get() != next || self.demand.is_some() {
            return Err(ExchangeReceiptError::EndConflict);
        }
        Ok(())
    }

    fn observe_end(&mut self, sequence: ExchangeUnitSequence) -> ExchangeAdmissionVerdict {
        if self.end.is_some() {
            return ExchangeAdmissionVerdict::Idempotent;
        }
        self.end = Some(sequence);
        self.advance_custody();
        ExchangeAdmissionVerdict::Applied
    }

    /// Only the unique preparing owner may create backing for the unit.
    /// Replays can observe the in-progress original without waiting for it.
    pub fn begin_admission(
        &mut self,
        item: ExchangeUnitItem,
    ) -> Result<ExchangeAdmissionStart, ExchangeReceiptError> {
        if self.receiver_retired() || self.sender_stopped {
            return Ok(ExchangeAdmissionStart::Closed);
        }
        let ExchangeUnitItem::Unit {
            demand,
            end_after_unit,
        } = item
        else {
            let sequence = item.sequence();
            self.check_end(sequence)?;
            return Ok(ExchangeAdmissionStart::Observed(self.observe_end(sequence)));
        };
        self.check_data_boundary(demand.sequence)?;
        let n = demand.sequence.get();
        let record_index = self.unit_index(n);
        let record = record_index.map(|index| self.units[index]);
        if let Some(record) = record {
            if record.demand != demand
                || record
                    .end_after_unit
                    .is_some_and(|end| end != end_after_unit)
            {
                return Err(ExchangeReceiptError::UnitConflict);
            }
        } else if n > self.custody {
            return Err(ExchangeReceiptError::MissingGrant);
        }
        let end = if end_after_unit {
            let end = demand.sequence.checked_next()?;
            self.check_end(end)?;
            Some(end)
        } else {
            None
        };
        if self.admission_sealed {
            return Ok(match record.map(|record| record.phase) {
                Some(UnitPhase::Rejected) => ExchangeAdmissionStart::Rejected,
                Some(UnitPhase::Reserved) => ExchangeAdmissionStart::Closed,
                _ => ExchangeAdmissionStart::Observed(ExchangeAdmissionVerdict::Idempotent),
            });
        }
        // Check generation exhaustion before changing End or record state.
        let new_generation = if record.is_some_and(|r| r.phase == UnitPhase::Reserved) {
            Some(
                self.next_admission_generation
                    .checked_add(1)
                    .ok_or(ExchangeReceiptError::SequenceOverflow)?,
            )
        } else {
            None
        };
        let Some(generation) = new_generation else {
            return Ok(ExchangeAdmissionStart::Observed(
                ExchangeAdmissionVerdict::Idempotent,
            ));
        };
        if let Some(end) = end {
            self.observe_end(end);
        }
        self.next_admission_generation = generation;
        let record = &mut self.units[record_index.expect("reserved unit checked above")];
        record.end_after_unit = Some(end_after_unit);
        record.phase = UnitPhase::Preparing(generation);
        Ok(ExchangeAdmissionStart::Prepare(ExchangeCustodyObligation {
            sequence: demand.sequence,
            generation,
        }))
    }

    fn preparation_index(
        &self,
        token: &ExchangeCustodyObligation,
    ) -> Result<usize, ExchangeReceiptError> {
        self.unit_index(token.sequence.get())
            .filter(|&index| self.units[index].phase == UnitPhase::Preparing(token.generation))
            .ok_or(ExchangeReceiptError::InvalidCustodyObligation)
    }

    /// Checks the exact preparation before the queue publishes its backing.
    /// The caller serializes through commit_custody or reject_custody.
    pub fn validate_custody(
        &self,
        token: &ExchangeCustodyObligation,
    ) -> Result<ExchangeCustodyCommit, ExchangeReceiptError> {
        self.preparation_index(token)?;
        Ok(if self.receiver_retired() {
            ExchangeCustodyCommit::Discarded
        } else {
            ExchangeCustodyCommit::Committed
        })
    }

    /// Stop issuance without authoring close or dropping live preparations.
    pub fn seal_admission(&mut self) {
        self.admission_sealed = true;
        self.demand = None;
    }

    /// Return this queue position and retain its immutable replay evidence
    /// in the already reserved record until receiver retirement.
    pub fn reject_custody(
        &mut self,
        token: ExchangeCustodyObligation,
    ) -> Result<(), ExchangeReceiptError> {
        let index = self.preparation_index(&token)?;
        if self.receiver_retired() || !self.admission_sealed {
            return Err(ExchangeReceiptError::InvalidCustodyObligation);
        }
        self.units[index].phase = UnitPhase::Rejected;
        Ok(())
    }

    /// Call after backing preparation has returned. The receiver queue commit
    /// must be serialized with this transition by the caller.
    pub fn commit_custody(
        &mut self,
        token: ExchangeCustodyObligation,
    ) -> Result<ExchangeCustodyCommit, ExchangeReceiptError> {
        let index = self.preparation_index(&token)?;
        if self.receiver_retired() {
            self.units.remove(index);
            return Ok(ExchangeCustodyCommit::Discarded);
        }
        self.units[index].phase = UnitPhase::Admitted;
        self.advance_custody();
        Ok(ExchangeCustodyCommit::Committed)
    }

    /// Failed/cancelled work returns its slot only on real exit. The composing
    /// owner reports the original failure; this operation invents no EOS.
    pub fn abandon_custody(
        &mut self,
        token: ExchangeCustodyObligation,
    ) -> Result<ExchangeUnitDemand, ExchangeReceiptError> {
        let index = self.preparation_index(&token)?;
        Ok(self
            .units
            .remove(index)
            .expect("preparation validated")
            .demand)
    }

    fn advance_custody(&mut self) {
        while let Some(next) = self.custody.checked_add(1) {
            if self.end.is_some_and(|end| end.get() == next) {
                self.custody = next;
                break;
            }
            if self
                .unit(next)
                .is_some_and(|record| record.phase == UnitPhase::Admitted)
            {
                self.custody = next;
            } else {
                break;
            }
        }
    }

    /// Transfer the next contiguous unit to the source and return its queue
    /// position. Its replay declaration stays live through actual publication.
    pub fn claim_next(
        &mut self,
        sequence: ExchangeUnitSequence,
    ) -> Result<ExchangeUnitDemand, ExchangeReceiptError> {
        let n = sequence.get();
        if self.receiver_retired() || self.claimed.checked_add(1) != Some(n) {
            return Err(ExchangeReceiptError::HandoffGap);
        }
        let demand = self
            .unit(n)
            .filter(|record| n <= self.custody && record.phase == UnitPhase::Admitted)
            .ok_or(ExchangeReceiptError::NotAdmitted)?
            .demand;
        self.claimed = n;
        Ok(demand)
    }

    /// A coalesced output can validate each contributing stream's complete
    /// prefix under the instance lock before committing any of them.
    pub fn validate_handoff_through(
        &self,
        sequence: ExchangeUnitSequence,
    ) -> Result<(), ExchangeReceiptError> {
        let n = sequence.get();
        if self.receiver_retired() || self.handed_off >= n {
            return Err(ExchangeReceiptError::HandoffGap);
        }
        if self.claimed < n {
            return Err(ExchangeReceiptError::NotAdmitted);
        }
        Ok(())
    }

    /// Retire a claimed prefix only after that entire prefix was published.
    pub fn hand_off_through(
        &mut self,
        sequence: ExchangeUnitSequence,
    ) -> Result<(), ExchangeReceiptError> {
        self.validate_handoff_through(sequence)?;
        let n = sequence.get();
        while self
            .units
            .front()
            .is_some_and(|record| record.demand.sequence.get() <= n)
        {
            self.units.pop_front();
        }
        self.handed_off = n;
        Ok(())
    }

    /// Transfer for the existing single-unit queue consumer.
    pub fn hand_off(
        &mut self,
        sequence: ExchangeUnitSequence,
    ) -> Result<ExchangeUnitDemand, ExchangeReceiptError> {
        if self.handed_off.checked_add(1) != Some(sequence.get()) {
            return Err(ExchangeReceiptError::HandoffGap);
        }
        let demand = self.claim_next(sequence)?;
        self.hand_off_through(sequence)?;
        Ok(demand)
    }

    /// The source calls this only when its input actually returns Finished.
    pub fn complete_input_consumption(&mut self) -> Result<(), ExchangeReceiptError> {
        let end = self.end.ok_or(ExchangeReceiptError::InputNotConsumed)?;
        // Several source drivers can independently observe the same exhausted
        // receiver. Re-observation preserves the first consumption fact.
        if !self.receiver_retired()
            && self.custody == end.get()
            && self.handed_off == end.get()
            && self.units.is_empty()
        {
            return Ok(());
        }
        if self.receiver_retired()
            || self.custody != end.get()
            || self.handed_off.checked_add(1) != Some(end.get())
            || !self.units.is_empty()
        {
            return Err(ExchangeReceiptError::InputNotConsumed);
        }
        self.handed_off = end.get();
        Ok(())
    }

    /// Return only never-started reservations. An outstanding preparation or
    /// admitted unit retains responsibility through its real settlement.
    pub fn stop_sender(&mut self) -> Vec<ExchangeUnitDemand> {
        if self.sender_stopped {
            return Vec::new();
        }
        self.sender_stopped = true;
        self.demand = None;
        let mut released = Vec::new();
        self.units.retain(|record| {
            if record.phase == UnitPhase::Reserved {
                released.push(record.demand);
                false
            } else {
                true
            }
        });
        released
    }

    /// The receiver's lifecycle owner supplies its independently authored close.
    /// Storage preparation stays pinned until commit_custody or abandon_custody.
    pub fn close_receiver(
        &mut self,
        disposition: ExchangeUnitCloseDisposition,
    ) -> Result<Vec<ExchangeUnitDemand>, ExchangeReceiptError> {
        if self.receiver_failed {
            return Err(ExchangeReceiptError::CloseConflict);
        }
        if let Some(previous) = self.receiver_closed {
            return if previous == disposition {
                Ok(Vec::new())
            } else {
                Err(ExchangeReceiptError::CloseConflict)
            };
        }
        if let ExchangeUnitCloseDisposition::Consumed { final_sequence } = disposition
            && (self.end != Some(final_sequence) || self.handed_off != final_sequence.get())
        {
            return Err(ExchangeReceiptError::InputNotConsumed);
        }
        self.receiver_closed = Some(disposition);
        Ok(self.discard_receiver_queue())
    }

    /// Release unused work while retaining live preparations and cumulative
    /// facts. Failure retirement does not author a normal stream disposition.
    pub fn fail_receiver(&mut self) -> Vec<ExchangeUnitDemand> {
        self.receiver_failed = true;
        self.discard_receiver_queue()
    }

    fn discard_receiver_queue(&mut self) -> Vec<ExchangeUnitDemand> {
        self.demand = None;
        let mut released = Vec::new();
        let claimed = self.claimed;
        self.units.retain(|record| {
            if matches!(record.phase, UnitPhase::Preparing(_)) {
                true
            } else {
                if record.demand.sequence.get() > claimed && record.phase != UnitPhase::Rejected {
                    released.push(record.demand);
                }
                false
            }
        });
        released
    }
}

#[cfg(test)]
mod tests;
