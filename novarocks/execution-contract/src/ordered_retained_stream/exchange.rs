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

//! Carrier-neutral Exchange byte credit, Unit extents, and custody facts.

use std::fmt;
use std::num::NonZeroU64;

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
pub struct ExchangeUnitRange {
    pub sequence: ExchangeUnitSequence,
    pub start_offset: u64,
    pub wire_bytes: u64,
}

impl ExchangeUnitRange {
    pub fn end_offset(self) -> Result<u64, ExchangeReceiptError> {
        if self.wire_bytes == 0 {
            return Err(ExchangeReceiptError::InvalidWireBytes);
        }
        self.start_offset
            .checked_add(self.wire_bytes)
            .ok_or(ExchangeReceiptError::OffsetOverflow)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeEnd {
    pub sequence: ExchangeUnitSequence,
    pub end_offset: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeBatchRange {
    pub first: ExchangeUnitSequence,
    pub last: ExchangeUnitSequence,
}

/// A contiguous, possibly truncated list of whole Unit boundaries.
/// The total covers the sender's entire pending suffix, even when the
/// control envelope only has room for part of its length list.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExchangeBacklog {
    pub next_sequence: ExchangeUnitSequence,
    pub start_offset: u64,
    pub pending_wire_bytes: u64,
    pub head_wire_bytes: u64,
    pub following_wire_lengths: Vec<u64>,
}

impl ExchangeBacklog {
    pub fn checked_ranges(
        &self,
    ) -> Result<impl Iterator<Item = ExchangeUnitRange> + '_, ExchangeReceiptError> {
        if (self.next_sequence == ExchangeUnitSequence::FIRST) != (self.start_offset == 0) {
            return Err(ExchangeReceiptError::DemandConflict);
        }
        let lengths = || {
            std::iter::once(self.head_wire_bytes).chain(self.following_wire_lengths.iter().copied())
        };
        let count = u64::try_from(self.following_wire_lengths.len())
            .map_err(|_| ExchangeReceiptError::SequenceOverflow)?;
        // Leave room for the next Unit or the terminal sequence.
        self.next_sequence
            .get()
            .checked_add(count)
            .and_then(|last| last.checked_add(1))
            .ok_or(ExchangeReceiptError::SequenceOverflow)?;
        self.start_offset
            .checked_add(self.pending_wire_bytes)
            .ok_or(ExchangeReceiptError::OffsetOverflow)?;
        let known = lengths().try_fold(0_u64, |total, length| {
            if length == 0 {
                return Err(ExchangeReceiptError::InvalidWireBytes);
            }
            total
                .checked_add(length)
                .ok_or(ExchangeReceiptError::OffsetOverflow)
        })?;
        if known > self.pending_wire_bytes {
            return Err(ExchangeReceiptError::DemandConflict);
        }
        Ok(lengths().scan(
            (self.next_sequence, self.start_offset),
            |(sequence, start_offset), wire_bytes| {
                let range = ExchangeUnitRange {
                    sequence: *sequence,
                    start_offset: *start_offset,
                    wire_bytes,
                };
                *sequence = sequence.checked_next().expect("backlog sequence validated");
                *start_offset += wire_bytes;
                Some(range)
            },
        ))
    }
}

/// A cumulative byte boundary can advance only over consecutive, complete
/// extents. The caller publishes it after the matching backing is prepared.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeCreditPrefix {
    next: ExchangeUnitSequence,
    end_offset: u64,
}

impl Default for ExchangeCreditPrefix {
    fn default() -> Self {
        Self {
            next: ExchangeUnitSequence::FIRST,
            end_offset: 0,
        }
    }
}

impl ExchangeCreditPrefix {
    pub const fn next(self) -> ExchangeUnitSequence {
        self.next
    }

    pub const fn end_offset(self) -> u64 {
        self.end_offset
    }

    pub fn extend(
        self,
        ranges: impl IntoIterator<Item = ExchangeUnitRange>,
    ) -> Result<Self, ExchangeReceiptError> {
        ranges.into_iter().try_fold(self, |prefix, range| {
            if range.sequence != prefix.next || range.start_offset != prefix.end_offset {
                return Err(ExchangeReceiptError::DemandConflict);
            }
            Ok(Self {
                next: range.sequence.checked_next()?,
                end_offset: range.end_offset()?,
            })
        })
    }

    pub fn check_end(self, end: ExchangeEnd) -> Result<(), ExchangeReceiptError> {
        if end.sequence < self.next
            || end.end_offset < self.end_offset
            || ((end.sequence == self.next) != (end.end_offset == self.end_offset))
        {
            return Err(ExchangeReceiptError::EndConflict);
        }
        Ok(())
    }
}

impl ExchangeEnd {
    pub fn check_data_before(self, range: ExchangeUnitRange) -> Result<(), ExchangeReceiptError> {
        let end = range.end_offset()?;
        if range.sequence >= self.sequence
            || end > self.end_offset
            || ((range.sequence.checked_next()? == self.sequence) != (end == self.end_offset))
        {
            return Err(ExchangeReceiptError::EndConflict);
        }
        Ok(())
    }
}

/// Authored by actual input exhaustion, not inferred from Task status or ACK.
/// Consumed covers every item through the stream's final End sequence.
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
    pub credit_end_offset: u64,
    pub observed_end_sequence: Option<ExchangeUnitSequence>,
    pub sender_stopped: bool,
    pub receiver_closed: Option<ExchangeUnitCloseDisposition>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangeAdmissionVerdict {
    Applied,
    Idempotent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExchangeReceiptError {
    ZeroSequence,
    SequenceOverflow,
    OffsetOverflow,
    InvalidWireBytes,
    UnitTooLarge { requested: u64, limit: u64 },
    DemandConflict,
    MissingGrant,
    UnitConflict,
    EndConflict,
    InvalidCustodyObligation,
    HandoffGap,
    InputNotConsumed,
    RecordStorageAllocation { bytes: u64 },
}

impl fmt::Display for ExchangeReceiptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroSequence => f.write_str("exchange unit sequence must be nonzero"),
            Self::SequenceOverflow => f.write_str("exchange unit sequence domain is exhausted"),
            Self::OffsetOverflow => f.write_str("exchange byte offset domain is exhausted"),
            Self::InvalidWireBytes => f.write_str("exchange data unit must contain wire bytes"),
            Self::UnitTooLarge { requested, limit } => write!(
                f,
                "exchange unit requires {requested} wire bytes; grantable limit is {limit}"
            ),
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
            Self::InputNotConsumed => {
                f.write_str("exchange input has not actually consumed its End")
            }
            Self::RecordStorageAllocation { bytes } => {
                write!(
                    f,
                    "could not allocate {bytes} bytes of exchange active record storage"
                )
            }
        }
    }
}

impl std::error::Error for ExchangeReceiptError {}
impl novarocks_failure_types::FailureProjection for ExchangeReceiptError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::*;
        // Preserve the failure reasons of surviving Exchange transitions.
        let (class, code) = match self {
            Self::ZeroSequence => (FailureClass::Data, 200),
            Self::SequenceOverflow => (FailureClass::Representation, 201),
            Self::OffsetOverflow => (FailureClass::Data, 219),
            Self::InvalidWireBytes => (FailureClass::Data, 204),
            Self::UnitTooLarge { .. } => (FailureClass::Resource, 205),
            Self::DemandConflict => (FailureClass::Data, 207),
            Self::MissingGrant => (FailureClass::Data, 208),
            Self::UnitConflict => (FailureClass::Data, 209),
            Self::EndConflict => (FailureClass::Data, 210),
            Self::InvalidCustodyObligation => (FailureClass::Invariant, 211),
            Self::HandoffGap => (FailureClass::Invariant, 212),
            Self::InputNotConsumed => (FailureClass::Invariant, 214),
            Self::RecordStorageAllocation { .. } => (FailureClass::Resource, 217),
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

#[cfg(test)]
mod tests;
