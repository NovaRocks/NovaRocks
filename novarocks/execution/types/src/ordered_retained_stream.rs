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

//! Pure ordered retention semantics shared by carrier owners.
//!
//! This kernel retains only item metadata. Payloads, byte watermarks,
//! identities, delivery receipts and transport lifetimes remain
//! with the composing owner. Retiring an item is not physical reclamation.

use std::collections::VecDeque;

pub mod exchange;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetainedItemKind {
    Data {
        payload_bytes: usize,
        end_after_data: bool,
    },
    End,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetainedStreamItem {
    pub sequence: u64,
    pub kind: RetainedItemKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PublishedStreamRange {
    pub data_sequence: Option<u64>,
    pub end_sequence: Option<u64>,
}

/// A tentative append. The owner can build its payload for this range before
/// publication. Dropping the preparation does not advance the stream.
#[derive(Debug)]
#[must_use]
pub struct PreparedStreamPublication {
    first: RetainedStreamItem,
    adjacent_end: Option<u64>,
}

impl PreparedStreamPublication {
    pub fn range(&self) -> PublishedStreamRange {
        match self.first.kind {
            RetainedItemKind::Data { .. } => PublishedStreamRange {
                data_sequence: Some(self.first.sequence),
                end_sequence: self.adjacent_end,
            },
            RetainedItemKind::End => PublishedStreamRange {
                data_sequence: None,
                end_sequence: Some(self.first.sequence),
            },
        }
    }

    fn positions(&self) -> usize {
        1 + usize::from(self.adjacent_end.is_some())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OfferOutcome {
    Ready {
        item: RetainedStreamItem,
        end: Option<RetainedStreamItem>,
        replay: bool,
    },
    NotReady {
        wanted: u64,
        accepted_consumed: u64,
    },
    Retired {
        wanted: u64,
        accepted_consumed: u64,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AcknowledgementTransition {
    Applied,
    Idempotent,
    Older,
}

/// Logical metadata retirement only. Payload aliases can outlive acknowledgement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StreamRetirement {
    pub transition: AcknowledgementTransition,
    pub accepted_consumed: u64,
    pub retired_data_positions: usize,
    pub retired_payload_bytes: usize,
    pub retired_end: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetainedStreamSnapshot {
    pub produced_through: u64,
    pub offered_through: u64,
    pub consumed_through: u64,
    pub data_positions: usize,
    pub payload_bytes: usize,
    pub end_sequence: Option<u64>,
    pub sealed: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StreamError {
    MetadataArithmetic,
    MetadataBacking(novarocks_failure_types::SharedFailureCause),
    PublicationChanged,
    SequenceOverflow,
    ProducerEnded,
    Sealed,
    WantedZero,
    OfferGap,
    AcknowledgementBeyondOffered,
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::MetadataArithmetic => "ordered stream metadata arithmetic overflowed",
            Self::MetadataBacking(cause) => return cause.fmt(f),
            Self::PublicationChanged => "ordered stream append no longer matches the prepared tail",
            Self::SequenceOverflow => "ordered stream sequence would overflow",
            Self::ProducerEnded => "ordered stream producer already published End",
            Self::Sealed => "ordered stream reads and publication are sealed",
            Self::WantedZero => "ordered stream wanted sequence must be positive",
            Self::OfferGap => "ordered stream offer would cross an unoffered gap",
            Self::AcknowledgementBeyondOffered => {
                "ordered stream acknowledgement exceeds the offered prefix"
            }
        })
    }
}
impl std::error::Error for StreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::MetadataBacking(cause) => Some(cause),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for StreamError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::*;
        let (class, code) = match self {
            Self::MetadataBacking(cause) => return cause.failure_fact(),
            Self::MetadataArithmetic => (FailureClass::Resource, 201),
            Self::PublicationChanged => (FailureClass::Invariant, 211),
            Self::SequenceOverflow => (FailureClass::Representation, 204),
            Self::ProducerEnded => (FailureClass::Control, 205),
            Self::Sealed => (FailureClass::Control, 206),
            Self::WantedZero => (FailureClass::Data, 207),
            Self::OfferGap => (FailureClass::Data, 208),
            Self::AcknowledgementBeyondOffered => (FailureClass::Data, 209),
        };
        let fact = FailureFact::new(
            class,
            FailureReason::new(domain::RESULT, std::num::NonZeroU16::new(code).unwrap()),
        );
        if matches!(self, Self::SequenceOverflow) {
            fact.with_representation(RepresentationFacts {
                boundary: RepresentationBoundary::MinimumUnit,
                layout: RepresentationLayout {
                    domain: domain::RESULT,
                    code: std::num::NonZeroU16::new(1002).unwrap(),
                },
                required: None,
                extent_limit: Some(u64::MAX),
                representable_prefix: None,
            })
        } else {
            fact
        }
    }
}
#[derive(Debug)]
struct StreamMetadataBackingFailure {
    requested: usize,
    source: std::collections::TryReserveError,
}
impl std::fmt::Display for StreamMetadataBackingFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ordered stream cannot reserve {} metadata entries: {}",
            self.requested, self.source
        )
    }
}
impl std::error::Error for StreamMetadataBackingFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_failure_types::FailureProjection for StreamMetadataBackingFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::*;
        FailureFact::new(
            FailureClass::Resource,
            FailureReason::new(domain::RESULT, std::num::NonZeroU16::new(210).unwrap()),
        )
        .with_resource(ResourceFacts {
            dimension: ResourceDimension::Items,
            request_scope: Some(ResourceScope::Request),
            constraint_scope: None,
            requested: u64::try_from(self.requested).ok(),
            required_growth: None,
            limit: None,
            committed: None,
            live: None,
        })
    }
}

pub struct OrderedRetainedStream {
    items: VecDeque<RetainedStreamItem>,
    next_sequence: u64,
    produced_through: u64,
    offered_through: u64,
    consumed_through: u64,
    data_positions: usize,
    payload_bytes: usize,
    end_sequence: Option<u64>,
    sealed: bool,
}

impl Default for OrderedRetainedStream {
    fn default() -> Self {
        Self::new()
    }
}

impl OrderedRetainedStream {
    /// A metadata queue that grows only for actual publications. The owner
    /// controls admission using its retained capacity, not logical lengths.
    pub fn new() -> Self {
        Self {
            items: VecDeque::new(),
            next_sequence: 1,
            produced_through: 0,
            offered_through: 0,
            consumed_through: 0,
            data_positions: 0,
            payload_bytes: 0,
            end_sequence: None,
            sealed: false,
        }
    }

    /// Actual allocation retained by this pure metadata queue, including
    /// spare capacity. Payloads and composing owner objects are excluded.
    pub fn metadata_backing_bytes(&self) -> usize {
        self.items.capacity() * std::mem::size_of::<RetainedStreamItem>()
    }

    fn backing_failure(requested: usize, source: std::collections::TryReserveError) -> StreamError {
        StreamError::MetadataBacking(novarocks_failure_types::SharedFailureCause::new(
            StreamMetadataBackingFailure { requested, source },
        ))
    }

    fn reserve_metadata(&mut self, additional: usize) -> Result<(), StreamError> {
        let requested = self
            .items
            .len()
            .checked_add(additional)
            .ok_or(StreamError::MetadataArithmetic)?;
        self.items
            .try_reserve(additional)
            .map_err(|source| Self::backing_failure(requested, source))
    }

    fn next_payload_bytes(&self, payload_bytes: usize) -> Result<usize, StreamError> {
        self.payload_bytes
            .checked_add(payload_bytes)
            .ok_or(StreamError::MetadataArithmetic)
    }

    /// Prepare both entries together. Even nonterminal Data must leave a
    /// representable sequence for the eventual End.
    pub fn prepare_data(
        &mut self,
        payload_bytes: usize,
        end_after_data: bool,
    ) -> Result<PreparedStreamPublication, StreamError> {
        self.check_publication()?;
        self.next_payload_bytes(payload_bytes)?;
        let following = self
            .next_sequence
            .checked_add(1)
            .ok_or(StreamError::SequenceOverflow)?;
        let prepared = PreparedStreamPublication {
            first: RetainedStreamItem {
                sequence: self.next_sequence,
                kind: RetainedItemKind::Data {
                    payload_bytes,
                    end_after_data,
                },
            },
            adjacent_end: end_after_data.then_some(following),
        };
        self.reserve_metadata(prepared.positions())?;
        Ok(prepared)
    }

    pub fn prepare_end(&mut self) -> Result<PreparedStreamPublication, StreamError> {
        self.check_publication()?;
        self.reserve_metadata(1)?;
        Ok(PreparedStreamPublication {
            first: RetainedStreamItem {
                sequence: self.next_sequence,
                kind: RetainedItemKind::End,
            },
            adjacent_end: None,
        })
    }

    /// Commit under the payload owner's publication lock, after authorization.
    /// An intervening ACK can only free slots. Append to the current live
    /// suffix without restoring the retired counts or allocating again.
    pub fn commit(
        &mut self,
        prepared: PreparedStreamPublication,
    ) -> Result<PublishedStreamRange, StreamError> {
        self.check_publication()?;
        if self.next_sequence != prepared.first.sequence
            || self.items.capacity() - self.items.len() < prepared.positions()
        {
            return Err(StreamError::PublicationChanged);
        }
        let range = prepared.range();
        if let RetainedItemKind::Data { payload_bytes, .. } = prepared.first.kind {
            self.payload_bytes = self.next_payload_bytes(payload_bytes)?;
            self.data_positions += 1;
            self.next_sequence += 1;
        }
        self.items.push_back(prepared.first);
        if let Some(sequence) = prepared.adjacent_end {
            self.items.push_back(RetainedStreamItem {
                sequence,
                kind: RetainedItemKind::End,
            });
        }
        self.end_sequence = range.end_sequence;
        self.produced_through = range.end_sequence.unwrap_or(prepared.first.sequence);
        Ok(range)
    }

    /// Publishes Data and optionally its adjacent End in one cut. An End flag
    /// can never be added to a Data item that a reader was already offered.
    pub fn publish_data(
        &mut self,
        payload_bytes: usize,
        end_after_data: bool,
    ) -> Result<PublishedStreamRange, StreamError> {
        let prepared = self.prepare_data(payload_bytes, end_after_data)?;
        self.commit(prepared)
    }

    /// Authorization runs after all metadata growth and before visibility.
    pub fn publish_data_with<E>(
        &mut self,
        payload_bytes: usize,
        end_after_data: bool,
        authorize: impl FnOnce() -> Result<(), E>,
    ) -> Result<Result<PublishedStreamRange, E>, StreamError> {
        let prepared = self.prepare_data(payload_bytes, end_after_data)?;
        if let Err(error) = authorize() {
            return Ok(Err(error));
        }
        self.commit(prepared).map(Ok)
    }

    /// Add bytes, an adjacent End, or both to the newest Data item while no
    /// reader was offered it. Its sequence stays the same. An offered item is
    /// immutable, because a replay must return what the first reply carried.
    pub fn extend_tail(
        &mut self,
        added_bytes: usize,
        end_after_data: bool,
    ) -> Result<PublishedStreamRange, StreamError> {
        self.check_publication()?;
        let stream_bytes = self.next_payload_bytes(added_bytes)?;
        let Some(RetainedStreamItem {
            sequence,
            kind: RetainedItemKind::Data { payload_bytes, .. },
        }) = self.items.back().copied()
        else {
            return Err(StreamError::PublicationChanged);
        };
        if sequence <= self.offered_through {
            return Err(StreamError::PublicationChanged);
        }
        if end_after_data {
            self.reserve_metadata(1)?;
        }
        *self.items.back_mut().expect("checked tail item") = RetainedStreamItem {
            sequence,
            kind: RetainedItemKind::Data {
                payload_bytes: payload_bytes + added_bytes,
                end_after_data,
            },
        };
        self.payload_bytes = stream_bytes;
        let end_sequence = end_after_data.then_some(self.next_sequence);
        if let Some(sequence) = end_sequence {
            self.items.push_back(RetainedStreamItem {
                sequence,
                kind: RetainedItemKind::End,
            });
            self.end_sequence = end_sequence;
            self.produced_through = sequence;
        }
        Ok(PublishedStreamRange {
            data_sequence: Some(sequence),
            end_sequence,
        })
    }

    pub fn publish_end(&mut self) -> Result<PublishedStreamRange, StreamError> {
        let prepared = self.prepare_end()?;
        self.commit(prepared)
    }

    pub fn publish_end_with<E>(
        &mut self,
        authorize: impl FnOnce() -> Result<(), E>,
    ) -> Result<Result<PublishedStreamRange, E>, StreamError> {
        let prepared = self.prepare_end()?;
        if let Err(error) = authorize() {
            return Ok(Err(error));
        }
        self.commit(prepared).map(Ok)
    }

    pub fn offer(&mut self, wanted: u64) -> Result<OfferOutcome, StreamError> {
        if self.sealed {
            return Err(StreamError::Sealed);
        }
        if wanted == 0 {
            return Err(StreamError::WantedZero);
        }
        if wanted <= self.consumed_through {
            return Ok(OfferOutcome::Retired {
                wanted,
                accepted_consumed: self.consumed_through,
            });
        }
        if wanted > self.offered_through.saturating_add(1) {
            return Err(StreamError::OfferGap);
        }
        // ACK removes a contiguous prefix; the suffix starts at consumed + 1.
        let index = usize::try_from(wanted - self.consumed_through - 1)
            .map_err(|_| StreamError::MetadataArithmetic)?;
        let Some(item) = self.items.get(index).copied() else {
            return Ok(OfferOutcome::NotReady {
                wanted,
                accepted_consumed: self.consumed_through,
            });
        };
        let replay = wanted <= self.offered_through;
        let end = if matches!(
            item.kind,
            RetainedItemKind::Data {
                end_after_data: true,
                ..
            }
        ) {
            Some(RetainedStreamItem {
                sequence: wanted.checked_add(1).ok_or(StreamError::SequenceOverflow)?,
                kind: RetainedItemKind::End,
            })
        } else {
            None
        };
        self.offered_through = self
            .offered_through
            .max(end.map_or(wanted, |end| end.sequence));
        Ok(OfferOutcome::Ready { item, end, replay })
    }

    /// Apply a legal cumulative ACK independently before looking up wanted.
    /// A later NotReady lookup must not roll this transition back.
    pub fn acknowledge(&mut self, consumed: u64) -> Result<StreamRetirement, StreamError> {
        if self.sealed {
            return Err(StreamError::Sealed);
        }
        if consumed > self.offered_through {
            return Err(StreamError::AcknowledgementBeyondOffered);
        }
        let mut retirement = StreamRetirement {
            transition: AcknowledgementTransition::Idempotent,
            accepted_consumed: self.consumed_through,
            retired_data_positions: 0,
            retired_payload_bytes: 0,
            retired_end: false,
        };
        if consumed < self.consumed_through {
            retirement.transition = AcknowledgementTransition::Older;
            return Ok(retirement);
        }
        if consumed == self.consumed_through {
            return Ok(retirement);
        }
        while self
            .items
            .front()
            .is_some_and(|item| item.sequence <= consumed)
        {
            let item = self.items.pop_front().expect("checked retained item");
            match item.kind {
                RetainedItemKind::Data { payload_bytes, .. } => {
                    self.data_positions -= 1;
                    self.payload_bytes -= payload_bytes;
                    retirement.retired_data_positions += 1;
                    retirement.retired_payload_bytes += payload_bytes;
                }
                RetainedItemKind::End => retirement.retired_end = true,
            }
        }
        self.consumed_through = consumed;
        retirement.transition = AcknowledgementTransition::Applied;
        retirement.accepted_consumed = consumed;
        Ok(retirement)
    }

    /// Seals visibility without forging ACKs or claiming any physical release.
    /// The composing owner separately closes payload/job/transport holders.
    pub fn seal(&mut self) {
        self.sealed = true;
        self.items.clear();
        self.data_positions = 0;
        self.payload_bytes = 0;
    }

    pub fn snapshot(&self) -> RetainedStreamSnapshot {
        RetainedStreamSnapshot {
            produced_through: self.produced_through,
            offered_through: self.offered_through,
            consumed_through: self.consumed_through,
            data_positions: self.data_positions,
            payload_bytes: self.payload_bytes,
            end_sequence: self.end_sequence,
            sealed: self.sealed,
        }
    }

    fn check_publication(&self) -> Result<(), StreamError> {
        if self.sealed {
            Err(StreamError::Sealed)
        } else if self.end_sequence.is_some() {
            Err(StreamError::ProducerEnded)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests;
