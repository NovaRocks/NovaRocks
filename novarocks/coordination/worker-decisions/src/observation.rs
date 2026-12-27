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

//! Pure covered observation with an immutable resume position per generation.

use novarocks_execution_types::{NodeExecutionRef, TaskFinalCounters, TaskIdentity, TaskStatus};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

#[expect(
    clippy::large_enum_variant,
    reason = "The Worker-to-adapter fact carries the immutable TaskStatus by value."
)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CoveredObservationFact {
    Status(TaskStatus),
    FinalCounters(TaskFinalCounters),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CoveredObservationFrame {
    CatchUp(CoveredObservationFact),
    CatchUpComplete {
        initial_cut: u64,
    },
    Live {
        revision: u64,
        fact: CoveredObservationFact,
    },
}

/// A selected fact remains uncovered until the original transport accepts it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedCoveredObservation {
    pub delivery_id: u64,
    pub frame: CoveredObservationFrame,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct CoveredObservationBookmark {
    pub generation: u64,
    pub sequence: u64,
    pub covered_prefix: u64,
    pub source_cut: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CoveredSubscriptionError {
    InvalidGeneration,
    MismatchedNodeExecution,
    FutureResumeRevision,
    DuplicateSubscription,
    FrameTooLarge { bytes: usize, limit: usize },
    WrongDelivery,
    SourceRegression,
    RevisionExhausted,
}

impl std::fmt::Display for CoveredSubscriptionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "covered observation subscription error: {self:?}"
        )
    }
}

impl std::error::Error for CoveredSubscriptionError {}

#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum ObservationKey {
    Status(TaskIdentity),
    FinalCounters(TaskIdentity),
}

impl CoveredObservationFact {
    fn key(&self) -> ObservationKey {
        match self {
            Self::Status(status) => ObservationKey::Status(status.identity()),
            Self::FinalCounters(receipt) => ObservationKey::FinalCounters(receipt.identity()),
        }
    }
}

#[derive(Clone, Debug)]
struct StoredFact {
    revision: u64,
    fact: CoveredObservationFact,
}

#[derive(Debug)]
struct OwedObservation {
    first_uncovered: u64,
    latest: StoredFact,
}

#[derive(Debug)]
struct SelectedInternal {
    original: SelectedCoveredObservation,
    first_uncovered: Option<u64>,
}

#[derive(Debug)]
struct CoveredSubscriberState {
    generation: u64,
    bookmark_sequence: u64,
    resume_revision: u64,
    initial_cut: u64,
    initial_complete: bool,
    selected: Option<SelectedInternal>,
    pending: BTreeMap<ObservationKey, OwedObservation>,
    order: BTreeSet<(u64, ObservationKey)>,
    next_delivery_id: u64,
    noted_cut: u64,
}

impl CoveredSubscriberState {
    fn note_change(&mut self, key: ObservationKey, first_uncovered: u64, latest: StoredFact) {
        if let Some(owed) = self.pending.get_mut(&key) {
            owed.latest = latest;
        } else {
            self.pending.insert(
                key,
                OwedObservation {
                    first_uncovered,
                    latest,
                },
            );
            self.order.insert((first_uncovered, key));
        }
    }

    fn covered_prefix(&self) -> u64 {
        if !self.initial_complete {
            return self.resume_revision;
        }
        let earliest = self.order.first().map(|(revision, _)| *revision);
        let selected = self.selected.as_ref().and_then(|row| row.first_uncovered);
        match earliest.into_iter().chain(selected).min() {
            Some(revision) => revision - 1,
            None => self.noted_cut,
        }
    }

    fn bookmark(&mut self) -> Result<CoveredObservationBookmark, CoveredSubscriptionError> {
        self.bookmark_sequence = self
            .bookmark_sequence
            .checked_add(1)
            .ok_or(CoveredSubscriptionError::RevisionExhausted)?;
        Ok(CoveredObservationBookmark {
            generation: self.generation,
            sequence: self.bookmark_sequence,
            covered_prefix: self.covered_prefix(),
            source_cut: self.noted_cut,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct SubscriptionId(pub u64);

// Design: ADR-0373 (docs/adr/ADR-0373-cover-worker-task-control-metadata-with-process-headroom.md)
#[derive(Debug)]
pub struct ObservationSource {
    node_execution: NodeExecutionRef,
    revision: u64,
    facts: BTreeMap<ObservationKey, StoredFact>,
    by_revision: BTreeMap<u64, ObservationKey>,
    status_tasks: u64,
    last_generation: u64,
    subscribers: BTreeMap<SubscriptionId, CoveredSubscriberState>,
    max_frame_bytes: usize,
}

impl ObservationSource {
    pub fn new(node_execution: NodeExecutionRef, max_frame_bytes: usize) -> Self {
        Self {
            node_execution,
            revision: 0,
            facts: BTreeMap::new(),
            by_revision: BTreeMap::new(),
            status_tasks: 0,
            last_generation: 0,
            subscribers: BTreeMap::new(),
            max_frame_bytes,
        }
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn status_tasks(&self) -> u64 {
        self.status_tasks
    }

    /// The adapter supplies the original wire-size bound for a single fact.
    pub fn publish(
        &mut self,
        fact: CoveredObservationFact,
        bytes: usize,
    ) -> Result<u64, CoveredSubscriptionError> {
        let key = fact.key();
        let node_execution_matches = match &fact {
            CoveredObservationFact::Status(status) => status
                .identity()
                .verify_node_execution(self.node_execution)
                .is_ok(),
            CoveredObservationFact::FinalCounters(receipt) => receipt
                .identity()
                .verify_node_execution(self.node_execution)
                .is_ok(),
        };
        if !node_execution_matches {
            return Err(CoveredSubscriptionError::MismatchedNodeExecution);
        }
        if bytes > self.max_frame_bytes {
            return Err(CoveredSubscriptionError::FrameTooLarge {
                bytes,
                limit: self.max_frame_bytes,
            });
        }

        let previous = self.facts.get(&key);
        if let Some(previous) = previous {
            if previous.fact == fact {
                return Ok(previous.revision);
            }
            let regresses = match (&previous.fact, &fact) {
                (CoveredObservationFact::Status(old), CoveredObservationFact::Status(new)) => {
                    new.version() <= old.version()
                }
                _ => true,
            };
            if regresses {
                return Err(CoveredSubscriptionError::SourceRegression);
            }
        }

        let revision = self.next_revision()?.get();
        let previous_revision = previous.map(|old| old.revision);
        let latest = StoredFact { revision, fact };
        if let Some(previous_revision) = previous_revision {
            self.by_revision.remove(&previous_revision);
        } else if matches!(key, ObservationKey::Status(_)) {
            // Each new status was preceded by a distinct source revision.
            self.status_tasks += 1;
        }
        self.revision = revision;
        self.by_revision.insert(revision, key);
        self.facts.insert(key, latest.clone());

        if let Some(subscriber) = self.subscribers.values_mut().next() {
            subscriber.note_change(key, revision, latest);
            subscriber.noted_cut = revision;
        }

        Ok(revision)
    }

    fn next_revision(&self) -> Result<NonZeroU64, CoveredSubscriptionError> {
        self.revision
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or(CoveredSubscriptionError::RevisionExhausted)
    }

    pub fn begin_covered_subscription(
        &mut self,
        id: SubscriptionId,
        generation: u64,
        resume_revision: u64,
    ) -> Result<u64, CoveredSubscriptionError> {
        if generation <= self.last_generation {
            return Err(CoveredSubscriptionError::InvalidGeneration);
        }
        let initial_cut = self.revision;
        if resume_revision > initial_cut {
            return Err(CoveredSubscriptionError::FutureResumeRevision);
        }
        if self.subscribers.contains_key(&id) {
            return Err(CoveredSubscriptionError::DuplicateSubscription);
        }
        self.last_generation = generation;
        self.subscribers.clear();
        self.subscribers.insert(
            id,
            CoveredSubscriberState {
                generation,
                bookmark_sequence: 0,
                resume_revision,
                initial_cut,
                initial_complete: false,
                selected: None,
                pending: BTreeMap::new(),
                order: BTreeSet::new(),
                next_delivery_id: 1,
                noted_cut: initial_cut,
            },
        );
        let subscriber = self.subscribers.get_mut(&id).expect("just installed");
        for (&revision, &key) in self.by_revision.range((
            std::ops::Bound::Excluded(resume_revision),
            std::ops::Bound::Unbounded,
        )) {
            subscriber.note_change(key, revision, self.facts[&key].clone());
        }
        Ok(initial_cut)
    }

    pub fn unsubscribe(&mut self, id: SubscriptionId) -> bool {
        self.subscribers.remove(&id).is_some()
    }
    pub fn select_next(
        &mut self,
        id: SubscriptionId,
    ) -> Result<Option<SelectedCoveredObservation>, CoveredSubscriptionError> {
        let subscriber = self
            .subscribers
            .get_mut(&id)
            .ok_or(CoveredSubscriptionError::WrongDelivery)?;
        if let Some(selected) = &subscriber.selected {
            return Ok(Some(selected.original.clone()));
        }
        let next = subscriber.order.first().copied();
        let initial = !subscriber.initial_complete;
        let (frame, first_uncovered) =
            if initial && next.is_none_or(|(first, _)| first > subscriber.initial_cut) {
                (
                    CoveredObservationFrame::CatchUpComplete {
                        initial_cut: subscriber.initial_cut,
                    },
                    None,
                )
            } else if let Some((first, key)) = next {
                let owed = subscriber
                    .pending
                    .remove(&key)
                    .expect("owed order has a fact");
                subscriber.order.remove(&(first, key));
                debug_assert_eq!(owed.first_uncovered, first);
                let frame = if initial {
                    CoveredObservationFrame::CatchUp(owed.latest.fact)
                } else {
                    CoveredObservationFrame::Live {
                        revision: owed.latest.revision,
                        fact: owed.latest.fact,
                    }
                };
                (frame, Some(first))
            } else {
                return Ok(None);
            };

        let delivery_id = subscriber.next_delivery_id;
        subscriber.next_delivery_id = delivery_id
            .checked_add(1)
            .ok_or(CoveredSubscriptionError::RevisionExhausted)?;
        let original = SelectedCoveredObservation { delivery_id, frame };
        subscriber.selected = Some(SelectedInternal {
            original: original.clone(),
            first_uncovered,
        });
        Ok(Some(original))
    }

    pub fn note_delivered(
        &mut self,
        id: SubscriptionId,
        delivery: u64,
    ) -> Result<CoveredObservationBookmark, CoveredSubscriptionError> {
        let subscriber = self
            .subscribers
            .get_mut(&id)
            .ok_or(CoveredSubscriptionError::WrongDelivery)?;
        if subscriber
            .selected
            .as_ref()
            .is_none_or(|row| row.original.delivery_id != delivery)
        {
            return Err(CoveredSubscriptionError::WrongDelivery);
        }
        let selected = subscriber.selected.take().expect("checked delivery");
        if matches!(
            selected.original.frame,
            CoveredObservationFrame::CatchUpComplete { .. }
        ) {
            subscriber.initial_complete = true;
        }
        subscriber.bookmark()
    }

    pub fn bookmark(&mut self, id: SubscriptionId) -> Option<CoveredObservationBookmark> {
        self.subscribers
            .get_mut(&id)
            .and_then(|subscriber| subscriber.bookmark().ok())
    }
}
