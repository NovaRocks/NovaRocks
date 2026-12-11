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

use novarocks_execution_contract::{
    ParticipationConvergenceReceipt, ParticipationRef, QuiesceParticipationReceipt,
    TaskConvergenceReceipt, TaskIdentity, TaskStatus,
};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Arc;

#[expect(
    clippy::large_enum_variant,
    reason = "The Worker-to-adapter fact carries the immutable TaskStatus by value."
)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CoveredObservationFact {
    Status(TaskStatus),
    TaskConvergence(TaskConvergenceReceipt),
    ParticipationConvergence(ParticipationConvergenceReceipt),
    Quiesce(Arc<QuiesceParticipationReceipt>),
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
    MismatchedParticipation,
    FutureResumeRevision,
    SubscriberLimitExceeded,
    FrameTooLarge { bytes: usize, limit: usize },
    WrongDelivery,
    SourceRegression,
    PublicationPending,
    SubscriptionInitializing,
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
    TaskConvergence(TaskIdentity),
    ParticipationConvergence,
    Quiesce,
}

impl CoveredObservationFact {
    fn key(&self) -> ObservationKey {
        match self {
            Self::Status(status) => ObservationKey::Status(status.identity()),
            Self::TaskConvergence(receipt) => ObservationKey::TaskConvergence(receipt.identity()),
            Self::ParticipationConvergence(_) => ObservationKey::ParticipationConvergence,
            Self::Quiesce(_) => ObservationKey::Quiesce,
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
    scan_after: u64,
    initial_complete: bool,
    selected: Option<SelectedInternal>,
    pending: BTreeMap<ObservationKey, OwedObservation>,
    order: BTreeSet<(u64, ObservationKey)>,
    next_delivery_id: u64,
    noted_cut: u64,
    retiring: bool,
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

    fn unscanned(&self, revision: u64) -> bool {
        self.scan_after < revision && revision <= self.initial_cut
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

#[derive(Debug)]
struct Publication {
    key: ObservationKey,
    latest: StoredFact,
    previous_revision: Option<u64>,
    after: Option<SubscriptionId>,
    last: Option<SubscriptionId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObservationProgress {
    pub work: usize,
    pub complete: bool,
}

#[derive(Debug)]
pub struct ObservationSource {
    participation: ParticipationRef,
    revision: u64,
    facts: BTreeMap<ObservationKey, StoredFact>,
    by_revision: BTreeMap<u64, ObservationKey>,
    status_tasks: u64,
    quiesce_fence: Option<NonZeroU64>,
    subscribers: BTreeMap<SubscriptionId, CoveredSubscriberState>,
    max_subscribers: usize,
    max_frame_bytes: usize,
    publication: Option<Publication>,
}

impl ObservationSource {
    pub fn new(
        participation: ParticipationRef,
        max_subscribers: usize,
        max_frame_bytes: usize,
    ) -> Self {
        Self {
            participation,
            revision: 0,
            facts: BTreeMap::new(),
            by_revision: BTreeMap::new(),
            status_tasks: 0,
            quiesce_fence: None,
            subscribers: BTreeMap::new(),
            max_subscribers,
            max_frame_bytes,
            publication: None,
        }
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn status_tasks(&self) -> u64 {
        self.status_tasks
    }

    pub fn quiesce_fence(&self) -> Option<NonZeroU64> {
        self.quiesce_fence
    }

    /// The adapter supplies the original wire-size bound for a single fact.
    pub fn publish(
        &mut self,
        mut fact: CoveredObservationFact,
        bytes: usize,
    ) -> Result<u64, CoveredSubscriptionError> {
        if self.publication.is_some() {
            return Err(CoveredSubscriptionError::PublicationPending);
        }
        let key = fact.key();
        let participation_matches = match &fact {
            CoveredObservationFact::Status(status) => status
                .identity()
                .verify_participation(self.participation)
                .is_ok(),
            CoveredObservationFact::TaskConvergence(receipt) => receipt
                .identity()
                .verify_participation(self.participation)
                .is_ok(),
            CoveredObservationFact::ParticipationConvergence(receipt) => {
                receipt.participation() == self.participation
            }
            CoveredObservationFact::Quiesce(receipt) => {
                receipt.participation() == self.participation
            }
        };
        if !participation_matches {
            return Err(CoveredSubscriptionError::MismatchedParticipation);
        }
        if bytes > self.max_frame_bytes {
            return Err(CoveredSubscriptionError::FrameTooLarge {
                bytes,
                limit: self.max_frame_bytes,
            });
        }

        let previous = self.facts.get(&key);
        let mut fence = self.quiesce_fence;
        if let CoveredObservationFact::Quiesce(receipt) = &fact {
            if receipt.accepted_count() != self.status_tasks {
                return Err(CoveredSubscriptionError::SourceRegression);
            }
            if fence.is_none() {
                fence = Some(self.next_revision()?);
            }
            let stamped = receipt
                .as_ref()
                .clone()
                .with_fence_revision(fence.expect("quiesce fence"))
                .ok_or(CoveredSubscriptionError::SourceRegression)?;
            fact = CoveredObservationFact::Quiesce(Arc::new(stamped));
        }
        if let Some(previous) = previous {
            if previous.fact == fact {
                return Ok(previous.revision);
            }
            let regresses = match (&previous.fact, &fact) {
                (CoveredObservationFact::Status(old), CoveredObservationFact::Status(new)) => {
                    new.version() <= old.version()
                }
                (
                    CoveredObservationFact::TaskConvergence(old),
                    CoveredObservationFact::TaskConvergence(new),
                ) => new.version() <= old.version(),
                (
                    CoveredObservationFact::ParticipationConvergence(old),
                    CoveredObservationFact::ParticipationConvergence(new),
                ) => new.version() <= old.version(),
                _ => false,
            };
            if regresses {
                return Err(CoveredSubscriptionError::SourceRegression);
            }
        } else if matches!(key, ObservationKey::Status(_)) && fence.is_some() {
            return Err(CoveredSubscriptionError::SourceRegression);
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
        self.quiesce_fence = fence;
        self.revision = revision;
        self.by_revision.insert(revision, key);
        self.facts.insert(key, latest.clone());
        self.publication = Some(Publication {
            key,
            latest,
            previous_revision,
            after: None,
            last: self.subscribers.last_key_value().map(|(id, _)| *id),
        });
        Ok(revision)
    }

    fn next_revision(&self) -> Result<NonZeroU64, CoveredSubscriptionError> {
        self.revision
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or(CoveredSubscriptionError::RevisionExhausted)
    }

    /// Complete at most `budget` subscriber visits before accepting another fact.
    pub fn continue_publication(&mut self, budget: usize) -> ObservationProgress {
        let Some(mut publication) = self.publication.take() else {
            return ObservationProgress {
                work: 0,
                complete: true,
            };
        };
        let mut work = 0;
        while work < budget {
            let Some(last) = publication.last else { break };
            let low = publication.after.map_or(Unbounded, Excluded);
            let Some((id, subscriber)) = self.subscribers.range_mut((low, Included(last))).next()
            else {
                break;
            };
            publication.after = Some(*id);
            work += 1;
            let revision = publication.latest.revision;
            if subscriber.retiring || revision <= subscriber.initial_cut {
                continue;
            }
            let first_uncovered = publication
                .previous_revision
                .filter(|old| subscriber.unscanned(*old))
                .unwrap_or(revision);
            subscriber.note_change(publication.key, first_uncovered, publication.latest.clone());
            subscriber.noted_cut = revision;
        }
        let more = publication.last.is_some_and(|last| {
            let low = publication.after.map_or(Unbounded, Excluded);
            self.subscribers
                .range((low, Included(last)))
                .next()
                .is_some()
        });
        if more {
            self.publication = Some(publication);
        }
        ObservationProgress {
            work,
            complete: !more,
        }
    }

    pub fn begin_covered_subscription(
        &mut self,
        id: SubscriptionId,
        generation: u64,
        resume_revision: u64,
    ) -> Result<u64, CoveredSubscriptionError> {
        if generation == 0 {
            return Err(CoveredSubscriptionError::InvalidGeneration);
        }
        let initial_cut = self.revision;
        if resume_revision > initial_cut {
            return Err(CoveredSubscriptionError::FutureResumeRevision);
        }
        if self.subscribers.contains_key(&id) || self.subscribers.len() >= self.max_subscribers {
            return Err(CoveredSubscriptionError::SubscriberLimitExceeded);
        }
        self.subscribers.insert(
            id,
            CoveredSubscriberState {
                generation,
                bookmark_sequence: 0,
                resume_revision,
                initial_cut,
                scan_after: resume_revision,
                initial_complete: false,
                selected: None,
                pending: BTreeMap::new(),
                order: BTreeSet::new(),
                next_delivery_id: 1,
                noted_cut: initial_cut,
                retiring: false,
            },
        );
        Ok(initial_cut)
    }

    pub fn continue_subscribe(
        &mut self,
        id: SubscriptionId,
        budget: usize,
    ) -> Result<ObservationProgress, CoveredSubscriptionError> {
        let subscriber = self
            .subscribers
            .get_mut(&id)
            .filter(|subscriber| !subscriber.retiring)
            .ok_or(CoveredSubscriptionError::WrongDelivery)?;

        // Until fanout reaches this subscriber, the old revision has left the
        // index but has not entered its debt. Never step across that revision.
        let moving_key = self
            .publication
            .as_ref()
            .filter(|publication| subscriber.noted_cut < publication.latest.revision)
            .and_then(|publication| publication.previous_revision)
            .filter(|old| subscriber.unscanned(*old));
        let upper = moving_key.map_or(Included(subscriber.initial_cut), Excluded);
        let mut work = 0;
        while work < budget && subscriber.scan_after < subscriber.initial_cut {
            let Some((&revision, &key)) = self
                .by_revision
                .range((Excluded(subscriber.scan_after), upper))
                .next()
            else {
                if moving_key.is_none() {
                    subscriber.scan_after = subscriber.initial_cut;
                }
                break;
            };
            let fact = self
                .facts
                .get(&key)
                .expect("revision index has its original fact");
            subscriber.note_change(key, revision, fact.clone());
            subscriber.scan_after = revision;
            work += 1;
        }
        Ok(ObservationProgress {
            work,
            complete: subscriber.scan_after == subscriber.initial_cut,
        })
    }

    pub fn unsubscribe(&mut self, id: SubscriptionId) -> bool {
        let Some(subscriber) = self.subscribers.get_mut(&id) else {
            return false;
        };
        subscriber.retiring = true;
        true
    }

    pub fn continue_unsubscribe(
        &mut self,
        id: SubscriptionId,
        budget: usize,
    ) -> Result<ObservationProgress, CoveredSubscriptionError> {
        let subscriber = self
            .subscribers
            .get_mut(&id)
            .filter(|subscriber| subscriber.retiring)
            .ok_or(CoveredSubscriptionError::WrongDelivery)?;
        let mut work = 0;
        let mut complete = false;
        while work < budget {
            work += 1;
            if subscriber.selected.take().is_some() {
                continue;
            }
            if let Some((_, key)) = subscriber.order.pop_first() {
                subscriber
                    .pending
                    .remove(&key)
                    .expect("owed order has a fact");
                continue;
            }
            complete = true;
            break;
        }
        if complete {
            self.subscribers.remove(&id);
        }
        Ok(ObservationProgress { work, complete })
    }

    pub fn select_next(
        &mut self,
        id: SubscriptionId,
    ) -> Result<Option<SelectedCoveredObservation>, CoveredSubscriptionError> {
        let subscriber = self
            .subscribers
            .get_mut(&id)
            .filter(|subscriber| !subscriber.retiring)
            .ok_or(CoveredSubscriptionError::WrongDelivery)?;
        if subscriber.scan_after != subscriber.initial_cut {
            return Err(CoveredSubscriptionError::SubscriptionInitializing);
        }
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
            .filter(|subscriber| !subscriber.retiring)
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
            .filter(|subscriber| !subscriber.retiring)
            .and_then(|subscriber| subscriber.bookmark().ok())
    }

    /// Dispose original facts only after every subscription has actually exited.
    pub fn drain_unsubscribed(&mut self, budget: usize) -> ObservationProgress {
        if !self.subscribers.is_empty() || self.publication.is_some() {
            return ObservationProgress {
                work: 0,
                complete: false,
            };
        }
        let mut work = 0;
        while work < budget {
            let Some((key, fact)) = self.facts.pop_first() else {
                break;
            };
            let removed = self.by_revision.remove(&fact.revision);
            debug_assert_eq!(removed, Some(key));
            work += 1;
        }
        ObservationProgress {
            work,
            complete: self.facts.is_empty(),
        }
    }
}
