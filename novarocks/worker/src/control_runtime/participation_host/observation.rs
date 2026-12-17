// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Participation-owned covered observation. The pure source remains the only
//! selection, coverage and replay algorithm. Original request custody owns
//! funding, the external observer and every physical notification job.

use super::super::actors::WorkerActor;
use novarocks_control_runtime::{
    actor_turn::{ActorRegistration, ActorRuntime, ActorTurnError, EffectTicket},
    reply_notification::{ReplyNotification, ReplyNotificationError},
};
use novarocks_control_runtime_core::identity::ScopedWorkRef;
use novarocks_execution_types::ParticipationRef;
use novarocks_worker_decisions::{
    observation::{
        CoveredObservationBookmark, CoveredObservationFact, CoveredSubscriptionError,
        ObservationSource, SelectedCoveredObservation, SubscriptionId,
    },
    participation::ParticipationEffect,
};
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc};

/// Pure projection supplied by application composition. It owns no I/O or
/// captured state and is shared with the actual transport encoder.
#[derive(Clone, Copy, Debug)]
pub struct ObservationProjection {
    pub fact_bytes: fn(&CoveredObservationFact) -> Result<usize, ObservationProjectionError>,
    pub max_frame_bytes: NonZeroUsize,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObservationProjectionError {
    InvalidFact,
}

#[derive(Debug)]
pub(crate) enum ParticipationObservationError {
    ActorTurn(ActorTurnError),
    WrongRequest,
    Source(CoveredSubscriptionError),
    Notification(ReplyNotificationError),
    MissingProjection,
    Projection(ObservationProjectionError),
}

impl std::fmt::Display for ObservationProjectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidFact => "Observation projection fact is invalid",
        })
    }
}
impl std::error::Error for ObservationProjectionError {}
impl std::fmt::Display for ParticipationObservationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ActorTurn(error) => {
                write!(f, "Participation observation actor turn failed: {error}")
            }
            Self::WrongRequest => {
                f.write_str("Participation observation belongs to another original request")
            }
            Self::Source(error) => write!(
                f,
                "Participation observation source rejected the request: {error}"
            ),
            Self::Notification(error) => {
                write!(
                    f,
                    "Participation observation notification failed: {error:?}"
                )
            }
            Self::MissingProjection => {
                f.write_str("Participation observation projection is missing")
            }
            Self::Projection(error) => {
                write!(f, "Participation observation projection failed: {error}")
            }
        }
    }
}
impl std::error::Error for ParticipationObservationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ActorTurn(error) => Some(error),
            Self::Source(error) => Some(error),
            Self::Projection(error) => Some(error),
            Self::Notification(ReplyNotificationError::ActorTurn(error)) => Some(error),
            Self::Notification(
                ReplyNotificationError::WrongWorkScope
                | ReplyNotificationError::WorkNotLive
                | ReplyNotificationError::ObserverEnded
                | ReplyNotificationError::Failed,
            )
            | Self::WrongRequest
            | Self::MissingProjection => None,
        }
    }
}
/// Metadata of one already admitted R, not another admission or Work token.
/// The same original R custody retains this non-Clone handle through bounded
/// unsubscribe and actual external/notification capture retirement.
#[derive(Debug)]
pub(crate) struct ObservationSubscription {
    pub(super) id: SubscriptionId,
    pub(super) generation: u64,
    work: ScopedWorkRef,
    owner: Arc<()>,
}

pub(crate) struct ParticipationObservation {
    source: ObservationSource,
    owner: Arc<()>,
    runtime: ActorRuntime<WorkerActor>,
    registration: ActorRegistration,
    requests: BTreeMap<SubscriptionId, ScopedWorkRef>,
    last_subscription: u64,
    publication: Option<ScopedWorkRef>,
}
impl ParticipationObservation {
    pub(crate) fn new(
        participation: ParticipationRef,
        runtime: &ActorRuntime<WorkerActor>,
        registration: &ActorRegistration,
        max_frame_bytes: NonZeroUsize,
    ) -> Result<Self, ParticipationObservationError> {
        runtime
            .validate_registration(registration)
            .map_err(ParticipationObservationError::ActorTurn)?;
        Ok(Self {
            source: ObservationSource::new(participation, max_frame_bytes.get()),
            owner: Arc::new(()),
            runtime: runtime.clone(),
            registration: registration.clone(),
            requests: BTreeMap::new(),
            last_subscription: 0,
            publication: None,
        })
    }
    pub(super) fn publication_pending(&self) -> bool {
        self.publication.is_some()
    }
    pub(crate) fn subscriptions(&self) -> usize {
        self.requests.len()
    }

    /// Only the original Subscribe effect may bind this already-admitted R.
    /// The financial author and destination Participation need not share a Scope.
    pub(super) fn begin_original_request(
        &mut self,
        ticket: &EffectTicket<crate::control_runtime::actors::WorkerAction>,
        work: ScopedWorkRef,
        generation: u64,
        resume_revision: u64,
    ) -> Result<ObservationSubscription, ParticipationObservationError> {
        self.runtime
            .validate_registration(&self.registration)
            .map_err(ParticipationObservationError::ActorTurn)?;
        // The original Subscribe effect carries the admitted financial author;
        // a numeric Work address or the destination's Scope cannot replace it.
        self.runtime
            .validate_effect_ticket(ticket)
            .map_err(ParticipationObservationError::ActorTurn)?;
        if ticket.actor != self.registration.actor()
            || ticket.descriptor.work != work
            || !matches!(&ticket.effect,
                crate::control_runtime::actors::WorkerAction::Participation(ParticipationEffect::Subscribe {
                    generation: original_generation, resume_revision: original_resume, ..
                }) if *original_generation == generation && *original_resume == resume_revision)
        {
            return Err(ParticipationObservationError::WrongRequest);
        }
        let next = self.last_subscription.checked_add(1).ok_or(
            ParticipationObservationError::ActorTurn(ActorTurnError::IdentityExhausted),
        )?;
        let id = SubscriptionId(next);
        self.source
            .begin_covered_subscription(id, generation, resume_revision)
            .map_err(ParticipationObservationError::Source)?;
        self.last_subscription = next;
        let key = work;
        assert!(
            self.requests.insert(id, key).is_none(),
            "one source subscriber per original R"
        );
        Ok(ObservationSubscription {
            id,
            generation,
            work: key,
            owner: self.owner.clone(),
        })
    }
    fn validate(
        &self,
        subscription: &ObservationSubscription,
    ) -> Result<(), ParticipationObservationError> {
        let matches = Arc::ptr_eq(&self.owner, &subscription.owner)
            && self
                .requests
                .get(&subscription.id)
                .is_some_and(|original| *original == subscription.work);
        if matches {
            Ok(())
        } else {
            Err(ParticipationObservationError::WrongRequest)
        }
    }
    /// A refusal leaves the effect's original neutral fact with its actual
    /// caller; no shadow pending-fact queue is installed in this leaf.
    pub(crate) fn publish(
        &mut self,
        fact: CoveredObservationFact,
        bytes: usize,
    ) -> Result<u64, (ParticipationObservationError, CoveredObservationFact)> {
        let previous = self.source.revision();
        let revision = match self.source.publish(fact.clone(), bytes) {
            Ok(revision) => revision,
            Err(error) => return Err((ParticipationObservationError::Source(error), fact)),
        };
        if revision <= previous {
            return Ok(revision);
        }
        self.publication = self.current_owner();
        Ok(revision)
    }
    pub(super) fn current_owner(&self) -> Option<ScopedWorkRef> {
        self.requests
            .get(&SubscriptionId(self.last_subscription))
            .copied()
    }
    pub(crate) fn select_next(
        &mut self,
        subscription: &ObservationSubscription,
        notification: &mut ReplyNotification<WorkerActor>,
    ) -> Result<Option<SelectedCoveredObservation>, ParticipationObservationError> {
        self.validate(subscription)?;
        notification
            .clear_published()
            .map_err(ParticipationObservationError::Notification)?;
        let selected = self
            .source
            .select_next(subscription.id)
            .map_err(ParticipationObservationError::Source)?;
        if selected.is_some() {
            notification.published();
        }
        Ok(selected)
    }
    /// Invoke only after the ordered external transport actually accepted the
    /// exact selected delivery. Selection/poll/Drop never calls this method.
    pub(crate) fn note_delivered(
        &mut self,
        subscription: &ObservationSubscription,
        delivery: u64,
        notification: &mut ReplyNotification<WorkerActor>,
    ) -> Result<CoveredObservationBookmark, ParticipationObservationError> {
        self.validate(subscription)?;
        notification
            .clear_published()
            .map_err(ParticipationObservationError::Notification)?;
        let bookmark = self
            .source
            .note_delivered(subscription.id, delivery)
            .map_err(ParticipationObservationError::Source)?;
        if self
            .source
            .select_next(subscription.id)
            .map_err(ParticipationObservationError::Source)?
            .is_some()
        {
            notification.published();
        }
        Ok(bookmark)
    }
    pub(crate) fn bookmark(
        &mut self,
        subscription: &ObservationSubscription,
    ) -> Result<CoveredObservationBookmark, ParticipationObservationError> {
        self.validate(subscription)?;
        self.source
            .bookmark(subscription.id)
            .ok_or(ParticipationObservationError::WrongRequest)
    }
    /// External observer Drop requests this metadata transition through its
    /// original R ready path. It never directly locks/calls this Participation.
    pub(crate) fn unsubscribe(
        &mut self,
        subscription: &ObservationSubscription,
    ) -> Result<(), ParticipationObservationError> {
        self.validate(subscription)?;
        self.source.unsubscribe(subscription.id);
        self.requests.remove(&subscription.id);
        Ok(())
    }
    pub(crate) fn effect_fact(
        effect: &ParticipationEffect,
    ) -> Result<Option<CoveredObservationFact>, ParticipationObservationError> {
        Ok(match effect {
            ParticipationEffect::PublishTask { snapshot, .. }
            | ParticipationEffect::PublishMetrics { snapshot, .. } => {
                Some(CoveredObservationFact::Status(snapshot.clone()))
            }
            ParticipationEffect::PublishFinalCounters(counters) => {
                Some(CoveredObservationFact::FinalCounters(*counters))
            }
            _ => None,
        })
    }
}

impl super::ParticipationHostRecord {
    pub(super) fn configure_observation(
        &mut self,
        projection: Option<ObservationProjection>,
    ) -> Result<(), ParticipationObservationError> {
        let projection = projection.ok_or(ParticipationObservationError::MissingProjection)?;
        if let Some(original) = self.resources.observation_projection {
            if original.max_frame_bytes != projection.max_frame_bytes
                || !std::ptr::fn_addr_eq(original.fact_bytes, projection.fact_bytes)
            {
                return Err(ParticipationObservationError::WrongRequest);
            }
            return Ok(());
        }
        let source = ParticipationObservation::new(
            self.identity,
            &self.control_runtime,
            self.registration(),
            projection.max_frame_bytes,
        )?;
        self.resources.observation = Some(source);
        self.resources.observation_projection = Some(projection);
        Ok(())
    }

    pub(super) fn observation_effect_fact(
        &self,
        effect: &crate::control_runtime::actors::WorkerAction,
    ) -> Result<Option<(CoveredObservationFact, usize)>, ParticipationObservationError> {
        use crate::control_runtime::actors::WorkerAction;
        let fact = match effect {
            WorkerAction::Participation(effect) => ParticipationObservation::effect_fact(effect)?,

            _ => None,
        };
        let Some(fact) = fact else {
            return Ok(None);
        };
        let projection = self
            .resources
            .observation_projection
            .ok_or(ParticipationObservationError::MissingProjection)?;
        let bytes =
            (projection.fact_bytes)(&fact).map_err(ParticipationObservationError::Projection)?;
        Ok(Some((fact, bytes)))
    }
    pub(super) fn observation_publication_pending(&self) -> bool {
        self.resources
            .observation
            .as_ref()
            .is_some_and(ParticipationObservation::publication_pending)
    }
    pub(super) fn commit_observation_fact(
        &mut self,
        fact: CoveredObservationFact,
        bytes: usize,
    ) -> Result<(), ParticipationObservationError> {
        #[cfg(test)]
        let watched_status = matches!(&fact, CoveredObservationFact::Status(status)
            if self.resources.pending_host_jobs.hold_status_for_test
                .is_some_and(|(task, _)| task == status.identity()));
        #[cfg(test)]
        if watched_status
            && self
                .resources
                .pending_host_jobs
                .hold_status_for_test
                .is_some_and(|(_, hold)| hold)
        {
            // The original Task projection has already entered real custody.
            // Delay only its source commit. The Task lane and the Core's
            // internal input can still finish their original handoffs.
            assert!(
                self.resources
                    .pending_host_jobs
                    .deferred_status_fact_for_test
                    .replace((fact, bytes))
                    .is_none()
            );
            return Ok(());
        }
        self.resources
            .observation
            .as_mut()
            .ok_or(ParticipationObservationError::MissingProjection)?
            .publish(fact, bytes)
            .map(|_revision| {
                #[cfg(test)]
                if watched_status {
                    self.resources
                        .pending_host_jobs
                        .first_status_revision_for_test
                        .get_or_insert(_revision);
                }
            })
            .map_err(|(error, _)| error)
    }
    #[cfg(test)]
    pub(super) fn release_status_fact_for_test(
        &mut self,
    ) -> Result<bool, ParticipationObservationError> {
        if self.observation_publication_pending()
            || self
                .resources
                .pending_host_jobs
                .hold_status_for_test
                .is_some_and(|(_, hold)| hold)
        {
            return Ok(false);
        }
        let Some((fact, bytes)) = self
            .resources
            .pending_host_jobs
            .deferred_status_fact_for_test
            .take()
        else {
            return Ok(false);
        };
        self.commit_observation_fact(fact, bytes)?;
        Ok(true)
    }

    pub(super) fn advance_observation_publication(
        &mut self,
        _budget: usize,
    ) -> Result<bool, ParticipationObservationError> {
        let Some(source) = self.resources.observation.as_mut() else {
            return Ok(false);
        };
        if let Some(work) = source.publication.take() {
            // Unsubscribe can retire a target after the publication's frozen
            // frontier. No later numeric Work can replace that original R.
            if let Some(original) = self.resources.requests.get_mut(&work) {
                if original.scope_id() != work.scope {
                    return Err(ParticipationObservationError::WrongRequest);
                }
                original.observation_published();
            }
        }
        Ok(false)
    }
}

/// Pure metadata continuation is independent of execution Scope lifetime.
/// A blocked original owner still supplies its own actual progress notice.
pub(super) enum ObservationTeardownProgress {
    Blocked,
    MoreReady,
    Complete,
}

impl super::ParticipationHostRecord {
    pub(super) fn advance_observation_teardown(
        &mut self,
        budget: usize,
    ) -> ObservationTeardownProgress {
        // The original Root RemoveHost transfer closes future control and
        // subscription issuance. RetireReservation follows ExecutionRetired
        // and retires the original parent payment; it does not authorize this
        // later metadata teardown or close new control issuance by itself.
        if !self.resources.control_admission_closed || !self.resources.requests.is_empty() {
            return ObservationTeardownProgress::Blocked;
        }
        if let Some(source) = self.resources.observation.as_mut() {
            if source.publication_pending() || source.subscriptions() != 0 {
                return ObservationTeardownProgress::Blocked;
            }
        }
        // These are original sealed neutral read observations, not rich Task
        // owners. Retire one indexed snapshot per charged metadata unit.
        for _ in 0..budget {
            if self.retired_task_reads.pop_first().is_none() {
                break;
            }
        }
        if self.retired_task_reads.is_empty() {
            ObservationTeardownProgress::Complete
        } else if budget != 0 {
            ObservationTeardownProgress::MoreReady
        } else {
            ObservationTeardownProgress::Blocked
        }
    }
}
