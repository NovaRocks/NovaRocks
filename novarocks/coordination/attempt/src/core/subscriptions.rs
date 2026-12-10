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

//! Route independent read-state inputs and drive original covered subscriptions.

use crate::{
    capacity::StepContext,
    effect::{AttemptEffect, EffectBody, EffectClass},
    error::{ParticipantObservationFailure, TaskExecutionError},
    execution::QueryTaskExecution,
    ids::IdSeed,
    input::{ExecutorFact, ReceivedObservation},
    observation::controller::{
        CoveredSubscription, ObservationDisposition, SubscriptionDirective, SubscriptionStatus,
    },
};
use novarocks_coordination_types::{AttemptActionId, AttemptRequestToken, MonotonicInstant};
use novarocks_execution_contract::ParticipationRef;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

#[derive(Debug)]
struct Row {
    controller: CoveredSubscription,
    deadline: Option<MonotonicInstant>,
    opened: Option<(AttemptActionId, NonZeroU64)>,
}

impl Row {
    fn exhaustion(&self) -> Option<ParticipantObservationFailure> {
        match self.controller.status() {
            SubscriptionStatus::BudgetExhausted => {
                Some(ParticipantObservationFailure::Transport("budget_exhausted"))
            }
            SubscriptionStatus::ConnectionLossExhausted => {
                Some(ParticipantObservationFailure::ConnectionLost)
            }
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SubscriptionExhaustion {
    pub(super) participation: ParticipationRef,
    pub(super) state: ParticipantObservationFailure,
}

#[derive(Debug)]
pub(super) struct Subscriptions {
    rows: BTreeMap<ParticipationRef, Row>,
    due: BTreeSet<(MonotonicInstant, ParticipationRef)>,
    exhausted: BTreeMap<ParticipationRef, ParticipantObservationFailure>,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "the subscription drive moves each open, close, or read effect directly into the actor output"
)]
pub(crate) enum SubscriptionStep {
    Idle,
    Yield,
    Effect(AttemptEffect),
}

impl Subscriptions {
    pub(super) fn new(
        participations: impl Iterator<Item = ParticipationRef>,
        seed: IdSeed,
        error_budget: u32,
    ) -> Result<Self, TaskExecutionError> {
        let rows = participations
            .map(|participation| {
                Ok((
                    participation,
                    Row {
                        controller: CoveredSubscription::new(participation, seed, error_budget)?,
                        deadline: None,
                        opened: None,
                    },
                ))
            })
            .collect::<Result<_, TaskExecutionError>>()?;
        Ok(Self {
            rows,
            due: BTreeSet::new(),
            exhausted: BTreeMap::new(),
        })
    }

    fn update<R>(
        &mut self,
        now: MonotonicInstant,
        participation: ParticipationRef,
        apply: impl FnOnce(&mut Row) -> Result<R, TaskExecutionError>,
    ) -> Result<(R, Option<SubscriptionExhaustion>), TaskExecutionError> {
        let row = self
            .rows
            .get_mut(&participation)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        let prior_exhaustion = row.exhaustion();
        let result = apply(row);
        let deadline = row.controller.next_deadline(now);
        if row.deadline != deadline {
            if let Some(old) = row.deadline {
                self.due.remove(&(old, participation));
            }
            if let Some(next) = deadline {
                self.due.insert((next, participation));
            }
            row.deadline = deadline;
        }
        let exhaustion = row.exhaustion();
        let mut newly_exhausted = None;
        if exhaustion != prior_exhaustion {
            if let Some(state) = exhaustion {
                self.exhausted.insert(participation, state);
                newly_exhausted = Some(SubscriptionExhaustion {
                    participation,
                    state,
                });
            } else {
                self.exhausted.remove(&participation);
            }
        }
        result.map(|value| (value, newly_exhausted))
    }

    /// The frozen roster order also selects previously exhausted rows when
    /// the original root starts waiting for terminal control.
    pub(super) fn first_exhausted(&self) -> Option<SubscriptionExhaustion> {
        self.exhausted
            .first_key_value()
            .map(|(&participation, &state)| SubscriptionExhaustion {
                participation,
                state,
            })
    }

    #[cfg(test)]
    pub(super) fn phase_for_test(
        &self,
        participation: ParticipationRef,
    ) -> (SubscriptionStatus, Option<MonotonicInstant>) {
        let original = &self.rows[&participation];
        (original.controller.status(), original.deadline)
    }

    pub(super) fn activate(
        &mut self,
        now: MonotonicInstant,
        participation: ParticipationRef,
    ) -> Result<(), TaskExecutionError> {
        self.update(now, participation, |row| {
            row.controller.activate();
            Ok(())
        })
        .map(|((), _)| ())
    }

    pub(super) fn stop(
        &mut self,
        now: MonotonicInstant,
        participation: ParticipationRef,
    ) -> Result<(), TaskExecutionError> {
        self.update(now, participation, |row| {
            row.controller.stop();
            Ok(())
        })
        .map(|((), _)| ())
    }

    pub(super) fn reconcile(
        &mut self,
        now: MonotonicInstant,
        participation: ParticipationRef,
    ) -> Result<(), TaskExecutionError> {
        self.update(now, participation, |row| {
            row.controller.reconcile(now);
            Ok(())
        })
        .map(|((), _)| ())
    }

    pub(super) fn observe(
        &mut self,
        now: MonotonicInstant,
        observation: ReceivedObservation,
    ) -> Result<(ObservationDisposition, Option<SubscriptionExhaustion>), TaskExecutionError> {
        self.update(now, observation.participation, |row| {
            let previous = row.controller.status();
            let disposition = row.controller.observe(observation)?;
            if let SubscriptionStatus::Fatal(failure) = row.controller.status()
                && previous != SubscriptionStatus::Fatal(failure)
            {
                return Err(TaskExecutionError::RpcTransport(failure.cause));
            }
            Ok(disposition)
        })
    }

    /// Retain the prior generation's close and actual exit independently. A
    /// stale exit or a result for another effect cannot enable a reconnect.
    pub(super) fn apply_independent(
        &mut self,
        now: MonotonicInstant,
        fact: &ExecutorFact,
    ) -> Result<Option<SubscriptionExhaustion>, TaskExecutionError> {
        let ((), exhaustion) = match *fact {
            ExecutorFact::SubscriptionProgress(phase) => {
                self.update(now, phase.participation, |row| {
                    row.controller.observe_phase(phase)
                })
            }
            ExecutorFact::ReadState(snapshot) => self.update(now, snapshot.participation, |row| {
                row.controller.observe_read_state(snapshot)
            }),
            ExecutorFact::ReadProgress(progress) => {
                self.update(now, progress.participation, |row| {
                    row.controller.observe_read_progress(progress)
                })
            }
            ExecutorFact::SubscriptionExited {
                effect,
                participation,
                generation,
            } => self.update(now, participation, |row| {
                if row.opened == Some((effect, generation)) {
                    row.controller.observe_actual_exit(generation)?;
                    row.opened = None;
                }
                Ok(())
            }),
            _ => Err(TaskExecutionError::UnknownOperation),
        }?;
        Ok(exhaustion)
    }

    pub(super) fn next_deadline(&self) -> Option<MonotonicInstant> {
        self.due.first().map(|&(at, _)| at)
    }

    pub(super) fn advance(
        &mut self,
        execution: &mut QueryTaskExecution,
        now: MonotonicInstant,
        action: AttemptActionId,
        token: AttemptRequestToken,
        context: &mut dyn StepContext,
    ) -> Result<SubscriptionStep, TaskExecutionError> {
        let Some((at, participation)) = self.due.first().copied() else {
            return Ok(SubscriptionStep::Idle);
        };
        if !now.has_reached(at) {
            return Ok(SubscriptionStep::Idle);
        }
        if !context.charge(1) {
            return Ok(SubscriptionStep::Yield);
        }
        let minimum = execution.next_covered_generation(participation)?;
        let directive = self
            .update(now, participation, |row| {
                row.controller.drive(now, minimum, Some(token))
            })?
            .0
            .expect("indexed deadline has a real directive");
        let body = match directive {
            SubscriptionDirective::Open { generation } => {
                let request = execution.begin_covered_subscription(participation, generation)?;
                self.rows
                    .get_mut(&participation)
                    .expect("original subscription")
                    .opened = Some((action, generation));
                EffectBody::OpenSubscription(std::sync::Arc::new(request))
            }
            SubscriptionDirective::Close { generation } => EffectBody::CloseSubscription {
                participation,
                generation,
            },
            SubscriptionDirective::Confirm(request) => EffectBody::ConfirmReadState {
                token: request.token,
                participation: request.participation,
                generation: request.generation,
                requested_at: request.requested_at,
            },
        };
        Ok(SubscriptionStep::Effect(AttemptEffect {
            id: action,
            class: EffectClass::Settlement,
            body,
        }))
    }
}
