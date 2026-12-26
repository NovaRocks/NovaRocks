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

//! Select feedback reads and settle the same version through the original FE consumer.

use super::QueryTaskExecution;
use crate::config::TaskUpdateRetryPolicy;
use crate::{
    effect::{AttemptEffect, EffectBody, EffectClass, PumpKind},
    error::TaskExecutionError,
    failure::AttemptFailure,
    input::DynamicFilterRead,
    start::PayloadRef,
};
use novarocks_coordination_types::MonotonicInstant as Time;
use novarocks_coordination_types::{AttemptActionId, AttemptRequestToken};
use novarocks_execution_types::{DomainVersion, TaskIdentity};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Lifecycle {
    #[default]
    Dormant,
    Open,
    Closed,
}

#[derive(Debug, Default)]
struct Cursor {
    advertised: Option<DomainVersion>,
    settled: Option<DomainVersion>,
    flight: Option<Flight>,
    retry_at: Option<Time>,
    backoff: Option<Duration>,
}

#[derive(Clone, Copy, Debug)]
struct Read {
    request: AttemptRequestToken,
    task: TaskIdentity,
    advertised: DomainVersion,
}

#[derive(Clone, Copy, Debug)]
enum Flight {
    Reading(Read),
    Ready {
        read: Read,
        version: DomainVersion,
        feedback: PayloadRef,
    },
    Admitting {
        read: Read,
        version: DomainVersion,
    },
}

#[derive(Clone, Copy, Debug)]
enum Action {
    Start(PayloadRef),
    Stop(PayloadRef),
    Read {
        task: TaskIdentity,
        advertised: DomainVersion,
        acknowledged: Option<DomainVersion>,
    },
    Admit {
        read: Read,
        version: DomainVersion,
        feedback: PayloadRef,
    },
}

// Design: ADR-0396 (docs/adr/ADR-0396-deliver-runtime-filter-feedback-by-original-task.md)
#[derive(Debug, Default)]
pub(super) struct DynamicFeedback {
    source: Option<PayloadRef>,
    lifecycle: Lifecycle,
    cursors: BTreeMap<TaskIdentity, Cursor>,
    ready: BTreeSet<TaskIdentity>,
    deferred: BTreeSet<(Time, TaskIdentity)>,
    retry: TaskUpdateRetryPolicy,
}

impl DynamicFeedback {
    fn next_action(&self, running: bool, now: Time) -> Option<Action> {
        let source = self.source?;
        match (self.lifecycle, running) {
            (Lifecycle::Dormant, true) => return Some(Action::Start(source)),
            (Lifecycle::Open, false) => {
                return (!self
                    .cursors
                    .values()
                    .any(|c| matches!(c.flight, Some(Flight::Admitting { .. }))))
                .then_some(Action::Stop(source));
            }
            (Lifecycle::Open, true) => {}
            _ => return None,
        }
        let task = self
            .deferred
            .first()
            .filter(|(due, _)| *due <= now)
            .map(|(_, task)| *task)
            .or_else(|| self.ready.first().copied())?;
        let cursor = &self.cursors[&task];
        if let Some(Flight::Ready {
            read,
            version,
            feedback,
        }) = cursor.flight
        {
            return Some(Action::Admit {
                read,
                version,
                feedback,
            });
        }
        Some(Action::Read {
            task,
            advertised: cursor.advertised.expect("pending original advertisement"),
            acknowledged: cursor.settled,
        })
    }

    fn refresh(&mut self, task: TaskIdentity) {
        let cursor = &self.cursors[&task];
        if cursor.flight.is_some() || cursor.advertised <= cursor.settled {
            return;
        }
        if let Some(due) = cursor.retry_at {
            self.deferred.insert((due, task));
        } else {
            self.ready.insert(task);
        }
    }

    fn settle(&mut self, task: TaskIdentity, version: DomainVersion) {
        let cursor = self
            .cursors
            .get_mut(&task)
            .expect("original feedback cursor");
        cursor.settled = Some(version);
        cursor.backoff = None;
        self.refresh(task);
    }
}

impl QueryTaskExecution {
    pub(crate) fn bind_dynamic_feedback(
        &mut self,
        source: Option<PayloadRef>,
        retry: TaskUpdateRetryPolicy,
    ) {
        self.dynamic_feedback.retry = retry;
        self.dynamic_feedback.source = source;
    }

    pub(super) fn note_dynamic_advertisement(
        &mut self,
        task: TaskIdentity,
        advertised: Option<DomainVersion>,
    ) {
        let feedback = &mut self.dynamic_feedback;
        if feedback.source.is_none() || feedback.lifecycle == Lifecycle::Closed {
            return;
        }
        let Some(version) = advertised else {
            return;
        };
        let cursor = feedback.cursors.entry(task).or_default();
        if cursor
            .advertised
            .is_some_and(|previous| previous >= version)
        {
            return;
        }
        cursor.advertised = Some(version);
        feedback.refresh(task);
    }

    pub(crate) fn dynamic_feedback_deadline(&self) -> Option<Time> {
        self.dynamic_feedback.deferred.first().map(|(due, _)| *due)
    }

    pub(crate) fn has_dynamic_feedback_work(&self, running: bool) -> bool {
        self.dynamic_feedback
            .next_action(running, self.now)
            .is_some()
    }

    pub(crate) fn advance_dynamic_feedback(
        &mut self,
        running: bool,
        id: AttemptActionId,
        request: AttemptRequestToken,
    ) -> Option<AttemptEffect> {
        let action = self.dynamic_feedback.next_action(running, self.now)?;
        let operation = matches!(action, Action::Read { .. }).then(|| self.issue_operation_id());
        let feedback = &mut self.dynamic_feedback;
        // Every emitted dynamic action has an original Source record to drain.
        // Closing stops selecting new actions and waits for any emitted admission.
        let (body, class) = match action {
            Action::Start(pump) => {
                feedback.lifecycle = Lifecycle::Open;
                (
                    EffectBody::StartPump {
                        pump,
                        kind: PumpKind::DynamicFilters,
                    },
                    EffectClass::Settlement,
                )
            }
            Action::Stop(pump) => {
                feedback.lifecycle = Lifecycle::Closed;
                feedback.cursors.clear();
                feedback.ready.clear();
                feedback.deferred.clear();
                (EffectBody::StopPump { pump }, EffectClass::Cleanup)
            }
            Action::Read {
                task,
                advertised,
                acknowledged,
            } => {
                feedback.ready.remove(&task);
                let cursor = feedback
                    .cursors
                    .get_mut(&task)
                    .expect("selected feedback task");
                if let Some(due) = cursor.retry_at.take() {
                    feedback.deferred.remove(&(due, task));
                }
                cursor.flight = Some(Flight::Reading(Read {
                    request,
                    task,
                    advertised,
                }));
                (
                    EffectBody::ReadDynamicFilters {
                        operation: operation.expect("selected original dynamic read"),
                        request,
                        task,
                        acknowledged,
                        advertised,
                    },
                    EffectClass::Settlement,
                )
            }
            Action::Admit {
                read,
                version,
                feedback: payload,
            } => {
                feedback.ready.remove(&read.task);
                feedback
                    .cursors
                    .get_mut(&read.task)
                    .expect("selected feedback task")
                    .flight = Some(Flight::Admitting { read, version });
                (
                    EffectBody::AdmitDynamicFilterFeedback {
                        request: read.request,
                        task: read.task,
                        version,
                        feedback: payload,
                    },
                    EffectClass::Settlement,
                )
            }
        };
        Some(AttemptEffect { id, body, class })
    }

    pub(crate) fn observe_dynamic_read(
        &mut self,
        request: AttemptRequestToken,
        task: TaskIdentity,
        result: DynamicFilterRead,
    ) -> Option<AttemptFailure> {
        let feedback = &mut self.dynamic_feedback;
        let cursor = feedback.cursors.get_mut(&task)?;
        let Some(Flight::Reading(read)) = cursor.flight else {
            return None;
        };
        if read.request != request {
            return None;
        }
        cursor.flight = None;
        match result {
            DynamicFilterRead::Empty => {
                return Some(AttemptFailure::TaskProtocol(Box::new(
                    TaskExecutionError::Schedule(format!(
                        "dynamic filter read for task {task} returned no domains for advertised version {}",
                        read.advertised
                    )),
                )));
            }
            DynamicFilterRead::Unavailable(_) => {
                let delay = cursor.backoff.unwrap_or(feedback.retry.initial_backoff());
                cursor.retry_at = Some(self.now.saturating_add(delay));
                cursor.backoff = Some(delay.saturating_mul(2).min(feedback.retry.max_backoff()));
                feedback.refresh(task);
            }
            DynamicFilterRead::Available {
                version,
                feedback: payload,
            } => {
                if version < read.advertised {
                    return Some(AttemptFailure::TaskProtocol(Box::new(
                        TaskExecutionError::Schedule(format!(
                            "dynamic filter read for task {task} answered version {} below the advertised version {}",
                            version.get(),
                            read.advertised.get()
                        )),
                    )));
                }
                feedback.ready.insert(task);
                cursor.flight = Some(Flight::Ready {
                    read,
                    version,
                    feedback: payload,
                });
            }
            DynamicFilterRead::Refused(failure) => return Some(failure),
        }
        None
    }

    pub(crate) fn observe_dynamic_admission(
        &mut self,
        request: AttemptRequestToken,
        task: TaskIdentity,
        result: Result<(), AttemptFailure>,
    ) -> Option<AttemptFailure> {
        let feedback = &mut self.dynamic_feedback;
        let cursor = feedback.cursors.get_mut(&task)?;
        let Some(Flight::Admitting { read, version }) = cursor.flight else {
            return None;
        };
        if read.request != request || read.task != task {
            return None;
        }
        cursor.flight = None;
        match result {
            Ok(()) => {
                feedback.settle(task, version);
                None
            }
            Err(failure) => Some(failure),
        }
    }
}

#[cfg(test)]
mod tests;
