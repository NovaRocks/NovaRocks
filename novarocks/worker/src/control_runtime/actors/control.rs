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

//! Low-frequency directory decisions share the same step/guard
//! handoff and scheduler as node executions. There is no task-capacity mailbox hop.
use super::input_id;
use super::{RequestMetadata, WorkerAction};
use crate::control_admission::{AdmissionStorage, ScopeAdmissionPort};
use novarocks_control_runtime::{
    actor::{Actor, ActorStep},
    actor_turn::InputAuthor,
    transaction::ScopeHandle,
};
use novarocks_control_runtime_core::{
    effect::{EffectDescriptor, EffectKind},
    identity::{ActionId, Generation, InputId, ScopeId, ScopedWorkRef, Tick},
    mailbox::InputEnvelope,
};
use novarocks_worker_decisions::{
    control::{ControlCore, ControlEffect, ControlInput},
    retention::MonotonicInstant,
};
use std::{collections::BTreeMap, time::Duration};

#[derive(Debug)]
pub(crate) enum ControlMessage {
    Command {
        work: ScopedWorkRef,
        request: Option<RequestMetadata>,
        command: ControlInput,
    },
    /// A payload forwarded through the runtime's original metadata ticket.
    Metadata(ControlInput),
    Timer,
}

pub(crate) struct ControlActor {
    core: ControlCore,
    scope: ScopeHandle,
    runtime_generation: Generation,
    storage: AdmissionStorage,
    timer_work: ScopedWorkRef,
    lifetime_work: ScopedWorkRef,
    request_authors: BTreeMap<InputId, InputAuthor>,
}
impl ControlActor {
    pub(crate) const BATCH_SLOTS: usize = 1;
    pub(crate) const BATCH_COST: usize = 1;
    #[cfg(test)]
    pub(crate) const TURN_BUDGET: usize = 4 * (Self::BATCH_COST + 1);
    pub(crate) fn new(
        core: ControlCore,
        scope: ScopeHandle,
        storage: AdmissionStorage,
        timer_work: ScopedWorkRef,
        lifetime_work: ScopedWorkRef,
    ) -> Self {
        assert_eq!(timer_work.scope, scope.id(), "original Root timer scope");
        assert_eq!(
            lifetime_work.scope,
            scope.id(),
            "original Root lifetime scope"
        );
        let runtime_generation = scope
            .gates()
            .expect("live process control scope")
            .generation;
        Self {
            core,
            scope,
            runtime_generation,
            storage,
            timer_work,
            lifetime_work,
            request_authors: BTreeMap::new(),
        }
    }
}
impl Actor for ControlActor {
    type Input = ControlMessage;
    type Effect = WorkerAction;
    fn timer_input(_: Tick) -> ControlMessage {
        ControlMessage::Timer
    }
    fn handle(
        &mut self,
        now: Tick,
        envelope: InputEnvelope,
        message: ControlMessage,
        step: &mut ActorStep<'_, WorkerAction>,
    ) {
        let now = MonotonicInstant::from_origin(Duration::from_nanos(now.0));
        assert_eq!(
            matches!(&message, ControlMessage::Metadata(_)),
            step.is_runtime_metadata(),
            "only an original runtime metadata delivery carries a metadata command"
        );
        let (work, request, command) = match message {
            ControlMessage::Command {
                work,
                request,
                command,
            } => (work, request, command),
            ControlMessage::Timer => (self.timer_work, None, ControlInput::Tick),
            ControlMessage::Metadata(command) => (self.timer_work, None, command),
        };
        let mut admission = ScopeAdmissionPort::new(
            self.scope.clone(),
            self.runtime_generation,
            None,
            self.storage.clone(),
        )
        .with_parent(self.lifetime_work.work);
        if let Some(proof) = step.input_author() {
            assert!(
                proof.work() == work
                    || (request.is_none() && !step.is_retained() && work.scope == self.scope.id()),
                "a request keeps its exact author; internal duty stays in the live execution scope"
            );
        }
        if request.is_some() {
            let proof = step
                .input_author()
                .cloned()
                .expect("the original Root R author");
            assert!(
                self.request_authors.insert(envelope.input, proof).is_none(),
                "one original Root R proof"
            );
        }
        let previous_control_retention = self.core.retention_inventory();
        let result = match request {
            Some(request) => self.core.handle_request(
                now,
                RequestBinding {
                    author: work,
                    token: envelope.input,
                    operation: request.operation,
                    deadline: request.deadline,
                }
                .decision_tag(),
                command,
                &mut admission,
            ),
            None => self.core.handle(now, command, &mut admission),
        }
        .unwrap_or_else(|error| {
            self.request_authors.clear();
            panic!("process control input preserves its frozen invariants: {error:?}")
        });
        let control_retention = self.core.retention_inventory();
        let changed = control_retention != previous_control_retention;
        step.reserve_effect_batch(
            result.effects.len() + result.requests.len() + usize::from(changed),
        );
        let mut reservations = BTreeMap::new();
        for guard in admission.take_guards() {
            reservations.insert(
                guard.reservation_id(),
                ScopedWorkRef {
                    scope: guard.scope().id(),
                    work: guard.work_id(),
                },
            );
            if let Err((error, guard)) = step.reservation(guard) {
                drop(guard);
                panic!("process reservation handoff invariant: {error:?}");
            }
        }
        assert!(
            reservations.len() <= 1,
            "one control command can admit only its original node execution materialization"
        );
        let mut next = 0u64;
        let projection = if changed {
            next += 1;
            let id = ActionId::new(next).expect("first directory projection action");
            step.effect(
                EffectDescriptor {
                    id,
                    work,
                    kind: EffectKind::Publication,
                    dependencies: Vec::new(),
                },
                WorkerAction::ControlRetention(
                    super::super::node_metrics::ControlRetentionProjection { control_retention },
                ),
            )
            .unwrap_or_else(|(error, _)| {
                panic!("bounded admission directory projection: {error:?}")
            });
            Some(id)
        } else {
            None
        };
        let mut route_publications = Vec::new();
        for effect in result.effects {
            let dependencies: Vec<_> = projection.into_iter().collect();
            if let ControlEffect::RouteAbort { request, .. } = &effect {
                let token = input_id(request.token);
                let proof = self
                    .request_authors
                    .remove(&token)
                    .expect("original Abort author");
                let original = RequestBinding {
                    author: proof.work(),
                    token,
                    operation: request.operation,
                    deadline: request.deadline,
                };
                next += 1;
                step.effect_from_author(
                    &proof,
                    EffectDescriptor {
                        id: ActionId::new(next).unwrap(),
                        work: proof.work(),
                        kind: EffectKind::Reply,
                        dependencies,
                    },
                    WorkerAction::ForwardAbort(original),
                )
                .unwrap_or_else(|(error, _)| panic!("Abort routing decision: {error:?}"));
                continue;
            }
            let admitted = match &effect {
                ControlEffect::Materialize { reservation, .. } => Some(
                    novarocks_control_runtime_core::identity::ReservationId::new(reservation.get())
                        .expect("registered materialization"),
                ),
                _ => None,
            };
            let kind = if admitted.is_some() {
                EffectKind::Business
            } else {
                match &effect {
                    ControlEffect::RetireReservation(_)
                    | ControlEffect::RemoveHost { .. }
                    | ControlEffect::AbortNodeExecution { .. } => EffectKind::Cleanup,
                    _ => EffectKind::Publication,
                }
            };
            let effect_work = admitted.map_or(work, |id| {
                *reservations
                    .get(&id)
                    .expect("original control guard accompanies its host effect")
            });
            next += 1;
            let id = ActionId::new(next).unwrap();
            if matches!(effect, ControlEffect::Route { .. }) {
                route_publications.push(id);
            }
            step.effect(
                EffectDescriptor {
                    id,
                    work: effect_work,
                    kind,
                    dependencies,
                },
                WorkerAction::Control { effect, admitted },
            )
            .unwrap_or_else(|(error, _)| {
                panic!("bounded process control effect handoff: {error:?}")
            });
        }
        for reply in result.requests {
            next += 1;
            let dependencies = route_publications.clone();
            let proof = self
                .request_authors
                .remove(&input_id(reply.request.token))
                .expect("the pure Root reply returns its original author");
            step.effect_from_author(
                &proof,
                EffectDescriptor {
                    id: ActionId::new(next).unwrap(),
                    work: proof.work(),
                    kind: EffectKind::Reply,
                    dependencies,
                },
                WorkerAction::ControlReply(super::BoundReply::new(&proof, reply.request, reply)),
            )
            .unwrap_or_else(|(error, _)| {
                panic!("bounded process control reply handoff: {error:?}")
            });
        }
    }
    fn next_deadline(&self) -> Option<Tick> {
        self.core
            .next_deadline()
            .map(|at| Tick(u64::try_from(at.since_origin().as_nanos()).unwrap_or(u64::MAX)))
    }
    fn owner_failed(
        scope: ScopeId,
        generation: Generation,
        input: InputEnvelope,
        step: &mut ActorStep<'_, WorkerAction>,
    ) {
        <super::NodeExecutionActor as Actor>::owner_failed(scope, generation, input, step);
    }
}

use crate::control_runtime::request_endpoint::RequestBinding;
