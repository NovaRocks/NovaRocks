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

//! The host binds a committed SendBatch to its original queue-stage guard.

use super::{
    ActorSendReports, ActorTransportWork, AdmissionSource, BoundSend, FrozenSendRequests,
    PreparedSendBatch, QueueWindow, SendBindingError, SendKey, prepare_actor_transport,
};
use crate::{
    control_runtime::{
        actor::{CoordinatorActor, CoordinatorEffect},
        host::PreparedEffectJob,
        transport_withdrawal::AttemptEffectEnvelope,
    },
    rpc::{
        apply_send_owner::ApplySendPort,
        transport::Client,
        transport_capacity::{RpcTransportCapacity, TransportCapacityError},
    },
    task_execution::host::failure_lifecycle::LifecycleStarts,
};
use novarocks_attempt::effect::EffectBody;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::{
    actor_turn::{ActorRegistration, ActorRuntime, ActorTurnError, EffectTicket},
    causal_input::CausalInputObligation,
    completion::ReportSlot,
    reported_work::ReportedWork,
    transaction::{RuntimeLedger, ScopeHandle},
};
use novarocks_control_runtime_core::{
    capacity::{ReservationResources, ResourceVector},
    identity::{ConsumerId, ReservationId},
    owned_storage::OwnedSlotNeed,
    scope::WorkKind,
};
use novarocks_coordination_types::MonotonicClock;
use novarocks_rpc_codec::TransportBudget;
use std::sync::Arc;
const ROLE_STORAGE: OwnedSlotNeed = OwnedSlotNeed {
    work_headers: 1,
    completions: 1,
    captures: 1,
    ..OwnedSlotNeed::work_only()
};

/// Track actual work, completion and capture exit. A control send has no
/// queue byte or item reservation and no Workload Control proposal.
pub(super) fn control_work_resources() -> ReservationResources {
    ReservationResources::new(ResourceVector::default(), ROLE_STORAGE)
}

pub(crate) fn send_queue_resources(
    layout: &RpcTransportCapacity,
    backend: WorkerProcessId,
    items: usize,
    bytes: usize,
) -> Result<ReservationResources, TransportCapacityError> {
    let mut resources = layout.queue_resources(backend, items, bytes)?;
    resources.owned_slots = ROLE_STORAGE;
    Ok(resources)
}

#[derive(Clone)]
pub(crate) struct SendContext {
    pub(crate) registration: ActorRegistration,
    pub(crate) ledger: RuntimeLedger,
    pub(crate) scope: ScopeHandle,
    pub(crate) layout: RpcTransportCapacity,
    pub(crate) transport: TransportBudget,
    pub(crate) client: Client,
    pub(crate) apply: ApplySendPort,
    pub(crate) clock: Arc<dyn MonotonicClock>,
    pub(crate) observer: ConsumerId,
}

#[derive(Debug)]
#[allow(
    dead_code,
    reason = "Send preflight preserves the exact original batch or binding failure."
)]
pub(crate) enum SendPreflightError {
    Batch(SendBindingError),
    WrongClient,
    WrongBudget,
    WrongOwner,
    Reports,
}

#[must_use = "an unclaimed send still owns the original result and reports"]
#[allow(
    dead_code,
    reason = "The unclaimed guard returns the original prepared send and its paid position to the Source."
)]
pub(crate) struct SendClaimRefusal {
    pub(crate) error: ActorTurnError,
    pub(crate) prepared: PreparedActorSend,
    pub(crate) result: CausalInputObligation<CoordinatorActor>,
}

/// Ready to claim the same Core guard. No grants, queue partition, report
/// leg or start authority has been spent by the preflight.
pub(crate) struct PreparedActorSend {
    effect: Arc<AttemptEffectEnvelope>,
    batch: PreparedSendBatch,
    context: SendContext,
    reports: Arc<ActorSendReports>,
    lifecycle: Option<LifecycleStarts>,
}

impl PreparedActorSend {
    pub(super) fn abort_receipts(
        &self,
    ) -> Vec<(
        SendKey,
        std::sync::Weak<crate::task_execution::host::port::abort::AbortReceiptSlot>,
    )> {
        self.reports.abort_receipts()
    }

    pub(crate) fn revoke_unused_reports(self) {
        super::send_reports::close_unlaunched(self.reports);
    }
    pub(crate) fn prepare(
        effect: Arc<AttemptEffectEnvelope>,
        requests: &FrozenSendRequests,
        admission: &AdmissionSource,
        context: SendContext,
        reports: Arc<ActorSendReports>,
    ) -> Result<Self, (SendPreflightError, SendContext, Arc<ActorSendReports>)> {
        let prepared = (|| {
            let batch = PreparedSendBatch::resolve(effect.clone(), requests)
                .map_err(SendPreflightError::Batch)?;
            batch
                .check_grants(admission.grants())
                .map_err(SendPreflightError::Batch)?;
            let EffectBody::SendBatch {
                batch: protocol, ..
            } = &effect.protocol.body
            else {
                unreachable!("validated original SendBatch");
            };
            if context.client.worker_process_id() != protocol.backend {
                return Err(SendPreflightError::WrongClient);
            }
            if !context.layout.accepts_transport_budget(context.transport) {
                return Err(SendPreflightError::WrongBudget);
            }
            if !context.scope.belongs_to_ledger(&context.ledger)
                || !context.registration.matches_scope(&context.scope)
                || !admission.matches_scope(&context.scope)
            {
                return Err(SendPreflightError::WrongOwner);
            }
            if !reports.matches(effect.protocol.id, batch.keys(), batch.operations())
                || !reports.matches_receiver(&context.registration)
            {
                return Err(SendPreflightError::Reports);
            }
            Ok(batch)
        })();
        match prepared {
            Ok(batch) => Ok(Self {
                effect,
                batch,
                context,
                reports,
                lifecycle: None,
            }),
            Err(error) => Err((error, context, reports)),
        }
    }

    pub(super) fn with_lifecycle(mut self, original: LifecycleStarts) -> Self {
        self.lifecycle = Some(original);
        self
    }

    pub(super) fn bind_tracked(
        self,
        runtime: &ActorRuntime<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        result: CausalInputObligation<CoordinatorActor>,
        admission: &mut AdmissionSource,
    ) -> Result<
        (
            PreparedEffectJob,
            novarocks_control_runtime::obligation::WorkRetirementObserver,
        ),
        SendClaimRefusal,
    > {
        let EffectBody::SendBatch { batch, reservation } = &self.effect.protocol.body else {
            unreachable!("validated original SendBatch");
        };
        let checked = (|| {
            runtime.validate_registration(&self.context.registration)?;
            if !matches!(&ticket.effect, CoordinatorEffect::Attempt(effect) if Arc::ptr_eq(effect, &self.effect))
                || ticket.actor != self.context.registration.actor()
                || !runtime.owns_scope(ticket.actor, &self.context.scope)?
                || !admission.matches_scope(&self.context.scope)
                || !self
                    .context
                    .registration
                    .matches_input_author(&result.event_author()?)
            {
                return Err(ActorTurnError::ReservationOwnerMismatch);
            }
            self.batch
                .check_grants(admission.grants())
                .map_err(|_| ActorTurnError::InputNotReserved)?;
            match (reservation, batch.control_progress) {
                (Some(token), false) => runtime
                    .take_step_reservation(ticket, ReservationId::new(token.0.get()).unwrap()),
                (None, true) => admission.control_work().map_err(ActorTurnError::Runtime),
                _ => Err(ActorTurnError::ReservationOwnerMismatch),
            }
        })();
        let guard = match checked {
            Ok(guard) => guard,
            Err(error) => {
                return Err(SendClaimRefusal {
                    error,
                    prepared: self,
                    result,
                });
            }
        };

        let kind = if batch.control_progress {
            WorkKind::Settlement
        } else {
            WorkKind::Business
        };
        let (work, mut capacity) = guard.bind(kind).expect("original queue guard kind");
        let header = work.retirement_observer();
        if batch.control_progress {
            let report = ReportSlot::reserve_exit_observer_for_admitted(
                &mut capacity,
                self.context.observer,
            )
            .expect("control Work exit observer");
            let original =
                ReportedWork::try_new(work, capacity, report).expect("original control Work");
            let (operations, keys) = self.batch.into_control();
            let deadline = tokio::time::Instant::now() + operations[0].backend_run_key().1;
            let control = super::send::ControlSend {
                operations,
                keys,
                transport: self.context.transport,
                client: self.context.client,
                clock: self.context.clock,
                generation: ticket.generation,
                deadline,
                lifecycle: self.lifecycle,
                reports: super::send_reports::SendReports::Actor(self.reports),
            };
            let job = prepare_actor_transport(
                self.effect,
                result,
                original,
                self.context.observer,
                |_| ActorTransportWork::Control(Box::new(control)),
            )
            .unwrap_or_else(|refused| std::panic::resume_unwind(Box::new(refused)));
            return Ok((job, header));
        }
        let window = QueueWindow::split(
            &mut capacity,
            self.context.layout.clone(),
            batch.backend,
            batch.operations.len(),
            batch.queued_bytes,
        )
        .expect("original committed queue geometry");
        let report =
            ReportSlot::reserve_exit_observer_for_admitted(&mut capacity, self.context.observer)
                .expect("original guard's paid exit report");
        let original = ReportedWork::try_new(work, capacity, report)
            .expect("same original queue Work and exit report");
        let context = self.context;
        let job = prepare_actor_transport(
            self.effect,
            result,
            original,
            context.observer,
            |registration| {
                let (queue, resolved) = admission
                    .bind_send(self.batch, window, registration)
                    .unwrap_or_else(|refused| std::panic::resume_unwind(Box::new(refused)));
                ActorTransportWork::Send(Box::new(BoundSend {
                    scope_generation: ticket.generation,
                    transport: context.transport,
                    queue,
                    resolved,
                    client: context.client,
                    apply: context.apply,
                    reports: super::send_reports::SendReports::Actor(self.reports),
                    clock: context.clock,
                    lifecycle: self.lifecycle,
                }))
            },
        )
        .unwrap_or_else(|refused| std::panic::resume_unwind(Box::new(refused)));
        Ok((job, header))
    }
}
