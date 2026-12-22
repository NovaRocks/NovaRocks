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

//! Passive attempt notices and the original host's infrastructure-failure input.

use super::{adapter::AttemptNotice, custody::TransportSourceEvent};
use crate::control_runtime::{
    actor::{CoordinatorActor, CoordinatorEffect, CoordinatorInput},
    host::{
        EffectBindRefusal, EffectExecutor, EffectSource, PendingHandoff, PreparedEffectJob,
        SourceProgress,
    },
};
use novarocks_control_runtime::{
    actor_turn::{
        ActorHostTurn, ActorRegistration, ActorRuntime, ActorTurnError, EffectTicket,
        StandingInputObligation,
    },
    causal_input::CausalInputObligation,
};
use novarocks_control_runtime_core::identity::{InputId, Tick};
use novarocks_coordination_types::AttemptActionId;
#[cfg(test)]
use std::future::pending;

use std::{
    any::Any,
    fmt,
    mem::ManuallyDrop,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::{Notify, watch};

type Original = Box<dyn Any + Send>;

/// The exact failure stays in the original host and is shared with QA health.
/// Loss of a cleanup proof leaves the original captures in custody.
pub(crate) struct AttemptInfrastructureFailure {
    originals: Mutex<Vec<ManuallyDrop<Original>>>,
    notification_refusal: Mutex<Option<ActorTurnError>>,
}

impl fmt::Debug for AttemptInfrastructureFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AttemptInfrastructureFailure")
            .field("notification_refusal", &self.notification_refusal)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for AttemptInfrastructureFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Attempt host retained unresolved infrastructure custody")
    }
}

impl std::error::Error for AttemptInfrastructureFailure {}

/// Raw causes remain observable independently of unresolved resource custody.
/// This fixed record does not block the original host's actual retirement.
struct AttemptRawFailureRecord {
    registration: ActorRegistration,
    original: Mutex<Option<Arc<super::failure_residual::OriginalFailureResidualRecord>>>,
    changed: Notify,
}

#[derive(Clone)]
pub(crate) struct AttemptRawFailurePublisher(Weak<AttemptRawFailureRecord>);

impl AttemptRawFailurePublisher {
    pub(crate) fn matches(&self, original: &ActorRegistration) -> bool {
        self.0
            .upgrade()
            .is_some_and(|record| record.registration.same_registration(original))
    }

    pub(in crate::task_execution::host) fn backing_bytes()
    -> Result<usize, super::observations::ObservationError> {
        Ok(super::observations::backing::arc::<AttemptRawFailureRecord>()?.size())
    }

    pub(crate) fn verdict_committed(
        &self,
        original: &Arc<super::failure_residual::OriginalFailureResidualRecord>,
    ) -> bool {
        let Some(target) = self.0.upgrade() else {
            return false;
        };
        let same = target
            .original
            .lock()
            .expect("original raw verdict notification")
            .as_ref()
            .is_some_and(|row| Arc::ptr_eq(row, original));
        if same {
            target.changed.notify_waiters();
        }
        same
    }

    pub(crate) fn publish(
        &self,
        original: Arc<super::failure_residual::OriginalFailureResidualRecord>,
    ) -> Result<(), Arc<super::failure_residual::OriginalFailureResidualRecord>> {
        let Some(target) = self.0.upgrade() else {
            return Err(original);
        };
        let mut row = target.original.lock().expect("original raw failure record");
        if row.is_some() {
            return Err(original);
        }
        *row = Some(original);
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct AttemptInfrastructureHealth {
    registration: ActorRegistration,
    unresolved: watch::Receiver<Option<Arc<AttemptInfrastructureFailure>>>,
    raw: Arc<AttemptRawFailureRecord>,
}

impl AttemptInfrastructureHealth {
    pub(crate) fn matches(&self, original: &ActorRegistration) -> bool {
        self.registration.same_registration(original)
    }

    pub(crate) fn current_unresolved(&self) -> Option<Arc<AttemptInfrastructureFailure>> {
        self.unresolved.borrow().clone()
    }

    pub(crate) fn raw_record(
        &self,
    ) -> Option<Arc<super::failure_residual::OriginalFailureResidualRecord>> {
        self.raw
            .original
            .lock()
            .expect("original raw failure record")
            .clone()
    }

    /// Preserve the original health error separately from the HostExit fact.
    /// A raw Core panic alone does not claim that local exit is unproven.
    pub(crate) fn exit_failure(
        &self,
    ) -> Option<novarocks_query::api::StatementBackendHealthFailure> {
        use super::failure_residual::ResidualVerdict;
        use novarocks_query::api::StatementBackendHealthFailure;
        if let Some(cause) = self.current_unresolved() {
            return Some(StatementBackendHealthFailure::actual_exit_unproven(
                "Attempt host retained unresolved infrastructure custody",
                cause,
            ));
        }
        let original = self.raw_record()?;
        let detail = match original.verdict()? {
            ResidualVerdict::LocallyProven => return None,
            ResidualVerdict::TypedRefusal => {
                "original attempt failure residual retained a typed refusal"
            }
            ResidualVerdict::UnresolvedLocalCustody => {
                "original attempt failure residual has unproven local custody"
            }
        };
        Some(StatementBackendHealthFailure::actual_exit_unproven(
            detail, original,
        ))
    }

    /// Raw local-custody verdicts and infrastructure errors are independent
    /// original observations. Register before reading either to avoid losing
    /// a verdict while actual HostExit remains blocked by unresolved captures.
    pub(crate) async fn exit_failed(
        &mut self,
    ) -> novarocks_query::api::StatementBackendHealthFailure {
        let raw = self.raw.clone();
        let mut unresolved_closed = false;
        loop {
            let changed = raw.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(original) = self.exit_failure() {
                return original;
            }
            tokio::select! {
                _ = changed => {},
                result = self.unresolved.changed(), if !unresolved_closed => {
                    unresolved_closed = result.is_err();
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn failed(&mut self) -> Arc<AttemptInfrastructureFailure> {
        loop {
            if let Some(original) = self.unresolved.borrow_and_update().clone() {
                return original;
            }
            if self.unresolved.changed().await.is_err() {
                pending().await
            }
        }
    }
}

/// Terminal and diagnostics notices observe facts already applied by Core.
/// The typed AbortSettlement is delivered by its QA Source. Retirement of
/// protocol authorization has no corresponding queue in this host; the
/// original QA call has already applied its settlement.
pub(crate) fn report_notice(notice: &AttemptNotice) {
    if let Some(failure) = &notice.diagnostic_failure {
        tracing::warn!(?failure, "Attempt diagnostics could not be observed");
    }
    if let Some(failure) = &notice.round_failure {
        tracing::warn!(?failure, "Attempt protocol round failed");
    }
}

pub(crate) struct AttemptAuxiliarySource {
    registration: ActorRegistration,
    input: Option<StandingInputObligation<CoordinatorActor>>,
    health: watch::Sender<Option<Arc<AttemptInfrastructureFailure>>>,
    raw: Arc<AttemptRawFailureRecord>,
    closing: bool,
    transport_drained: bool,
    input_retirement_failed: bool,
}

impl AttemptAuxiliarySource {
    pub(crate) fn new(
        registration: ActorRegistration,
        input: StandingInputObligation<CoordinatorActor>,
    ) -> (Self, AttemptInfrastructureHealth) {
        assert!(input.matches_registration(&registration));
        let (health, observer) = watch::channel(None);
        let raw = Arc::new(AttemptRawFailureRecord {
            registration: registration.clone(),
            original: Mutex::new(None),
            changed: Notify::new(),
        });
        let observed_registration = registration.clone();
        (
            Self {
                registration,
                raw: raw.clone(),
                input: Some(input),
                health,
                closing: false,
                transport_drained: false,
                input_retirement_failed: false,
            },
            AttemptInfrastructureHealth {
                registration: observed_registration,
                unresolved: observer,
                raw,
            },
        )
    }

    pub(crate) fn raw_failure_publisher(&self) -> AttemptRawFailurePublisher {
        AttemptRawFailurePublisher(Arc::downgrade(&self.raw))
    }

    fn retain(&mut self, original: Original) {
        // Read only known metadata from the SAME original before retaining it.
        // Unknown/connector payloads remain opaque; no ownership downcast/Drop.
        #[cfg(test)]
        {
            let value = original.as_ref();
            let first = self.health.borrow().is_none();
            eprintln!(
                "original AP infrastructure custody: actor={:?}, first={first}, original_type={:?}",
                self.registration.actor(),
                value.type_id()
            );
            if first {
                eprintln!(
                    "original AP infrastructure first-cause stack: {}",
                    std::backtrace::Backtrace::force_capture()
                );
            }
            if let Some(error) = value.downcast_ref::<novarocks_control_runtime::causal_input::CausalFillFailure<CoordinatorInput>>() {
                eprintln!("original AP infrastructure causal refusal: error={:?}, predecessor_input={:?}",
                    error.error, error.predecessor_input);
            } else if let Some(error) = value.downcast_ref::<ActorTurnError>() {
                eprintln!("original AP infrastructure actor refusal: {error:?}");
            } else if let Some(error) = value.downcast_ref::<novarocks_control_runtime::transaction::RuntimeError>() {
                eprintln!("original AP infrastructure runtime refusal: {error:?}");
            } else if let Some(error) = value.downcast_ref::<super::custody::CustodyError>() {
                eprintln!("original AP infrastructure exit-custody refusal: {error:?}");
            } else if let Some(error) = value.downcast_ref::<super::observations::ObservationError>() {
                eprintln!("original AP infrastructure observation refusal: {error:?}");
            } else if let Some(error) = value.downcast_ref::<super::publication::PublicationError>() {
                use super::publication::PublicationError as P;
                let kind = match error {
                    P::MissingProfileObserver => "MissingProfileObserver",
                    P::MissingDiagnosticRecords => "MissingDiagnosticRecords",
                    P::MissingOriginalComputationCut => "MissingOriginalComputationCut",
                    P::MissingDiagnosticSources => "MissingDiagnosticSources",
                    P::ForeignOriginalComputationCut => "ForeignOriginalComputationCut",
                    P::ForeignRootFactHandoff => "ForeignRootFactHandoff",
                    P::Protocol(_) => "Protocol",
                    P::Diagnostic(_) => "Diagnostic",
                    P::Observation(_) => "Observation",
                };
                eprintln!("original AP infrastructure publication refusal: {kind}");
            } else if let Some(error) = value.downcast_ref::<EffectBindRefusal>() {
                eprintln!("original AP infrastructure binding refusal: error={:?}, refused_type={:?}",
                    error.error, error.original.as_ref().type_id());
            } else if let Some(error) = value.downcast_ref::<super::custody::ReturnedActorTransportResult>() {
                eprintln!("original AP infrastructure returned transport: effect={:?}, outcome_present={}, withdrawal={:?}",
                    error.effect.protocol.id, error.outcome.is_some(),
                    error.withdrawal.as_ref().and_then(|result| result.as_ref().err()).map(|original| &original.error));
            }
        }
        if let Some(failure) = self.health.borrow().as_ref() {
            failure
                .originals
                .lock()
                .expect("original infrastructure custody")
                .push(ManuallyDrop::new(original));
            return;
        }
        let failure = Arc::new(AttemptInfrastructureFailure {
            originals: Mutex::new(vec![ManuallyDrop::new(original)]),
            notification_refusal: Mutex::new(None),
        });
        // The actor's own input source stays selectable while Core waits on
        // another Source. The original failure never enters the actor mailbox.
        if let Some(input) = &self.input
            && let Err((error, marker)) = input.fill(CoordinatorInput::AttemptInfrastructureFailed)
        {
            assert!(matches!(
                marker,
                CoordinatorInput::AttemptInfrastructureFailed
            ));
            *failure
                .notification_refusal
                .lock()
                .expect("original infrastructure notification") = Some(error);
        }
        self.health.send_replace(Some(failure));
    }

    fn retire_input(&mut self, failed: bool) -> Result<bool, ActorTurnError> {
        let Some(input) = self.input.as_mut() else {
            return Ok(false);
        };
        if !input.retire_ready_after_exit()? {
            if failed {
                match input.take_failed_role_payload() {
                    Ok(Some(marker)) => {
                        marker.dispose()?;
                        return Ok(true);
                    }
                    Ok(None) | Err(ActorTurnError::InputAuthorMismatch) => {}
                    Err(error) => return Err(error),
                }
            }
            return Ok(false);
        }
        input.close_after_exit()?;
        self.input = None;
        Ok(true)
    }
}

impl EffectSource for AttemptAuxiliarySource {
    fn prepay_result(
        &mut self,
        effect: &CoordinatorEffect,
    ) -> Option<CausalInputObligation<CoordinatorActor>> {
        if self.health.borrow().is_none() {
            self.retain(Box::new(effect.clone()));
        }
        None
    }

    fn bind_job(
        &mut self,
        _: &ActorRuntime<CoordinatorActor>,
        _: &ActorHostTurn<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        result: CausalInputObligation<CoordinatorActor>,
    ) -> PreparedEffectJob {
        std::panic::resume_unwind(Box::new((ticket.effect.clone(), result)));
    }

    fn return_unclaimed_result(&mut self, original: CausalInputObligation<CoordinatorActor>) {
        self.retain(Box::new(original));
    }

    fn core_consumed(&mut self, _: &[InputId]) {}

    fn retain_transport_failure(&mut self, original: Original) {
        self.retain(original);
    }

    fn retain_transport_release(&mut self, original: Original) {
        self.retain(original);
    }

    fn transport_event(&mut self, effect: AttemptActionId, original: TransportSourceEvent) {
        self.retain(Box::new((effect, original)));
    }

    fn owner_failed_binding(
        &mut self,
        ticket: EffectTicket<CoordinatorEffect>,
        refused: EffectBindRefusal,
    ) -> Option<crate::control_runtime::host::OriginalUntrackedTransport> {
        self.retain(Box::new((ticket, refused)));
        None
    }

    fn owner_failed_pending(&mut self, original: PendingHandoff) {
        self.retain(Box::new(original));
    }

    fn transport_roles_drained(&mut self) {
        self.transport_drained = true;
    }

    fn close_external(&mut self) {
        self.closing = true;
    }

    fn result_admission_closed(&self) -> bool {
        self.closing || self.health.borrow().is_some()
    }

    fn progress_retirement(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        turn: &ActorHostTurn<CoordinatorActor>,
        _: Tick,
        budget: usize,
    ) -> SourceProgress {
        assert!(turn.matches_registration(&self.registration));
        let mut progressed = false;
        let mut units = 0;
        if self.input.is_some() && self.closing && !self.input_retirement_failed {
            if budget == 0 {
                return SourceProgress {
                    units,
                    progressed,
                    more: true,
                    retired: false,
                };
            }
            units += 1;
            let failed = runtime
                .snapshot(self.registration.actor())
                .expect("original infrastructure registration")
                .failed;
            if self.transport_drained || failed {
                match self.retire_input(failed) {
                    Ok(changed) => progressed = changed,
                    Err(error) => {
                        self.input_retirement_failed = true;
                        self.retain(Box::new(error));
                    }
                }
            }
        }
        SourceProgress {
            units,
            progressed,
            more: progressed,
            retired: self.input.is_none() && self.health.borrow().is_none(),
        }
    }
}

/// All executable purposes bind to their own backend executor. Keep an
/// unsupported handoff intact for the host's failure custodian.
pub(crate) struct AttemptAuxiliaryExecutor;

impl EffectExecutor for AttemptAuxiliaryExecutor {
    fn handoff(&self, original: PreparedEffectJob) -> Result<(), PreparedEffectJob> {
        Err(original)
    }
}
