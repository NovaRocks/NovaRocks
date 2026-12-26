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

//! A finite, activation-exact handoff between the fixed FA consumer and owner.

use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use novarocks_coordination::PlanSeal;
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::{SafeDetail, TaskIdentity, failure::FailureProjection};
use novarocks_query::api::{ComputationReadySource, QueryExecutionError};
use novarocks_query::execution_error::{
    ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
};
use tokio::sync::Notify;

use crate::query_execution::lifecycle_plan::AttemptCredentialStorage;
use crate::task_execution::profile_diagnostics::ProfileDiagnosticObserver;
use crate::task_execution::protocol_facts::AttemptProtocolFactsReceiver;

/// These are the original attempt's concrete receiving capabilities. This
/// container neither grants Ready nor authorizes publication by itself.
pub(crate) struct AttemptHandoffResources {
    protocol: AttemptProtocolFactsReceiver,
    credentials: Option<Arc<AttemptCredentialStorage>>,
    profile: Option<ProfileDiagnosticObserver>,
}

impl AttemptHandoffResources {
    pub(crate) fn new(
        protocol: AttemptProtocolFactsReceiver,
        credentials: Option<Arc<AttemptCredentialStorage>>,
        profile: Option<ProfileDiagnosticObserver>,
    ) -> Self {
        Self {
            protocol,
            credentials,
            profile,
        }
    }
}

pub(crate) struct AttemptConsumerHandoff {
    activation: AttemptActivationIdentity,
    root: TaskIdentity,
    plan: PlanSeal,
    resources: AttemptHandoffResources,
}

impl AttemptConsumerHandoff {
    pub(crate) const fn activation(&self) -> AttemptActivationIdentity {
        self.activation
    }
    pub(crate) const fn root(&self) -> TaskIdentity {
        self.root
    }
    pub(crate) const fn plan(&self) -> PlanSeal {
        self.plan
    }
    pub(crate) fn into_parts(
        self,
    ) -> (
        AttemptProtocolFactsReceiver,
        Option<Arc<AttemptCredentialStorage>>,
        Option<ProfileDiagnosticObserver>,
    ) {
        (
            self.resources.protocol,
            self.resources.credentials,
            self.resources.profile,
        )
    }
}

struct Frozen {
    root: TaskIdentity,
    plan: PlanSeal,
    resources: AttemptHandoffResources,
}

#[derive(Clone, Copy)]
struct ClaimKey {
    activation: AttemptActivationIdentity,
    root: TaskIdentity,
    plan: PlanSeal,
}

impl ClaimKey {
    fn from_source(source: &ComputationReadySource) -> Self {
        Self {
            activation: source.activation(),
            root: source.root(),
            plan: source.plan(),
        }
    }
    fn verify_frozen(self, frozen: &Frozen) -> Result<(), QueryExecutionError> {
        if self.root != frozen.root || self.plan != frozen.plan {
            return Err(handoff_error(
                "internal handoff has a foreign frozen root or plan",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Closed {
    ProducerDropped,
    OwnerConverging,
}

impl Closed {
    fn error(self) -> QueryExecutionError {
        handoff_error(match self {
            Self::ProducerDropped => "the original Handoff producer exited before transfer",
            Self::OwnerConverging => "the original Owner converged before consumer transfer",
        })
    }
}

enum State {
    Reserved,
    Staged(Frozen),
    Bound {
        activation: AttemptActivationIdentity,
        frozen: Frozen,
    },
    Claimed(ClaimKey),
    Closed(Closed),
}

impl State {
    // The cell mutex serializes both moves. Only one can consume the original
    // payload. Do not call user code, notify, await or drop resources under it.
    // A panic leaves a poisoned cell unavailable to bind/claim. Close recovers
    // the guard only to retire any remaining payload, never to reopen the cell.
    fn retire(&mut self, reason: Closed) -> Option<Self> {
        match self {
            Self::Claimed(_) | Self::Closed(_) => None,
            _ => Some(std::mem::replace(self, Self::Closed(reason))),
        }
    }
    fn claim(
        &mut self,
        key: ClaimKey,
    ) -> Result<Option<AttemptConsumerHandoff>, QueryExecutionError> {
        Ok(match &*self {
            State::Reserved => None,
            State::Staged(frozen) => {
                key.verify_frozen(frozen)?;
                None
            }
            State::Bound { activation, frozen } => {
                key.verify_frozen(frozen)?;
                if key.activation != *activation {
                    return Err(handoff_error("internal consumer has a foreign Activation"));
                }
                let State::Bound { frozen, .. } = std::mem::replace(self, State::Claimed(key))
                else {
                    unreachable!("binding checked under the same lock")
                };
                Some(AttemptConsumerHandoff {
                    activation: key.activation,
                    root: frozen.root,
                    plan: frozen.plan,
                    resources: frozen.resources,
                })
            }
            State::Claimed(_) => {
                return Err(handoff_error("the original Handoff was already claimed"));
            }
            State::Closed(reason) => return Err(reason.error()),
        })
    }
}

struct Cell {
    execution: QueryExecutionId,
    state: Mutex<State>,
    changed: Notify,
}

impl Cell {
    /// The consumer keeps any already claimed resources through actual exit.
    fn close(&self, reason: Closed) {
        let retired = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            state.retire(reason)
        };
        self.changed.notify_waiters();
        // An Arc's final destructor may revoke an existing credential route;
        // no resource destructor runs while a handoff lock is held.
        drop(retired);
    }
}

#[derive(Default)]
struct Mailbox {
    // Reservation is permanent, including after close or transfer.
    offer: OnceLock<Arc<Cell>>,
}

/// Strong custody of the original directory, held by the prepared computation.
pub(crate) struct AttemptHandoffOfferPort {
    mailbox: Arc<Mailbox>,
}
/// Only the fixed consumer receives this endpoint. It cannot reserve, stage,
/// bind or redirect an attempt.
pub(crate) struct AttemptHandoffClaimPort {
    mailbox: Arc<Mailbox>,
}

impl std::fmt::Debug for AttemptHandoffClaimPort {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AttemptHandoffClaimPort")
            .finish_non_exhaustive()
    }
}

pub(crate) fn attempt_handoff_mailbox() -> (AttemptHandoffOfferPort, AttemptHandoffClaimPort) {
    let mailbox = Arc::new(Mailbox::default());
    (
        AttemptHandoffOfferPort {
            mailbox: Arc::clone(&mailbox),
        },
        AttemptHandoffClaimPort { mailbox },
    )
}

impl AttemptHandoffOfferPort {
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn shares_directory_for_fixture(&self, claims: &AttemptHandoffClaimPort) -> bool {
        Arc::ptr_eq(&self.mailbox, &claims.mailbox)
    }
    /// A replayable factory can reserve through the original directory without
    /// becoming an owner of its staged attempt resources.
    pub(crate) fn reserve_view(&self) -> AttemptHandoffReserveView {
        AttemptHandoffReserveView {
            mailbox: Arc::downgrade(&self.mailbox),
        }
    }

    #[cfg(test)]
    pub(crate) fn reserve(
        &self,
        execution: QueryExecutionId,
    ) -> Result<AttemptHandoffProducer, QueryExecutionError> {
        self.mailbox.reserve(execution)
    }
}

#[derive(Clone)]
pub(crate) struct AttemptHandoffReserveView {
    mailbox: Weak<Mailbox>,
}
impl AttemptHandoffReserveView {
    pub(crate) fn reserve_in(
        &self,
        execution: QueryExecutionId,
        target: &mut Option<AttemptHandoffProducer>,
    ) -> Result<(), QueryExecutionError> {
        self.mailbox
            .upgrade()
            .ok_or_else(|| handoff_error("the original handoff directory has exited"))?
            .reserve_in(execution, target)
    }
}

impl Mailbox {
    #[cfg(test)]
    pub(crate) fn reserve(
        &self,
        execution: QueryExecutionId,
    ) -> Result<AttemptHandoffProducer, QueryExecutionError> {
        let mut target = None;
        self.reserve_in(execution, &mut target)?;
        Ok(target.unwrap())
    }
    pub(crate) fn reserve_in(
        &self,
        execution: QueryExecutionId,
        target: &mut Option<AttemptHandoffProducer>,
    ) -> Result<(), QueryExecutionError> {
        if target.is_some() {
            return Err(handoff_error("original handoff receiver is occupied"));
        }
        let cell = Arc::new(Cell {
            execution,
            state: Mutex::new(State::Reserved),
            changed: Notify::new(),
        });
        self.offer
            .set(Arc::clone(&cell))
            .map_err(|_| handoff_error("original handoff was already reserved"))?;
        *target = Some(AttemptHandoffProducer { cell });
        Ok(())
    }
}

/// Move-only and private to the original behavior. Binding records the
/// exact activation already issued to that original factory; it grants no work.
pub(crate) struct AttemptHandoffProducer {
    cell: Arc<Cell>,
}

impl AttemptHandoffProducer {
    pub(crate) fn stage(
        &mut self,
        execution: QueryExecutionId,
        root: TaskIdentity,
        plan: PlanSeal,
        resources: AttemptHandoffResources,
    ) -> Result<(), QueryExecutionError> {
        if execution != self.cell.execution || root.query_execution_id() != execution {
            return Err(handoff_error(
                "internal handoff staging differs from its reserved execution",
            ));
        }
        {
            let mut state = self
                .cell
                .state
                .lock()
                .map_err(|_| handoff_error("internal handoff cell lock was poisoned"))?;
            if !matches!(&*state, State::Reserved) {
                return Err(handoff_error(
                    "internal handoff can stage its original resources only once",
                ));
            }
            *state = State::Staged(Frozen {
                root,
                plan,
                resources,
            });
        }
        self.cell.changed.notify_waiters();
        Ok(())
    }

    pub(crate) fn bind(
        &mut self,
        activation: AttemptActivationIdentity,
    ) -> Result<(), QueryExecutionError> {
        if activation.execution() != self.cell.execution {
            return Err(handoff_error(
                "internal handoff activation belongs to another execution",
            ));
        }
        {
            let mut state = self
                .cell
                .state
                .lock()
                .map_err(|_| handoff_error("internal handoff cell lock was poisoned"))?;
            match &*state {
                State::Bound {
                    activation: original,
                    ..
                } if *original == activation => return Ok(()),
                State::Claimed(original) if original.activation == activation => return Ok(()),
                State::Staged(_) => {}
                State::Closed(reason) => return Err(reason.error()),
                _ => {
                    return Err(handoff_error(
                        "internal handoff activation cannot replace its original binding",
                    ));
                }
            }
            let State::Staged(frozen) = std::mem::replace(&mut *state, State::Reserved) else {
                unreachable!("staging checked under the same lock")
            };
            *state = State::Bound { activation, frozen };
        }
        self.cell.changed.notify_waiters();
        Ok(())
    }

    /// Dormant/active convergence calls this before awaiting remote cleanup.
    /// It releases no pump, RPC, CPU receipt, or actual-exit obligation.
    pub(crate) fn retire_unclaimed(&mut self) {
        self.cell.close(Closed::OwnerConverging);
    }
}

impl Drop for AttemptHandoffProducer {
    fn drop(&mut self) {
        self.cell.close(Closed::ProducerDropped);
    }
}

impl AttemptHandoffClaimPort {
    /// Copy only the source's correlation values before returning the future;
    /// the move-only Ready source stays inside the domain consumer. No source
    /// borrow, mutex guard or payload borrow crosses the wait.
    pub(crate) fn claim(
        &self,
        source: &ComputationReadySource,
    ) -> impl Future<Output = Result<AttemptConsumerHandoff, QueryExecutionError>> + Send + 'static
    {
        let key = ClaimKey::from_source(source);
        let mailbox = Arc::clone(&self.mailbox);
        async move { claim_exact(mailbox, key).await }
    }
}

async fn claim_exact(
    mailbox: Arc<Mailbox>,
    key: ClaimKey,
) -> Result<AttemptConsumerHandoff, QueryExecutionError> {
    let cell = mailbox
        .offer
        .get()
        .ok_or_else(|| handoff_error("internal consumer has no original Handoff offer"))?;
    if cell.execution != key.activation.execution()
        || key.root.query_execution_id() != cell.execution
    {
        return Err(handoff_error(
            "internal consumer names a stale or foreign Handoff offer",
        ));
    }
    loop {
        // Register before checking to observe a racing bind or close.
        let notified = cell.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let claimed = {
            let mut state = cell
                .state
                .lock()
                .map_err(|_| handoff_error("internal handoff cell lock was poisoned"))?;
            state.claim(key)?
        };
        if let Some(claimed) = claimed {
            return Ok(claimed);
        }
        notified.await;
    }
}

fn handoff_error(message: &'static str) -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        QueryFailureReason::PreparationProtocol.failure_fact(),
        SafeDetail::truncating(message),
        ExecutionFailureSite::Coordinator,
    ))
}

#[cfg(test)]
mod tests;
