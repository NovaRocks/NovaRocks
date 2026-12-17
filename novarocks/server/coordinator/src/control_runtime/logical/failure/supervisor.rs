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

//! Original credentialed cleanup after the logical Core's immutable fence.
//! Remote dispositions, physical Backend exit and Source retirement are separate.
use super::{
    LogicalFailureCut, LogicalFailureOriginals, LogicalFailureProgressObligation,
    LogicalInfrastructureFailure,
};
use crate::control_runtime::{
    actor::{CoordinatorActor, CoordinatorEffect},
    logical::links::LogicalAttemptLinks,
};
use crate::task_execution::host::port::{AttemptPortEndpoints, PortDeliveryError};
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use novarocks_control_runtime::{
    actor_turn::{ActorRegistration, ActorRuntime, ActorTurnError, EffectTicket},
    publication::FailurePublicationSession,
};
use novarocks_coordination_types::{
    AttemptActivationIdentity, AttemptConvergenceClosure, ExecutionFailure, QueryExecutionError,
};
use novarocks_execution_types::QueryExecutionId;
use novarocks_logical_execution::{
    effect::{BackendEffect, GovernanceEffect},
    input::{BackendFact, GovernanceFact},
};
use novarocks_query::{
    api::logical_runtime::LogicalFuture,
    coordination::executor::{
        BackendCleanupInventory, GovernanceObligationState, GovernanceOwnerState,
    },
};
use std::sync::Arc;

pub(in crate::control_runtime::logical) struct LogicalFailureSupervisor {
    pub(in crate::control_runtime::logical) retain_diagnostics: bool,
    pub(in crate::control_runtime::logical) runtime: ActorRuntime<CoordinatorActor>,
    pub(in crate::control_runtime::logical) registration: ActorRegistration,
    pub(in crate::control_runtime::logical) ticket: Arc<EffectTicket<CoordinatorEffect>>,
    pub(in crate::control_runtime::logical) cut: LogicalFailureCut,
    pub(in crate::control_runtime::logical) observer:
        Option<novarocks_query::coordination::executor::LogicalOwnerFailureObserver>,
    pub(in crate::control_runtime::logical) originals: Option<Arc<dyn LogicalFailureOriginals>>,
    pub(in crate::control_runtime::logical) links: Arc<LogicalAttemptLinks>,
    pub(in crate::control_runtime::logical) progress: Arc<LogicalFailureProgressObligation>,
    pub(in crate::control_runtime::logical) failure: Arc<LogicalInfrastructureFailure>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Job {
    Registry,
    Adopt,
    SealRead(AttemptActivationIdentity),
    Active(AttemptActivationIdentity),
    Dormant(QueryExecutionId),
}
#[derive(Debug)]
struct Remote {
    activation: AttemptActivationIdentity,
    positive: bool,
}
type CleanupJobs = FuturesUnordered<LogicalFuture<'static, (Job, Result<(), QueryExecutionError>)>>;

impl LogicalFailureSupervisor {
    pub(in crate::control_runtime::logical) async fn run(self) {
        let observer = self.observer.clone();
        let deadline = self.cut.absolute;
        let work = Box::pin(self.run_owned());
        if let Some(observer) = observer {
            observer.supervise_cleanup(deadline, work).await;
        } else if let Err(original) = work.await {
            // Only a direct host fixture has no installed query observer.
            let _original = std::mem::ManuallyDrop::new(original);
        }
    }

    /// Keep both originals outside every fallible await. Even an early
    /// request refusal or final governance error must return the same session
    /// and every issued job to the receiver before a destructor can run.
    pub(in crate::control_runtime::logical) async fn run_owned(
        mut self,
    ) -> Result<&'static str, Box<dyn Send>> {
        #[cfg(test)]
        self.failure.observe_cut_for_fixture(self.cut, true);
        #[cfg(test)]
        self.failure
            .observe_cleanup_for_fixture("claim original publication".to_owned());
        let mut session = self
            .runtime
            .claim_failure_publication(&self.ticket)
            .unwrap_or_else(|error| carrier_invariant(error));
        let mut jobs = CleanupJobs::new();
        match std::panic::AssertUnwindSafe(self.run_original(&mut session, &mut jobs))
            .catch_unwind()
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                self.failure.retain_typed(error);
                // A refused operation does not cancel independent jobs which
                // were already issued. This drain shares the outer deadline.
                while let Some((_, result)) = jobs.next().await {
                    if let Err(error) = result {
                        self.failure.retain_typed(error);
                    }
                }
                return Err(Box::new((self, session, jobs)));
            }
            Err(original) => {
                self.failure.retain(original);
                return Err(Box::new((self, session, jobs)));
            }
        }
        session.finish().unwrap_or_else(|(error, original)| {
            std::mem::forget(original);
            carrier_invariant(error)
        });
        if let Some(original) = self
            .runtime
            .take_failure_payload(self.registration.actor())
            .unwrap_or_else(|error| carrier_invariant(error))
        {
            self.failure.retain(original);
        }
        let progress = self.progress.clone();
        // A detached continuation can outlive the original auxiliary job.
        // Release its ticket alias before the Source attempts the final take.
        drop(self);
        progress.observe_governance_completed();
        Ok("logical_cleanup_finished")
    }

    async fn run_original(
        &mut self,
        session: &mut FailurePublicationSession<CoordinatorActor>,
        jobs: &mut CleanupJobs,
    ) -> Result<(), QueryExecutionError> {
        let error = self.failure.error();
        let failure = ExecutionFailure::from_input(
            error
                .execution_failure()
                .expect("original infrastructure error is typed")
                .clone(),
        );
        if let Some(originals) = &self.originals {
            #[cfg(test)]
            self.failure
                .observe_cleanup_for_fixture("notify original application owners".to_owned());
            originals.begin_failure(error.clone());
        }
        let mut issued = Vec::new();
        let mut completed = Vec::new();
        let mut remote = None;
        let mut stopped = Vec::new();
        let mut local_unproven = false;
        let mut adoption_unproven = false;
        let changes = self.links.changes();
        let mut startup_observed = Vec::new();
        loop {
            let fixed_deadline = self
                .observer
                .as_ref()
                .map_or(self.cut.absolute, |observer| {
                    observer.earlier_cleanup_deadline(self.cut.absolute)
                });
            let mut rescan = false;
            let changed = changes.notified();
            let progress = self.progress.changed.notified();
            tokio::pin!(changed, progress);
            changed.as_mut().enable();
            progress.as_mut().enable();
            // Notification futures are enabled before examining the original
            // banks. Their persistent notify_one permits close the last gap.
            let endpoints: Vec<_> = (0..self.links.cleanup_row_count())
                .filter_map(|index| self.links.cleanup_row(index).endpoints)
                .collect();
            let mut watches: FuturesUnordered<
                LogicalFuture<'static, Option<AttemptActivationIdentity>>,
            > = FuturesUnordered::new();
            for endpoint in &endpoints {
                let endpoint = endpoint.clone();
                let requests = endpoint.clone();
                watches.push(Box::pin(async move {
                    requests.requests.changed().await;
                    None
                }));
                let facts = endpoint.clone();
                watches.push(Box::pin(async move {
                    facts.facts.changed().await;
                    None
                }));
                if !stopped.contains(&endpoint.activation())
                    && !startup_observed.contains(&endpoint.activation())
                {
                    watches.push(Box::pin(async move {
                        let mut startup = endpoint.startup();
                        let _original_status = startup.wait_initialized().await;
                        Some(endpoint.activation())
                    }));
                }
            }
            // Keep original reply rejection live while the same RPC body
            // completes/adopts its activation. No failed Core is consulted.
            self.service_requests(session, &failure, &endpoints, &mut stopped, &[])?;
            let mut deadline = None;
            if let Some(originals) = &self.originals {
                let backend = originals;
                if !issued.contains(&Job::Registry) {
                    issued.push(Job::Registry);
                    let backend = backend.clone();
                    jobs.push(Box::pin(async move {
                        (
                            Job::Registry,
                            backend.close_registry_ingress_after_owner_failure().await,
                        )
                    }));
                }
                if !issued.contains(&Job::Adopt) {
                    issued.push(Job::Adopt);
                    let backend = backend.clone();
                    jobs.push(Box::pin(async move {
                        (
                            Job::Adopt,
                            backend
                                .adopt_pending_activation_for_cleanup()
                                .await
                                .map(|_| ()),
                        )
                    }));
                }
                let inventory = backend.cleanup_inventory()?;
                #[cfg(test)]
                self.failure.observe_cleanup_for_fixture(format!(
                    "inspect original endpoints={}, active={:?}, stopped={stopped:?}",
                    endpoints.len(),
                    inventory.active
                ));
                {
                    let mut controls_ready = Vec::new();
                    for endpoint in &endpoints {
                        let active = inventory
                            .active
                            .iter()
                            .find(|row| row.activation == endpoint.activation());
                        if let Some(row) = active
                            && let Some(root) = row.read_root
                            && !row.read_sealed
                        {
                            // The atomic Backend close waits on the SAME
                            // in-flight callback when present, without calling
                            // it again. Do not wait for its header retirement:
                            // that may itself need this child's convergence.
                            let key = Job::SealRead(row.activation);
                            if !issued.contains(&key) {
                                let mut read=novarocks_execution_types::root_lifetime::RootReadConvergence::new(root);
                                // The SAME retained failed-owner proof is this
                                // local termination author; it proves no remote
                                // close, read future exit or delivery settlement.
                                let sealed = read.seal_terminated();
                                let activation = row.activation;
                                let backend = backend.clone();
                                issued.push(key);
                                jobs.push(Box::pin(async move {
                                    let result=match backend.execute_backend(BackendEffect::SealRootRead {activation,sealed}).await {
                                        BackendFact::Applied=>Ok(()),
                                        BackendFact::Failed {failure,..}|BackendFact::RunFailed {failure,..}=>Err(failure.error),
                                        _=>Err(QueryExecutionError::new(novarocks_coordination_types::QueryExecutionErrorKind::InvalidRequest,"original read close returned another backend fact")),
                                    };
                                    (key,result)
                                }));
                            }
                            continue;
                        }
                        if active.is_none()
                            && (!completed.contains(&Job::Adopt) || adoption_unproven)
                        {
                            // A late original activation may still own its row.
                            // Absence before the stable body loan is not proof.
                            continue;
                        }
                        controls_ready.push(endpoint.activation());
                    }
                    self.service_requests(
                        session,
                        &failure,
                        &endpoints,
                        &mut stopped,
                        &controls_ready,
                    )?;
                }
                let governor = originals.governance();
                let obligation = governor.cleanup_inventory();
                remember_completed(&mut remote, obligation)?;
                for row in obligation.as_slice() {
                    if row.state != GovernanceObligationState::Held {
                        continue;
                    }
                    let selected = remote.as_ref().filter(|r| r.activation == row.activation);
                    let positive = match selected {
                        Some(selected) => Some(selected.positive),
                        None => {
                            let original_deadline = inventory
                                .preparation
                                .iter()
                                .find(|p| p.execution == row.activation.execution())
                                .and_then(|p| p.terminal_cut)
                                .map_or(self.cut.remote_deadline, |(_, _, end)| {
                                    end.min(self.cut.remote_deadline)
                                });
                            let absolute = shorten_deadline(
                                self.cut.absolute,
                                self.cut.remote_deadline,
                                original_deadline,
                            )?
                            .min(fixed_deadline);
                            exact_closure(
                                &inventory,
                                row.activation,
                                &endpoints,
                                absolute,
                                &mut deadline,
                            )?
                        }
                    };
                    let Some(positive) = positive else {
                        continue;
                    };
                    if selected.is_none() {
                        remote = Some(Remote {
                            activation: row.activation,
                            positive,
                        });
                    }
                    let effect = if positive {
                        GovernanceEffect::ResolveObligation {
                            activation: row.activation,
                        }
                    } else {
                        GovernanceEffect::EndRemoteTracking {
                            activation: row.activation,
                        }
                    };
                    #[cfg(test)]
                    self.failure.observe_cleanup_for_fixture(format!(
                        "await original governance {effect:?}"
                    ));
                    governance_applied(governor.execute(effect).await)?;
                }
                // Active resources require an immutable original remote
                // disposition; an empty/terminal mailbox never supplies one.
                for row in inventory.active.as_slice() {
                    let key = Job::Active(row.activation);
                    if row.read_root.is_some() && !row.read_sealed {
                        continue;
                    }
                    if issued.contains(&key)
                        || governor.cleanup_inventory().iter().any(|original| {
                            original.activation == row.activation
                                && matches!(
                                    original.state,
                                    GovernanceObligationState::Registering
                                        | GovernanceObligationState::Settling
                                )
                        })
                    {
                        continue;
                    }
                    let selected = remote.as_ref().filter(|r| r.activation == row.activation);
                    let Some(selected) = selected else {
                        // An already settled normal obligation keeps its end;
                        // select cleanup from the actual AP receipt or deadline.
                        let original_deadline = row
                            .terminal_cut
                            .map_or(self.cut.remote_deadline, |(_, end)| {
                                end.min(self.cut.remote_deadline)
                            });
                        let absolute = shorten_deadline(
                            self.cut.absolute,
                            self.cut.remote_deadline,
                            original_deadline,
                        )?
                        .min(fixed_deadline);
                        if let Some(positive) = exact_closure(
                            &inventory,
                            row.activation,
                            &endpoints,
                            absolute,
                            &mut deadline,
                        )? {
                            remote = Some(Remote {
                                activation: row.activation,
                                positive,
                            });
                            rescan = true;
                        }
                        continue;
                    };
                    let positive = selected.positive;
                    let activation = row.activation;
                    let adopted = row.adopted;
                    let cut = self.cut;
                    let backend = backend.clone();
                    issued.push(key);
                    jobs.push(Box::pin(async move {
                        let result = async {
                            backend_applied(
                                backend
                                    .execute_backend(BackendEffect::RecordTerminalCut {
                                        activation,
                                        cut: cut.cut,
                                        remote_deadline: cut.remote_deadline,
                                    })
                                    .await,
                            )?;
                            let effect = if positive {
                                BackendEffect::FinishResources { activation }
                            } else {
                                BackendEffect::AbandonResources { activation }
                            };
                            backend_applied(backend.execute_backend(effect).await)?;
                            if adopted {
                                backend
                                    .retire_adopted_dormant_for_cleanup(activation)
                                    .await?;
                            }
                            Ok(())
                        }
                        .await;
                        (key, result)
                    }));
                }
                for row in inventory.preparation.as_slice() {
                    let key = Job::Dormant(row.execution);
                    if issued.contains(&key)
                        || !completed.contains(&Job::Adopt)
                        || inventory
                            .active
                            .iter()
                            .any(|active| active.activation.execution() == row.execution)
                        || (0..self.links.cleanup_row_count()).any(|index| {
                            let link = self.links.cleanup_row(index);
                            link.activation
                                .is_some_and(|a| a.execution() == row.execution)
                                && !link.activation_exited
                        })
                    {
                        continue;
                    }
                    issued.push(key);
                    let execution = row.execution;
                    let backend = backend.clone();
                    jobs.push(Box::pin(async move {
                        (
                            key,
                            backend.converge_dormant_for_owner_failure(execution).await,
                        )
                    }));
                }
                let unsettled = governor.cleanup_inventory().iter().any(|row| {
                    matches!(
                        row.state,
                        GovernanceObligationState::Held
                            | GovernanceObligationState::Registering
                            | GovernanceObligationState::Settling
                    )
                });
                if local_unproven
                    && (deadline.is_none() || tokio::time::Instant::now() >= fixed_deadline.into())
                {
                    return Err(self.failure.error());
                }
                if self.progress.other_work_exited()
                    && !unsettled
                    && jobs.is_empty()
                    && !local_unproven
                {
                    break;
                }
            } else if self.progress.other_work_exited() {
                break;
            }
            if rescan {
                continue;
            }
            #[cfg(test)]
            self.failure.observe_cleanup_for_fixture(format!("await original events: issued={issued:?}, completed={completed:?}, remote={remote:?}, stopped={stopped:?}, local_unproven={local_unproven}, adoption_unproven={adoption_unproven}"));
            tokio::select! {
                biased;
                result = jobs.next(), if !jobs.is_empty() => { if let Some((key, result)) = result {
                    if let Err(error) = result { if key==Job::Adopt { adoption_unproven=true; } self.failure.retain_typed(error); local_unproven = true; }
                    completed.push(key);
                } },
                () = &mut changed => (),
                () = &mut progress => (),
                observed = watches.next(), if !watches.is_empty() => { if let Some(Some(activation)) = observed { startup_observed.push(activation); } },
                () = async {
                    if let Some(end) = deadline {
                        if let Some(observer) = &self.observer {
                            observer.wait_cleanup_deadline(end).await;
                        } else {
                            tokio::time::sleep_until(end.into()).await;
                        }
                    }
                }, if deadline.is_some() => (),
            }
        }
        if let Some(originals) = &self.originals {
            backend_applied(
                originals
                    .execute_backend(BackendEffect::RetirePreparation)
                    .await,
            )?;
            originals.close_original_body_for_cleanup().await?;
        }
        // Every non-governance alias in the job is now relinquished. The
        // Source independently disposes its SAME App/Tail originals and joins.
        drop(self.originals.take());
        self.progress.request_disposal();
        self.progress.wait_disposed().await;
        if let Some(governance) = self.progress.governance() {
            if governance.stage_held() {
                governance_applied(
                    governance
                        .execute(GovernanceEffect::ReleaseExecutionStage)
                        .await,
                )?;
            }
            if governance.owner_state() != GovernanceOwnerState::Completed {
                governance_applied(
                    governance
                        .execute(GovernanceEffect::CompleteWorkOwner)
                        .await,
                )?;
            }
            drop(governance);
        }
        let governance = self
            .progress
            .take_completed_governance()
            .map_err(|()| self.failure.error())?;
        drop(governance);
        Ok(())
    }
    fn service_requests(
        &self,
        session: &mut FailurePublicationSession<CoordinatorActor>,
        failure: &ExecutionFailure,
        endpoints: &[Arc<AttemptPortEndpoints>],
        stopped: &mut Vec<AttemptActivationIdentity>,
        controls_ready: &[AttemptActivationIdentity],
    ) -> Result<(), QueryExecutionError> {
        if let Some(originals) = &self.originals {
            while originals.fail_one_pending_request() {}
        }
        for endpoint in endpoints {
            // Original pending request replies must precede a StartupReady
            // wait: the startup itself may be awaiting exactly this LP reply.
            loop {
                match endpoint.requests.publish_one_owner_failed(session, failure) {
                    Ok(Some(_)) => (),
                    Ok(None)
                    | Err(
                        crate::task_execution::host::port::requests::RequestError::ReplyBorrowed,
                    ) => break,
                    Err(crate::task_execution::host::port::requests::RequestError::Runtime(
                        ActorTurnError::ActorFailed,
                    )) => break,
                    Err(error) => {
                        return Err(QueryExecutionError::new(
                            novarocks_coordination_types::QueryExecutionErrorKind::Failed,
                            format!("original failed-owner request reply was refused: {error:?}"),
                        ));
                    }
                }
            }
            if stopped.contains(&endpoint.activation())
                || !controls_ready.contains(&endpoint.activation())
            {
                continue;
            }
            if self.links.actual_child_exited(endpoint.activation())
                || self.runtime.failure_proof_for(endpoint.attempt()).is_ok()
            {
                stopped.push(endpoint.activation());
                continue;
            }
            let ready = self
                .originals
                .as_ref()
                .map(|originals| originals.computation_cut(endpoint.activation()))
                .transpose()?
                .flatten();
            let command = crate::task_execution::host::port::control::ConvergenceCommand {
                mode: novarocks_coordination_types::AttemptConvergenceMode::Cleanup,
                remote_deadline: ready.map_or(self.cut.remote_deadline, |cut| {
                    self.cut.remote_deadline.min(cut.convergence_deadline)
                }),
                computation_ready: ready,
                retain_diagnostics: self.retain_diagnostics,
            };
            match endpoint.publish_owner_failed_control(&self.runtime, session, failure, command) {
                Ok(_) => stopped.push(endpoint.activation()),
                Err(PortDeliveryError::StartupPending) => (),
                Err(error) => {
                    return Err(QueryExecutionError::new(
                        novarocks_coordination_types::QueryExecutionErrorKind::Failed,
                        error.to_string(),
                    ));
                }
            }
        }
        Ok(())
    }
}
fn backend_applied(fact: BackendFact) -> Result<(), QueryExecutionError> {
    match fact {
        BackendFact::Failed { failure, .. } | BackendFact::RunFailed { failure, .. } => {
            Err(failure.error)
        }
        _ => Ok(()),
    }
}
fn governance_applied(fact: GovernanceFact) -> Result<(), QueryExecutionError> {
    match fact {
        GovernanceFact::Failed(error) => Err(error),
        _ => Ok(()),
    }
}
fn exact_closure(
    inventory: &BackendCleanupInventory,
    activation: AttemptActivationIdentity,
    endpoints: &[Arc<AttemptPortEndpoints>],
    deadline: std::time::Instant,
    next: &mut Option<std::time::Instant>,
) -> Result<Option<bool>, QueryExecutionError> {
    // Sample before the bank read. A positive receipt arriving in the gap
    // must not lose to a later clock sample after an earlier empty read.
    let expired = tokio::time::Instant::now() >= deadline.into();
    let missing = |next: &mut Option<std::time::Instant>| {
        if expired {
            Some(false)
        } else {
            *next = Some(next.map_or(deadline, |old| old.min(deadline)));
            None
        }
    };
    let Some(receipt) = endpoints
        .iter()
        .find(|endpoint| endpoint.activation() == activation)
        .and_then(|endpoint| endpoint.facts.completion_received_before(deadline))
    else {
        return Ok(missing(next));
    };
    let Some(schedule) = inventory
        .preparation
        .as_ref()
        .filter(|p| p.execution == activation.execution())
        .map(|p| &p.schedule)
    else {
        return Ok(missing(next));
    };
    let valid = closure_matches_roster(schedule.participations(), receipt.closure());
    if receipt.activation() != activation || !valid {
        return Err(QueryExecutionError::new(
            novarocks_coordination_types::QueryExecutionErrorKind::Failed,
            "original AP completion does not match its frozen Backend roster",
        ));
    }
    Ok(Some(matches!(
        receipt.closure().as_ref(),
        AttemptConvergenceClosure::Evidence(_)
    )))
}
fn closure_matches_roster(
    expected: &[novarocks_execution_types::ParticipationRef],
    closure: &AttemptConvergenceClosure,
) -> bool {
    use std::collections::BTreeSet;
    let frozen: BTreeSet<_> = expected.iter().collect();
    if frozen.len() != expected.len() {
        return false;
    }
    match closure {
        AttemptConvergenceClosure::Evidence(rows) => {
            rows.len() == expected.len()
                && rows
                    .iter()
                    .map(|(participation, _)| participation)
                    .collect::<BTreeSet<_>>()
                    == frozen
        }
        AttemptConvergenceClosure::RemoteTrackingEnded {
            exact_participations,
        } => {
            exact_participations.len() == expected.len()
                && exact_participations.iter().collect::<BTreeSet<_>>() == frozen
        }
    }
}

fn carrier_invariant(error: ActorTurnError) -> ! {
    tracing::error!(?error, "original logical failure carrier invariant");
    novarocks_process_stop::stop(
        novarocks_process_stop::Category::SharedCorruption,
        "logical_failure_publication",
        "invalid original logical failure carrier",
    )
}

fn shorten_deadline(
    fixed: std::time::Instant,
    end: novarocks_coordination_types::MonotonicInstant,
    earlier: novarocks_coordination_types::MonotonicInstant,
) -> Result<std::time::Instant, QueryExecutionError> {
    fixed
        .checked_sub(end.since_origin().saturating_sub(earlier.since_origin()))
        .ok_or_else(|| {
            QueryExecutionError::new(
                novarocks_coordination_types::QueryExecutionErrorKind::Failed,
                "original cleanup deadline is outside its backend clock domain",
            )
        })
}

// This consumes only passive facts retained by the original governor. It
// preserves a completed normal-Core disposition; it cannot create one from an
// identity, absence or a new failure observation.
fn remember_completed(
    remote: &mut Option<Remote>,
    row: Option<novarocks_query::coordination::executor::GovernanceObligationSnapshot>,
) -> Result<(), QueryExecutionError> {
    if let Some(row) = row {
        let positive = match row.state {
            GovernanceObligationState::Resolved => true,
            GovernanceObligationState::RemoteTrackingEnded => false,
            _ => return Ok(()),
        };
        if let Some(selected) = remote {
            if selected.activation != row.activation || selected.positive != positive {
                return Err(QueryExecutionError::new(
                    novarocks_coordination_types::QueryExecutionErrorKind::Failed,
                    "original governance settlement changed identity or disposition",
                ));
            }
        } else {
            *remote = Some(Remote {
                activation: row.activation,
                positive,
            });
        }
    }
    Ok(())
}
#[cfg(test)]
mod tests;
