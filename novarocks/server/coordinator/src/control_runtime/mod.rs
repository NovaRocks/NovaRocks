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

//! FE composition of the common runtime. The process owns one actual ledger,
//! actor runtime, poller pool, membership service Join and host routing index.
//! N is supplied from the Server's actual data-runtime worker count; this module
//! introduces no poller setting, transport quota, global Work source or alternate
//! process topology. P10a supplies real already-admitted Source implementations.
//!
//! Metrics read the original CR wait and pending-effect observations. Busy
//! reads remain unavailable; no history reconstruction or default count exists.

//! Integration handoff:
//!
//! * P10a implements EffectSource from the actual admitted Source owner. Result
//!   credit is obtained before take_ready; bind_job only moves original guards,
//!   reports, captures and ExitObligation. No descriptor signs another Work.
//! * Executor refusal retains the entire original job/ticket and waits for a
//!   real availability wake. Handoff completion is distinct from physical exit.
//! * Tests exercise three real pollers' same-actor exclusion and paid result
//!   delivery, repeated full-job refusal, original report/custody retirement,
//!   latest membership revision delivery and in-flight member-input closure.
//! * The shutdown test retains original paid roles/captures and both joins
//!   through timeout, then observes real work/role/report exit before joining.
//!   Timeout, cancellation and handoff never supply physical exit evidence.
//! * P11 must connect unexpected member-service Join failure to the existing
//!   application health supervisor while preserving the original Join outcome.
//!   This module does not classify that diagnostic as replacement evidence.
//!
pub(crate) mod actor;
pub(crate) mod host;
pub(crate) mod membership;
pub(crate) mod metrics;

use crate::rpc::data_runtime::CoordinatorDataRuntime;
use crate::task_execution::host::adapter::{
    AttemptActorRegistration, AttemptRegistrationError, PreparedAttemptHost,
};
use crate::task_execution::host::funding::AttemptHostFunding;
use crate::task_execution::host::observations::{
    backing::OBSERVATION_BACKING_BYTES, credits::OBSERVATION_WINDOW_BYTES,
};
use crate::task_execution::host::startup::AttemptStartup;
use crate::task_execution::host::transport::AttemptCallSource;
use actor::{CoordinatorActor, CoordinatorClock};
use host::{HostBinding, HostExit, HostRegistrationRefusal, HostRegistry};
use membership::{
    AttemptMembershipSource, MembershipObserver, MembershipRegistry, MembershipShutdownError,
};
use metrics::{CoordinatorHostObservations, CoordinatorRuntimeMetrics};
use novarocks_control_runtime::{
    actor_turn::{ActorRuntime, Clock, PollerPool},
    history::HistoryCapture,
    observation::RuntimeObservation,
    transaction::{RuntimeError, RuntimeLedger},
};
use novarocks_coordination_types::MonotonicClock;
use novarocks_query::api::WorkerProcessObservationPort;
use novarocks_rpc_codec::TransportBudget;
use prometheus::Registry;
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard},
    time::Instant,
};

pub(crate) struct CoordinatorControlRuntimeConfig {
    pub(crate) termination: novarocks_execution::runtime::termination::Termination,
    /// The actual worker count of the role's data runtime.
    pub(crate) pollers: NonZeroUsize,
    pub(crate) clock: Arc<dyn MonotonicClock>,
    pub(crate) history: Option<HistoryCapture>,
}
#[derive(Debug)]
#[allow(
    dead_code,
    reason = "The application reports the original typed startup failure through Debug."
)]
pub(crate) enum CoordinatorControlStartError {
    Ledger(RuntimeError),
    Pollers(std::io::Error),
}
#[derive(Clone, Copy, Debug)]
#[allow(
    dead_code,
    reason = "The shutdown diagnostic reports each original owner and join state through Debug."
)]
pub(crate) struct CoordinatorShutdownSnapshot {
    pub(crate) actors_drained: bool,
    pub(crate) ledger_drained: bool,
    pub(crate) host_routes_drained: bool,
    pub(crate) membership_routes_drained: bool,
    pub(crate) pollers_joined: bool,
    pub(crate) membership_joined: bool,
    pub(crate) reaper_joined: bool,
}
#[derive(Debug)]
pub(crate) enum CoordinatorShutdownError {
    Pending(CoordinatorShutdownSnapshot),
    Membership(MembershipShutdownError),
}
/// The non-cloneable process owner retains every original physical Join.
pub(crate) struct CoordinatorControlRuntime {
    attempts: Arc<CoordinatorAttemptRuntime>,
    member_observer: MembershipObserver,
    pollers: Option<PollerPool<CoordinatorActor>>,
    membership_joined: bool,
    reaper_joined: bool,
    shutdown_started: bool,
}

/// Attempt registration and its original runtime authorities. Logical
/// launchers borrow this process registration without owning service joins.
pub(crate) struct CoordinatorAttemptRuntime {
    pub(crate) reclaimer: Arc<crate::query_reaper::QueryReaper>,
    pub(crate) termination: novarocks_execution::runtime::termination::Termination,
    registration_open: Mutex<bool>,
    runtime: ActorRuntime<CoordinatorActor>,
    ledger: RuntimeLedger,
    transport_budget: TransportBudget,
    host: Arc<HostRegistry>,
    members: Arc<MembershipRegistry>,
    worker_processes: Arc<dyn WorkerProcessObservationPort>,
    clock: Arc<dyn Clock>,
    observation: RuntimeObservation,
    host_observation: Arc<CoordinatorHostObservations>,
}

/// Keeps process shutdown from fencing the CR and host registries between
/// the original attempt's scope admission and publication of its host.
pub(crate) struct AttemptRegistrationGuard<'a> {
    owner: &'a CoordinatorAttemptRuntime,
    _open: MutexGuard<'a, bool>,
}

#[derive(Debug)]
pub(crate) struct AttemptRegistrationClosed;

impl CoordinatorAttemptRuntime {
    pub(crate) fn begin_attempt_registration(
        &self,
    ) -> Result<AttemptRegistrationGuard<'_>, AttemptRegistrationClosed> {
        let open = self
            .registration_open
            .lock()
            .expect("coordinator registration gate");
        if !*open {
            return Err(AttemptRegistrationClosed);
        }
        Ok(AttemptRegistrationGuard {
            owner: self,
            _open: open,
        })
    }
}

impl AttemptRegistrationGuard<'_> {
    #[cfg(test)]
    pub(crate) fn register_binding(
        &self,
        binding: HostBinding,
        funding: &mut Option<AttemptHostFunding>,
    ) -> Result<HostExit, HostRegistrationRefusal> {
        self.owner.host.register_with_funding(binding, funding)
    }
    pub(crate) fn register_binding_in(
        &self,
        binding: HostBinding,
        funding: &mut Option<AttemptHostFunding>,
        original: &mut Option<HostExit>,
    ) -> Result<(), HostRegistrationRefusal> {
        self.owner
            .host
            .register_with_funding_in(binding, funding, original)
    }
    pub(crate) fn register_attempt(
        &self,
        prepared: PreparedAttemptHost,
        funding: &mut Option<AttemptHostFunding>,
        original: &mut Option<HostExit>,
    ) -> Result<AttemptStartup, (HostRegistrationRefusal, AttemptStartup)> {
        let PreparedAttemptHost {
            mut binding,
            startup,
            membership,
        } = prepared;
        assert!(binding.membership.is_none());
        binding.membership = Some(
            AttemptMembershipSource::new(self.owner.members.clone(), membership.target)
                .with_original_errors(membership.errors),
        );
        self.register_binding_in(binding, funding, original)
            .map_err(|refusal| (refusal, startup.clone()))?;
        Ok(startup)
    }
}

impl CoordinatorControlRuntime {
    pub(crate) fn start(
        config: CoordinatorControlRuntimeConfig,
        data: &CoordinatorDataRuntime,
        coordination: &novarocks_coordination_runtime::CoordinationExecutor,
        worker_processes: Arc<dyn WorkerProcessObservationPort>,
    ) -> Result<Self, CoordinatorControlStartError> {
        let clock: Arc<dyn Clock> = Arc::new(CoordinatorClock(config.clock));
        let observation = RuntimeObservation::new(Some(clock.clone()));
        let ledger = RuntimeLedger::with_measured_dimensions(
            Default::default(),
            [],
            [OBSERVATION_WINDOW_BYTES, OBSERVATION_BACKING_BYTES],
            config.history.clone(),
            observation.clone(),
        )
        .map_err(CoordinatorControlStartError::Ledger)?;
        let runtime = ActorRuntime::with_observation(config.history, observation.clone());
        let host_observation = Arc::new(CoordinatorHostObservations::new(clock.clone()));
        let host = Arc::new(HostRegistry::new(
            runtime.clone(),
            ledger.clone(),
            host_observation.clone(),
        ));
        let members = Arc::new(MembershipRegistry::new());
        let dispatch = host.clone();
        let pollers = PollerPool::start_with_host(
            runtime.clone(),
            clock.clone(),
            config.pollers.get(),
            move |now, turn| dispatch.drive(now, turn),
        )
        .map_err(CoordinatorControlStartError::Pollers)?;
        // The service's actual Join is stored directly in this same owner;
        // creating it adds no query Work that could block ledger drain.
        let member_observer =
            MembershipObserver::start(coordination, worker_processes.clone(), members.clone());
        let attempts = Arc::new(CoordinatorAttemptRuntime {
            reclaimer: Arc::new(crate::query_reaper::QueryReaper::new(
                data.clone(),
                config.termination.clone(),
                coordination,
            )),
            termination: config.termination,
            registration_open: Mutex::new(true),
            runtime,
            ledger,
            transport_budget: data.transport_budget(),
            host,
            members,
            worker_processes,
            clock,
            observation,
            host_observation,
        });
        Ok(Self {
            attempts,
            member_observer,
            pollers: Some(pollers),
            membership_joined: false,
            reaper_joined: false,
            shutdown_started: false,
        })
    }

    pub(crate) fn attempts(&self) -> Arc<CoordinatorAttemptRuntime> {
        self.attempts.clone()
    }

    /// Fence new attempts while existing owners can still publish member
    /// evidence and finish their original workload convergence.
    pub(crate) fn close_registration(&self) {
        *self
            .attempts
            .registration_open
            .lock()
            .expect("coordinator registration gate") = false;
    }
}

impl CoordinatorAttemptRuntime {
    pub(crate) fn prepare_attempt_process_source(
        &self,
        registration: &AttemptActorRegistration,
        parent: &novarocks_control_runtime::obligation::WorkObligation,
        payer: &novarocks_control_runtime::obligation::ReservationObligation,
        observer: novarocks_control_runtime_core::identity::ConsumerId,
    ) -> Result<AttemptCallSource, AttemptRegistrationError> {
        registration.prepare_process_source(
            &self.runtime,
            parent,
            payer,
            observer,
            self.worker_processes.clone(),
            self.clock.clone(),
        )
    }

    pub(crate) fn actor_runtime(&self) -> &ActorRuntime<CoordinatorActor> {
        &self.runtime
    }
    pub(crate) fn ledger(&self) -> &RuntimeLedger {
        &self.ledger
    }
    pub(crate) fn transport_budget(&self) -> TransportBudget {
        self.transport_budget
    }
    pub(crate) fn metrics(&self, registry: &Registry) -> Result<CoordinatorRuntimeMetrics, String> {
        CoordinatorRuntimeMetrics::new(
            registry,
            self.observation.clone(),
            self.host_observation.clone(),
            &self.host,
        )
    }
    fn drained(&self) -> bool {
        self.host.is_empty()
            && self.members.is_empty()
            && self.runtime.is_empty()
            && self.ledger.is_empty()
    }
}

impl CoordinatorControlRuntime {
    fn begin_shutdown(&mut self) {
        if self.shutdown_started {
            return;
        }
        self.close_registration();
        self.attempts.members.close_delivery();
        self.attempts.host.close_registration();
        self.attempts.runtime.close_admission();
        self.attempts.ledger.close_admission();
        self.shutdown_started = true;
    }

    pub(crate) fn membership_has_exited(&self) -> bool {
        !self.shutdown_started && self.member_observer.has_exited()
    }

    /// The Server has exhausted graceful shutdown and committed to process
    /// exit. Preserve the original owners if their actual exit is unresolved.
    pub(crate) fn retain_until_process_exit(mut self) {
        self.begin_shutdown();
        self.member_observer.request_stop();
        std::mem::forget(self);
    }

    pub(crate) fn shutdown_snapshot(&self) -> CoordinatorShutdownSnapshot {
        CoordinatorShutdownSnapshot {
            actors_drained: self.attempts.runtime.is_empty(),
            ledger_drained: self.attempts.ledger.is_empty(),
            host_routes_drained: self.attempts.host.is_empty(),
            membership_routes_drained: self.attempts.members.is_empty(),
            pollers_joined: self.pollers.is_none(),
            membership_joined: self.membership_joined,
            reaper_joined: self.reaper_joined,
        }
    }
    /// A timeout stops waiting and retains this same owner's Sources, scopes,
    /// pollers and original membership Join. It never fabricates physical exit.
    pub(crate) async fn shutdown_until(
        &mut self,
        deadline: Instant,
    ) -> Result<(), CoordinatorShutdownError> {
        self.begin_shutdown();
        loop {
            let changed = self.attempts.host.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.attempts.drained() {
                break;
            }
            tokio::select! {
                _=changed.as_mut()=>{},
                _=tokio::time::sleep_until(tokio::time::Instant::from_std(deadline))=>return Err(CoordinatorShutdownError::Pending(self.shutdown_snapshot())),
            }
        }
        if Instant::now() >= deadline {
            return Err(CoordinatorShutdownError::Pending(self.shutdown_snapshot()));
        }
        if let Some(pollers) = self.pollers.take() {
            match pollers.shutdown() {
                Ok(()) => {}
                Err(original) => {
                    self.pollers = Some(original);
                    return Err(CoordinatorShutdownError::Pending(self.shutdown_snapshot()));
                }
            }
        }
        if !self.attempts.reclaimer.shutdown_until(deadline).await {
            return Err(CoordinatorShutdownError::Pending(self.shutdown_snapshot()));
        }
        self.reaper_joined = true;
        match self.member_observer.shutdown_until(deadline).await {
            Ok(()) => {
                self.membership_joined = true;
                Ok(())
            }
            Err(MembershipShutdownError::Pending) => {
                Err(CoordinatorShutdownError::Pending(self.shutdown_snapshot()))
            }
            Err(error) => {
                self.membership_joined = true;
                Err(CoordinatorShutdownError::Membership(error))
            }
        }
    }
}

pub(crate) mod transport_withdrawal;

#[cfg(test)]
pub(crate) mod installed_subscription_tests;

pub(crate) mod logical;
