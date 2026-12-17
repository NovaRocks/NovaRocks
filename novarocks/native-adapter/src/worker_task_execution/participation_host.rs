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

//! The backend participation side of execution.
//!
//! One establish installs the operation identity, query options,
//! catalog runtimes, a runtime-filter participant, and the query's vended
//! credentials — and establishes their RPC execution resources under the
//! same query options. One release takes the shared facts back and retires idle
//! resources; live fragments and independent type holders retain their own
//! actual responsibilities. This is the only place that owns that
//! pairing, and it owns nothing else: the owner in [`super::registry`] decides
//! *whether* a participation establishes, advances, or retires, and this host only
//! carries out the decision it was handed.
//!
//! # Materialization, stop and release
//!
//! An instance's materialization borrows its original Participation Scope stop view.
//! Abort closes that view before the original M call has exited. Cold provider
//! binding checks it independently of physical release, which still waits for
//! the same M and its captures to retire. The legacy host entrypoint retains its
//! existing release-race rollback. Every installed fact is published into the
//! per-participation record, so either rollback or release takes its actual custody
//! exactly once. Observing stop does not attest release or resource exit.
//!
//! # Lock discipline
//!
//! The per-participation lock is never held across a call into the catalog manager,
//! the runtime-filter participant, or the credential slot. Each of those has
//! its own lock, and the catalog manager calls back into this host through the
//! `active` predicate of an in-flight install, so holding both would invert the
//! order and deadlock.

use novarocks_control_runtime::exit_custody::ExitObligation;
use novarocks_execution::runtime::execution_runtime::ExecutionRuntime;
use novarocks_execution::runtime::participation_resources::ParticipationResources;
use novarocks_worker::{InstanceWorkIssuer, ParticipationInstanceGrant, RuntimeFilterSenderWork};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::mem::ManuallyDrop;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};

use novarocks_connector_api::connector::{ConnectorExecutionRoleBinding, ConnectorStorageResolver};
use novarocks_connector_types::CatalogProperties;
use novarocks_execution_types::CatalogManagementMode;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::task_execution::identity::{ParticipationRef, TaskIdentity};
use novarocks_execution_types::task_execution::operation::ParticipationDomainUpdate;
use novarocks_execution_types::task_execution::status::TaskFailureCategory;
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::domain::{WireCredential, stored_message};
use novarocks_rpc_codec::lifecycle::QueryTerminationReason;
use novarocks_rpc_codec::lifecycle::terminal::QueryTerminalProfileContributionTelemetry;
use tracing::error;

use super::catalog_authority::{
    self, CatalogAuthority, CatalogAuthorityFailure, CatalogInstallation,
};
use super::execution_host::EstablishedQueryOptions;
use crate::runtime_filter_ingress::WorkerRuntimeFilterParticipantAuthority;
use crate::{
    WorkerDataRuntime,
    runtime_filter_feedback::TaskRuntimeFilterFeedbackEgress,
    runtime_filter_install::{
        DecodedRuntimeFilterContribution, decode_runtime_filter_contribution_with_type_creator,
    },
    runtime_filter_participant::RuntimeFilterParticipant,
    runtime_filter_terminal::{
        RUNTIME_FILTER_TERMINAL_CAPTURE_STAGE, capture_runtime_filter_terminal_profile_contribution,
    },
    task_shared_facts::{
        credential_material, query_options, runtime_filter_install, sealed_runtime_filter_evidence,
    },
};
use novarocks_worker::RuntimeFilterContractError;
use novarocks_worker::runtime_filter::domain::BackendParticipantIdentity;
use novarocks_worker::runtime_filter::domain::WorkerCoordinatorFeedbackSink;
use novarocks_worker::{
    CatalogManager, CatalogManagerError, CatalogPruneResult,
    ConnectorExecutionRoleBindingFactorySet, FinalParticipationEvidence, HostRejection,
    ParticipationCredentialSlot, ParticipationHost, ParticipationHostFactory,
    ParticipationHostInstance, ParticipationMaterializationControl, SharedFactsRequest,
};

type RuntimeFilterParticipantInstaller = dyn Fn(
        QueryExecutionId,
        DecodedRuntimeFilterContribution,
        RuntimeFilterSenderWork,
    ) -> Result<Arc<RuntimeFilterParticipant>, RuntimeFilterContractError>
    + Send
    + Sync;

/// The mutable half of one participation's installed facts.
///
/// The credential slot is deliberately *not* in here: it owns its own lock and
/// is replaced atomically by a rotation, so putting it behind this mutex would
/// only serialise rotations against catalog installs for no reason.
#[derive(Default)]
struct ParticipationFacts {
    /// Set by whichever side retires the participation first. An in-flight
    /// `materialize` reads it as its only cancellation signal — it has no
    /// deadline of its own, because the owner's `SharedFactsRequest` carries
    /// none.
    released: bool,
    /// The immutable query contract every task must match before preparation.
    query_options: Option<EstablishedQueryOptions>,
    catalog_authority: Option<CatalogAuthority>,
    /// `None` either because the query installs no runtime filter on this
    /// backend, or because the side that tore the participation down already took it.
    participant: Option<Arc<RuntimeFilterParticipant>>,
    /// The one task carrying this participation's terminal filter feedback to the
    /// coordinator, and the only strong reference to that sink.
    ///
    /// The participant holds it weakly, so this is what keeps it alive. Taking
    /// it at tear-down is what makes a released participation stop publishing rather
    /// than keep a status reporter reachable from a background publisher.
    feedback: Option<Arc<TaskRuntimeFilterFeedbackEgress>>,
}

/// Everything one participation installed on this backend.
struct InstalledParticipation {
    sealed: std::sync::OnceLock<FinalParticipationEvidence>,
    instance_owned: bool,
    credentials: Arc<ParticipationCredentialSlot>,
    facts: Mutex<ParticipationFacts>,
    query_context: Mutex<Option<Arc<ParticipationResources>>>,
    memory_limit: std::sync::OnceLock<Arc<novarocks_memory::AttemptMemoryLimit>>,
}

/// Observe the same release decision as in-flight shared-fact installation.
/// Only the decode frame borrows this participation; returned type storage does not.
struct ParticipationTypeConstructionControl<'a>(&'a InstalledParticipation);
impl novarocks_scalar_types::PureCompileControl for ParticipationTypeConstructionControl<'_> {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        if self.0.is_released() {
            Err(novarocks_scalar_types::CompileControlError::Cancelled)
        } else {
            Ok(())
        }
    }
}

impl InstalledParticipation {
    /// The control decision authorizes this after every producer has stopped.
    /// Rollback and failed-owner cleanup may also arrive here without a normal
    /// decision. They reuse the exact same value if it has already been frozen.
    fn seal(&self, participation: ParticipationRef) -> FinalParticipationEvidence {
        self.sealed
            .get_or_init(|| {
                let participant = self
                    .facts
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .participant
                    .clone();
                match participant {
                    Some(participant) => seal_runtime_filter_evidence(participation, &participant),
                    None => FinalParticipationEvidence::none(),
                }
            })
            .clone()
    }
    fn establishing() -> Self {
        Self {
            instance_owned: false,
            sealed: std::sync::OnceLock::new(),
            credentials: Arc::new(ParticipationCredentialSlot::new()),
            facts: Mutex::new(ParticipationFacts::default()),
            query_context: Mutex::new(None),
            memory_limit: std::sync::OnceLock::new(),
        }
    }

    fn instance_owned() -> Self {
        Self {
            instance_owned: true,
            ..Self::establishing()
        }
    }

    /// A record for a participation the owner released before it was materialized.
    ///
    /// See [`RpcParticipationHost::release`] for why this exists.
    fn released() -> Self {
        Self {
            instance_owned: false,
            sealed: std::sync::OnceLock::new(),
            credentials: Arc::new(ParticipationCredentialSlot::new()),
            query_context: Mutex::new(None),
            memory_limit: std::sync::OnceLock::new(),
            facts: Mutex::new(ParticipationFacts {
                released: true,
                ..ParticipationFacts::default()
            }),
        }
    }

    fn is_released(&self) -> bool {
        self.facts
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .released
    }
}

/// Every participation this host has installed facts for, under both addresses.
///
/// A participation is named by its full reference, but a running task can only
/// name the query execution it belongs to. The owner fences one live participation
/// reference per execution id, so the second index is exact rather than a
/// heuristic — and keeping it here means a task-side lookup is one map probe
/// instead of a scan over every live query.
#[derive(Default)]
struct HostParticipations {
    by_reference: BTreeMap<ParticipationRef, Arc<InstalledParticipation>>,
    by_execution: BTreeMap<QueryExecutionId, ParticipationRef>,
}

impl HostParticipations {
    fn insert(&mut self, participation: ParticipationRef, installed: Arc<InstalledParticipation>) {
        self.by_reference.insert(participation, installed);
        self.by_execution
            .insert(participation.query_execution_id(), participation);
    }

    /// Records that a participation was released before it was ever materialized.
    ///
    /// It is deliberately not put in the execution index: a task must never
    /// resolve a participation that carries no facts and never will.
    fn insert_released_marker(&mut self, participation: ParticipationRef) {
        self.by_reference
            .insert(participation, Arc::new(InstalledParticipation::released()));
    }

    fn remove(&mut self, participation: ParticipationRef) -> Option<Arc<InstalledParticipation>> {
        let installed = self.by_reference.remove(&participation);
        // Only if this exact reference still owns the execution id: a later
        // participation must not lose its index because an older one was reclaimed.
        if self.by_execution.get(&participation.query_execution_id()) == Some(&participation) {
            self.by_execution
                .remove(&participation.query_execution_id());
        }
        installed
    }

    /// Removes a record only while it is still the one the caller installed.
    ///
    /// An unwinding `materialize` must not evict whatever took its place.
    fn remove_if_same(
        &mut self,
        participation: ParticipationRef,
        installed: &Arc<InstalledParticipation>,
    ) {
        if self
            .by_reference
            .get(&participation)
            .is_some_and(|current| Arc::ptr_eq(current, installed))
        {
            self.remove(participation);
        }
    }

    fn get(&self, participation: ParticipationRef) -> Option<&Arc<InstalledParticipation>> {
        self.by_reference.get(&participation)
    }
}

/// The backend's real [`ParticipationHost`].
pub struct RpcParticipationHost {
    queries: crate::rpc_query_context::RpcQueryContextRuntime,
    execution_runtime: Weak<ExecutionRuntime>,
    catalog_manager: Arc<CatalogManager<ConnectorExecutionRoleBinding>>,
    catalog_management_mode: Option<CatalogManagementMode>,
    execution_role_binding_factories: Arc<ConnectorExecutionRoleBindingFactorySet>,
    runtime_filter_installer: Arc<RuntimeFilterParticipantInstaller>,
    catalog_install_runtime: WorkerDataRuntime,
    participations: Mutex<HostParticipations>,
    catalog_metrics_publish: Mutex<()>,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<crate::test_controls::RpcTestControls>>,
    #[cfg(novarocks_dev_controls)]
    observations: Option<Arc<crate::test_observation_controls::WorkerObservationControls>>,
}

impl WorkerRuntimeFilterParticipantAuthority for RpcParticipationHost {
    fn authority_name(&self) -> &'static str {
        "the task participation host"
    }

    fn claim_participant(
        &self,
        participant: BackendParticipantIdentity,
    ) -> Option<Arc<RuntimeFilterParticipant>> {
        self.claim_runtime_filter_participant(participant)
    }
}

impl fmt::Debug for RpcParticipationHost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Only the count. Naming a participation's credential slot here would put a
        // secret one derived `Debug` away, and the slot redacts itself anyway.
        let participations = self
            .participations
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        formatter
            .debug_struct("RpcParticipationHost")
            .field(
                "installed_participations",
                &participations.by_reference.len(),
            )
            .field("material", &"[REDACTED]")
            .finish()
    }
}

/// Snapshot sampled from the original RPC instance records.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RpcQueryExecutionResourceSnapshot {
    pub active_contexts: usize,
    pub active_fragments: usize,
}

impl RpcParticipationHost {
    pub(crate) fn shorten_query_deadline(
        &self,
        participation: ParticipationRef,
        deadline: std::time::Instant,
    ) {
        let Ok(installed) = self.active_participation(participation) else {
            return;
        };
        let clock = installed
            .facts
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .query_options
            .as_ref()
            .and_then(|options| options.runtime().query_deadline.clone());
        if let Some(clock) = clock
            && clock.shorten(deadline)
            && let Some(runtime) = self.execution_runtime.upgrade()
        {
            runtime.query_deadline_shortened(&clock);
        }
    }

    pub fn query_resource_snapshot(&self) -> RpcQueryExecutionResourceSnapshot {
        let records = self
            .participations
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut snapshot = RpcQueryExecutionResourceSnapshot::default();
        for installed in records.by_reference.values() {
            let context = installed
                .query_context
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(context) = context.as_ref() {
                snapshot.active_contexts += 1;
                snapshot.active_fragments += context.active_tasks();
            }
        }
        snapshot
    }

    /// Crate-private because only this process's composition can install a
    /// RPC runtime-filter participant around a Worker participant.
    pub(crate) fn new(
        queries: crate::rpc_query_context::RpcQueryContextRuntime,
        catalog_manager: Arc<CatalogManager<ConnectorExecutionRoleBinding>>,
        execution_role_binding_factories: Arc<ConnectorExecutionRoleBindingFactorySet>,
        runtime_filter_installer: Arc<RuntimeFilterParticipantInstaller>,
        catalog_install_runtime: WorkerDataRuntime,
        execution_runtime: Weak<ExecutionRuntime>,
    ) -> Self {
        Self {
            queries,
            execution_runtime,
            catalog_manager,
            catalog_management_mode: None,
            execution_role_binding_factories,
            runtime_filter_installer,
            catalog_install_runtime,
            participations: Mutex::new(HostParticipations::default()),
            catalog_metrics_publish: Mutex::new(()),
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
            #[cfg(novarocks_dev_controls)]
            observations: None,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_test_controls(
        mut self,
        controls: Option<Arc<crate::test_controls::RpcTestControls>>,
    ) -> Self {
        self.test_controls = controls;
        self
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_observation_controls(
        mut self,
        controls: Option<Arc<crate::test_observation_controls::WorkerObservationControls>>,
    ) -> Self {
        self.observations = controls;
        self
    }

    pub(crate) fn with_catalog_management_mode(
        mut self,
        mode: Option<CatalogManagementMode>,
    ) -> Self {
        self.catalog_management_mode = mode;
        self
    }

    /// The vended-credential authority of one live participation.
    ///
    /// This is the read side of the credential slot: a connector reaching for
    /// scoped storage access resolves it through here, and a participation that was
    /// never established or has already been released has none — there is no
    /// process-level credential to fall back to.
    /// The resolver one established participation installed.
    ///
    /// Named apart from the `TaskParticipationFacts` method of the same shape:
    /// that one is keyed by execution id and refuses when there is no participation,
    /// and two same-named methods keyed differently is how a caller reaches
    /// the wrong one.
    pub fn storage_resolver_for_participation(
        &self,
        participation: ParticipationRef,
    ) -> Option<Arc<dyn ConnectorStorageResolver>> {
        let installed = self
            .participations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(participation)
            .map(Arc::clone)?;
        if installed.is_released() {
            return None;
        }
        Some(Arc::clone(&installed.credentials) as Arc<dyn ConnectorStorageResolver>)
    }

    /// The runtime-filter participant installed for the exact query execution.
    ///
    /// `None` covers both "no filter on this backend" and "the participation is
    /// gone"; the caller decides which of those is an error, because only it
    /// knows whether its plan binds a filter.
    fn participant_for_execution(
        &self,
        execution: QueryExecutionId,
    ) -> Option<Arc<RuntimeFilterParticipant>> {
        let participation = self.participation_for_execution(execution)?;
        let participations = self
            .participations
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let installed = participations.get(participation)?;
        let facts = installed
            .facts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        facts.participant.clone()
    }

    #[cfg(novarocks_dev_controls)]
    fn wait_for_accepted_contribution_retry_rendezvous(&self, participation: ParticipationRef) {
        let participant = {
            let participations = self
                .participations
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let Some(installed) = participations.get(participation) else {
                return;
            };
            let facts = installed
                .facts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            facts.participant.clone()
        };
        if let Some(participant) = participant {
            participant.wait_for_accepted_contribution_retry_rendezvous();
        }
    }

    /// The participant this host installed for the exact attempt.
    ///
    /// This is the read side a peer backend reaches: a runtime-filter envelope
    /// carries a wire participant identity, not an execution id, so the
    /// attempt has to be recovered from the query id and deployment epoch it
    /// does carry. Ownership only — accept, duplicate and reject stay the
    /// participant's own verdict.
    ///
    /// Without this, every cross-backend runtime-filter envelope of a
    /// task-protocol query is refused at the peer: contributions never reach
    /// their aggregator, artifacts never reach their consumers, and each
    /// consumer waits out its whole wait cap before scanning unfiltered.
    pub(crate) fn claim_runtime_filter_participant(
        &self,
        participant: novarocks_worker::runtime_filter::domain::BackendParticipantIdentity,
    ) -> Option<Arc<RuntimeFilterParticipant>> {
        let execution = {
            let participations = self
                .participations
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            participations
                .by_execution
                .keys()
                .copied()
                .find(|execution| {
                    execution.query_id().high() == participant.query_id().high()
                        && execution.query_id().low() == participant.query_id().low()
                        && execution.attempt_id().get() == participant.deployment_epoch()
                })?
        };
        self.participant_for_execution(execution)
    }

    /// Which task carries this participation's dynamic filter feedback.
    ///
    /// This is the supply observable of the backend half of that loop: a sink
    /// that is built and never installed answers `None` here, and no test of
    /// the sink itself can see that.
    pub fn feedback_carrier(&self, execution: QueryExecutionId) -> Option<TaskIdentity> {
        let participation = self.participation_for_execution(execution)?;
        let participations = self
            .participations
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let installed = participations.get(participation)?;
        let facts = installed
            .facts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        facts.feedback.as_ref().map(|sink| sink.as_ref().carrier())
    }

    pub fn participation_for_execution(
        &self,
        execution: QueryExecutionId,
    ) -> Option<ParticipationRef> {
        let participations = self
            .participations
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let participation = *participations.by_execution.get(&execution)?;
        // A capability-owned released row still fences successor allocation,
        // but it is no longer a task-visible installed Participation.
        (!participations.get(participation)?.is_released()).then_some(participation)
    }

    /// Observe the exact participation's facts without holding the registry lock.
    /// Absence alone cannot distinguish a completed release from an admission
    /// disagreement. A retained Arc can also observe release after lookup;
    /// its released flag is direct stop evidence, not an invariant failure.
    fn active_participation(
        &self,
        participation: ParticipationRef,
    ) -> Result<Arc<InstalledParticipation>, HostRejection> {
        let installed = self
            .participations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(participation)
            .map(Arc::clone)
            .ok_or_else(|| {
                participation_facts_rejection(ParticipationFactsFailure::Unavailable(participation))
            })?;
        if installed.is_released() {
            return Err(participation_facts_rejection(
                ParticipationFactsFailure::Released,
            ));
        }
        Ok(installed)
    }

    /// Undoes every installed fact of one participation, exactly once per fact.
    ///
    /// After reusing the frozen evidence, empty the credential slot first so the
    /// window in which secret material is resident is as short as this host can
    /// make it, then the participant is closed, then the catalog leases are
    /// dropped. None of them depend on each other, and by the time a release
    /// runs the owner has already stood every task down.
    fn tear_down(
        &self,
        participation: ParticipationRef,
        installed: &InstalledParticipation,
    ) -> FinalParticipationEvidence {
        let evidence = installed.seal(participation);
        installed.credentials.close();
        let participant = {
            let mut facts = installed
                .facts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            facts.released = true;
            facts.query_options = None;
            // Dropped with the participant: it is the only strong reference to
            // the feedback sink, so releasing the participation is what makes a late
            // publication find nothing to publish through.
            facts.feedback = None;
            facts.participant.take()
        };
        if let Some(participant) = participant {
            close_participant(participation, &participant);
        }
        // Unconditional: a lease may have been taken by an install that is
        // still unwinding, and releasing a query that holds none is a no-op.
        self.catalog_manager
            .release_query(participation.query_execution_id());
        let context = installed
            .query_context
            .lock()
            .expect("original Participation query resources")
            .take();
        if let Some(context) = &context {
            assert_eq!(
                context.active_tasks(),
                0,
                "Release follows actual Task resource retirement"
            );
        }
        #[cfg(novarocks_dev_controls)]
        let memory = context.as_ref().map(|context| {
            let query = context.memory_binding().memory_context().query();
            (
                query.generation(),
                query.accounted_bytes(),
                query.peak_bytes(),
                query.limit_bytes(),
            )
        });
        drop(context);
        #[cfg(novarocks_dev_controls)]
        if let Some((query_generation, accounted_bytes, peak_bytes, limit_bytes)) = memory {
            let execution = participation.query_execution_id();
            tracing::debug!(
                target: "novarocks::query_memory",
                query = %execution.query_id(),
                attempt = execution.attempt_id().get(),
                backend = %participation.worker_process_id(),
                query_generation,
                accounted_bytes,
                peak_bytes,
                limit_bytes,
                "{}", novarocks_observation_markers::QUERY_MEMORY_RELEASED,
            );
        }
        self.publish_catalog_lease_metrics();
        evidence
    }

    /// Publishes this process's catalog lease counts.
    ///
    /// This host is the only owner that takes and releases catalog leases, so
    /// it is the only place that can say what the gauge should read. It is
    /// called after each event that changes the count rather than on a timer:
    /// the manager holds the numbers and nothing else observes them.
    fn publish_catalog_lease_metrics(&self) {
        // Install and release can finish on different threads. Keep the
        // manager snapshot and both gauge writes in one publication order,
        // otherwise an older snapshot may overwrite a later release's zero.
        let _publication = self
            .catalog_metrics_publish
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let snapshot = self.catalog_manager.pin_snapshot();
        novarocks_native_adapter::worker_metrics::publish_backend_query_execution_resource(
            "catalog_query_pins",
            snapshot.query_pins,
        );
        novarocks_native_adapter::worker_metrics::publish_backend_query_execution_resource(
            "catalog_handle_pins",
            snapshot.handle_pins,
        );
    }

    /// Refuses to keep installing into a participation that was retired under us.
    fn still_establishing(&self, installed: &InstalledParticipation) -> Result<(), HostRejection> {
        if installed.is_released() {
            return Err(cancelled_establish());
        }
        Ok(())
    }

    fn install_shared_facts(
        &self,
        instance: &RpcParticipationInstance,
        catalogs: CatalogInstallation,
        contribution: &proto::RuntimeFilterContribution,
        options: EstablishedQueryOptions,
        material: &WireCredential,
        stopped: &dyn Fn() -> bool,
    ) -> Result<(), HostRejection> {
        if stopped() {
            return Err(cancelled_establish());
        }
        let participation = instance.participation;
        let installed: &InstalledParticipation = &instance.installed;
        let issuer: &InstanceWorkIssuer = &instance.issuer;
        let execution_id = participation.query_execution_id();
        let catalog_authority = catalogs.authority();
        if let Some(authority) = catalog_authority.as_ref() {
            authority.validate_credential_owners(material.leases())?;
        }
        if let CatalogInstallation::Static(handles) = &catalogs {
            self.catalog_manager
                .acquire_static_catalogs(execution_id, handles)
                .map_err(|error| {
                    catalog_authority::rejection(CatalogAuthorityFailure::Static(error))
                })?;
        }

        // Credentials first: a catalog runtime is the thing most likely to need
        // scoped storage access, so the authority has to exist before the
        // binding that may reach for it.
        installed.credentials.install(material.leases())?;
        self.still_establishing(installed)?;

        let context = self
            .queries
            .establish_participation_query_resources(
                execution_id,
                options.runtime().as_ref().into(),
                installed
                    .memory_limit
                    .get_or_init(|| Arc::new(novarocks_memory::AttemptMemoryLimit::new())),
            )
            .map_err(|error| {
                HostRejection::from_domain(super::execution_host::failure_category(&error), error)
            })?;
        {
            let facts = installed
                .facts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if facts.released {
                return Err(cancelled_establish());
            }
            let mut resources = installed
                .query_context
                .lock()
                .expect("original Participation query resources");
            assert!(
                resources.is_none(),
                "one original Participation ParticipationResources"
            );
            *resources = Some(context.clone());
        }
        self.still_establishing(installed)?;

        {
            let mut facts = installed
                .facts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if facts.released {
                return Err(cancelled_establish());
            }
            facts.catalog_authority = catalog_authority;
            facts.query_options = Some(options);
        }

        if let Some(decoded) = self.decode_contribution(participation, installed, contribution)? {
            let sender = issuer
                .runtime_filter_sender()
                .map_err(participation_work_rejection)?
                .with_memory_context(Some(context.memory_binding().memory_context()));
            let participant = (self.runtime_filter_installer)(execution_id, decoded, sender)
                .map_err(runtime_filter_rejection)?;
            self.adopt_participant(participation, installed, participant)?;
        }

        match catalogs {
            #[cfg(test)]
            CatalogInstallation::Fixture(catalogs) => {
                self.install_catalogs(execution_id, catalogs, installed, stopped)?
            }
            CatalogInstallation::Static(_) => self.publish_catalog_lease_metrics(),
            CatalogInstallation::DevMemory(_, definitions) => self.install_catalogs(
                execution_id,
                definitions.into_install_properties().collect(),
                installed,
                stopped,
            )?,
        }

        // The last word. Every install above is published in the record by the
        // time this runs, so a release that arrives from here on finds all of
        // them, and one that already ran is seen here and unwound by the caller.
        if stopped() {
            return Err(cancelled_establish());
        }
        self.still_establishing(installed)
    }

    fn decode_contribution(
        &self,
        participation: ParticipationRef,
        installed: &InstalledParticipation,
        contribution: &proto::RuntimeFilterContribution,
    ) -> Result<Option<DecodedRuntimeFilterContribution>, HostRejection> {
        if contribution.participant_id == 0 {
            if contribution.lifecycle.is_some() || contribution.install.is_some() {
                return Err(participation_facts_rejection(
                    ParticipationFactsFailure::InstallWithoutParticipant,
                ));
            }
            return Ok(None);
        }
        let control = ParticipationTypeConstructionControl(installed);
        novarocks_scalar_types::PureCompileControl::checkpoint(
            &control,
            novarocks_scalar_types::CompilePhase::LowerProgram,
            0,
        )
        .map_err(|_| cancelled_establish())?;
        // The original query options installed this policy while the
        // participation established. Validate against those same options.
        let (context, memory_request) = {
            let facts = installed
                .facts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if facts.released {
                return Err(cancelled_establish());
            }
            let options = facts.query_options.as_ref().ok_or_else(|| {
                participation_facts_rejection(ParticipationFactsFailure::QueryOptionsMissing)
            })?;
            let context = installed
                .query_context
                .lock()
                .expect("original query resources")
                .as_ref()
                .cloned()
                .ok_or_else(|| {
                    participation_facts_rejection(ParticipationFactsFailure::Unavailable(
                        participation,
                    ))
                })?;
            (
                context,
                crate::rpc_query_context::QueryMemoryRequest::from(options.runtime().as_ref()),
            )
        };
        self.queries
            .validate_type_construction(context.as_ref(), memory_request)
            .map_err(|error| {
                if installed.is_released() {
                    cancelled_establish()
                } else {
                    HostRejection::from_domain(
                        super::execution_host::failure_category(&error),
                        error,
                    )
                }
            })?;
        let decode = || {
            let creator = crate::type_construction::TypeConstruction::try_with_control(&control)
                .map_err(|cause| participation_type_construction_rejection(&cause))?;
            decoded_contribution(participation.query_execution_id(), contribution, &creator)
        };
        let memory = context.memory_binding();
        let scope = memory.memory_context();
        let contribution = scope.run(decode).map_err(|cause| {
            super::execution_host::execution_rejection(
                novarocks_execution::runtime::task::ExecutionFailure::from_domain(
                    novarocks_memory_failure::CoverageFailure(cause),
                ),
            )
        })??;
        memory
            .check_live_limit()
            .map_err(super::execution_host::execution_rejection)?;
        Ok(contribution)
    }

    /// Publishes a freshly installed participant, or closes it if it lost.
    fn adopt_participant(
        &self,
        participation: ParticipationRef,
        installed: &InstalledParticipation,
        participant: Arc<RuntimeFilterParticipant>,
    ) -> Result<(), HostRejection> {
        let mut facts = installed
            .facts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if facts.released {
            drop(facts);
            // A concurrent release already took the record's participant slot
            // (it was empty), so closing this one is ours to do and cannot
            // double-close.
            close_participant(participation, &participant);
            return Err(cancelled_establish());
        }
        if facts.participant.is_some() {
            drop(facts);
            close_participant(participation, &participant);
            return Err(sealed_participant());
        }
        facts.participant = Some(participant);
        Ok(())
    }

    fn install_catalogs(
        &self,
        execution_id: QueryExecutionId,
        catalogs: Vec<CatalogProperties>,
        installed: &InstalledParticipation,
        stopped: &dyn Fn() -> bool,
    ) -> Result<(), HostRejection> {
        if stopped() {
            return Err(cancelled_establish());
        }
        if catalogs.is_empty() {
            return Ok(());
        }
        // Both branches below take leases, and the loop can take some and
        // then refuse, so the gauge is republished on the way out of every
        // one of them rather than only on success.
        let _publish_on_exit = RepublishCatalogGaugesOnExit(self);
        // The old stack ran every provider bind on this runtime's blocking
        // pool, which also gave the bind an ambient Tokio context. This host is
        // called on a thread the owner chose, so it enters the injected runtime
        // explicitly instead: the guarantee a provider depends on then comes
        // from the runtime it was composed with rather than from whoever
        // happened to call `materialize`.
        let _runtime_context = self.catalog_install_runtime.handle().enter();

        // The whole-set fast path: when every exact runtime is already Ready
        // this leases them in one move and touches no provider. A conflict is
        // propagated rather than demoted to "not ready" — two queries claiming
        // the same catalog handle with different definitions is a real refusal,
        // and retrying it one catalog at a time only reaches the same error
        // more slowly.
        if self
            .catalog_manager
            .try_acquire_ready_catalogs(execution_id, &catalogs)
            .map_err(|error| catalog_rejection(installed, error))?
        {
            return Ok(());
        }

        // Past this point at least one catalog runtime has to be built, so
        // this establish is a cold install. That is the only state the
        // runner-owned rendezvous below is about, and it is the state the
        // marker names.
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = self.observations.as_deref() {
            if let Some(observer) = controls
                .observation_for(
                    novarocks_observation_markers::ObservationAction::CatalogLifecycle.as_str(),
                    execution_id,
                )
                .map_err(|error| {
                    catalog_rejection(
                        installed,
                        CatalogManagerError::materialization_failed(error),
                    )
                })?
            {
                emit_catalog_install_started(observer.as_ref(), execution_id, catalogs.len());
            }
            controls
                .catalog_hold(execution_id, || stopped() || installed.is_released())
                .map_err(|error| {
                    catalog_rejection(
                        installed,
                        CatalogManagerError::materialization_failed(error),
                    )
                })?;
            if controls.catalog_failure(execution_id).map_err(|error| {
                catalog_rejection(
                    installed,
                    CatalogManagerError::materialization_failed(error),
                )
            })? {
                if let Some(observer) = controls
                    .observation_for(
                        novarocks_observation_markers::ObservationAction::CatalogLifecycle.as_str(),
                        execution_id,
                    )
                    .map_err(|error| {
                        catalog_rejection(
                            installed,
                            CatalogManagerError::materialization_failed(error),
                        )
                    })?
                {
                    observer.observe(&format!(
                        "{} execution_id={}:{}:{}",
                        novarocks_observation_markers::CATALOG_INSTALL_FAILED,
                        execution_id.query_id().high(),
                        execution_id.query_id().low(),
                        execution_id.attempt_id().get()
                    ));
                }
                return Err(catalog_rejection(
                    installed,
                    CatalogManagerError::materialization_failed(
                        "runner-injected catalog install failure",
                    ),
                ));
            }
        }

        for properties in catalogs {
            let factories = Arc::clone(&self.execution_role_binding_factories);
            #[cfg(novarocks_dev_controls)]
            let observation = self
                .observations
                .as_deref()
                .map(|controls| {
                    controls.observation_for(
                        novarocks_observation_markers::ObservationAction::CatalogMaterialization
                            .as_str(),
                        execution_id,
                    )
                })
                .transpose()
                .map_err(|error| {
                    catalog_rejection(
                        installed,
                        CatalogManagerError::materialization_failed(error),
                    )
                })?
                .flatten();
            self.catalog_manager
                .ensure_while(
                    execution_id,
                    properties,
                    || !stopped() && !installed.is_released(),
                    move |properties| {
                        factories
                            .bind(
                                properties,
                                #[cfg(novarocks_dev_controls)]
                                observation.clone(),
                            )
                            .map_err(CatalogManagerError::from_materialization)
                    },
                )
                .map_err(|error| catalog_rejection(installed, error))?;
        }
        Ok(())
    }
}

impl RpcParticipationHost {
    /// Takes a released marker without installing anything.
    ///
    /// A marker exists only between a release that arrived before its
    /// establish and the materialize that answers it. Every exit from
    /// `materialize` has to take it, or the marker outlives the attempt.
    fn discard_released_marker(&self, participation: ParticipationRef) {
        let mut participations = self
            .participations
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if participations
            .get(participation)
            .is_some_and(|installed| !installed.instance_owned && installed.is_released())
        {
            participations.remove(participation);
        }
    }
}

/// The one admitted Participation incarnation. Directory retention follows this
/// capability, including every actual in-flight call clone held by its owner.
struct RpcParticipationInstance {
    host: ManuallyDrop<Arc<RpcParticipationHost>>,
    participation: ParticipationRef,
    installed: ManuallyDrop<Arc<InstalledParticipation>>,
    issuer: ManuallyDrop<InstanceWorkIssuer>,
    work: Option<ExitObligation>,
    materialization_started: AtomicBool,
    release_started: AtomicBool,
    release_completed: AtomicBool,
}

impl ParticipationHostFactory for RpcParticipationHost {
    fn create_instance(
        self: Arc<Self>,
        participation: ParticipationRef,
        grant: ParticipationInstanceGrant,
    ) -> Result<Arc<dyn ParticipationHostInstance>, HostRejection> {
        if grant.participation() != participation {
            return Err(participation_facts_rejection(
                ParticipationFactsFailure::InstanceCapabilityRequired,
            ));
        }
        let (installed, work, issuer) = {
            let mut participations = self
                .participations
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if participations.get(participation).is_some() {
                return Err(participation_facts_rejection(
                    ParticipationFactsFailure::AlreadyMaterialized,
                ));
            }
            if participations
                .by_execution
                .contains_key(&participation.query_execution_id())
            {
                return Err(participation_facts_rejection(
                    ParticipationFactsFailure::ExecutionAlreadyInstalled(
                        participation.query_execution_id(),
                    ),
                ));
            }
            let (mut work, issuer) = grant.into_parts();
            if let Err(error) = work.start() {
                work.revoke_unused_and_exit()
                    .expect("refused original instance was never started");
                return Err(participation_work_rejection(
                    novarocks_worker::ParticipationWorkError::Exit(error),
                ));
            }
            let installed = Arc::new(InstalledParticipation::instance_owned());
            participations.insert(participation, Arc::clone(&installed));
            (installed, work, issuer)
        };
        Ok(Arc::new(RpcParticipationInstance {
            host: ManuallyDrop::new(self),
            participation,
            installed: ManuallyDrop::new(installed),
            issuer: ManuallyDrop::new(issuer),
            work: Some(work),
            materialization_started: AtomicBool::new(false),
            release_started: AtomicBool::new(false),
            release_completed: AtomicBool::new(false),
        }))
    }
}

impl ParticipationHostInstance for RpcParticipationInstance {
    fn participation(&self) -> ParticipationRef {
        self.participation
    }

    fn materialize(
        &self,
        request: SharedFactsRequest<'_>,
        control: &dyn ParticipationMaterializationControl,
    ) -> Result<(), HostRejection> {
        if request.participation() != self.participation {
            return Err(participation_facts_rejection(
                ParticipationFactsFailure::WrongInstanceParticipation {
                    expected: self.participation,
                    actual: request.participation(),
                },
            ));
        }
        self.host.still_establishing(&self.installed)?;
        if self.materialization_started.swap(true, Ordering::AcqRel) {
            return Err(participation_facts_rejection(
                ParticipationFactsFailure::AlreadyMaterialized,
            ));
        }
        let result = (|| {
            let options_fingerprint = request.query_options().fingerprint();
            let catalogs = CatalogInstallation::decode(
                request.catalog_binding().as_ref(),
                self.host.catalog_management_mode,
            )?;
            let contribution = runtime_filter_install(request.initial_runtime_filter().as_ref())?;
            let mut options = query_options(request.query_options().as_ref())?;
            options.query_deadline = request
                .query_deadline()
                .map(novarocks_execution::runtime::query_options::InstalledQueryDeadline::new);
            let material = credential_material(request.initial_credential())?;
            self.host.still_establishing(&self.installed)?;
            self.host.install_shared_facts(
                self,
                catalogs,
                contribution,
                EstablishedQueryOptions::new(
                    Arc::new(options),
                    options_fingerprint,
                    request.identity().clone(),
                ),
                material,
                &|| control.is_stopped(),
            )
        })();
        if result.is_err() {
            // R may already have run while M was installing. Repeat only this
            // same instance's rollback; no successor can occupy its directory
            // until the last actual capability owner has exited.
            drop(self.host.tear_down(self.participation, &self.installed));
        }
        result
    }

    fn seal_runtime_filter_evidence(&self) -> FinalParticipationEvidence {
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = &self.host.test_controls {
            crate::task_protocol_fault::hold_on_host(
                controls,
                self.participation,
                novarocks_dev_controls::QueryLifecycleFaultKind::RuntimeFilterSealHold,
                novarocks_observation_markers::PARTICIPATION_RUNTIME_FILTER_SEAL_HELD,
            )
            .expect("authorized RF sealing gate");
        }
        self.installed.seal(self.participation)
    }
    fn release(&self) -> FinalParticipationEvidence {
        if self.release_started.swap(true, Ordering::AcqRel) {
            if !self.release_completed.load(Ordering::Acquire) {
                // Concurrent re-entry or a panicking first release has no
                // positive exit evidence. This API cannot report Unknown.
                std::process::abort();
            }
            return FinalParticipationEvidence::none();
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = &self.host.test_controls {
            crate::task_protocol_fault::hold_on_host(
                controls,
                self.participation,
                novarocks_dev_controls::QueryLifecycleFaultKind::ParticipationCleanupHold,
                novarocks_observation_markers::PARTICIPATION_CLEANUP_HELD,
            )
            .expect("authorized participation cleanup gate");
        }
        let evidence = self.host.tear_down(self.participation, &self.installed);
        self.release_completed.store(true, Ordering::Release);
        evidence
    }

    fn advance_shared_domain(
        &self,
        domain: &ParticipationDomainUpdate,
    ) -> Result<(), HostRejection> {
        self.host
            .apply_shared_domain(self.participation, &self.installed, &self.issuer, domain)
    }
}

impl Drop for RpcParticipationInstance {
    fn drop(&mut self) {
        let released = self.release_completed.load(Ordering::Acquire);
        if released {
            self.host
                .participations
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove_if_same(self.participation, &self.installed);
        }
        let work = self
            .work
            .take()
            .expect("one original instance exit obligation");
        // SAFETY: these fields are initialized once and destroyed only here.
        // ManuallyDrop prevents a second automatic Drop after the exit fact.
        unsafe {
            ManuallyDrop::drop(&mut self.installed);
            ManuallyDrop::drop(&mut self.issuer);
            ManuallyDrop::drop(&mut self.host);
        }
        if released {
            work.exited()
                .expect("original instance exits after its real resources");
        } else {
            // A lost unreleased instance is a real defect. Its retained row
            // and original custody cannot be turned into successful teardown.
            drop(work);
        }
    }
}

/// Republishes the catalog lease gauge when a lease-taking scope exits.
///
/// A cold install can take some leases and then refuse, so the gauge has to
/// be republished on the refusal path too; a guard states that once instead
/// of at every `?`.
struct RepublishCatalogGaugesOnExit<'host>(&'host RpcParticipationHost);

impl Drop for RepublishCatalogGaugesOnExit<'_> {
    fn drop(&mut self) {
        self.0.publish_catalog_lease_metrics();
    }
}

/// This host reconciles catalog reachability because it is this process's only
/// catalog lease owner: it takes the leases on establish and drops them on
/// release, so it is the only owner that can decide what is still needed.
impl novarocks_native_adapter::catalog_prune_rpc::CatalogReachabilityAuthority
    for RpcParticipationHost
{
    fn prune_unreachable_catalogs(
        &self,
        reachable: std::collections::BTreeSet<novarocks_connector_types::CatalogHandle>,
    ) -> CatalogPruneResult {
        let result = self.catalog_manager.prune_unreachable(&reachable);
        self.publish_catalog_lease_metrics();
        result
    }
}

#[cfg(any(test, novarocks_dev_controls))]
impl ParticipationHost for RpcParticipationHost {
    fn materialize(&self, request: SharedFactsRequest<'_>) -> Result<(), HostRejection> {
        let released = self
            .participations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(request.participation())
            .is_some_and(|installed| !installed.instance_owned && installed.is_released());
        let projected = CatalogInstallation::decode(
            request.catalog_binding().as_ref(),
            self.catalog_management_mode,
        )
        .and_then(|_| {
            runtime_filter_install(request.initial_runtime_filter().as_ref())?;
            query_options(request.query_options().as_ref())?;
            credential_material(request.initial_credential())?;
            Ok(())
        });
        self.discard_released_marker(request.participation());
        projected?;
        if released {
            return Err(cancelled_establish());
        }
        Err(participation_facts_rejection(
            ParticipationFactsFailure::InstanceCapabilityRequired,
        ))
    }

    fn release(&self, participation: ParticipationRef) -> FinalParticipationEvidence {
        #[cfg(novarocks_dev_controls)]
        self.wait_for_accepted_contribution_retry_rendezvous(participation);
        let installed = {
            let mut participations = self
                .participations
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if participations
                .get(participation)
                .is_some_and(|owner| owner.instance_owned)
                || participations
                    .by_execution
                    .get(&participation.query_execution_id())
                    .and_then(|owner| participations.get(*owner))
                    .is_some_and(|owner| owner.instance_owned)
            {
                // This temporary legacy API cannot return a typed refusal.
                // Never turn a key-only call into false release evidence.
                std::process::abort();
            }
            match participations.remove(participation) {
                Some(installed) => installed,
                None => {
                    // Nothing is installed under this reference — either this
                    // is a second release, or the owner is releasing a participation
                    // whose `materialize` has not started yet.
                    //
                    // The second case is real: the owner admits
                    // `Establishing -> Aborting`, a participation with no tasks
                    // completes that abort immediately, and it calls `release`
                    // exactly once per participation — so a materialize that then ran
                    // would install facts nothing would ever take back. Leaving
                    // a released marker makes that establish refuse instead.
                    // The marker is consumed by the materialize that follows,
                    // so markers are bounded by in-flight establishes rather
                    // than accumulating.
                    participations.insert_released_marker(participation);
                    self.catalog_manager
                        .release_query(participation.query_execution_id());
                    // Published after this owner's own lock is released: the
                    // metrics layer holds no execution resource references and
                    // must not be reached with one held.
                    drop(participations);
                    self.publish_catalog_lease_metrics();
                    return FinalParticipationEvidence::none();
                }
            }
        };
        self.tear_down(participation, &installed)
    }

    fn advance_shared_domain(
        &self,
        participation: ParticipationRef,
        domain: &ParticipationDomainUpdate,
    ) -> Result<(), HostRejection> {
        let installed = self.active_participation(participation)?;
        if installed.instance_owned {
            return Err(participation_facts_rejection(
                ParticipationFactsFailure::InstanceCapabilityRequired,
            ));
        }
        let _ = domain;
        Err(participation_facts_rejection(
            ParticipationFactsFailure::InstanceCapabilityRequired,
        ))
    }
}

impl RpcParticipationHost {
    fn apply_shared_domain(
        &self,
        participation: ParticipationRef,
        installed: &InstalledParticipation,
        issuer: &InstanceWorkIssuer,
        domain: &ParticipationDomainUpdate,
    ) -> Result<(), HostRejection> {
        self.still_establishing(installed)?;
        match domain {
            // The catalog domain is a scalar: a new version replaces the whole
            // binding. This backend can add a query's catalog leases but can
            // only drop them as a whole query, so a replacement that removes
            // one catalog has no representation here — and applying it as an
            // addition would silently keep the removed catalog resolvable.
            ParticipationDomainUpdate::CatalogBinding { .. } => Err(participation_facts_rejection(
                ParticipationFactsFailure::CatalogReplacementUnsupported,
            )),
            ParticipationDomainUpdate::SharedDynamicFilter { payload, .. } => {
                let contribution = runtime_filter_install(payload.as_ref())?;
                let Some(decoded) =
                    self.decode_contribution(participation, installed, contribution)?
                else {
                    // An advance exists to carry a change. "Install nothing"
                    // either says the participant should be removed, which a
                    // sealed participant cannot represent, or says nothing at
                    // all.
                    return Err(participation_facts_rejection(
                        ParticipationFactsFailure::EmptyFilterAdvance,
                    ));
                };
                {
                    // Checked before the install so the common refusal costs no
                    // participant construction; checked again after, because
                    // this lock is not held across the install.
                    let facts = installed
                        .facts
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    if facts.participant.is_some() {
                        return Err(sealed_participant());
                    }
                }
                let context = installed
                    .query_context
                    .lock()
                    .expect("original query resources")
                    .clone()
                    .ok_or_else(|| {
                        participation_facts_rejection(ParticipationFactsFailure::Unavailable(
                            participation,
                        ))
                    })?;
                let sender = issuer
                    .runtime_filter_sender()
                    .map_err(participation_work_rejection)?
                    .with_memory_context(Some(context.memory_binding().memory_context()));
                let participant = (self.runtime_filter_installer)(
                    participation.query_execution_id(),
                    decoded,
                    sender,
                )
                .map_err(runtime_filter_rejection)?;
                self.adopt_participant(participation, installed, participant)
            }
            ParticipationDomainUpdate::Credential(update) => {
                // One atomic whole-table replace. The owner already classified
                // this rotation as the exact next epoch, and this backend mints
                // nothing: there is no prepare, no commit, and no catalog call.
                let material = credential_material(update)?;
                let authority = installed
                    .facts
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .catalog_authority
                    .clone();
                if let Some(authority) = authority {
                    authority.validate_credential_owners(material.leases())?;
                }
                installed.credentials.install(material.leases())
            }
        }
    }
}

/// The participant install one contribution asks for, if it asks for one.
///
/// A query that runs no runtime filter on this backend still has to establish,
/// and the establish message's contribution field is required, so "no
/// participant" has exactly one representation: a contribution that names no
/// participant and carries nothing else. A contribution that names no
/// participant but *does* carry lifecycle options or an install is a
/// contradiction — reading it as "no participant" would drop a real install on
/// the floor, so it is refused instead.
fn decoded_contribution(
    execution_id: QueryExecutionId,
    contribution: &proto::RuntimeFilterContribution,
    creator: &crate::type_construction::TypeConstruction<'_>,
) -> Result<Option<DecodedRuntimeFilterContribution>, HostRejection> {
    if contribution.participant_id == 0 {
        if contribution.lifecycle.is_some() || contribution.install.is_some() {
            return Err(participation_facts_rejection(
                ParticipationFactsFailure::InstallWithoutParticipant,
            ));
        }
        return Ok(None);
    }
    decode_runtime_filter_contribution_with_type_creator(execution_id, contribution, creator)
        .map(Some)
        .map_err(|cause| {
            HostRejection::from_domain(super::execution_host::failure_category(&cause), cause)
        })
}

fn participation_type_construction_rejection(
    cause: &crate::type_construction::TypeConstructionError,
) -> HostRejection {
    HostRejection::from_domain(
        super::execution_host::failure_category(cause),
        novarocks_execution::runtime::task::ExecutionFailure::from_domain(cause.clone()),
    )
}

/// Freeze one immutable observation for final participation reads. Closure
/// and producer stop authorize this snapshot before resource teardown. Drain
/// already available completions without assigning a cancellation cause to
/// open channels or counting them again when the instance leaves.
fn seal_runtime_filter_evidence(
    participation: ParticipationRef,
    participant: &Arc<RuntimeFilterParticipant>,
) -> FinalParticipationEvidence {
    let snapshot = participant
        .prepare_terminal_capture(QueryTerminationReason::QueryTerminationCoordinatorFinalize);
    match capture_runtime_filter_terminal_profile_contribution(Some(snapshot), true) {
        Ok(telemetry) => match QueryTerminalProfileContributionTelemetry::parse(telemetry) {
            Ok(telemetry) => sealed_runtime_filter_evidence(telemetry),
            Err(error) => {
                // The projection produced a value this process cannot vouch
                // for. Reporting it anyway would make the coordinator the first
                // owner to discover it is malformed.
                error!(
                    target: "novarocks::task_execution",
                    participation = %participation,
                    error = %error,
                    "invalid sealed runtime filter contribution reported as unavailable on the final participation read"
                );
                sealed_runtime_filter_evidence(runtime_filter_unavailable("CONTRIBUTION_INVALID"))
            }
        },
        Err(error) => {
            // A correctness failure in the observation itself. The query has
            // already produced its answer, so this is reported as unavailable
            // telemetry rather than turned into a release failure.
            error!(
                target: "novarocks::task_execution",
                participation = %participation,
                error = %error,
                "runtime filter observation failed its seal check"
            );
            sealed_runtime_filter_evidence(runtime_filter_unavailable(
                "OBSERVATION_CORRECTNESS_FAILURE",
            ))
        }
    }
}

/// A failed contribution stays distinguishable from an empty one on a final read.
fn runtime_filter_unavailable(code: &str) -> QueryTerminalProfileContributionTelemetry {
    QueryTerminalProfileContributionTelemetry::parse(
        proto::QueryTerminalProfileContributionTelemetry {
            telemetry: Some(
                proto::query_terminal_profile_contribution_telemetry::Telemetry::Unavailable(
                    proto::TerminalTelemetryUnavailable {
                        stage: RUNTIME_FILTER_TERMINAL_CAPTURE_STAGE.to_owned(),
                        code: code.to_owned(),
                    },
                ),
            ),
        },
    )
    .expect("a stage-and-code unavailable reason satisfies the terminal contract")
}

fn close_participant(participation: ParticipationRef, participant: &Arc<RuntimeFilterParticipant>) {
    // The task protocol's release is deliberately cause-free: the owner
    // publishes the termination cause on the participation and on every task, and
    // this boundary is called identically for a rollback and for a normal
    // release. Naming `COORDINATOR_FINALIZE` or `COORDINATOR_ABORT` here would
    // state a cause this host does not know.
    if let Err(error) = participant.close(QueryTerminationReason::Unspecified) {
        error!(
            target: "novarocks::task_execution",
            participation = %participation,
            error = %error,
            "runtime filter participant close did not complete; the participant is dropped"
        );
    }
}

/// The participation owner already retired this install attempt.
fn cancelled_establish() -> HostRejection {
    retired_install(None)
}

fn sealed_participant() -> HostRejection {
    participation_facts_rejection(ParticipationFactsFailure::SealedParticipant)
}

/// One backend is about to build at least one catalog runtime for this
/// attempt.
///
/// The successor of the retired `NOVAROCKS_CATALOG_LOADING`, and deliberately
/// narrower than it: this is emitted only after the whole-set ready fast path
/// has already declined, so it means "a cold install starts here" rather than
/// "an install pass ran". A warm establish emits nothing, which is what makes
/// a case asserting that a warm query rebuilds no runtime able to fail.
///
/// The identity is printed in the task protocol's marker shape -- the same
/// `execution_id=<high>:<low>:<attempt>` word the operation markers use -- so
/// one execution's evidence can be selected across all of them.
#[cfg(novarocks_dev_controls)]
fn emit_catalog_install_started(
    observer: &dyn novarocks_execution::runtime::exchange::TestEventObserver,
    execution_id: QueryExecutionId,
    catalog_count: usize,
) {
    observer.observe(&format!(
        "{} execution_id={}:{}:{} catalog_count={catalog_count}",
        novarocks_observation_markers::CATALOG_INSTALL_STARTED,
        execution_id.query_id().high(),
        execution_id.query_id().low(),
        execution_id.attempt_id().get(),
    ));
}

/// Materialization owns classification and the original Connector source.
/// A concurrent participation retirement is an observation, not a new Task cause.
fn catalog_rejection(
    installed: &InstalledParticipation,
    error: CatalogManagerError,
) -> HostRejection {
    if installed.is_released() {
        return retired_install(Some(error));
    }
    HostRejection::from_domain(super::execution_host::failure_category(&error), error)
}

fn participation_work_rejection(error: novarocks_worker::ParticipationWorkError) -> HostRejection {
    if error.is_stopped() {
        return cancelled_establish();
    }
    HostRejection::from_domain(TaskFailureCategory::Internal, error)
}

fn runtime_filter_rejection(error: RuntimeFilterContractError) -> HostRejection {
    HostRejection::from_domain(super::execution_host::failure_category(&error), error)
}

#[derive(Debug)]
struct RetiredParticipationInstall(Option<CatalogManagerError>);
impl fmt::Display for RetiredParticipationInstall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the participation was released while its shared facts were being installed")
    }
}
impl std::error::Error for RetiredParticipationInstall {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.as_ref().map(|error| error as _)
    }
}
impl novarocks_execution_types::failure::FailureProjection for RetiredParticipationInstall {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::stop_observation(FailureReason::new(
            domain::RPC,
            std::num::NonZeroU16::new(810).unwrap(),
        ))
    }
}
fn retired_install(source: Option<CatalogManagerError>) -> HostRejection {
    let cause = RetiredParticipationInstall(source);
    let detail = novarocks_execution_types::SafeDetail::truncating_display(&cause);
    HostRejection::from_domain_with_detail(TaskFailureCategory::Execution, cause, detail)
}

/// Facts owned by this participation materialization boundary. Foreign codec,
/// Connector and memory causes use their own projection and source chain.
#[derive(Debug)]
enum ParticipationFactsFailure {
    Unavailable(ParticipationRef),
    Released,
    AlreadyMaterialized,
    InstanceCapabilityRequired,
    WrongInstanceParticipation {
        expected: ParticipationRef,
        actual: ParticipationRef,
    },
    ExecutionAlreadyInstalled(QueryExecutionId),
    InstallWithoutParticipant,
    CatalogReplacementUnsupported,
    EmptyFilterAdvance,
    SealedParticipant,
    TaskParticipationUnavailable(QueryExecutionId),
    QueryOptionsMissing,
    FilterCarrier(DomainVersion),
    FilterParticipantUnavailable(QueryExecutionId),
    StorageParticipationUnavailable(QueryExecutionId),
}
impl fmt::Display for ParticipationFactsFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(participation) => write!(f, "participation {participation} holds no shared facts"),
            Self::Released => f.write_str("the participation released its shared facts"),
            Self::AlreadyMaterialized => f.write_str("participation shared facts are already materialized"),
            Self::InstanceCapabilityRequired => f.write_str("participation operation requires its original host instance capability"),
            Self::WrongInstanceParticipation { expected, actual } => write!(f, "host instance for {expected} cannot materialize {actual}"),
            Self::ExecutionAlreadyInstalled(execution) => write!(f, "query execution {execution:?} already has a host instance"),
            Self::InstallWithoutParticipant => f.write_str("runtime filter contribution names no participant but carries an install"),
            Self::CatalogReplacementUnsupported => f.write_str("a catalog binding replacement cannot be applied because catalog leases are released only for a whole query"),
            Self::EmptyFilterAdvance => f.write_str("a shared dynamic filter advance carries no participant install"),
            Self::SealedParticipant => f.write_str("a runtime filter participant is already installed and sealed for this attempt"),
            Self::TaskParticipationUnavailable(execution) => write!(f, "task of {execution:?} has no established participation"),
            Self::QueryOptionsMissing => f.write_str("active participation has no installed query options"),
            Self::FilterCarrier(version) => write!(f, "task dynamic filter version {} is not a codec-produced runtime filter envelope", version.get()),
            Self::FilterParticipantUnavailable(execution) => write!(f, "task dynamic filter for {execution:?} has no installed participant"),
            Self::StorageParticipationUnavailable(execution) => write!(f, "no established participation holds storage credentials for {execution:?}"),
        }
    }
}
impl std::error::Error for ParticipationFactsFailure {}
impl novarocks_execution_types::failure::FailureProjection for ParticipationFactsFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let (class, code) = match self {
            Self::Unavailable(_) => (FailureClass::Dependency, 9001),
            Self::Released => {
                return FailureFact::stop_observation(FailureReason::new(
                    domain::RPC,
                    std::num::NonZeroU16::new(9002).unwrap(),
                ));
            }
            Self::AlreadyMaterialized => (FailureClass::Invariant, 9003),
            Self::InstanceCapabilityRequired => (FailureClass::Invariant, 9013),
            Self::WrongInstanceParticipation { .. } => (FailureClass::Invariant, 9014),
            Self::ExecutionAlreadyInstalled(_) => (FailureClass::Invariant, 9015),
            Self::InstallWithoutParticipant => (FailureClass::Invariant, 9004),
            Self::CatalogReplacementUnsupported => (FailureClass::Invariant, 9005),
            Self::EmptyFilterAdvance => (FailureClass::Invariant, 9006),
            Self::SealedParticipant => (FailureClass::Invariant, 9007),
            Self::TaskParticipationUnavailable(_) => (FailureClass::Dependency, 9008),
            Self::QueryOptionsMissing => (FailureClass::Invariant, 9009),
            Self::FilterCarrier(_) => (FailureClass::Invariant, 9010),
            Self::FilterParticipantUnavailable(_) => (FailureClass::Dependency, 9011),
            Self::StorageParticipationUnavailable(_) => (FailureClass::Dependency, 9012),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
fn participation_facts_rejection(source: ParticipationFactsFailure) -> HostRejection {
    let detail = novarocks_execution_types::SafeDetail::truncating_display(&source);
    // The operation refusal verdict is separate from the Task cause's
    // neutral classification. This adapter owns this local policy vocabulary.
    let category = match &source {
        ParticipationFactsFailure::InstallWithoutParticipant
        | ParticipationFactsFailure::CatalogReplacementUnsupported
        | ParticipationFactsFailure::EmptyFilterAdvance
        | ParticipationFactsFailure::SealedParticipant => TaskFailureCategory::Protocol,
        ParticipationFactsFailure::AlreadyMaterialized
        | ParticipationFactsFailure::InstanceCapabilityRequired
        | ParticipationFactsFailure::WrongInstanceParticipation { .. }
        | ParticipationFactsFailure::ExecutionAlreadyInstalled(_)
        | ParticipationFactsFailure::QueryOptionsMissing
        | ParticipationFactsFailure::FilterCarrier(_) => TaskFailureCategory::Internal,
        ParticipationFactsFailure::Unavailable(_)
        | ParticipationFactsFailure::Released
        | ParticipationFactsFailure::TaskParticipationUnavailable(_)
        | ParticipationFactsFailure::FilterParticipantUnavailable(_)
        | ParticipationFactsFailure::StorageParticipationUnavailable(_) => {
            TaskFailureCategory::Execution
        }
    };
    HostRejection::from_domain_with_detail(category, source, detail)
}

#[derive(Debug)]
struct DynamicFilterNotAccepted {
    version: DomainVersion,
    status: i32,
    detail: novarocks_execution_types::failure::BoundedDetail,
}
impl std::fmt::Display for DynamicFilterNotAccepted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "task dynamic filter version {} received status {}: {}",
            self.version.get(),
            self.status,
            self.detail
        )
    }
}
impl std::error::Error for DynamicFilterNotAccepted {}
impl novarocks_execution_types::failure::FailureProjection for DynamicFilterNotAccepted {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        // The response says only that delivery was not accepted. It cannot
        // prove Task cancellation, a capacity quantity, or recovery authority.
        FailureFact::new(
            FailureClass::Dependency,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(9541).unwrap()),
        )
    }
}

use novarocks_cluster_types::UniqueId;
/// The query-scoped facts one task's preparation needs.
///
/// The execution side only ever holds a `&TaskDescriptor`, and a `TaskIdentity`
/// carries no coordinator process id, so it structurally cannot name a
/// `ParticipationRef`. This maps the execution id it does have onto the participation
/// that installed the facts, and refuses when there is none: an unestablished
/// or released participation has no runtime filter, no catalog lease, and no
/// storage credential, and there is no process-level substitute for any of
/// them that a task could legitimately fall back to.
use novarocks_execution::runtime::task::io::{TaskEvent, TaskEventSink};
use novarocks_execution::runtime_filter::RuntimeFilterSessionRef;
use novarocks_execution_types::task_execution::domain::{CodecOwnedContent, DomainVersion};
use novarocks_proto::filter;

use crate::worker_task_execution::execution_host::TaskParticipationFacts;
use novarocks_connector_api::connector::{
    ConnectorExecutionReadBinding, ConnectorExecutionWriteBinding,
};
use novarocks_connector_types::CatalogHandle;

impl TaskParticipationFacts for RpcParticipationHost {
    fn validate_task_catalogs(
        &self,
        execution: QueryExecutionId,
        handles: Option<&[novarocks_connector_types::CatalogHandle]>,
    ) -> Result<bool, HostRejection> {
        let Some(mode) = self.catalog_management_mode else {
            return Ok(false);
        };
        let participation = self.participation_for_execution(execution).ok_or_else(|| {
            participation_facts_rejection(ParticipationFactsFailure::TaskParticipationUnavailable(
                execution,
            ))
        })?;
        let installed = self.active_participation(participation)?;
        let authority = {
            let facts = installed
                .facts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if facts.released {
                return Err(participation_facts_rejection(
                    ParticipationFactsFailure::Released,
                ));
            }
            facts.catalog_authority.clone()
        };
        let (Some(authority), Some(handles)) = (authority, handles) else {
            return Err(catalog_authority::rejection(
                CatalogAuthorityFailure::TaskSubset,
            ));
        };
        for handle in handles {
            if authority.handles.binary_search(handle).is_err() {
                return Err(catalog_authority::rejection(
                    CatalogAuthorityFailure::TaskSubset,
                ));
            }
            if self
                .catalog_manager
                .resolve_for_query(execution, handle)
                .is_none()
            {
                let failure = if mode == CatalogManagementMode::Static {
                    CatalogAuthorityFailure::Static(
                        novarocks_worker::StaticCatalogDefinitionError::Missing(handle.clone()),
                    )
                } else {
                    CatalogAuthorityFailure::TaskSubset
                };
                return Err(catalog_authority::rejection(failure));
            }
        }
        Ok(true)
    }

    fn query_context(
        &self,
        execution: QueryExecutionId,
    ) -> Result<Arc<ParticipationResources>, HostRejection> {
        let participation = self.participation_for_execution(execution).ok_or_else(|| {
            participation_facts_rejection(ParticipationFactsFailure::TaskParticipationUnavailable(
                execution,
            ))
        })?;
        let installed = self.active_participation(participation)?;
        let context = installed
            .query_context
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        context.ok_or_else(|| {
            participation_facts_rejection(ParticipationFactsFailure::QueryOptionsMissing)
        })
    }

    fn query_options(
        &self,
        execution: QueryExecutionId,
    ) -> Result<EstablishedQueryOptions, HostRejection> {
        let participation = self.participation_for_execution(execution).ok_or_else(|| {
            participation_facts_rejection(ParticipationFactsFailure::TaskParticipationUnavailable(
                execution,
            ))
        })?;
        let installed = self.active_participation(participation)?;
        let facts = installed
            .facts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if facts.released {
            return Err(participation_facts_rejection(
                ParticipationFactsFailure::Released,
            ));
        }
        facts.query_options.clone().ok_or_else(|| {
            participation_facts_rejection(ParticipationFactsFailure::QueryOptionsMissing)
        })
    }

    fn runtime_filter_session(
        &self,
        execution: QueryExecutionId,
        task_key: UniqueId,
        expects_bindings: bool,
    ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError> {
        let Some(participant) = self.participant_for_execution(execution) else {
            // A query that installs no filter on this backend is the ordinary
            // case; a task whose plan binds one and finds none is not, because
            // it would otherwise read unfiltered and call that success.
            return if expects_bindings {
                Err(
                    novarocks_worker::RuntimeFilterContractError::invalid_contract(format!(
                        "task of {execution:?} binds a runtime filter but its participation installed \
                     none on this backend"
                    )),
                )
            } else {
                Ok(None)
            };
        };
        participant.session_for_task(execution, task_key, expects_bindings)
    }

    fn runtime_filter_session_for_bindings(
        &self,
        execution: QueryExecutionId,
        task_key: UniqueId,
        bindings: &BTreeSet<u32>,
    ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError> {
        let Some(participant) = self.participant_for_execution(execution) else {
            // As for a plan-tree task: no participant hosts nothing, which is
            // the ordinary answer only for a program that binds nothing.
            return if bindings.is_empty() {
                Ok(None)
            } else {
                Err(
                    novarocks_worker::RuntimeFilterContractError::invalid_contract(format!(
                        "task of {execution:?} binds runtime filters {bindings:?} but its query \
                     participation installed none on this backend"
                    )),
                )
            };
        };
        participant.session_for_task_bindings(execution, task_key, bindings)
    }

    fn runtime_filter_event_sink(
        &self,
        execution: QueryExecutionId,
        task_key: UniqueId,
    ) -> Arc<dyn TaskEventSink> {
        Arc::new(ParticipationRuntimeFilterEventSink {
            participant: self.participant_for_execution(execution),
            task_key,
        })
    }

    fn bind_runtime_filter_feedback(
        &self,
        execution: QueryExecutionId,
        task_key: UniqueId,
        carrier: TaskIdentity,
        producer: novarocks_worker::TaskDynamicFilterWriter,
    ) -> bool {
        let Some(participation) = self.participation_for_execution(execution) else {
            return false;
        };
        let installed = {
            let participations = self
                .participations
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            match participations.get(participation) {
                Some(installed) => Arc::clone(installed),
                None => return false,
            }
        };
        let mut facts = installed
            .facts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if facts.released {
            return false;
        }
        // First-wins. A second carrier would replace the sink on every channel
        // session of the participant, so which task publishes a domain would
        // depend on submission order and the coordinator would poll a task that
        // no longer publishes.
        if facts.feedback.is_some() {
            return false;
        }
        // A query with no participant on this backend has no channel that could
        // ever reduce, so there is nothing to carry.
        let Some(participant) = facts.participant.clone() else {
            return false;
        };
        if !participant.admits_coordinator_feedback_carrier(task_key) {
            return false;
        }
        let sink = TaskRuntimeFilterFeedbackEgress::new(carrier, producer);
        #[cfg(novarocks_dev_controls)]
        let sink = {
            let sink = if let Some(controls) = self.test_controls.clone() {
                sink.with_test_controls(controls)
            } else {
                sink
            };
            sink.with_observation_controls(self.observations.clone())
        };
        let sink = Arc::new(sink);
        // The participant holds this weakly, exactly as the lifecycle egress
        // was held: a background publisher must not be able to keep the query
        // participation alive through its own sink.
        participant.set_coordinator_feedback_sink(Arc::downgrade(
            &(Arc::clone(&sink) as Arc<dyn WorkerCoordinatorFeedbackSink>),
        ));
        facts.feedback = Some(sink);
        true
    }

    fn deliver_task_dynamic_filter(
        &self,
        execution: QueryExecutionId,
        _task_key: UniqueId,
        version: DomainVersion,
        payload: &Arc<dyn CodecOwnedContent>,
    ) -> Result<(), HostRejection> {
        let envelope = stored_message::<filter::RuntimeFilterEnvelope>(payload.as_ref())
            .ok_or_else(|| {
                participation_facts_rejection(ParticipationFactsFailure::FilterCarrier(version))
            })?
            .clone();
        let participant = self.participant_for_execution(execution).ok_or_else(|| {
            participation_facts_rejection(ParticipationFactsFailure::FilterParticipantUnavailable(
                execution,
            ))
        })?;
        // The one decoder that turns a wire envelope into a backend one lives
        // in the runtime-filter transport. Reusing it is what keeps this from
        // becoming a second authority over the same wire shape.
        let response = novarocks_native_adapter::runtime_filter_rpc::handle_runtime_filter_envelope_typed(
            participant as Arc<dyn novarocks_native_adapter::runtime_filter_rpc::WorkerRuntimeFilterEnvelopeIngress>,
            envelope,
        )
        .map_err(|source| HostRejection::from_domain(super::execution_host::failure_category(&source), source))?;
        // A duplicate is a legal answer to a replayed push; only a rejection
        // or an unknown status means the filter did not land.
        let accepted = matches!(
            filter::RuntimeFilterAcceptStatus::try_from(response.accept_status),
            Ok(filter::RuntimeFilterAcceptStatus::Accepted
                | filter::RuntimeFilterAcceptStatus::Duplicate)
        );
        if !accepted {
            let source = DynamicFilterNotAccepted {
                version,
                status: response.accept_status,
                detail: novarocks_execution_types::failure::BoundedDetail::truncating(
                    &response.rejection_reason,
                ),
            };
            return Err(HostRejection::from_domain(
                super::execution_host::failure_category(&source),
                source,
            ));
        }
        Ok(())
    }

    fn catalog_read_execution(
        &self,
        execution: QueryExecutionId,
        handle: &CatalogHandle,
    ) -> Result<ConnectorExecutionReadBinding, novarocks_worker::CatalogExecutionAccessError> {
        let runtime = self
            .catalog_manager
            .resolve_for_query(execution, handle)
            .ok_or_else(
                || novarocks_worker::CatalogExecutionAccessError::LeaseUnavailable {
                    catalog: handle.clone(),
                },
            )?;
        runtime.read().cloned().ok_or_else(|| {
            novarocks_worker::CatalogExecutionAccessError::ReadUnavailable {
                catalog: handle.clone(),
            }
        })
    }

    fn catalog_write_execution(
        &self,
        execution: QueryExecutionId,
        handle: &CatalogHandle,
    ) -> Result<ConnectorExecutionWriteBinding, novarocks_worker::CatalogExecutionAccessError> {
        let runtime = self
            .catalog_manager
            .resolve_for_query(execution, handle)
            .ok_or_else(
                || novarocks_worker::CatalogExecutionAccessError::LeaseUnavailable {
                    catalog: handle.clone(),
                },
            )?;
        runtime.write().cloned().ok_or_else(|| {
            novarocks_worker::CatalogExecutionAccessError::WriteUnavailable {
                catalog: handle.clone(),
            }
        })
    }

    fn storage_resolver(
        &self,
        execution: QueryExecutionId,
    ) -> Result<Arc<dyn ConnectorStorageResolver>, HostRejection> {
        // Deliberately a refusal, not a permissive default: a scan that
        // reached read time with no vended credential would fail there anyway,
        // and failing here says which participation is missing.
        self.participation_for_execution(execution)
            .and_then(|participation| self.storage_resolver_for_participation(participation))
            .ok_or_else(|| {
                participation_facts_rejection(
                    ParticipationFactsFailure::StorageParticipationUnavailable(execution),
                )
            })
    }
}

/// Folds a running fragment's runtime-filter evidence into the participant
/// that owns the installed consumer identity.
///
/// Progress and profile events are dropped here: they belong to the task's own
/// metrics owner, which is a different sink. Silently folding them into the
/// filter participant would put two unrelated facts behind one identity.
struct ParticipationRuntimeFilterEventSink {
    /// Resolved once, when the fragment is installed: the participation has
    /// materialized by then, and a query with no filter on this backend has
    /// nothing to fold into.
    participant: Option<Arc<RuntimeFilterParticipant>>,
    task_key: UniqueId,
}

impl TaskEventSink for ParticipationRuntimeFilterEventSink {
    fn record(&self, event: TaskEvent) {
        let Some(participant) = self.participant.as_ref() else {
            return;
        };
        match event {
            TaskEvent::RuntimeFilterRowEffect(effect) => {
                participant.record_row_effect(self.task_key, effect);
            }
            TaskEvent::Progress(_) | TaskEvent::ProfileSnapshot(_) => {}
        }
    }
}

#[cfg(test)]
mod tests;
