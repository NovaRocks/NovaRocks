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

//! The backend node execution side of execution.
//!
//! One establish installs the operation identity, query options,
//! catalog runtimes, a runtime-filter participant, and the query's vended
//! credentials — and establishes their RPC execution resources under the
//! same query options. One release takes the shared facts back and retires idle
//! resources; live fragments and independent type holders retain their own
//! actual responsibilities. This is the only place that owns that
//! pairing, and it owns nothing else: the owner in [`super::registry`] decides
//! *whether* a node execution establishes, advances, or retires, and this host only
//! carries out the decision it was handed.
//!
//! # Materialization, stop and release
//!
//! An instance's materialization borrows its original NodeExecution Scope stop view.
//! Abort closes that view before the original M call has exited. Cold connector
//! binding checks it independently of physical release, which still waits for
//! the same M and its captures to retire. The legacy host entrypoint retains its
//! existing release-race rollback. Every installed fact is published into the
//! per-node-execution record, so either rollback or release takes its actual custody
//! exactly once. Observing stop does not attest release or resource exit.
//!
//! # Lock discipline
//!
//! The per-node-execution lock is never held across a call into the catalog manager,
//! the runtime-filter participant, or the credential slot. Each of those has
//! its own lock, and the catalog manager calls back into this host through the
//! `active` predicate of an in-flight install, so holding both would invert the
//! order and deadlock.

use crate::runtime_filter_sender::RuntimeFilterLaunch;
use novarocks_control_runtime::exit_custody::ExitObligation;
use novarocks_execution::runtime::execution_runtime::ExecutionRuntime;
use novarocks_execution::runtime::node_execution_resources::NodeExecutionResources;
use novarocks_worker::{
    FilterSenders, InstanceWorkIssuer, NodeExecutionInstanceGrant, SharedHostFactory,
};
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
use novarocks_execution_types::task_execution::identity::{NodeExecutionRef, TaskIdentity};
use novarocks_execution_types::task_execution::operation::NodeExecutionDomainUpdate;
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
    ConnectorExecutionRoleBindingFactorySet, FinalNodeExecutionEvidence, HostRejection,
    NodeExecutionCredentialSlot, NodeExecutionHost, NodeExecutionHostFactory,
    NodeExecutionHostInstance, NodeExecutionMaterializationControl, SharedFactsRequest,
};

/// The BE-local catalog lease owner. It receives an already wire-valid,
/// complete reachability snapshot and remains the sole authority that may
/// revoke a process-local catalog runtime.
pub trait CatalogReachabilityAuthority: Send + Sync + 'static {
    fn prune_unreachable_catalogs(&self, reachable: BTreeSet<CatalogHandle>) -> CatalogPruneResult;
}

type RuntimeFilterParticipantInstaller = dyn Fn(
        QueryExecutionId,
        DecodedRuntimeFilterContribution,
        RuntimeFilterLaunch,
    ) -> Result<Arc<RuntimeFilterParticipant>, RuntimeFilterContractError>
    + Send
    + Sync;

/// The mutable half of one node execution's installed facts.
///
/// The credential slot is deliberately *not* in here: it owns its own lock and
/// is replaced atomically by a rotation, so putting it behind this mutex would
/// only serialise rotations against catalog installs for no reason.
#[derive(Default)]
struct NodeExecutionFacts {
    /// Set by whichever side retires the node execution first. An in-flight
    /// `materialize` reads it as its only cancellation signal — it has no
    /// deadline of its own, because the owner's `SharedFactsRequest` carries
    /// none.
    released: bool,
    /// The immutable query contract every task must match before preparation.
    query_options: Option<EstablishedQueryOptions>,
    catalog_authority: Option<CatalogAuthority>,
    /// `None` either because the query installs no runtime filter on this
    /// backend, or because the side that tore the node execution down already took it.
    participant: Option<Arc<RuntimeFilterParticipant>>,
    /// The one task carrying this node execution's terminal filter feedback to the
    /// coordinator, and the only strong reference to that sink.
    ///
    /// The participant holds it weakly, so this is what keeps it alive. Taking
    /// it at tear-down is what makes a released node execution stop publishing rather
    /// than keep a status reporter reachable from a background publisher.
    feedback: Option<Arc<TaskRuntimeFilterFeedbackEgress>>,
}

/// Everything one node execution installed on this backend.
struct InstalledNodeExecution {
    sealed: std::sync::OnceLock<FinalNodeExecutionEvidence>,
    instance_owned: bool,
    credentials: Arc<NodeExecutionCredentialSlot>,
    facts: Mutex<NodeExecutionFacts>,
    node_execution_resources: Mutex<Option<Arc<NodeExecutionResources>>>,
    memory_limit: std::sync::OnceLock<Arc<novarocks_memory::AttemptMemoryLimit>>,
}

/// Observe the same release decision as in-flight shared-fact installation.
/// Only the decode frame borrows this node execution; returned type storage does not.
struct NodeExecutionTypeConstructionControl<'a>(
    &'a InstalledNodeExecution,
    &'a (dyn Fn() -> bool + Sync),
);
impl novarocks_scalar_types::PureCompileControl for NodeExecutionTypeConstructionControl<'_> {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        if self.0.is_released() || (self.1)() {
            Err(novarocks_scalar_types::CompileControlError::Cancelled)
        } else {
            Ok(())
        }
    }
}

impl InstalledNodeExecution {
    /// The control decision authorizes this after every producer has stopped.
    /// Rollback and failed-owner cleanup may also arrive here without a normal
    /// decision. They reuse the exact same value if it has already been frozen.
    fn seal(&self, node_execution: NodeExecutionRef) -> FinalNodeExecutionEvidence {
        self.sealed
            .get_or_init(|| {
                let participant = self
                    .facts
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .participant
                    .clone();
                match participant {
                    Some(participant) => seal_runtime_filter_evidence(node_execution, &participant),
                    None => FinalNodeExecutionEvidence::none(),
                }
            })
            .clone()
    }
    fn establishing() -> Self {
        Self {
            instance_owned: false,
            sealed: std::sync::OnceLock::new(),
            credentials: Arc::new(NodeExecutionCredentialSlot::new()),
            facts: Mutex::new(NodeExecutionFacts::default()),
            node_execution_resources: Mutex::new(None),
            memory_limit: std::sync::OnceLock::new(),
        }
    }

    fn instance_owned() -> Self {
        Self {
            instance_owned: true,
            ..Self::establishing()
        }
    }

    /// A record for a node execution the owner released before it was materialized.
    ///
    /// See [`WorkerNodeExecutionHost::release`] for why this exists.
    fn released() -> Self {
        Self {
            instance_owned: false,
            sealed: std::sync::OnceLock::new(),
            credentials: Arc::new(NodeExecutionCredentialSlot::new()),
            node_execution_resources: Mutex::new(None),
            memory_limit: std::sync::OnceLock::new(),
            facts: Mutex::new(NodeExecutionFacts {
                released: true,
                ..NodeExecutionFacts::default()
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

/// Every node execution this host has installed facts for, under both addresses.
///
/// A node execution is named by its full reference, but a running task can only
/// name the query execution it belongs to. The owner fences one live node execution
/// reference per execution id, so the second index is exact rather than a
/// heuristic — and keeping it here means a task-side lookup is one map probe
/// instead of a scan over every live query.
#[derive(Default)]
struct HostNodeExecutions {
    by_reference: BTreeMap<NodeExecutionRef, Arc<InstalledNodeExecution>>,
    by_execution: BTreeMap<QueryExecutionId, NodeExecutionRef>,
}

impl HostNodeExecutions {
    fn insert(&mut self, node_execution: NodeExecutionRef, installed: Arc<InstalledNodeExecution>) {
        self.by_reference.insert(node_execution, installed);
        self.by_execution
            .insert(node_execution.query_execution_id(), node_execution);
    }

    /// Records that a node execution was released before it was ever materialized.
    ///
    /// It is deliberately not put in the execution index: a task must never
    /// resolve a node execution that carries no facts and never will.
    fn insert_released_marker(&mut self, node_execution: NodeExecutionRef) {
        self.by_reference
            .insert(node_execution, Arc::new(InstalledNodeExecution::released()));
    }

    fn remove(&mut self, node_execution: NodeExecutionRef) -> Option<Arc<InstalledNodeExecution>> {
        let installed = self.by_reference.remove(&node_execution);
        // Only if this exact reference still owns the execution id: a later
        // node execution must not lose its index because an older one was reclaimed.
        if self.by_execution.get(&node_execution.query_execution_id()) == Some(&node_execution) {
            self.by_execution
                .remove(&node_execution.query_execution_id());
        }
        installed
    }

    /// Removes a record only while it is still the one the caller installed.
    ///
    /// An unwinding `materialize` must not evict whatever took its place.
    fn remove_if_same(
        &mut self,
        node_execution: NodeExecutionRef,
        installed: &Arc<InstalledNodeExecution>,
    ) {
        if self
            .by_reference
            .get(&node_execution)
            .is_some_and(|current| Arc::ptr_eq(current, installed))
        {
            self.remove(node_execution);
        }
    }

    fn get(&self, node_execution: NodeExecutionRef) -> Option<&Arc<InstalledNodeExecution>> {
        self.by_reference.get(&node_execution)
    }
}

/// The backend's real [`NodeExecutionHost`].
pub struct WorkerNodeExecutionHost {
    queries: crate::query_resources::QueryResources,
    execution_runtime: Weak<ExecutionRuntime>,
    catalog_manager: Arc<CatalogManager<ConnectorExecutionRoleBinding>>,
    catalog_management_mode: Option<CatalogManagementMode>,
    execution_role_binding_factories: Arc<ConnectorExecutionRoleBindingFactorySet>,
    runtime_filter_installer: Arc<RuntimeFilterParticipantInstaller>,
    catalog_install_runtime: tokio::runtime::Handle,
    node_executions: Mutex<HostNodeExecutions>,
    catalog_metrics_publish: Mutex<()>,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<crate::test_controls::RpcTestControls>>,
    #[cfg(novarocks_dev_controls)]
    observations: Option<Arc<crate::test_observation_controls::WorkerObservationControls>>,
}

impl WorkerRuntimeFilterParticipantAuthority for WorkerNodeExecutionHost {
    fn authority_name(&self) -> &'static str {
        "the task node execution host"
    }

    fn claim_participant(
        &self,
        participant: BackendParticipantIdentity,
    ) -> Option<Arc<RuntimeFilterParticipant>> {
        self.claim_runtime_filter_participant(participant)
    }
}

impl fmt::Debug for WorkerNodeExecutionHost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Only the count. Naming a node execution's credential slot here would put a
        // secret one derived `Debug` away, and the slot redacts itself anyway.
        let node_executions = self
            .node_executions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        formatter
            .debug_struct("WorkerNodeExecutionHost")
            .field(
                "installed_node_executions",
                &node_executions.by_reference.len(),
            )
            .field("material", &"[REDACTED]")
            .finish()
    }
}

/// Snapshot sampled from the original node execution records.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct QueryExecutionResourceSnapshot {
    pub active_contexts: usize,
    pub active_fragments: usize,
}

impl WorkerNodeExecutionHost {
    pub fn shorten_query_deadline(
        &self,
        node_execution: NodeExecutionRef,
        deadline: std::time::Instant,
    ) {
        let Ok(installed) = self.active_node_execution(node_execution) else {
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

    pub fn query_resource_snapshot(&self) -> QueryExecutionResourceSnapshot {
        let records = self
            .node_executions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut snapshot = QueryExecutionResourceSnapshot::default();
        for installed in records.by_reference.values() {
            let context = installed
                .node_execution_resources
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(context) = context.as_ref() {
                snapshot.active_contexts += 1;
                snapshot.active_fragments += context.active_tasks();
            }
        }
        snapshot
    }

    /// The composition root supplies the participant installer and the runtime
    /// handle used to enter the catalog installation context.
    pub fn new(
        queries: crate::query_resources::QueryResources,
        catalog_manager: Arc<CatalogManager<ConnectorExecutionRoleBinding>>,
        execution_role_binding_factories: Arc<ConnectorExecutionRoleBindingFactorySet>,
        runtime_filter_installer: Arc<RuntimeFilterParticipantInstaller>,
        catalog_install_runtime: tokio::runtime::Handle,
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
            node_executions: Mutex::new(HostNodeExecutions::default()),
            catalog_metrics_publish: Mutex::new(()),
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
            #[cfg(novarocks_dev_controls)]
            observations: None,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_test_controls(
        mut self,
        controls: Option<Arc<crate::test_controls::RpcTestControls>>,
    ) -> Self {
        self.test_controls = controls;
        self
    }
    #[cfg(novarocks_dev_controls)]
    pub fn with_observation_controls(
        mut self,
        controls: Option<Arc<crate::test_observation_controls::WorkerObservationControls>>,
    ) -> Self {
        self.observations = controls;
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub fn task_protocol_observer(
        &self,
        execution: QueryExecutionId,
    ) -> Result<Option<Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>>, String>
    {
        let Some(controls) = &self.observations else {
            return Ok(None);
        };
        controls.observation_for(
            novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
            execution,
        )
    }

    pub fn with_catalog_management_mode(mut self, mode: Option<CatalogManagementMode>) -> Self {
        self.catalog_management_mode = mode;
        self
    }

    /// The vended-credential authority of one live node execution.
    ///
    /// This is the read side of the credential slot: a connector reaching for
    /// scoped storage access resolves it through here, and a node execution that was
    /// never established or has already been released has none — there is no
    /// process-level credential to fall back to.
    /// The resolver one established node execution installed.
    ///
    /// Named apart from the `TaskNodeExecutionFacts` method of the same shape:
    /// that one is keyed by execution id and refuses when there is no node execution,
    /// and two same-named methods keyed differently is how a caller reaches
    /// the wrong one.
    pub fn storage_resolver_for_node_execution(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Option<Arc<dyn ConnectorStorageResolver>> {
        let installed = self
            .node_executions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(node_execution)
            .map(Arc::clone)?;
        if installed.is_released() {
            return None;
        }
        Some(Arc::clone(&installed.credentials) as Arc<dyn ConnectorStorageResolver>)
    }

    /// The runtime-filter participant installed for the exact query execution.
    ///
    /// `None` covers both "no filter on this backend" and "the node execution is
    /// gone"; the caller decides which of those is an error, because only it
    /// knows whether its plan binds a filter.
    fn participant_for_execution(
        &self,
        execution: QueryExecutionId,
    ) -> Option<Arc<RuntimeFilterParticipant>> {
        let node_execution = self.node_execution_for_execution(execution)?;
        let node_executions = self
            .node_executions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let installed = node_executions.get(node_execution)?;
        let facts = installed
            .facts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        facts.participant.clone()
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
            let node_executions = self
                .node_executions
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            node_executions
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

    /// Which task carries this node execution's dynamic filter feedback.
    ///
    /// This is the supply observable of the backend half of that loop: a sink
    /// that is built and never installed answers `None` here, and no test of
    /// the sink itself can see that.
    pub fn feedback_carrier(&self, execution: QueryExecutionId) -> Option<TaskIdentity> {
        let node_execution = self.node_execution_for_execution(execution)?;
        let node_executions = self
            .node_executions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let installed = node_executions.get(node_execution)?;
        let facts = installed
            .facts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        facts.feedback.as_ref().map(|sink| sink.as_ref().carrier())
    }

    pub fn node_execution_for_execution(
        &self,
        execution: QueryExecutionId,
    ) -> Option<NodeExecutionRef> {
        let node_executions = self
            .node_executions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let node_execution = *node_executions.by_execution.get(&execution)?;
        // A capability-owned released row still fences successor allocation,
        // but it is no longer a task-visible installed NodeExecution.
        (!node_executions.get(node_execution)?.is_released()).then_some(node_execution)
    }

    /// Observe the exact node execution's facts without holding the registry lock.
    /// Absence alone cannot distinguish a completed release from an admission
    /// disagreement. A retained Arc can also observe release after lookup;
    /// its released flag is direct stop evidence, not an invariant failure.
    fn active_node_execution(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<Arc<InstalledNodeExecution>, HostRejection> {
        let installed = self
            .node_executions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(node_execution)
            .map(Arc::clone)
            .ok_or_else(|| {
                node_execution_facts_rejection(NodeExecutionFactsFailure::Unavailable(
                    node_execution,
                ))
            })?;
        if installed.is_released() {
            return Err(node_execution_facts_rejection(
                NodeExecutionFactsFailure::Released,
            ));
        }
        Ok(installed)
    }

    /// Undoes every installed fact of one node execution, exactly once per fact.
    ///
    /// After reusing the frozen evidence, empty the credential slot first so the
    /// window in which secret material is resident is as short as this host can
    /// make it, then the participant is closed, then the catalog leases are
    /// dropped. None of them depend on each other, and by the time a release
    /// runs the owner has already stood every task down.
    fn tear_down(
        &self,
        node_execution: NodeExecutionRef,
        installed: &InstalledNodeExecution,
    ) -> FinalNodeExecutionEvidence {
        let evidence = installed.seal(node_execution);
        installed.credentials.close();
        let participant = {
            let mut facts = installed
                .facts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            facts.released = true;
            facts.query_options = None;
            // Dropped with the participant: it is the only strong reference to
            // the feedback sink, so releasing the node execution is what makes a late
            // publication find nothing to publish through.
            facts.feedback = None;
            facts.participant.take()
        };
        if let Some(participant) = participant {
            close_participant(node_execution, &participant);
        }
        // Unconditional: a lease may have been taken by an install that is
        // still unwinding, and releasing a query that holds none is a no-op.
        self.catalog_manager
            .release_query(node_execution.query_execution_id());
        let context = installed
            .node_execution_resources
            .lock()
            .expect("original NodeExecution query resources")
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
            let execution = node_execution.query_execution_id();
            tracing::debug!(
                target: "novarocks::query_memory",
                query = %execution.query_id(),
                attempt = execution.attempt_id().get(),
                backend = %node_execution.worker_process_id(),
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
        crate::execution_metrics::publish_backend_query_execution_resource(
            "catalog_query_pins",
            snapshot.query_pins,
        );
        crate::execution_metrics::publish_backend_query_execution_resource(
            "catalog_handle_pins",
            snapshot.handle_pins,
        );
    }

    /// Refuses to keep installing into a node execution that was retired under us.
    fn still_establishing(&self, installed: &InstalledNodeExecution) -> Result<(), HostRejection> {
        if installed.is_released() {
            return Err(cancelled_establish());
        }
        Ok(())
    }

    fn install_shared_facts(
        &self,
        instance: &RpcNodeExecutionInstance,
        catalogs: CatalogInstallation,
        contribution: &proto::RuntimeFilterContribution,
        options: EstablishedQueryOptions,
        material: &WireCredential,
        stopped: &(dyn Fn() -> bool + Sync),
    ) -> Result<(), HostRejection> {
        if stopped() {
            return Err(cancelled_establish());
        }
        let node_execution = instance.node_execution;
        let installed: &InstalledNodeExecution = &instance.installed;
        let execution_id = node_execution.query_execution_id();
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
        if stopped() {
            return Err(cancelled_establish());
        }
        self.still_establishing(installed)?;

        let context = self
            .queries
            .establish_node_execution_query_resources(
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
                .node_execution_resources
                .lock()
                .expect("original NodeExecution query resources");
            assert!(
                resources.is_none(),
                "one original NodeExecution NodeExecutionResources"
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

        if stopped() {
            return Err(cancelled_establish());
        }
        if let Some(decoded) =
            self.decode_contribution(node_execution, installed, contribution, stopped)?
        {
            if stopped() {
                return Err(cancelled_establish());
            }
            let sender = instance.senders.launch(&context)?;
            let participant = (self.runtime_filter_installer)(execution_id, decoded, sender)
                .map_err(runtime_filter_rejection)?;
            self.adopt_participant(node_execution, installed, participant)?;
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
        node_execution: NodeExecutionRef,
        installed: &InstalledNodeExecution,
        contribution: &proto::RuntimeFilterContribution,
        stopped: &(dyn Fn() -> bool + Sync),
    ) -> Result<Option<DecodedRuntimeFilterContribution>, HostRejection> {
        if contribution.participant_id == 0 {
            if contribution.lifecycle.is_some() || contribution.install.is_some() {
                return Err(node_execution_facts_rejection(
                    NodeExecutionFactsFailure::InstallWithoutParticipant,
                ));
            }
            return Ok(None);
        }
        let control = NodeExecutionTypeConstructionControl(installed, stopped);
        novarocks_scalar_types::PureCompileControl::checkpoint(
            &control,
            novarocks_scalar_types::CompilePhase::LowerProgram,
            0,
        )
        .map_err(|_| cancelled_establish())?;
        // The original query options installed this policy while the
        // node execution established. Validate against those same options.
        let (context, memory_request) = {
            let facts = installed
                .facts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if facts.released {
                return Err(cancelled_establish());
            }
            let options = facts.query_options.as_ref().ok_or_else(|| {
                node_execution_facts_rejection(NodeExecutionFactsFailure::QueryOptionsMissing)
            })?;
            let context = installed
                .node_execution_resources
                .lock()
                .expect("original query resources")
                .as_ref()
                .cloned()
                .ok_or_else(|| {
                    node_execution_facts_rejection(NodeExecutionFactsFailure::Unavailable(
                        node_execution,
                    ))
                })?;
            (
                context,
                crate::query_resources::QueryMemoryRequest::from(options.runtime().as_ref()),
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
                .map_err(|cause| node_execution_type_construction_rejection(&cause))?;
            decoded_contribution(node_execution.query_execution_id(), contribution, &creator)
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
        node_execution: NodeExecutionRef,
        installed: &InstalledNodeExecution,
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
            close_participant(node_execution, &participant);
            return Err(cancelled_establish());
        }
        if facts.participant.is_some() {
            drop(facts);
            close_participant(node_execution, &participant);
            return Err(sealed_participant());
        }
        facts.participant = Some(participant);
        Ok(())
    }

    fn install_catalogs(
        &self,
        execution_id: QueryExecutionId,
        catalogs: Vec<CatalogProperties>,
        installed: &InstalledNodeExecution,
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
        // The old stack ran every connector bind on this runtime's blocking
        // pool, which also gave the bind an ambient Tokio context. This host is
        // called on a thread the owner chose, so it enters the injected runtime
        // explicitly instead: the guarantee a connector depends on then comes
        // from the runtime it was composed with rather than from whoever
        // happened to call `materialize`.
        let _runtime_context = self.catalog_install_runtime.enter();

        // The whole-set fast path: when every exact runtime is already Ready
        // this leases them in one move and touches no connector. A conflict is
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

impl WorkerNodeExecutionHost {
    /// Takes a released marker without installing anything.
    ///
    /// A marker exists only between a release that arrived before its
    /// establish and the materialize that answers it. Every exit from
    /// `materialize` has to take it, or the marker outlives the attempt.
    fn discard_released_marker(&self, node_execution: NodeExecutionRef) {
        let mut node_executions = self
            .node_executions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if node_executions
            .get(node_execution)
            .is_some_and(|installed| !installed.instance_owned && installed.is_released())
        {
            node_executions.remove(node_execution);
        }
    }
}

enum InstanceSenders {
    Admitted(InstanceWorkIssuer),
    Scoped(FilterSenders),
}

impl InstanceSenders {
    fn launch(
        &self,
        context: &NodeExecutionResources,
    ) -> Result<RuntimeFilterLaunch, HostRejection> {
        let memory = context.memory_binding().memory_context();
        Ok(match self {
            Self::Admitted(issuer) => RuntimeFilterLaunch::Admitted(
                issuer
                    .runtime_filter_sender()
                    .map_err(node_execution_work_rejection)?
                    .with_memory_context(Some(memory)),
            ),
            Self::Scoped(senders) => RuntimeFilterLaunch::Scoped {
                senders: senders.clone(),
                memory: memory.clone(),
            },
        })
    }
}

/// The one admitted NodeExecution incarnation. Directory retention follows this
/// capability, including every actual in-flight call clone held by its owner.
struct RpcNodeExecutionInstance {
    host: ManuallyDrop<Arc<WorkerNodeExecutionHost>>,
    node_execution: NodeExecutionRef,
    installed: ManuallyDrop<Arc<InstalledNodeExecution>>,
    senders: ManuallyDrop<InstanceSenders>,
    work: Option<ExitObligation>,
    materialization_started: AtomicBool,
    release_started: AtomicBool,
    release_completed: AtomicBool,
}

impl NodeExecutionHostFactory for WorkerNodeExecutionHost {
    fn create_instance(
        self: Arc<Self>,
        node_execution: NodeExecutionRef,
        grant: NodeExecutionInstanceGrant,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, HostRejection> {
        if grant.node_execution() != node_execution {
            return Err(node_execution_facts_rejection(
                NodeExecutionFactsFailure::InstanceCapabilityRequired,
            ));
        }
        self.register_instance(node_execution, || {
            let (mut work, issuer) = grant.into_parts();
            if let Err(error) = work.start() {
                work.revoke_unused_and_exit()
                    .expect("refused original instance was never started");
                return Err(node_execution_work_rejection(
                    novarocks_worker::NodeExecutionWorkError::Exit(error),
                ));
            }
            Ok((Some(work), InstanceSenders::Admitted(issuer)))
        })
    }
}

impl SharedHostFactory for WorkerNodeExecutionHost {
    fn create(
        self: Arc<Self>,
        node: NodeExecutionRef,
        senders: FilterSenders,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, HostRejection> {
        self.register_instance(node, || Ok((None, InstanceSenders::Scoped(senders))))
    }
}

impl WorkerNodeExecutionHost {
    fn register_instance(
        self: Arc<Self>,
        node_execution: NodeExecutionRef,
        owner: impl FnOnce() -> Result<(Option<ExitObligation>, InstanceSenders), HostRejection>,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, HostRejection> {
        let (installed, work, senders) = {
            let mut node_executions = self
                .node_executions
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if node_executions.get(node_execution).is_some() {
                return Err(node_execution_facts_rejection(
                    NodeExecutionFactsFailure::AlreadyMaterialized,
                ));
            }
            if node_executions
                .by_execution
                .contains_key(&node_execution.query_execution_id())
            {
                return Err(node_execution_facts_rejection(
                    NodeExecutionFactsFailure::ExecutionAlreadyInstalled(
                        node_execution.query_execution_id(),
                    ),
                ));
            }
            let (work, senders) = owner()?;
            let installed = Arc::new(InstalledNodeExecution::instance_owned());
            node_executions.insert(node_execution, Arc::clone(&installed));
            (installed, work, senders)
        };
        Ok(Arc::new(RpcNodeExecutionInstance {
            host: ManuallyDrop::new(self),
            node_execution,
            installed: ManuallyDrop::new(installed),
            senders: ManuallyDrop::new(senders),
            work,
            materialization_started: AtomicBool::new(false),
            release_started: AtomicBool::new(false),
            release_completed: AtomicBool::new(false),
        }))
    }
}

impl NodeExecutionHostInstance for RpcNodeExecutionInstance {
    fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    fn materialize(
        &self,
        request: SharedFactsRequest<'_>,
        control: &dyn NodeExecutionMaterializationControl,
    ) -> Result<(), HostRejection> {
        if request.node_execution() != self.node_execution {
            return Err(node_execution_facts_rejection(
                NodeExecutionFactsFailure::WrongInstanceNodeExecution {
                    expected: self.node_execution,
                    actual: request.node_execution(),
                },
            ));
        }
        self.host.still_establishing(&self.installed)?;
        if self.materialization_started.swap(true, Ordering::AcqRel) {
            return Err(node_execution_facts_rejection(
                NodeExecutionFactsFailure::AlreadyMaterialized,
            ));
        }
        let result = (|| {
            if control.is_stopped() {
                return Err(cancelled_establish());
            }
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
        // The scoped owner retains partially installed resources through
        // sender join and Root drain, even when materialization failed.
        if result.is_err() && matches!(&*self.senders, InstanceSenders::Admitted(_)) {
            // R may already have run while M was installing. Repeat only this
            // same instance's rollback; no successor can occupy its directory
            // until the last actual capability owner has exited.
            drop(self.host.tear_down(self.node_execution, &self.installed));
        }
        result
    }

    fn seal_runtime_filter_evidence(&self) -> FinalNodeExecutionEvidence {
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = &self.host.test_controls {
            crate::execution_fault::hold_on_host(
                controls,
                self.node_execution,
                novarocks_dev_controls::QueryLifecycleFaultKind::RuntimeFilterSealHold,
                novarocks_observation_markers::NODE_EXECUTION_RUNTIME_FILTER_SEAL_HELD,
            )
            .expect("authorized RF sealing gate");
        }
        // Only normal instance sealing may wait. Keep ingress live and leave
        // the facts and OnceLock available to concurrent teardown.
        #[cfg(novarocks_dev_controls)]
        {
            let participant = self
                .installed
                .facts
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .participant
                .clone();
            if let Some(participant) = participant {
                participant.begin_runtime_filter_seal();
            }
        }
        let evidence = self.installed.seal(self.node_execution);
        if matches!(&*self.senders, InstanceSenders::Scoped(_)) {
            let participant = self
                .installed
                .facts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .participant
                .clone();
            if let Some(participant) = participant {
                participant.shutdown_sender();
            }
        }
        evidence
    }
    fn release(&self) -> FinalNodeExecutionEvidence {
        if self.release_started.swap(true, Ordering::AcqRel) {
            if !self.release_completed.load(Ordering::Acquire) {
                // Concurrent re-entry or a panicking first release has no
                // positive exit evidence. This API cannot report Unknown.
                std::process::abort();
            }
            return FinalNodeExecutionEvidence::none();
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = &self.host.test_controls {
            crate::execution_fault::hold_on_host(
                controls,
                self.node_execution,
                novarocks_dev_controls::QueryLifecycleFaultKind::NodeExecutionCleanupHold,
                novarocks_observation_markers::NODE_EXECUTION_CLEANUP_HELD,
            )
            .expect("authorized node execution cleanup gate");
        }
        let evidence = self.host.tear_down(self.node_execution, &self.installed);
        self.release_completed.store(true, Ordering::Release);
        evidence
    }

    fn advance_shared_domain(
        &self,
        domain: &NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection> {
        self.host
            .apply_shared_domain(self.node_execution, &self.installed, &self.senders, domain)
    }
}

impl Drop for RpcNodeExecutionInstance {
    fn drop(&mut self) {
        let released = self.release_completed.load(Ordering::Acquire);
        if released {
            self.host
                .node_executions
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove_if_same(self.node_execution, &self.installed);
        }
        let work = self.work.take();
        // SAFETY: these fields are initialized once and destroyed only here.
        // ManuallyDrop prevents a second automatic Drop after the exit fact.
        unsafe {
            ManuallyDrop::drop(&mut self.installed);
            ManuallyDrop::drop(&mut self.senders);
            ManuallyDrop::drop(&mut self.host);
        }
        if let Some(work) = work
            && released
        {
            work.exited()
                .expect("original instance exits after its real resources");
        }
    }
}

/// Republishes the catalog lease gauge when a lease-taking scope exits.
///
/// A cold install can take some leases and then refuse, so the gauge has to
/// be republished on the refusal path too; a guard states that once instead
/// of at every `?`.
struct RepublishCatalogGaugesOnExit<'host>(&'host WorkerNodeExecutionHost);

impl Drop for RepublishCatalogGaugesOnExit<'_> {
    fn drop(&mut self) {
        self.0.publish_catalog_lease_metrics();
    }
}

/// This host reconciles catalog reachability because it is this process's only
/// catalog lease owner: it takes the leases on establish and drops them on
/// release, so it is the only owner that can decide what is still needed.
impl CatalogReachabilityAuthority for WorkerNodeExecutionHost {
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
impl NodeExecutionHost for WorkerNodeExecutionHost {
    fn materialize(&self, request: SharedFactsRequest<'_>) -> Result<(), HostRejection> {
        let released = self
            .node_executions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(request.node_execution())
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
        self.discard_released_marker(request.node_execution());
        projected?;
        if released {
            return Err(cancelled_establish());
        }
        Err(node_execution_facts_rejection(
            NodeExecutionFactsFailure::InstanceCapabilityRequired,
        ))
    }

    fn release(&self, node_execution: NodeExecutionRef) -> FinalNodeExecutionEvidence {
        let installed = {
            let mut node_executions = self
                .node_executions
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if node_executions
                .get(node_execution)
                .is_some_and(|owner| owner.instance_owned)
                || node_executions
                    .by_execution
                    .get(&node_execution.query_execution_id())
                    .and_then(|owner| node_executions.get(*owner))
                    .is_some_and(|owner| owner.instance_owned)
            {
                // This temporary legacy API cannot return a typed refusal.
                // Never turn a key-only call into false release evidence.
                std::process::abort();
            }
            match node_executions.remove(node_execution) {
                Some(installed) => installed,
                None => {
                    // Nothing is installed under this reference — either this
                    // is a second release, or the owner is releasing a node execution
                    // whose `materialize` has not started yet.
                    //
                    // The second case is real: the owner admits
                    // `Establishing -> Aborting`, a node execution with no tasks
                    // completes that abort immediately, and it calls `release`
                    // exactly once per node execution — so a materialize that then ran
                    // would install facts nothing would ever take back. Leaving
                    // a released marker makes that establish refuse instead.
                    // The marker is consumed by the materialize that follows,
                    // so markers are bounded by in-flight establishes rather
                    // than accumulating.
                    node_executions.insert_released_marker(node_execution);
                    self.catalog_manager
                        .release_query(node_execution.query_execution_id());
                    // Published after this owner's own lock is released: the
                    // metrics layer holds no execution resource references and
                    // must not be reached with one held.
                    drop(node_executions);
                    self.publish_catalog_lease_metrics();
                    return FinalNodeExecutionEvidence::none();
                }
            }
        };
        self.tear_down(node_execution, &installed)
    }

    fn advance_shared_domain(
        &self,
        node_execution: NodeExecutionRef,
        domain: &NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection> {
        let installed = self.active_node_execution(node_execution)?;
        if installed.instance_owned {
            return Err(node_execution_facts_rejection(
                NodeExecutionFactsFailure::InstanceCapabilityRequired,
            ));
        }
        let _ = domain;
        Err(node_execution_facts_rejection(
            NodeExecutionFactsFailure::InstanceCapabilityRequired,
        ))
    }
}

impl WorkerNodeExecutionHost {
    fn apply_shared_domain(
        &self,
        node_execution: NodeExecutionRef,
        installed: &InstalledNodeExecution,
        senders: &InstanceSenders,
        domain: &NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection> {
        self.still_establishing(installed)?;
        match domain {
            // The catalog domain is a scalar: a new version replaces the whole
            // binding. This backend can add a query's catalog leases but can
            // only drop them as a whole query, so a replacement that removes
            // one catalog has no representation here — and applying it as an
            // addition would silently keep the removed catalog resolvable.
            NodeExecutionDomainUpdate::CatalogBinding { .. } => {
                Err(node_execution_facts_rejection(
                    NodeExecutionFactsFailure::CatalogReplacementUnsupported,
                ))
            }
            NodeExecutionDomainUpdate::SharedDynamicFilter { payload, .. } => {
                let contribution = runtime_filter_install(payload.as_ref())?;
                let Some(decoded) =
                    self.decode_contribution(node_execution, installed, contribution, &|| false)?
                else {
                    // An advance exists to carry a change. "Install nothing"
                    // either says the participant should be removed, which a
                    // sealed participant cannot represent, or says nothing at
                    // all.
                    return Err(node_execution_facts_rejection(
                        NodeExecutionFactsFailure::EmptyFilterAdvance,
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
                    .node_execution_resources
                    .lock()
                    .expect("original query resources")
                    .clone()
                    .ok_or_else(|| {
                        node_execution_facts_rejection(NodeExecutionFactsFailure::Unavailable(
                            node_execution,
                        ))
                    })?;
                let sender = senders.launch(&context)?;
                let participant = (self.runtime_filter_installer)(
                    node_execution.query_execution_id(),
                    decoded,
                    sender,
                )
                .map_err(runtime_filter_rejection)?;
                self.adopt_participant(node_execution, installed, participant)
            }
            NodeExecutionDomainUpdate::Credential(update) => {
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
            return Err(node_execution_facts_rejection(
                NodeExecutionFactsFailure::InstallWithoutParticipant,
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

fn node_execution_type_construction_rejection(
    cause: &crate::type_construction::TypeConstructionError,
) -> HostRejection {
    HostRejection::from_domain(
        super::execution_host::failure_category(cause),
        novarocks_execution::runtime::task::ExecutionFailure::from_domain(cause.clone()),
    )
}

/// Freeze one immutable observation for final node execution reads. Closure
/// and producer stop authorize this snapshot before resource teardown. Drain
/// already available completions without assigning a cancellation cause to
/// open channels or counting them again when the instance leaves.
fn seal_runtime_filter_evidence(
    node_execution: NodeExecutionRef,
    participant: &Arc<RuntimeFilterParticipant>,
) -> FinalNodeExecutionEvidence {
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
                    node_execution = %node_execution,
                    error = %error,
                    "invalid sealed runtime filter contribution reported as unavailable on the final node execution read"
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
                node_execution = %node_execution,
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

fn close_participant(
    node_execution: NodeExecutionRef,
    participant: &Arc<RuntimeFilterParticipant>,
) {
    // The task protocol's release is deliberately cause-free: the owner
    // publishes the termination cause on the node execution and on every task, and
    // this boundary is called identically for a rollback and for a normal
    // release. Naming `COORDINATOR_FINALIZE` or `COORDINATOR_ABORT` here would
    // state a cause this host does not know.
    if let Err(error) = participant.close(QueryTerminationReason::Unspecified) {
        error!(
            target: "novarocks::task_execution",
            node_execution = %node_execution,
            error = %error,
            "runtime filter participant close did not complete; the participant is dropped"
        );
    }
}

/// The node execution owner already retired this install attempt.
fn cancelled_establish() -> HostRejection {
    retired_install(None)
}

fn sealed_participant() -> HostRejection {
    node_execution_facts_rejection(NodeExecutionFactsFailure::SealedParticipant)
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
/// A concurrent node execution retirement is an observation, not a new Task cause.
fn catalog_rejection(
    installed: &InstalledNodeExecution,
    error: CatalogManagerError,
) -> HostRejection {
    if installed.is_released() {
        return retired_install(Some(error));
    }
    HostRejection::from_domain(super::execution_host::failure_category(&error), error)
}

fn node_execution_work_rejection(error: novarocks_worker::NodeExecutionWorkError) -> HostRejection {
    if error.is_stopped() {
        return cancelled_establish();
    }
    HostRejection::from_domain(TaskFailureCategory::Internal, error)
}

fn runtime_filter_rejection(error: RuntimeFilterContractError) -> HostRejection {
    HostRejection::from_domain(super::execution_host::failure_category(&error), error)
}

#[derive(Debug)]
struct RetiredNodeExecutionInstall(Option<CatalogManagerError>);
impl fmt::Display for RetiredNodeExecutionInstall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the node execution was released while its shared facts were being installed")
    }
}
impl std::error::Error for RetiredNodeExecutionInstall {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.as_ref().map(|error| error as _)
    }
}
impl novarocks_execution_types::failure::FailureProjection for RetiredNodeExecutionInstall {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::stop_observation(FailureReason::new(
            domain::RPC,
            std::num::NonZeroU16::new(810).unwrap(),
        ))
    }
}
fn retired_install(source: Option<CatalogManagerError>) -> HostRejection {
    let cause = RetiredNodeExecutionInstall(source);
    let detail = novarocks_execution_types::SafeDetail::truncating_display(&cause);
    HostRejection::from_domain_with_detail(TaskFailureCategory::Execution, cause, detail)
}

/// Facts owned by this node execution materialization boundary. Foreign codec,
/// Connector and memory causes use their own projection and source chain.
#[derive(Debug)]
enum NodeExecutionFactsFailure {
    Unavailable(NodeExecutionRef),
    Released,
    AlreadyMaterialized,
    InstanceCapabilityRequired,
    WrongInstanceNodeExecution {
        expected: NodeExecutionRef,
        actual: NodeExecutionRef,
    },
    ExecutionAlreadyInstalled(QueryExecutionId),
    InstallWithoutParticipant,
    CatalogReplacementUnsupported,
    EmptyFilterAdvance,
    SealedParticipant,
    TaskNodeExecutionUnavailable(QueryExecutionId),
    QueryOptionsMissing,
    FilterCarrier(DomainVersion),
    FilterParticipantUnavailable(QueryExecutionId),
    StorageNodeExecutionUnavailable(QueryExecutionId),
}
impl fmt::Display for NodeExecutionFactsFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(node_execution) => write!(f, "node_execution {node_execution} holds no shared facts"),
            Self::Released => f.write_str("the node execution released its shared facts"),
            Self::AlreadyMaterialized => f.write_str("node execution shared facts are already materialized"),
            Self::InstanceCapabilityRequired => f.write_str("node execution operation requires its original host instance capability"),
            Self::WrongInstanceNodeExecution { expected, actual } => write!(f, "host instance for {expected} cannot materialize {actual}"),
            Self::ExecutionAlreadyInstalled(execution) => write!(f, "query execution {execution:?} already has a host instance"),
            Self::InstallWithoutParticipant => f.write_str("runtime filter contribution names no participant but carries an install"),
            Self::CatalogReplacementUnsupported => f.write_str("a catalog binding replacement cannot be applied because catalog leases are released only for a whole query"),
            Self::EmptyFilterAdvance => f.write_str("a shared dynamic filter advance carries no participant install"),
            Self::SealedParticipant => f.write_str("a runtime filter participant is already installed and sealed for this attempt"),
            Self::TaskNodeExecutionUnavailable(execution) => write!(f, "task of {execution:?} has no established node execution"),
            Self::QueryOptionsMissing => f.write_str("active node execution has no installed query options"),
            Self::FilterCarrier(version) => write!(f, "task dynamic filter version {} is not a codec-produced runtime filter envelope", version.get()),
            Self::FilterParticipantUnavailable(execution) => write!(f, "task dynamic filter for {execution:?} has no installed participant"),
            Self::StorageNodeExecutionUnavailable(execution) => write!(f, "no established node execution holds storage credentials for {execution:?}"),
        }
    }
}
impl std::error::Error for NodeExecutionFactsFailure {}
impl novarocks_execution_types::failure::FailureProjection for NodeExecutionFactsFailure {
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
            Self::WrongInstanceNodeExecution { .. } => (FailureClass::Invariant, 9014),
            Self::ExecutionAlreadyInstalled(_) => (FailureClass::Invariant, 9015),
            Self::InstallWithoutParticipant => (FailureClass::Invariant, 9004),
            Self::CatalogReplacementUnsupported => (FailureClass::Invariant, 9005),
            Self::EmptyFilterAdvance => (FailureClass::Invariant, 9006),
            Self::SealedParticipant => (FailureClass::Invariant, 9007),
            Self::TaskNodeExecutionUnavailable(_) => (FailureClass::Dependency, 9008),
            Self::QueryOptionsMissing => (FailureClass::Invariant, 9009),
            Self::FilterCarrier(_) => (FailureClass::Invariant, 9010),
            Self::FilterParticipantUnavailable(_) => (FailureClass::Dependency, 9011),
            Self::StorageNodeExecutionUnavailable(_) => (FailureClass::Dependency, 9012),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
fn node_execution_facts_rejection(source: NodeExecutionFactsFailure) -> HostRejection {
    let detail = novarocks_execution_types::SafeDetail::truncating_display(&source);
    // The operation refusal verdict is separate from the Task cause's
    // neutral classification. This adapter owns this local policy vocabulary.
    let category = match &source {
        NodeExecutionFactsFailure::InstallWithoutParticipant
        | NodeExecutionFactsFailure::CatalogReplacementUnsupported
        | NodeExecutionFactsFailure::EmptyFilterAdvance
        | NodeExecutionFactsFailure::SealedParticipant => TaskFailureCategory::Protocol,
        NodeExecutionFactsFailure::AlreadyMaterialized
        | NodeExecutionFactsFailure::InstanceCapabilityRequired
        | NodeExecutionFactsFailure::WrongInstanceNodeExecution { .. }
        | NodeExecutionFactsFailure::ExecutionAlreadyInstalled(_)
        | NodeExecutionFactsFailure::QueryOptionsMissing
        | NodeExecutionFactsFailure::FilterCarrier(_) => TaskFailureCategory::Internal,
        NodeExecutionFactsFailure::Unavailable(_)
        | NodeExecutionFactsFailure::Released
        | NodeExecutionFactsFailure::TaskNodeExecutionUnavailable(_)
        | NodeExecutionFactsFailure::FilterParticipantUnavailable(_)
        | NodeExecutionFactsFailure::StorageNodeExecutionUnavailable(_) => {
            TaskFailureCategory::Execution
        }
    };
    HostRejection::from_domain_with_detail(category, source, detail)
}

#[derive(Debug)]
struct DynamicFilterNotAccepted {
    version: DomainVersion,
    status: novarocks_worker::runtime_filter::domain::BackendAcceptStatus,
    detail: novarocks_execution_types::failure::BoundedDetail,
}
impl std::fmt::Display for DynamicFilterNotAccepted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "task dynamic filter version {} received status {:?}: {}",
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
/// `NodeExecutionRef`. This maps the execution id it does have onto the node execution
/// that installed the facts, and refuses when there is none: an unestablished
/// or released node execution has no runtime filter, no catalog lease, and no
/// storage credential, and there is no process-level substitute for any of
/// them that a task could legitimately fall back to.
use novarocks_execution::runtime::task::io::{TaskEvent, TaskEventSink};
use novarocks_execution::runtime_filter::RuntimeFilterSessionRef;
use novarocks_execution_types::task_execution::domain::{CodecOwnedContent, DomainVersion};
use novarocks_proto::filter;

use crate::worker_task_execution::execution_host::TaskNodeExecutionFacts;
use novarocks_connector_api::connector::{
    ConnectorExecutionReadBinding, ConnectorExecutionWriteBinding,
};
use novarocks_connector_types::CatalogHandle;

impl TaskNodeExecutionFacts for WorkerNodeExecutionHost {
    fn validate_task_catalogs(
        &self,
        execution: QueryExecutionId,
        handles: &[novarocks_connector_types::CatalogHandle],
    ) -> Result<bool, HostRejection> {
        let Some(_) = self.catalog_management_mode else {
            return Ok(false);
        };
        let node_execution = self
            .node_execution_for_execution(execution)
            .ok_or_else(|| {
                node_execution_facts_rejection(
                    NodeExecutionFactsFailure::TaskNodeExecutionUnavailable(execution),
                )
            })?;
        let installed = self.active_node_execution(node_execution)?;
        let authority = {
            let facts = installed
                .facts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if facts.released {
                return Err(node_execution_facts_rejection(
                    NodeExecutionFactsFailure::Released,
                ));
            }
            facts.catalog_authority.clone()
        };
        let Some(authority) = authority else {
            return Err(catalog_authority::rejection(
                CatalogAuthorityFailure::TaskSubset,
            ));
        };
        authority.validate_task_catalogs(handles, |handle| {
            self.catalog_manager
                .resolve_for_query(execution, handle)
                .is_some()
        })?;
        Ok(true)
    }

    fn node_execution_resources(
        &self,
        execution: QueryExecutionId,
    ) -> Result<Arc<NodeExecutionResources>, HostRejection> {
        let node_execution = self
            .node_execution_for_execution(execution)
            .ok_or_else(|| {
                node_execution_facts_rejection(
                    NodeExecutionFactsFailure::TaskNodeExecutionUnavailable(execution),
                )
            })?;
        let installed = self.active_node_execution(node_execution)?;
        let context = installed
            .node_execution_resources
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        context.ok_or_else(|| {
            node_execution_facts_rejection(NodeExecutionFactsFailure::QueryOptionsMissing)
        })
    }

    fn query_options(
        &self,
        execution: QueryExecutionId,
    ) -> Result<EstablishedQueryOptions, HostRejection> {
        let node_execution = self
            .node_execution_for_execution(execution)
            .ok_or_else(|| {
                node_execution_facts_rejection(
                    NodeExecutionFactsFailure::TaskNodeExecutionUnavailable(execution),
                )
            })?;
        let installed = self.active_node_execution(node_execution)?;
        let facts = installed
            .facts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if facts.released {
            return Err(node_execution_facts_rejection(
                NodeExecutionFactsFailure::Released,
            ));
        }
        facts.query_options.clone().ok_or_else(|| {
            node_execution_facts_rejection(NodeExecutionFactsFailure::QueryOptionsMissing)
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
                        "task of {execution:?} binds a runtime filter but its node execution installed \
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
                     node execution installed none on this backend"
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
        Arc::new(NodeExecutionRuntimeFilterEventSink {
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
        let Some(node_execution) = self.node_execution_for_execution(execution) else {
            return false;
        };
        let installed = {
            let node_executions = self
                .node_executions
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            match node_executions.get(node_execution) {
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
        // node execution alive through its own sink.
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
                node_execution_facts_rejection(NodeExecutionFactsFailure::FilterCarrier(version))
            })?
            .clone();
        let participant = self.participant_for_execution(execution).ok_or_else(|| {
            node_execution_facts_rejection(NodeExecutionFactsFailure::FilterParticipantUnavailable(
                execution,
            ))
        })?;
        let response = crate::runtime_filter_envelope::deliver_runtime_filter_envelope(
            participant
                as Arc<dyn crate::runtime_filter_envelope::WorkerRuntimeFilterEnvelopeIngress>,
            envelope,
        )
        .map_err(|source| {
            HostRejection::from_domain(super::execution_host::failure_category(&source), source)
        })?;
        // A duplicate is a legal answer to a replayed push.
        if response.result.status()
            == novarocks_worker::runtime_filter::domain::BackendAcceptStatus::Rejected
        {
            let source = DynamicFilterNotAccepted {
                version,
                status: response.result.status(),
                detail: novarocks_execution_types::failure::BoundedDetail::truncating(
                    response.result.rejection_reason().unwrap_or_default(),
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
        // and failing here says which node execution is missing.
        self.node_execution_for_execution(execution)
            .and_then(|node_execution| self.storage_resolver_for_node_execution(node_execution))
            .ok_or_else(|| {
                node_execution_facts_rejection(
                    NodeExecutionFactsFailure::StorageNodeExecutionUnavailable(execution),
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
struct NodeExecutionRuntimeFilterEventSink {
    /// Resolved once, when the fragment is installed: the node execution has
    /// materialized by then, and a query with no filter on this backend has
    /// nothing to fold into.
    participant: Option<Arc<RuntimeFilterParticipant>>,
    task_key: UniqueId,
}

impl TaskEventSink for NodeExecutionRuntimeFilterEventSink {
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
