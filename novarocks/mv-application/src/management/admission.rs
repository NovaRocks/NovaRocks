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

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};

use novarocks_spi::connector::{
    CatalogHandle, ConnectorCommittedVersion, ConnectorControlRuntimeId,
    ConnectorDocumentManagementOperation, ConnectorTableIdentity, ConnectorTableObjectId,
};

use crate::activity::{
    CanonicalMvTarget, MvActivityAdmissionError, MvActivityGate, MvActivityGateError,
    MvActivityObservation, MvActivityOwner, MvActivityPermit, MvActivityTicket,
};

/// Single-use proof that the management owner admitted the exact same Current
/// observation after effect closure and owner/incarnation validation.
/// Historical reads and foreign-owner observations cannot construct it.
#[derive(Debug)]
pub struct MvCurrentManagementAdmission {
    target: ManagedMvTarget,
    metadata_version: ConnectorCommittedVersion,
    liveness: ManagementObservationLiveness,
}

impl MvCurrentManagementAdmission {
    pub(crate) fn matches_keyed(
        &self,
        documents: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    ) -> bool {
        self.liveness.is_open()
            && self.target == documents.management_target
            && self.metadata_version == documents.view.metadata_version
    }

    pub(crate) fn is_open(&self) -> bool {
        self.liveness.is_open()
    }

    #[cfg(test)]
    pub(crate) fn for_test_keyed(
        documents: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    ) -> Self {
        Self {
            target: documents.management_target.clone(),
            metadata_version: documents.view.metadata_version.clone(),
            liveness: ManagementObservationLiveness::new(),
        }
    }
}

use super::name_lifecycle::NameLifecycle;
use super::observation::{
    FreshCreateIntentObservation, ManagementObservationAuthorization,
    ManagementObservationLiveness, PendingCreateIntentObservation,
};
use super::{
    CreateIntent, CreateIntentResponsibility, DeploymentOwner, EffectDisposition, EffectIdentity,
    EffectResponsibility, EffectScope, ManagedMvTarget, ManagementClock, ManagementContinuation,
    ManagementObservationError, ManagementObservationPhase, ManagementObservationState,
    ManagementTimestamp, NameStartupGrace, NameStartupGraceObservation, ProcessIncarnation,
    RemoteEffectPolicy, StartupIsolationEvidence, SystemManagementClock, UnsettledEffect,
};

/// Fresh deletion-only preparation for an already installed exact target.
/// It cannot authorize a data projection, publication, or readmission.
#[derive(Debug)]
pub struct MvDropManagementObservation {
    target: ManagedMvTarget,
    dependencies: ManagementDependencySet,
    root_binding: novarocks_spi::connector::DocumentIdentity,
    slots: Option<DropSlotFence>,
    retired: bool,
    metadata_version: ConnectorCommittedVersion,
    aggregate_state: Option<crate::persistence::aggregate_state::AggregateStateBinding>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DropSlotFence {
    management: novarocks_spi::connector::DocumentIdentity,
    configuration: novarocks_spi::connector::DocumentIdentity,
}

impl MvDropManagementObservation {
    pub fn target(&self) -> &ManagedMvTarget {
        &self.target
    }

    pub fn is_retired(&self) -> bool {
        self.retired
    }

    pub fn metadata_version(&self) -> &ConnectorCommittedVersion {
        &self.metadata_version
    }

    pub fn aggregate_state(
        &self,
    ) -> Option<&crate::persistence::aggregate_state::AggregateStateBinding> {
        self.aggregate_state.as_ref()
    }

    pub fn request(&self) -> ManagementRequest {
        ManagementRequest {
            catalog: self.target.catalog().clone(),
            table: self.target.table().clone(),
            expected_object_id: Some(self.target.object_id().clone()),
            operation: ConnectorDocumentManagementOperation::Drop,
            expected_dependencies: Some(self.dependencies.clone()),
            effect_scope: EffectScope::CATALOG_AND_OBJECT_DELETION,
            frozen_effect_identity: None,
            create_intent: None,
        }
    }

    /// Recheck the preparation after taking the same target's activity lease.
    pub fn matches(&self, other: &Self) -> bool {
        self.target == other.target
            && self.dependencies == other.dependencies
            && self.root_binding == other.root_binding
            && self.slots == other.slots
            && self.retired == other.retired
            && self.metadata_version == other.metadata_version
            && self.aggregate_state == other.aggregate_state
    }
}

/// Exact MV-domain dependencies frozen before a long computation. Reacquiring
/// the entrance with an older set fails rather than publishing old output.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagementDependencySet {
    definition_revision: [u8; 32],
    interpretation_revision: [u8; 32],
    publication_base: Option<[u8; 32]>,
    control_runtime_id: ConnectorControlRuntimeId,
}

impl ManagementDependencySet {
    pub const fn new(
        definition_revision: [u8; 32],
        interpretation_revision: [u8; 32],
        publication_base: Option<[u8; 32]>,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Self {
        Self {
            definition_revision,
            interpretation_revision,
            publication_base,
            control_runtime_id,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ManagementRequest {
    catalog: CatalogHandle,
    table: ConnectorTableIdentity,
    expected_object_id: Option<ConnectorTableObjectId>,
    operation: ConnectorDocumentManagementOperation,
    expected_dependencies: Option<ManagementDependencySet>,
    effect_scope: EffectScope,
    frozen_effect_identity: Option<EffectIdentity>,
    create_intent: Option<CreateIntent>,
}

impl ManagementRequest {
    pub fn try_new(
        catalog: CatalogHandle,
        table: ConnectorTableIdentity,
        expected_object_id: Option<ConnectorTableObjectId>,
        operation: ConnectorDocumentManagementOperation,
        expected_dependencies: Option<ManagementDependencySet>,
        effect_scope: EffectScope,
    ) -> Result<Self, ManagementAdmissionError> {
        if operation == ConnectorDocumentManagementOperation::Create
            || catalog.catalog_name() != &table.instance_id
            || expected_object_id.is_none()
            || expected_dependencies.is_none()
        {
            return Err(ManagementAdmissionError::InvalidRequest);
        }
        Ok(Self {
            catalog,
            table,
            expected_object_id,
            operation,
            expected_dependencies,
            effect_scope,
            frozen_effect_identity: None,
            create_intent: None,
        })
    }

    /// Construct the only admission request that can cross the first staged
    /// CREATE side effect. The caller owns the identity before any provider
    /// call; no physical object identity is guessed here.
    pub fn for_create_intent(intent: CreateIntent, effect_scope: EffectScope) -> Self {
        Self {
            catalog: intent.catalog().clone(),
            table: intent.table().clone(),
            expected_object_id: None,
            operation: ConnectorDocumentManagementOperation::Create,
            expected_dependencies: None,
            effect_scope,
            frozen_effect_identity: Some(intent.operation_id()),
            create_intent: Some(intent),
        }
    }

    /// One automatic-maintenance action is one management effect. Its exact
    /// current observation/dependencies and caller-frozen identity must be
    /// reacquired for every action; it cannot be reused as an attempt-wide
    /// composite lease.
    pub fn for_automatic_maintenance(effect: AutomaticMaintenanceEffect) -> Self {
        Self {
            catalog: effect.target.catalog().clone(),
            table: effect.target.table().clone(),
            expected_object_id: Some(effect.target.object_id().clone()),
            operation: ConnectorDocumentManagementOperation::SingleTargetUpdate,
            expected_dependencies: Some(effect.dependencies),
            effect_scope: effect.scope,
            frozen_effect_identity: Some(effect.operation_id),
            create_intent: None,
        }
    }

    pub const fn catalog(&self) -> &CatalogHandle {
        &self.catalog
    }

    pub const fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }

    pub const fn operation(&self) -> ConnectorDocumentManagementOperation {
        self.operation
    }
}

/// Typed exact input for one automatic durable action. The frontend adapter
/// supplies a newly observed target and dependencies for each action.
#[derive(Clone, Debug)]
pub struct AutomaticMaintenanceEffect {
    target: ManagedMvTarget,
    dependencies: ManagementDependencySet,
    operation_id: EffectIdentity,
    scope: EffectScope,
}

impl AutomaticMaintenanceEffect {
    pub const fn new(
        target: ManagedMvTarget,
        dependencies: ManagementDependencySet,
        operation_id: EffectIdentity,
        scope: EffectScope,
    ) -> Self {
        Self {
            target,
            dependencies,
            operation_id,
            scope,
        }
    }

    pub const fn target(&self) -> &ManagedMvTarget {
        &self.target
    }

    pub const fn operation_id(&self) -> EffectIdentity {
        self.operation_id
    }
}

/// What one target's management admission is doing in this process.
///
/// Only `Manageable` opens a new business write. Every other phase names what
/// is in the way, because "not ready" alone tells an operator nothing about
/// whether to wait, to observe, or to declare.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MvManagementPhase {
    /// Nothing in this process has observed the target yet.
    NotObserved,
    /// Admitted, idle, and open to a new business write.
    Manageable,
    /// A business write holds the target right now.
    Managing,
    /// An exact re-observation is owed before management reopens.
    AwaitingObservation,
    /// A committed effect must be re-observed before management reopens.
    AwaitingConvergence,
    /// One or more effects have an unknown outcome and block admission.
    AwaitingEffectSettlement { unsettled: usize },
    /// A CREATE was dispatched before its object identity existed and its
    /// response was lost.
    AwaitingCreateBinding,
    /// The entrance is stopping and admits nothing further.
    Stopping,
    /// A fresh Current observation found a different process incarnation.
    IncarnationMismatch,
    /// A fresh Current observation transferred this target to another deployment.
    OwnerMismatch,
}

impl MvManagementPhase {
    /// Whether a new business write can be admitted right now.
    pub const fn is_manageable(self) -> bool {
        matches!(self, Self::Manageable)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotObserved => "NOT_OBSERVED",
            Self::Manageable => "MANAGEABLE",
            Self::Managing => "MANAGING",
            Self::AwaitingObservation => "AWAITING_OBSERVATION",
            Self::AwaitingConvergence => "AWAITING_CONVERGENCE",
            Self::AwaitingEffectSettlement { .. } => "AWAITING_EFFECT_SETTLEMENT",
            Self::AwaitingCreateBinding => "AWAITING_CREATE_BINDING",
            Self::Stopping => "STOPPING",
            Self::IncarnationMismatch => "INCARNATION_MISMATCH",
            Self::OwnerMismatch => "OWNER_MISMATCH",
        }
    }
}

#[derive(Clone)]
pub struct ManagementEntrance {
    inner: Arc<EntranceInner>,
}

struct EntranceInner {
    owner: DeploymentOwner,
    incarnation: ProcessIncarnation,
    activity: MvActivityGate,
    names: Mutex<NameLifecycle>,
    state: Mutex<HashMap<ConnectorTableIdentity, TargetAdmissionState>>,
    retained_effects: Mutex<HashMap<ManagedMvTarget, HashMap<EffectIdentity, UnsettledEffect>>>,
    unbound_create: Mutex<HashMap<ConnectorTableIdentity, CreateIntentResponsibility>>,
}

struct TargetAdmissionState {
    observed_by_name: bool,
    is_aggregate: bool,
    target: ManagedMvTarget,
    dependencies: ManagementDependencySet,
    unsettled: HashMap<super::EffectIdentity, UnsettledEffect>,
    pending_slot_changes:
        HashMap<super::EffectIdentity, novarocks_spi::connector::UnknownCommitEvidence>,
    latest_slot_change_conclusion: Option<novarocks_spi::connector::CommitConclusion>,
    pending_committed_effect: Option<super::EffectIdentity>,
    pending_continuation: Option<ManagementContinuation>,
    pending_observation: Option<ManagementObservationAuthorization>,
    installed_observation: Option<ManagementObservationLiveness>,
    retired_drop_slots: Option<DropSlotFence>,
    ready: bool,
    incarnation_mismatch: bool,
    owner_mismatch: bool,
}

impl TargetAdmissionState {
    fn can_retire_after_startup_name_absence(&self, catalog: &CatalogHandle) -> bool {
        self.target.catalog() == catalog
            && !self.is_aggregate
            && self.unsettled.is_empty()
            && self.pending_slot_changes.is_empty()
            && self.pending_committed_effect.is_none()
            && matches!(
                self.pending_continuation.as_ref(),
                None | Some(ManagementContinuation::SameOwner { .. })
            )
            && self.pending_observation.is_none()
            && self.retired_drop_slots.is_none()
            && !self.incarnation_mismatch
            && !self.owner_mismatch
    }
}

impl ManagementEntrance {
    pub fn new(owner: DeploymentOwner, incarnation: ProcessIncarnation) -> Self {
        Self::with_name_lifecycle(
            owner,
            incarnation,
            None,
            RemoteEffectPolicy::default(),
            Arc::new(SystemManagementClock),
        )
    }

    pub fn new_starting(
        owner: DeploymentOwner,
        incarnation: ProcessIncarnation,
        started_at: ManagementTimestamp,
        policy: RemoteEffectPolicy,
        clock: Arc<dyn ManagementClock>,
    ) -> Self {
        Self::with_name_lifecycle(owner, incarnation, Some(started_at), policy, clock)
    }

    fn with_name_lifecycle(
        owner: DeploymentOwner,
        incarnation: ProcessIncarnation,
        started_at: Option<ManagementTimestamp>,
        policy: RemoteEffectPolicy,
        clock: Arc<dyn ManagementClock>,
    ) -> Self {
        Self {
            inner: Arc::new(EntranceInner {
                owner,
                incarnation,
                activity: MvActivityGate::new(),
                names: Mutex::new(NameLifecycle::new(started_at, policy, clock)),
                state: Mutex::new(HashMap::new()),
                retained_effects: Mutex::new(HashMap::new()),
                unbound_create: Mutex::new(HashMap::new()),
            }),
        }
    }

    pub fn note_startup_incarnation(&self, previous: &ProcessIncarnation) {
        if previous != &self.inner.incarnation {
            lock(&self.inner.names).note_discovery(Some(previous.clone()));
        }
    }

    pub fn note_incomplete_startup_discovery(&self) {
        lock(&self.inner.names).note_discovery(None);
    }

    pub fn finish_startup_discovery(&self, catalogs_available: bool) {
        lock(&self.inner.names).finish_discovery(catalogs_available);
    }

    pub async fn acquire_public_mv_mutation(
        &self,
        keys: impl IntoIterator<Item = super::PublicMvMutationKey>,
        cancelled: impl Future<Output = ()>,
    ) -> Result<super::PublicMvMutationObligation, ManagementAdmissionError> {
        let author = self
            .inner
            .names
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .public_mv_mutations
            .clone();
        author.acquire(keys, cancelled).await
    }

    pub fn accept_name_startup_declaration(&self, evidence: &StartupIsolationEvidence) {
        lock(&self.inner.names).accept_declaration(evidence, self.owner(), self.incarnation());
    }

    pub fn name_startup_observation(&self) -> NameStartupGraceObservation {
        lock(&self.inner.names).observe(self.incarnation())
    }

    pub fn take_name_startup_transition(&self) -> Option<NameStartupGraceObservation> {
        lock(&self.inner.names).take_transition(self.incarnation())
    }

    /// The DROP owner calls this before capturing even an absent table.
    pub fn check_name_startup_grace(&self) -> Result<(), ManagementAdmissionError> {
        check_name_startup_grace(&self.inner)
    }

    pub fn check_name_isolation(
        &self,
        table: &ConnectorTableIdentity,
    ) -> Result<(), ManagementAdmissionError> {
        if lock(&self.inner.names).isolated(table) {
            Err(ManagementAdmissionError::NameIsolated)
        } else {
            Ok(())
        }
    }

    /// Capture the original unresolved DROP identity before observing its exact name.
    pub fn unresolved_named_drop(
        &self,
        catalog: &CatalogHandle,
        table: &ConnectorTableIdentity,
    ) -> Option<EffectIdentity> {
        lock(&self.inner.names)
            .unresolved_drop(catalog, table)
            .map(|(effect, _)| effect)
    }

    /// Exact absence settles the named DROP only. It confers no object cleanup authority.
    pub fn observe_named_drop_absence(
        &self,
        catalog: &CatalogHandle,
        table: &ConnectorTableIdentity,
        observed_effect: EffectIdentity,
    ) {
        let mut names = lock(&self.inner.names);
        let Some((effect, object_id)) = names.unresolved_drop(catalog, table) else {
            return;
        };
        if effect != observed_effect {
            return;
        }
        let object_id = object_id.clone();
        names.settle(
            catalog,
            table,
            observed_effect,
            EffectDisposition::KnownCommitted,
        );
        let mut states = lock(&self.inner.state);
        if states.get(table).is_some_and(|state| {
            state.target.catalog() == catalog && state.target.object_id() == &object_id
        }) {
            let mut retired = states
                .remove(table)
                .expect("same exact admission under lock");
            retired.unsettled.remove(&observed_effect);
            retain_retired_target(&self.inner, retired);
        }
    }

    /// A new UUID releases the old target's local name occupation while the
    /// original DROP effect remains attributed to the old exact object.
    pub fn observe_named_replacement(
        &self,
        catalog: &CatalogHandle,
        table: &ConnectorTableIdentity,
        object: &ConnectorTableObjectId,
    ) {
        lock(&self.inner.names).release_displaced_drop_name(catalog, table, object);
    }

    pub fn pending_slot_changes(&self, table: &ConnectorTableIdentity) -> usize {
        lock(&self.inner.state)
            .get(table)
            .map_or(0, |state| state.pending_slot_changes.len())
    }
    pub fn latest_slot_change_conclusion(
        &self,
        table: &ConnectorTableIdentity,
    ) -> Option<novarocks_spi::connector::CommitConclusion> {
        lock(&self.inner.state)
            .get(table)
            .and_then(|state| state.latest_slot_change_conclusion.clone())
    }
    /// Call after every fresh keyed observation. Provider I/O runs without the
    /// admission mutex. Only terminal conclusions retire pending evidence.
    pub fn resolve_pending_slot_changes(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<SlotChangeConvergence, novarocks_spi::connector::ConnectorError> {
        self.resolve_slot_changes(
            &request.catalog_handle,
            &request.target,
            &request.object_id,
            |evidence| lease.resolve_keyed_commit(request.clone(), evidence),
        )
    }
    pub(super) fn resolve_slot_changes(
        &self,
        catalog: &CatalogHandle,
        table: &ConnectorTableIdentity,
        object_id: &novarocks_spi::connector::ConnectorTableObjectId,
        mut resolve: impl FnMut(
            novarocks_spi::connector::UnknownCommitEvidence,
        ) -> Result<
            novarocks_spi::connector::CommitConclusion,
            novarocks_spi::connector::ConnectorError,
        >,
    ) -> Result<SlotChangeConvergence, novarocks_spi::connector::ConnectorError> {
        use novarocks_spi::connector::{CommitConclusion, ConnectorError, ConnectorErrorKind};
        let pending = {
            let states = lock(&self.inner.state);
            match states.get(table) {
                Some(state)
                    if state.target.catalog() == catalog
                        && state.target.object_id() == object_id =>
                {
                    state.pending_slot_changes.clone()
                }
                Some(_) => {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "pending slot change target was replaced",
                    ));
                }
                None => return Ok(SlotChangeConvergence::default()),
            }
        };
        let mut result = SlotChangeConvergence::default();
        for (effect, evidence) in pending {
            let conclusion = resolve(evidence.clone())?;
            if conclusion == CommitConclusion::StillUnknown {
                continue;
            }
            let mut states = lock(&self.inner.state);
            let Some(state) = states.get_mut(table) else {
                continue;
            };
            if state.target.catalog() != catalog
                || state.target.object_id() != object_id
                || state.pending_slot_changes.get(&effect) != Some(&evidence)
            {
                continue;
            }
            state.pending_slot_changes.remove(&effect);
            state.latest_slot_change_conclusion = Some(conclusion.clone());
            result.reinstall_current_projection |=
                matches!(conclusion, CommitConclusion::Committed(_));
            result.conclusions.push(conclusion);
        }
        Ok(result)
    }

    pub async fn resolve_pending_slot_changes_async(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<SlotChangeConvergence, novarocks_spi::connector::ConnectorError> {
        use novarocks_spi::connector::{CommitConclusion, ConnectorError, ConnectorErrorKind};
        let catalog = &request.catalog_handle;
        let table = &request.target;
        let object_id = &request.object_id;
        let pending = {
            let states = lock(&self.inner.state);
            match states.get(table) {
                Some(state)
                    if state.target.catalog() == catalog
                        && state.target.object_id() == object_id =>
                {
                    state.pending_slot_changes.clone()
                }
                Some(_) => {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "pending slot change target was replaced",
                    ));
                }
                None => return Ok(SlotChangeConvergence::default()),
            }
        };
        let mut result = SlotChangeConvergence::default();
        for (effect, evidence) in pending {
            let conclusion = lease
                .resolve_keyed_commit_async(request.clone(), evidence.clone())
                .await?;
            if conclusion == CommitConclusion::StillUnknown {
                continue;
            }
            let mut states = lock(&self.inner.state);
            let Some(state) = states.get_mut(table) else {
                continue;
            };
            if state.target.catalog() != catalog
                || state.target.object_id() != object_id
                || state.pending_slot_changes.get(&effect) != Some(&evidence)
            {
                continue;
            }
            state.pending_slot_changes.remove(&effect);
            state.latest_slot_change_conclusion = Some(conclusion.clone());
            result.reinstall_current_projection |=
                matches!(conclusion, CommitConclusion::Committed(_));
            result.conclusions.push(conclusion);
        }
        Ok(result)
    }

    /// Revoke from the exact actual Current management slot independently of
    /// publication or root decoding. The caller supplies the actual view from
    /// its exact document lease; this negative observation grants no capability.
    pub fn revoke_foreign_current_management(
        &self,
        view: &novarocks_spi::connector::KeyedDocumentView,
        catalog: &CatalogHandle,
    ) -> Result<bool, crate::persistence::documents::MvDocumentError> {
        use crate::persistence::keyed_documents::{decode_management_slot, management_slot_name};
        let Some(slot) = view.slots.get(&management_slot_name()?) else {
            return Ok(false);
        };
        let (owner, incarnation) = decode_management_slot(&slot.value)?;
        let mut states = lock(&self.inner.state);
        if let Some(current) = states.get_mut(&view.table)
            && current.target.catalog() == catalog
            && current.target.object_id() == &view.object_id
            && (owner != self.inner.owner || incarnation != self.inner.incarnation)
        {
            current.ready = false;
            current.owner_mismatch = owner != self.inner.owner;
            current.incarnation_mismatch = incarnation != self.inner.incarnation;
            if let Some(installed) = &current.installed_observation {
                installed.close();
            }
            return Ok(true);
        }
        Ok(false)
    }

    /// Bind an exact named target for deletion after independently verifying its
    /// definition and interpretation. No cached projection grants this authority.
    pub async fn observe_named_drop(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
        install: bool,
    ) -> Result<MvDropManagementObservation, crate::persistence::documents::MvDocumentError> {
        use crate::persistence::keyed_documents::named_drop_identity;

        let view = lease.observe_keyed_documents_async(request.clone()).await?;
        let observed = named_drop_identity(&view, request.catalog_handle)?;
        let target = observed.target;
        let dependencies = ManagementDependencySet::new(
            *observed.definition_revision.as_bytes(),
            *observed.interpretation_revision.as_bytes(),
            None,
            lease.control_runtime_id(),
        );
        if install {
            self.install_named_target(target.clone(), dependencies.clone(), false);
        }
        Ok(MvDropManagementObservation {
            target,
            dependencies,
            root_binding: observed.root_binding,
            slots: None,
            retired: view.retired_mv_management_slot,
            metadata_version: view.metadata_version,
            aggregate_state: observed.aggregate_state,
        })
    }

    /// Observe only the strict current management/root facts needed to delete
    /// an already installed target. Missing current P never becomes an absent
    /// publication in a usable projection or a new readmission capability.
    pub fn observe_keyed_drop(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<
        (MvDropManagementObservation, SlotChangeConvergence),
        crate::persistence::documents::MvDocumentError,
    > {
        use crate::persistence::{
            documents::MvDocumentError, keyed_documents::decode_keyed_drop_documents,
        };
        let error = |message: &str| MvDocumentError::Contract(message.into());
        self.validate_keyed_drop_before_observation(lease, &request)?;
        let mut view = lease
            .observe_keyed_documents(request.clone())
            .map_err(MvDocumentError::KeyedStorage)?;
        // Revoke foreign exact-target authority before C/root decoding and
        // before consuming any pending slot evidence.
        if self.revoke_foreign_current_management(&view, &request.catalog_handle)? {
            return Err(error(
                "MV DROP Current management slot names another owner or incarnation",
            ));
        }
        let mut documents = decode_keyed_drop_documents(&view, request.catalog_handle.clone())?;
        let convergence = self.resolve_pending_slot_changes(lease, request.clone())?;
        if convergence.reinstall_current_projection {
            view = lease
                .observe_keyed_documents(request.clone())
                .map_err(MvDocumentError::KeyedStorage)?;
            if self.revoke_foreign_current_management(&view, &request.catalog_handle)? {
                return Err(error(
                    "MV DROP Current management slot names another owner or incarnation",
                ));
            }
            documents = decode_keyed_drop_documents(&view, request.catalog_handle.clone())?;
        }
        self.finish_keyed_drop_observation(lease, &request, documents, convergence)
    }

    /// Observe the same exact deletion facts using the original async leaves.
    /// The outer Source retains this future across borrowed waiter cancellation.
    pub async fn observe_keyed_drop_async(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<
        (MvDropManagementObservation, SlotChangeConvergence),
        crate::persistence::documents::MvDocumentError,
    > {
        use crate::persistence::{
            documents::MvDocumentError, keyed_documents::decode_keyed_drop_documents,
        };
        let error = |message: &str| MvDocumentError::Contract(message.into());
        self.validate_keyed_drop_before_observation(lease, &request)?;
        let mut view = lease
            .observe_keyed_documents_async(request.clone())
            .await
            .map_err(MvDocumentError::KeyedStorage)?;
        // Revoke foreign exact-target authority before C/root decoding and
        // before consuming any pending slot evidence.
        if self.revoke_foreign_current_management(&view, &request.catalog_handle)? {
            return Err(error(
                "MV DROP Current management slot names another owner or incarnation",
            ));
        }
        let mut documents = decode_keyed_drop_documents(&view, request.catalog_handle.clone())?;
        let convergence = self
            .resolve_pending_slot_changes_async(lease, request.clone())
            .await?;
        if convergence.reinstall_current_projection {
            view = lease
                .observe_keyed_documents_async(request.clone())
                .await
                .map_err(MvDocumentError::KeyedStorage)?;
            if self.revoke_foreign_current_management(&view, &request.catalog_handle)? {
                return Err(error(
                    "MV DROP Current management slot names another owner or incarnation",
                ));
            }
            documents = decode_keyed_drop_documents(&view, request.catalog_handle.clone())?;
        }
        self.finish_keyed_drop_observation(lease, &request, documents, convergence)
    }

    /// A retired envelope may be dropped without a Ready projection. It leaves
    /// the management entrance closed to all operations other than exact DROP.
    pub async fn observe_retired_keyed_drop_async(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<MvDropManagementObservation, crate::persistence::documents::MvDocumentError> {
        use crate::persistence::{
            documents::MvDocumentError,
            keyed_documents::{MV_DOCUMENT_OWNER, decode_keyed_drop_documents},
        };
        let error = |message: &str| MvDocumentError::Contract(message.into());
        self.check_name_startup_grace()
            .map_err(|error| MvDocumentError::Contract(error.to_string()))?;
        let view = lease.observe_keyed_documents_async(request.clone()).await?;
        let documents = decode_keyed_drop_documents(&view, request.catalog_handle.clone())?;
        if !documents.retired || documents.owner != self.inner.owner {
            return Err(error(
                "MV DROP requires an exact retired binding of this deployment",
            ));
        }
        if view
            .markers
            .keys()
            .any(|key| key.owner == MV_DOCUMENT_OWNER)
        {
            return Err(error(
                "MV DROP retired binding has unresolved document markers",
            ));
        }
        let unbound = lock(&self.inner.unbound_create);
        if unbound.contains_key(&view.table) {
            return Err(error("MV DROP target has an unsettled CREATE"));
        }
        let mut state = lock(&self.inner.state);
        let slots = DropSlotFence {
            management: documents.management_slot_digest,
            configuration: documents.configuration_slot_digest,
        };
        let dependencies = ManagementDependencySet::new(
            *documents.definition_revision.as_bytes(),
            *documents.interpretation_revision.as_bytes(),
            None,
            lease.control_runtime_id(),
        );
        let current = state
            .entry(view.table.clone())
            .or_insert_with(|| TargetAdmissionState {
                observed_by_name: false,
                is_aggregate: true,
                target: documents.target.clone(),
                dependencies: dependencies.clone(),
                unsettled: HashMap::new(),
                pending_slot_changes: HashMap::new(),
                latest_slot_change_conclusion: None,
                pending_committed_effect: None,
                pending_continuation: None,
                pending_observation: None,
                installed_observation: Some(ManagementObservationLiveness::new()),
                retired_drop_slots: Some(slots.clone()),
                ready: true,
                incarnation_mismatch: false,
                owner_mismatch: false,
            });
        self.validate_keyed_drop_state(current, lease, &request)?;
        if current.retired_drop_slots.as_ref() != Some(&slots)
            || current.dependencies != dependencies
            || !current.pending_slot_changes.is_empty()
            || current.pending_continuation.is_some()
        {
            return Err(error(
                "MV DROP retired target observation or retained obligations changed",
            ));
        }
        Ok(MvDropManagementObservation {
            target: documents.target,
            dependencies,
            root_binding: documents.root_binding,
            slots: Some(slots),
            retired: true,
            metadata_version: documents.metadata_version,
            aggregate_state: None,
        })
    }

    fn validate_keyed_drop_state(
        &self,
        current: &TargetAdmissionState,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: &novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<(), crate::persistence::documents::MvDocumentError> {
        use crate::persistence::documents::MvDocumentError;
        let error = |message: &str| MvDocumentError::Contract(message.into());
        if current.target.catalog() != &request.catalog_handle
            || current.target.table() != &request.target
            || current.target.object_id() != &request.object_id
            || current.dependencies.control_runtime_id != lease.control_runtime_id()
        {
            return Err(error(
                "MV DROP exact installed target or control runtime changed",
            ));
        }
        if !current.ready
            || current.owner_mismatch
            || current.incarnation_mismatch
            || !current.unsettled.is_empty()
            || current.pending_committed_effect.is_some()
            || current.pending_observation.is_some()
            || !current
                .installed_observation
                .as_ref()
                .is_some_and(ManagementObservationLiveness::is_open)
        {
            return Err(error(
                "MV DROP installed management admission is closed or unsettled",
            ));
        }
        Ok(())
    }

    fn validate_keyed_drop_before_observation(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: &novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<(), crate::persistence::documents::MvDocumentError> {
        use crate::persistence::documents::MvDocumentError;
        self.check_name_startup_grace()
            .map_err(|error| MvDocumentError::Contract(error.to_string()))?;
        let states = lock(&self.inner.state);
        let current = states.get(&request.target).ok_or_else(|| {
            MvDocumentError::Contract("MV DROP target has not been admitted".into())
        })?;
        self.validate_keyed_drop_state(current, lease, request)
    }

    fn finish_keyed_drop_observation(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: &novarocks_spi::connector::KeyedDocumentObservationRequest,
        documents: crate::persistence::keyed_documents::MvKeyedDropDocuments,
        convergence: SlotChangeConvergence,
    ) -> Result<
        (MvDropManagementObservation, SlotChangeConvergence),
        crate::persistence::documents::MvDocumentError,
    > {
        use crate::persistence::documents::MvDocumentError;
        let error = |message: &str| MvDocumentError::Contract(message.into());
        let mut states = lock(&self.inner.state);
        let current = states
            .get_mut(&request.target)
            .ok_or_else(|| error("MV DROP target admission disappeared"))?;
        self.validate_keyed_drop_state(current, lease, request)?;
        if current.target != documents.target {
            return Err(error("MV DROP target changed during observation"));
        }
        if documents.owner != self.inner.owner || documents.incarnation != self.inner.incarnation {
            current.ready = false;
            current.owner_mismatch = documents.owner != self.inner.owner;
            current.incarnation_mismatch = documents.incarnation != self.inner.incarnation;
            if let Some(liveness) = &current.installed_observation {
                liveness.close();
            }
            return Err(error(
                "MV DROP Current management slot names another owner or incarnation",
            ));
        }
        if current.dependencies.definition_revision != *documents.definition_revision.as_bytes()
            || current.dependencies.interpretation_revision
                != *documents.interpretation_revision.as_bytes()
        {
            return Err(error(
                "MV DROP current root definition or interpretation changed",
            ));
        }
        // The publication component is the installed admission's revision gate,
        // not a claim that this externally modified current snapshot has P.
        // Do not update admission or publish a replacement projection here.
        Ok((
            MvDropManagementObservation {
                target: documents.target,
                dependencies: current.dependencies.clone(),
                root_binding: documents.root_binding,
                slots: Some(DropSlotFence {
                    management: documents.management_slot_digest,
                    configuration: documents.configuration_slot_digest,
                }),
                retired: documents.retired,
                metadata_version: documents.metadata_version,
                aggregate_state: None,
            },
            convergence,
        ))
    }

    /// Refresh the capability of an already admitted target from a real,
    /// retained-lease observation. Pending slot evidence is reconciled here;
    /// no raw view supplied by a caller can mint this capability.
    pub fn observe_keyed_admission(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<
        (
            crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
            MvCurrentManagementAdmission,
            SlotChangeConvergence,
        ),
        crate::persistence::documents::MvDocumentError,
    > {
        use crate::persistence::{
            documents::MvDocumentError,
            keyed_documents::{
                observe_current_keyed_view_with_management, resolve_current_keyed_documents,
            },
        };
        let control = lease.control_runtime_id();
        let catalog = request.catalog_handle.clone();
        let (view, convergence) = observe_current_keyed_view_with_management(lease, request, self)?;
        if self.revoke_foreign_current_management(&view, &catalog)? {
            return Err(MvDocumentError::Contract(
                "keyed observation Current management names another owner or incarnation".into(),
            ));
        }
        let documents = resolve_current_keyed_documents(view, catalog)?;
        let mut states = lock(&self.inner.state);
        let current = states.get_mut(&documents.view.table).ok_or_else(|| {
            MvDocumentError::Contract("keyed observation target has not been admitted".into())
        })?;
        if current.target != documents.management_target {
            return Err(MvDocumentError::Contract(
                "keyed observation cannot renew another target admission".into(),
            ));
        }
        if !current.ready
            || !current.unsettled.is_empty()
            || current.pending_committed_effect.is_some()
            || current.pending_observation.is_some()
        {
            return Err(MvDocumentError::Contract(
                "keyed observation cannot renew this target admission".into(),
            ));
        }
        let liveness = current
            .installed_observation
            .as_ref()
            .filter(|live| live.is_open())
            .cloned()
            .ok_or_else(|| {
                MvDocumentError::Contract("keyed observation target admission is closed".into())
            })?;
        current.dependencies = documents.management_dependencies(control);
        let admission = MvCurrentManagementAdmission {
            target: documents.management_target.clone(),
            metadata_version: documents.view.metadata_version.clone(),
            liveness,
        };
        Ok((documents, admission, convergence))
    }

    pub async fn observe_keyed_admission_async(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<
        (
            crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
            MvCurrentManagementAdmission,
            SlotChangeConvergence,
        ),
        crate::persistence::documents::MvDocumentError,
    > {
        self.observe_keyed_admission_async_inner(lease, request, None)
            .await
    }

    /// Renew an already admitted target only from the expected provider Current
    /// while the entrance still holds the caller's previously admitted dependencies.
    pub async fn observe_exact_keyed_admission_async(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
        expected: &novarocks_spi::connector::KeyedDocumentView,
        previous: &ManagementDependencySet,
    ) -> Result<
        (
            crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
            MvCurrentManagementAdmission,
            SlotChangeConvergence,
        ),
        crate::persistence::documents::MvDocumentError,
    > {
        self.observe_keyed_admission_async_inner(lease, request, Some((expected, previous)))
            .await
    }

    async fn observe_keyed_admission_async_inner(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
        exact: Option<(
            &novarocks_spi::connector::KeyedDocumentView,
            &ManagementDependencySet,
        )>,
    ) -> Result<
        (
            crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
            MvCurrentManagementAdmission,
            SlotChangeConvergence,
        ),
        crate::persistence::documents::MvDocumentError,
    > {
        use crate::persistence::{
            documents::MvDocumentError,
            keyed_documents::{
                observe_current_keyed_view_with_management_async, resolve_current_keyed_documents,
            },
        };
        let control = lease.control_runtime_id();
        let catalog = request.catalog_handle.clone();
        let (view, convergence) =
            observe_current_keyed_view_with_management_async(lease, request, self).await?;
        if self.revoke_foreign_current_management(&view, &catalog)? {
            return Err(MvDocumentError::Contract(
                "keyed observation Current management names another owner or incarnation".into(),
            ));
        }
        if exact.is_some_and(|(expected, _)| expected != &view) {
            return Err(MvDocumentError::Contract(
                "keyed observation Current differs from the expected view".into(),
            ));
        }
        let documents = resolve_current_keyed_documents(view, catalog)?;
        let mut states = lock(&self.inner.state);
        let current = states.get_mut(&documents.view.table).ok_or_else(|| {
            MvDocumentError::Contract("keyed observation target has not been admitted".into())
        })?;
        if current.target != documents.management_target {
            return Err(MvDocumentError::Contract(
                "keyed observation cannot renew another target admission".into(),
            ));
        }
        if !current.ready
            || !current.unsettled.is_empty()
            || current.pending_committed_effect.is_some()
            || current.pending_observation.is_some()
        {
            return Err(MvDocumentError::Contract(
                "keyed observation cannot renew this target admission".into(),
            ));
        }
        let liveness = current
            .installed_observation
            .as_ref()
            .filter(|live| live.is_open())
            .cloned()
            .ok_or_else(|| {
                MvDocumentError::Contract("keyed observation target admission is closed".into())
            })?;
        if exact.is_some_and(|(_, previous)| previous != &current.dependencies) {
            return Err(MvDocumentError::Contract(
                "keyed observation previously admitted dependencies changed".into(),
            ));
        }
        current.dependencies = documents.management_dependencies(control);
        let admission = MvCurrentManagementAdmission {
            target: documents.management_target.clone(),
            metadata_version: documents.view.metadata_version.clone(),
            liveness,
        };
        Ok((documents, admission, convergence))
    }

    pub fn owner(&self) -> &DeploymentOwner {
        &self.inner.owner
    }

    pub fn incarnation(&self) -> &ProcessIncarnation {
        &self.inner.incarnation
    }

    #[cfg(test)]
    pub fn install_observed_target(
        &self,
        observation: &ManagementObservationState,
        dependencies: ManagementDependencySet,
    ) -> Result<MvCurrentManagementAdmission, ManagementAdmissionError> {
        self.install_observed_target_with_kind(observation, dependencies, true)
    }

    /// Installs only a state that completed effect closure, exact
    /// re-observation and owner/incarnation registration.
    pub fn install_observed_target_with_kind(
        &self,
        observation: &ManagementObservationState,
        dependencies: ManagementDependencySet,
        is_aggregate: bool,
    ) -> Result<MvCurrentManagementAdmission, ManagementAdmissionError> {
        if observation.phase() != ManagementObservationPhase::Ready {
            return Err(ManagementAdmissionError::ReadmissionIncomplete);
        }
        if observation.local_owner() != &self.inner.owner
            || observation.local_incarnation() != &self.inner.incarnation
        {
            return Err(ManagementAdmissionError::ReadmissionIncomplete);
        }
        let mut state = lock(&self.inner.state);
        if let Some(current) = state.get(observation.target().table()) {
            if current.incarnation_mismatch || current.owner_mismatch {
                return Err(ManagementAdmissionError::ReadmissionIncomplete);
            }
            let current_effects = current
                .unsettled
                .keys()
                .copied()
                .collect::<std::collections::HashSet<_>>();
            if current.target != *observation.target()
                || current_effects != *observation.resolved_effects()
                || current.pending_committed_effect != observation.required_committed_effect()
                || current.pending_continuation.as_ref() != Some(observation.continuation())
                || !matching_authorization(
                    current.pending_observation.as_ref(),
                    observation.authorization(),
                )
            {
                return Err(ManagementAdmissionError::ReadmissionIncomplete);
            }
        } else if !observation.resolved_effects().is_empty()
            || observation.required_committed_effect().is_some()
            || observation.authorization().is_some()
        {
            return Err(ManagementAdmissionError::ReadmissionIncomplete);
        }
        let admission = MvCurrentManagementAdmission {
            target: observation.target().clone(),
            metadata_version: observation
                .latest_metadata_version()
                .cloned()
                .ok_or(ManagementAdmissionError::ReadmissionIncomplete)?,
            liveness: observation.liveness().clone(),
        };
        let (pending_slot_changes, latest_slot_change_conclusion) = state
            .get_mut(observation.target().table())
            .map(|current| {
                (
                    std::mem::take(&mut current.pending_slot_changes),
                    current.latest_slot_change_conclusion.clone(),
                )
            })
            .unwrap_or_default();
        state.insert(
            observation.target().table().clone(),
            TargetAdmissionState {
                observed_by_name: false,
                is_aggregate,
                target: observation.target().clone(),
                dependencies,
                unsettled: HashMap::new(),
                pending_slot_changes,
                latest_slot_change_conclusion,
                pending_committed_effect: None,
                pending_continuation: None,
                pending_observation: None,
                installed_observation: Some(observation.liveness().clone()),
                retired_drop_slots: None,
                ready: true,
                incarnation_mismatch: false,
                owner_mismatch: false,
            },
        );
        Ok(admission)
    }

    pub fn bind_named_current(
        &self,
        current: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
        control: ConnectorControlRuntimeId,
    ) -> MvCurrentManagementAdmission {
        let target = &current.management_target;
        let liveness = self.install_named_target(
            target.clone(),
            current.management_dependencies(control),
            current.interpretation.is_aggregate(),
        );
        MvCurrentManagementAdmission {
            target: target.clone(),
            metadata_version: current.view.metadata_version.clone(),
            liveness,
        }
    }

    fn install_named_target(
        &self,
        target: ManagedMvTarget,
        dependencies: ManagementDependencySet,
        is_aggregate: bool,
    ) -> ManagementObservationLiveness {
        let liveness = ManagementObservationLiveness::new();
        let mut state = lock(&self.inner.state);
        let previous = state.insert(
            target.table().clone(),
            TargetAdmissionState {
                observed_by_name: true,
                is_aggregate,
                target,
                dependencies,
                unsettled: HashMap::new(),
                pending_slot_changes: HashMap::new(),
                latest_slot_change_conclusion: None,
                pending_committed_effect: None,
                pending_continuation: None,
                pending_observation: None,
                installed_observation: Some(liveness.clone()),
                retired_drop_slots: None,
                ready: true,
                incarnation_mismatch: false,
                owner_mismatch: false,
            },
        );
        if let Some(previous) = previous {
            retain_retired_target(&self.inner, previous);
        }
        liveness
    }

    /// Close normal writes before acquiring new current evidence. The returned
    /// state is bound to the exact unresolved effect set retained by this
    /// entrance; creating an empty state cannot bypass Unknown.
    pub fn begin_readmission(
        &self,
        table: &ConnectorTableIdentity,
        continuation: ManagementContinuation,
    ) -> Result<ManagementObservationState, ManagementObservationError> {
        let mut state = lock(&self.inner.state);
        let current = state
            .get_mut(table)
            .ok_or(ManagementObservationError::ObservationNotAllowed)?;
        if (current.unsettled.is_empty() && (current.is_aggregate || current.ready))
            || current.pending_committed_effect.is_some()
        {
            return Err(ManagementObservationError::ObservationNotAllowed);
        }
        if current.pending_continuation.as_ref() != Some(&continuation) {
            return Err(ManagementObservationError::InvalidRecoveryBarrier);
        }
        if current.pending_observation.is_some() {
            return Err(ManagementObservationError::ObservationAlreadyPending);
        }
        current.ready = false;
        current.installed_observation = None;
        let authorization = ManagementObservationAuthorization::new();
        current.pending_observation = Some(authorization.clone());
        ManagementObservationState::try_new(
            current.target.clone(),
            self.inner.owner.clone(),
            self.inner.incarnation.clone(),
            continuation,
            current.unsettled.values().cloned().collect(),
            None,
            Some(authorization),
        )
    }

    /// Retain D14 evidence from the exact non-aggregate readmission owner.
    /// The keyed provider observation, rather than aggregate effect closure,
    /// decides whether the incarnation slot is registered.
    pub fn retain_unknown_incarnation_registration(
        &self,
        observation: &ManagementObservationState,
        responsibility: &EffectResponsibility,
        evidence: novarocks_spi::connector::UnknownCommitEvidence,
    ) -> Result<(), ManagementAdmissionError> {
        use crate::persistence::keyed_documents::management_slot_name;
        use novarocks_spi::connector::UnknownCommitIdentity;

        if !matches!(
            observation.phase(),
            ManagementObservationPhase::RegistrationRequired(_)
        ) || responsibility.target() != observation.target()
            || responsibility.scope() != EffectScope::CATALOG_COMMIT
            || responsibility.dispatching_incarnation() != self.incarnation()
            || evidence.preselected_snapshot <= 0
            || !matches!(&evidence.identity, UnknownCommitIdentity::SlotWriter { slot }
                if management_slot_name().is_ok_and(|expected| slot == &expected))
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        let mut states = lock(&self.inner.state);
        let state = states
            .get_mut(observation.target().table())
            .ok_or(ManagementAdmissionError::ReadmissionIncomplete)?;
        if state.target != *observation.target()
            || state.is_aggregate
            || state.ready
            || state.pending_observation.is_none()
            || !matching_authorization(
                state.pending_observation.as_ref(),
                observation.authorization(),
            )
        {
            return Err(ManagementAdmissionError::ReadmissionIncomplete);
        }
        state
            .pending_slot_changes
            .insert(responsibility.identity(), evidence);
        Ok(())
    }

    /// Starts the mandatory exact re-observation after a successful external
    /// commit. The committed effect identity is retained as an unforgeable
    /// entrance-side convergence requirement until installation succeeds.
    pub fn begin_committed_convergence(
        &self,
        table: &ConnectorTableIdentity,
        continuation: ManagementContinuation,
    ) -> Result<ManagementObservationState, ManagementObservationError> {
        let mut state = lock(&self.inner.state);
        let current = state
            .get_mut(table)
            .ok_or(ManagementObservationError::ObservationNotAllowed)?;
        let committed_effect = current
            .pending_committed_effect
            .ok_or(ManagementObservationError::ObservationNotAllowed)?;
        if current.ready || !current.unsettled.is_empty() {
            return Err(ManagementObservationError::ObservationNotAllowed);
        }
        if current.pending_continuation.as_ref() != Some(&continuation) {
            return Err(ManagementObservationError::InvalidRecoveryBarrier);
        }
        if current.pending_observation.is_some() {
            return Err(ManagementObservationError::ObservationAlreadyPending);
        }
        let authorization = ManagementObservationAuthorization::new();
        current.installed_observation = None;
        current.pending_observation = Some(authorization.clone());
        ManagementObservationState::try_new(
            current.target.clone(),
            self.inner.owner.clone(),
            self.inner.incarnation.clone(),
            continuation,
            vec![],
            Some(committed_effect),
            Some(authorization),
        )
    }

    /// Bring a rediscovered non-aggregate target into the original readmission
    /// path without generating a legacy cross-incarnation effect barrier.
    pub fn recover_non_aggregate_target(
        &self,
        target: ManagedMvTarget,
        previous_incarnation: ProcessIncarnation,
    ) -> Result<(), ManagementObservationError> {
        if previous_incarnation == self.inner.incarnation {
            return Err(ManagementObservationError::InvalidRecoveryBarrier);
        }
        let mut states = lock(&self.inner.state);
        if states.contains_key(target.table()) {
            return Err(ManagementObservationError::ObservationAlreadyPending);
        }
        let table = target.table().clone();
        states.insert(
            table,
            TargetAdmissionState {
                observed_by_name: false,
                is_aggregate: false,
                target,
                dependencies: ManagementDependencySet::new(
                    [0; 32],
                    [0; 32],
                    None,
                    ConnectorControlRuntimeId::from_bytes([0; 16]),
                ),
                unsettled: HashMap::new(),
                pending_slot_changes: HashMap::new(),
                latest_slot_change_conclusion: None,
                pending_committed_effect: None,
                pending_continuation: Some(ManagementContinuation::SameOwner {
                    previous_incarnation,
                }),
                pending_observation: None,
                installed_observation: None,
                retired_drop_slots: None,
                ready: false,
                incarnation_mismatch: false,
                owner_mismatch: false,
            },
        );
        Ok(())
    }

    /// The original continuation may re-observe this non-aggregate target
    /// with no readmission permits. The authorization remains single-use.
    pub fn non_aggregate_reobservation(
        &self,
        table: &ConnectorTableIdentity,
    ) -> Option<ProcessIncarnation> {
        let states = lock(&self.inner.state);
        let state = states.get(table)?;
        if state.is_aggregate
            || state.ready
            || state.owner_mismatch
            || state.incarnation_mismatch
            || !state.unsettled.is_empty()
            || state.pending_committed_effect.is_some()
            || state.pending_observation.is_some()
        {
            return None;
        }
        match state.pending_continuation.as_ref()? {
            ManagementContinuation::SameOwner {
                previous_incarnation,
            } => Some(previous_incarnation.clone()),
            ManagementContinuation::OwnerHandover { .. } => None,
        }
    }

    /// Establish the conservative barrier used after process reconstruction.
    /// No durable attempt ledger is loaded: the caller supplies one barrier
    /// covering every operation path that the isolated old incarnation could
    /// have dispatched, and normal management remains closed until it is
    /// resolved and followed by exact re-observation.
    pub fn begin_recovered_target(
        &self,
        target: ManagedMvTarget,
        continuation: ManagementContinuation,
        recovery_barrier: UnsettledEffect,
    ) -> Result<ManagementObservationState, ManagementObservationError> {
        if recovery_barrier.responsibility().target() != &target {
            return Err(ManagementObservationError::EffectTargetMismatch);
        }
        let previous_incarnation = match &continuation {
            ManagementContinuation::SameOwner {
                previous_incarnation,
            }
            | ManagementContinuation::OwnerHandover {
                previous_incarnation,
                ..
            } => previous_incarnation,
        };
        if previous_incarnation == &self.inner.incarnation
            || recovery_barrier.responsibility().dispatching_incarnation() != previous_incarnation
            || recovery_barrier.responsibility().scope() != EffectScope::CATALOG_AND_OBJECT_DELETION
        {
            return Err(ManagementObservationError::InvalidRecoveryBarrier);
        }
        let mut state = lock(&self.inner.state);
        if state.contains_key(target.table()) {
            return Err(ManagementObservationError::ObservationAlreadyPending);
        }
        let authorization = ManagementObservationAuthorization::new();
        state.insert(
            target.table().clone(),
            TargetAdmissionState {
                observed_by_name: false,
                is_aggregate: true,
                target: target.clone(),
                dependencies: ManagementDependencySet::new(
                    [0; 32],
                    [0; 32],
                    None,
                    ConnectorControlRuntimeId::from_bytes([0; 16]),
                ),
                pending_slot_changes: HashMap::new(),
                latest_slot_change_conclusion: None,
                unsettled: HashMap::from([(
                    recovery_barrier.responsibility().identity(),
                    recovery_barrier.clone(),
                )]),
                pending_committed_effect: None,
                pending_continuation: Some(continuation.clone()),
                pending_observation: Some(authorization.clone()),
                installed_observation: None,
                retired_drop_slots: None,
                ready: false,
                incarnation_mismatch: false,
                owner_mismatch: false,
            },
        );
        ManagementObservationState::try_new(
            target,
            self.inner.owner.clone(),
            self.inner.incarnation.clone(),
            continuation,
            vec![recovery_barrier],
            None,
            Some(authorization),
        )
    }

    /// Abandons one entrance-issued observation token without reopening the
    /// target. The unresolved or committed convergence requirement remains in
    /// place, so the caller may explicitly issue a replacement observation.
    pub fn abandon_observation(
        &self,
        observation: ManagementObservationState,
    ) -> Result<(), ManagementObservationError> {
        if observation.local_owner() != &self.inner.owner
            || observation.local_incarnation() != &self.inner.incarnation
        {
            return Err(ManagementObservationError::InvalidProvenance);
        }
        let authorization = observation
            .authorization()
            .ok_or(ManagementObservationError::InvalidProvenance)?;
        let mut state = lock(&self.inner.state);
        let current = state
            .get_mut(observation.target().table())
            .ok_or(ManagementObservationError::ObservationNotAllowed)?;
        if current.target != *observation.target()
            || !matching_authorization(current.pending_observation.as_ref(), Some(authorization))
        {
            return Err(ManagementObservationError::StaleObservation);
        }
        current.pending_observation = None;
        observation.liveness().close();
        Ok(())
    }

    /// Queue one normal mutation on the only management entrance.
    ///
    /// The caller supplies its real activity owner so foreground, scheduler,
    /// and maintenance work share one FIFO without being mislabeled as a
    /// manual refresh. Domain dependencies are checked only after the ticket
    /// reaches the head and owns the target activity lease.
    pub fn request(
        &self,
        request: ManagementRequest,
        owner: MvActivityOwner,
    ) -> Result<ManagementEntranceTicket, ManagementAdmissionError> {
        if is_name_operation(request.operation) {
            check_name_startup_grace(&self.inner)?;
        }
        let activity_target = CanonicalMvTarget::from_parts(
            Some(request.table.instance_id.as_str()),
            &request.table.namespace,
            &request.table.table,
        );
        let activity = self
            .inner
            .activity
            .request(activity_target, owner)
            .map_err(ManagementAdmissionError::from)?;
        Ok(ManagementEntranceTicket {
            entrance: Arc::downgrade(&self.inner),
            request: Some(request),
            activity,
        })
    }

    /// Blocking convenience for foreground callers. Worker adapters should
    /// retain the ticket and use `try_acquire` so their event loop never
    /// blocks behind another owner.
    pub fn acquire(
        &self,
        request: ManagementRequest,
        cancelled: impl Fn() -> bool,
    ) -> Result<ManagementEntranceObligation, ManagementAdmissionError> {
        let owner = activity_owner(request.operation);
        self.request(request, owner)?
            .acquire_waiting(cancelled)?
            .ok_or(ManagementAdmissionError::Cancelled)
    }

    /// Async admission on the same management/activity FIFO. The caller lends
    /// its original cancellation/deadline future; no synchronous wait occurs.
    pub async fn acquire_async(
        &self,
        request: ManagementRequest,
        cancelled: impl Future<Output = ()>,
    ) -> Result<ManagementEntranceObligation, ManagementAdmissionError> {
        let owner = activity_owner(request.operation);
        self.request(request, owner)?
            .acquire_waiting_async(cancelled)
            .await?
            .ok_or(ManagementAdmissionError::Cancelled)
    }

    /// A local projection may outlive its public name. Keep the CREATE turn
    /// while the original provider confirms name absence.
    pub async fn acquire_create_async(
        &self,
        request: ManagementRequest,
        cancelled: impl Future<Output = ()>,
    ) -> Result<ManagementCreateAdmission, ManagementAdmissionError> {
        if request.create_intent.is_none() {
            return Err(ManagementAdmissionError::InvalidRequest);
        }
        let mut ticket = self.request(request, MvActivityOwner::Create)?;
        let activity = ticket
            .activity
            .acquire_waiting_async(cancelled)
            .await?
            .ok_or(ManagementAdmissionError::Cancelled)?;
        let request = ticket
            .request
            .take()
            .ok_or(ManagementAdmissionError::InvalidRequest)?;
        let admission = ManagementEntranceObligation {
            entrance: Arc::downgrade(&self.inner),
            request,
            activity: Some(activity),
            dispatched: None,
        };
        match validate_request_against_state(&self.inner, &admission.request) {
            Ok(()) => Ok(ManagementCreateAdmission::Ready(admission)),
            Err(
                ManagementAdmissionError::TargetAlreadyExists
                | ManagementAdmissionError::EffectUnsettled,
            ) => {
                let target = lock(&self.inner.state)
                    .get(&admission.request.table)
                    .filter(|state| {
                        state.observed_by_name
                            || state
                                .can_retire_after_startup_name_absence(&admission.request.catalog)
                    })
                    .map(|state| state.target.clone())
                    .ok_or(ManagementAdmissionError::TargetAlreadyExists)?;
                Ok(ManagementCreateAdmission::ObserveName(
                    ManagementCreateNameObservationObligation { admission, target },
                ))
            }
            Err(error) => Err(error),
        }
    }

    /// Acquire one automatic action through the same FIFO as every other MV
    /// management effect. The action carrier is intentionally consumed here so
    /// callers must construct a fresh exact observation and operation identity
    /// before attempting the next durable action.
    pub fn acquire_automatic_maintenance(
        &self,
        effect: AutomaticMaintenanceEffect,
        cancelled: impl Fn() -> bool,
    ) -> Result<ManagementEntranceObligation, ManagementAdmissionError> {
        self.request(
            ManagementRequest::for_automatic_maintenance(effect),
            MvActivityOwner::AutomaticMaintenance,
        )?
        .acquire_waiting(cancelled)?
        .ok_or(ManagementAdmissionError::Cancelled)
    }

    /// The actual migrated automatic runner uses the same immutable effect
    /// and activity owner as the temporary legacy entry above.
    pub async fn acquire_automatic_maintenance_async(
        &self,
        effect: AutomaticMaintenanceEffect,
        cancelled: impl Future<Output = ()>,
    ) -> Result<ManagementEntranceObligation, ManagementAdmissionError> {
        self.request(
            ManagementRequest::for_automatic_maintenance(effect),
            MvActivityOwner::AutomaticMaintenance,
        )?
        .acquire_waiting_async(cancelled)
        .await?
        .ok_or(ManagementAdmissionError::Cancelled)
    }

    pub(crate) fn has_active_activity(&self) -> bool {
        self.inner.activity.has_active_activity()
    }

    pub fn begin_stopping(&self) {
        self.inner.activity.begin_stopping();
    }

    /// What this entrance can currently do with one target.
    ///
    /// The phases are deliberately separate rather than one ready flag: an
    /// operator has to distinguish "nothing here has observed this target"
    /// from "an effect's outcome is unknown", because those need different
    /// actions and only one of them is recoverable by declaration. This is a
    /// read: it admits nothing, settles nothing, and may be stale the moment
    /// it returns.
    pub fn management_phase(&self, table: &ConnectorTableIdentity) -> MvManagementPhase {
        let activity = self.activity_observation(table);
        if activity.stopping {
            return MvManagementPhase::Stopping;
        }
        if lock(&self.inner.unbound_create).contains_key(table) {
            return MvManagementPhase::AwaitingCreateBinding;
        }
        let state = lock(&self.inner.state);
        let Some(current) = state.get(table) else {
            return MvManagementPhase::NotObserved;
        };
        if current.owner_mismatch {
            return MvManagementPhase::OwnerMismatch;
        }
        if current.incarnation_mismatch {
            return MvManagementPhase::IncarnationMismatch;
        }
        if !current.unsettled.is_empty() {
            return MvManagementPhase::AwaitingEffectSettlement {
                unsettled: current.unsettled.len(),
            };
        }
        if current.pending_committed_effect.is_some() {
            return MvManagementPhase::AwaitingConvergence;
        }
        if current.pending_observation.is_some() {
            return MvManagementPhase::AwaitingObservation;
        }
        if !current.ready {
            return MvManagementPhase::AwaitingObservation;
        }
        if current.retired_drop_slots.is_some() {
            return MvManagementPhase::NotObserved;
        }
        if activity.active {
            return MvManagementPhase::Managing;
        }
        MvManagementPhase::Manageable
    }

    /// Freeze the dependencies of an existing entrance before observing
    /// provider Current. The later exact renewal still checks liveness and
    /// compares this value under the management lock.
    pub fn dependencies_for_current_renewal(
        &self,
        table: &ConnectorTableIdentity,
    ) -> Option<ManagementDependencySet> {
        lock(&self.inner.state)
            .get(table)
            .map(|current| current.dependencies.clone())
    }

    /// Close this process's admission when a provider Current observation of
    /// the exact installed target names another owner or incarnation. An already
    /// dispatched effect is not revoked; this only stops future admissions.
    /// Historical observations must never be passed to this method.
    pub fn close_on_keyed_current_management_mismatch(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<bool, crate::persistence::documents::MvDocumentError> {
        use crate::persistence::{
            documents::MvDocumentError,
            keyed_documents::{decode_management_slot, management_slot_name},
        };
        let catalog = request.catalog_handle.clone();
        let mut view = lease
            .observe_keyed_documents(request.clone())
            .map_err(MvDocumentError::KeyedStorage)?;
        // A foreign target observation cannot reconcile this target's pending
        // evidence. The exact target is checked again after provider I/O.
        {
            let states = lock(&self.inner.state);
            let Some(current) = states.get(&view.table) else {
                return Ok(false);
            };
            if current.target.catalog() != &catalog || current.target.object_id() != &view.object_id
            {
                return Ok(false);
            }
        }
        let convergence = self.resolve_pending_slot_changes(lease, request.clone())?;
        if convergence.reinstall_current_projection {
            view = lease
                .observe_keyed_documents(request)
                .map_err(MvDocumentError::KeyedStorage)?;
        }
        let slot = view
            .slots
            .get(&management_slot_name()?)
            .ok_or_else(|| MvDocumentError::Contract("missing MV management slot".into()))?;
        let (owner, incarnation) = decode_management_slot(&slot.value)?;
        let mut states = lock(&self.inner.state);
        let Some(current) = states.get_mut(&view.table) else {
            return Ok(false);
        };
        if current.target.catalog() != &catalog
            || current.target.object_id() != &view.object_id
            || (owner == self.inner.owner && incarnation == self.inner.incarnation)
        {
            return Ok(false);
        }
        current.ready = false;
        current.owner_mismatch = owner != self.inner.owner;
        current.incarnation_mismatch = incarnation != self.inner.incarnation;
        if let Some(installed) = &current.installed_observation {
            installed.close();
        }
        Ok(true)
    }

    pub async fn close_on_keyed_current_management_mismatch_async(
        &self,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<bool, crate::persistence::documents::MvDocumentError> {
        use crate::persistence::{
            documents::MvDocumentError,
            keyed_documents::{decode_management_slot, management_slot_name},
        };
        let catalog = request.catalog_handle.clone();
        let mut view = lease
            .observe_keyed_documents_async(request.clone())
            .await
            .map_err(MvDocumentError::KeyedStorage)?;
        // A foreign target observation cannot reconcile this target's pending
        // evidence. The exact target is checked again after provider I/O.
        {
            let states = lock(&self.inner.state);
            let Some(current) = states.get(&view.table) else {
                return Ok(false);
            };
            if current.target.catalog() != &catalog || current.target.object_id() != &view.object_id
            {
                return Ok(false);
            }
        }
        let convergence = self
            .resolve_pending_slot_changes_async(lease, request.clone())
            .await?;
        if convergence.reinstall_current_projection {
            view = lease
                .observe_keyed_documents_async(request)
                .await
                .map_err(MvDocumentError::KeyedStorage)?;
        }
        let slot = view
            .slots
            .get(&management_slot_name()?)
            .ok_or_else(|| MvDocumentError::Contract("missing MV management slot".into()))?;
        let (owner, incarnation) = decode_management_slot(&slot.value)?;
        let mut states = lock(&self.inner.state);
        let Some(current) = states.get_mut(&view.table) else {
            return Ok(false);
        };
        if current.target.catalog() != &catalog
            || current.target.object_id() != &view.object_id
            || (owner == self.inner.owner && incarnation == self.inner.incarnation)
        {
            return Ok(false);
        }
        current.ready = false;
        current.owner_mismatch = owner != self.inner.owner;
        current.incarnation_mismatch = incarnation != self.inner.incarnation;
        if let Some(installed) = &current.installed_observation {
            installed.close();
        }
        Ok(true)
    }

    /// Where one target stands in this process's activity gate. Diagnostic
    /// only: it admits nothing and may be stale the moment it returns.
    pub fn activity_observation(&self, table: &ConnectorTableIdentity) -> MvActivityObservation {
        self.inner.activity.observe(&CanonicalMvTarget::from_parts(
            Some(table.instance_id.as_str()),
            &table.namespace,
            &table.table,
        ))
    }

    pub fn observed_unsettled_effect_count(&self, target: &ManagedMvTarget) -> Option<usize> {
        let active = lock(&self.inner.state)
            .get(target.table())
            .filter(|state| &state.target == target)
            .map(|state| state.unsettled.len());
        let retained = lock(&self.inner.retained_effects)
            .get(target)
            .map(HashMap::len);
        match (active, retained) {
            (Some(active), Some(retained)) => Some(active.saturating_add(retained)),
            (active, retained) => active.or(retained),
        }
    }

    /// Recheck only this object's original publication dispatches. A terminal
    /// provider proof retires the matching local responsibility even when a
    /// newer statement is ready to work against Current.
    pub async fn reconcile_named_publications(
        &self,
        observed: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
        lease: &novarocks_spi::connector::ConnectorDocumentStorage,
        request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    ) -> Result<(), novarocks_spi::connector::ConnectorError> {
        use novarocks_spi::connector::{CommitConclusion, ConnectorErrorKind};
        let target = &observed.management_target;
        {
            let mut state = lock(&self.inner.state);
            if let Some(active) = state.get_mut(target.table())
                && &active.target == target
                && active.observed_by_name
                && !active.unsettled.is_empty()
            {
                lock(&self.inner.retained_effects)
                    .entry(target.clone())
                    .or_default()
                    .extend(std::mem::take(&mut active.unsettled));
            }
        }
        let effects = lock(&self.inner.retained_effects)
            .get(target)
            .map(|effects| effects.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        for effect in effects {
            let Some(recovery) = effect.publication_recovery() else {
                continue;
            };
            let concluded = if let Some((key, value)) = &recovery.marker {
                // A consumed or changed marker is absence of positive evidence.
                // The read must name the same catalog generation and object.
                observed.view.markers.get(key) == Some(value)
            } else {
                let evidence = match &recovery.observation {
                    Some(observation) => observation.evidence.clone(),
                    None => {
                        let Ok(retirement) = lease.decode_keyed_retirement_evidence(
                            request.clone(),
                            recovery.original.clone(),
                        ) else {
                            continue;
                        };
                        retirement
                    }
                };
                match lease
                    .resolve_keyed_commit_async(request.clone(), evidence)
                    .await
                {
                    Ok(CommitConclusion::Committed(_) | CommitConclusion::NotCommitted(_)) => true,
                    Ok(
                        CommitConclusion::InvalidatedUndetermined | CommitConclusion::StillUnknown,
                    ) => false,
                    Err(error)
                        if matches!(
                            error.kind(),
                            ConnectorErrorKind::Cancelled
                                | ConnectorErrorKind::DeadlineExceeded
                                | ConnectorErrorKind::Interrupted
                                | ConnectorErrorKind::ResourceExhausted
                        ) =>
                    {
                        return Err(error);
                    }
                    Err(_) => false,
                }
            };
            if concluded
                && let Some(retained) = lock(&self.inner.retained_effects).get_mut(target)
                && retained.get(&effect.responsibility().identity()) == Some(&effect)
            {
                retained.remove(&effect.responsibility().identity());
            }
        }
        Ok(())
    }

    /// Snapshot unresolved responsibilities without removing their admission
    /// block. Only a completed readmission observation may replace the state.
    pub fn unsettled_effects(&self, table: &ConnectorTableIdentity) -> Vec<UnsettledEffect> {
        lock(&self.inner.state)
            .get(table)
            .map(|state| state.unsettled.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Issue the only capability that can turn an unbound staged CREATE into
    /// an exact target. The caller must perform a fresh provider observation
    /// and complete this token; a raw object id cannot resolve a lost staged
    /// response.
    pub fn begin_unbound_create_observation(
        &self,
        intent: &CreateIntent,
    ) -> Result<PendingCreateIntentObservation, ManagementObservationError> {
        match lock(&self.inner.unbound_create).get(intent.table()) {
            Some(responsibility) if responsibility.intent() == intent => {
                Ok(PendingCreateIntentObservation::for_intent(intent.clone()))
            }
            _ => Err(ManagementObservationError::ObservationNotAllowed),
        }
    }

    /// Narrow a lost stage response to its observed exact object. Object
    /// presence alone does not attribute the final CREATE publication.
    pub fn resolve_unbound_create_as_unknown(
        &self,
        observation: FreshCreateIntentObservation,
    ) -> Result<ManagedMvTarget, ManagementAdmissionError> {
        let (intent, target) = observation.into_parts();
        let mut unbound = lock(&self.inner.unbound_create);
        let responsibility = unbound
            .get(intent.table())
            .filter(|responsibility| responsibility.intent() == &intent)
            .ok_or(ManagementAdmissionError::ReadmissionIncomplete)?;
        let exact = responsibility
            .clone()
            .late_bind(target.clone())
            .map_err(|_| ManagementAdmissionError::TargetReplaced)?;
        if !lock(&self.inner.names).bind_create(
            target.catalog(),
            target.table(),
            exact.identity(),
            target.object_id(),
        ) {
            return Err(ManagementAdmissionError::ReadmissionIncomplete);
        }
        unbound.remove(intent.table());
        Ok(target)
    }
}

/// A queued management request. Dropping it before acquisition removes the
/// request from the shared target FIFO through the embedded activity ticket.
pub struct ManagementEntranceTicket {
    entrance: Weak<EntranceInner>,
    request: Option<ManagementRequest>,
    activity: MvActivityTicket,
}

impl ManagementEntranceTicket {
    /// Acquire only when this request is at the head of the target FIFO.
    pub fn try_acquire(
        &mut self,
    ) -> Result<Option<ManagementEntranceObligation>, ManagementAdmissionError> {
        let Some(activity) = self
            .activity
            .try_acquire()
            .map_err(ManagementAdmissionError::from)?
        else {
            return Ok(None);
        };
        self.finish_acquire(activity).map(Some)
    }

    /// Wait for the target FIFO while honoring the caller-owned cancellation
    /// probe. Worker callers normally use `try_acquire` instead.
    pub fn acquire_waiting(
        &mut self,
        cancelled: impl Fn() -> bool,
    ) -> Result<Option<ManagementEntranceObligation>, ManagementAdmissionError> {
        let Some(activity) = self
            .activity
            .acquire_waiting(cancelled)
            .map_err(ManagementAdmissionError::from)?
        else {
            return Ok(None);
        };
        self.finish_acquire(activity).map(Some)
    }

    /// Borrow the same queued ticket without moving its request. Cancelling
    /// only this borrow leaves ownership with the original ticket.
    pub async fn acquire_waiting_async(
        &mut self,
        cancelled: impl Future<Output = ()>,
    ) -> Result<Option<ManagementEntranceObligation>, ManagementAdmissionError> {
        let Some(activity) = self
            .activity
            .acquire_waiting_async(cancelled)
            .await
            .map_err(ManagementAdmissionError::from)?
        else {
            return Ok(None);
        };
        self.finish_acquire(activity).map(Some)
    }

    fn finish_acquire(
        &mut self,
        activity: MvActivityPermit,
    ) -> Result<ManagementEntranceObligation, ManagementAdmissionError> {
        let entrance = self
            .entrance
            .upgrade()
            .ok_or(ManagementAdmissionError::EntranceDropped)?;
        let request = self
            .request
            .take()
            .ok_or(ManagementAdmissionError::InvalidRequest)?;
        validate_request_against_state(&entrance, &request)?;
        Ok(ManagementEntranceObligation {
            entrance: Arc::downgrade(&entrance),
            request,
            activity: Some(activity),
            dispatched: None,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlotChangeConvergence {
    pub reinstall_current_projection: bool,
    pub conclusions: Vec<novarocks_spi::connector::CommitConclusion>,
}

pub struct ManagementEntranceObligation {
    entrance: Weak<EntranceInner>,
    request: ManagementRequest,
    activity: Option<MvActivityPermit>,
    dispatched: Option<DispatchedEffect>,
}

pub enum ManagementCreateAdmission {
    Ready(ManagementEntranceObligation),
    ObserveName(ManagementCreateNameObservationObligation),
}

/// Holds the original CREATE's exclusive activity turn through a fresh name
/// observation. Dropping the obligation releases the turn without dispatch.
pub struct ManagementCreateNameObservationObligation {
    admission: ManagementEntranceObligation,
    target: ManagedMvTarget,
}

impl ManagementCreateNameObservationObligation {
    pub fn target(&self) -> &ManagedMvTarget {
        &self.target
    }

    /// The original metadata owner observed the exact name absent. Retire
    /// only the stale local admission. No effect receives a conclusion here.
    pub fn admit_after_observed_absence(
        self,
    ) -> Result<ManagementEntranceObligation, ManagementAdmissionError> {
        let entrance = self
            .admission
            .entrance
            .upgrade()
            .ok_or(ManagementAdmissionError::EntranceDropped)?;
        check_name_startup_grace(&entrance)?;
        {
            let names = lock(&entrance.names);
            if names.isolated(self.target.table()) {
                return Err(ManagementAdmissionError::NameIsolated);
            }
            let mut state = lock(&entrance.state);
            if let Some(current) = state.get(self.target.table()) {
                if current.target != self.target {
                    return Err(ManagementAdmissionError::TargetReplaced);
                }
                if !current.observed_by_name
                    && !current.can_retire_after_startup_name_absence(self.target.catalog())
                {
                    return Err(ManagementAdmissionError::ReadmissionIncomplete);
                }
                let retired = state
                    .remove(self.target.table())
                    .expect("same exact local target");
                retain_retired_target(&entrance, retired);
            }
        }
        validate_request_against_state(&entrance, &self.admission.request)?;
        Ok(self.admission)
    }
}

enum DispatchedEffect {
    Exact(EffectResponsibility),
    CreateIntent(CreateIntentResponsibility),
}

impl ManagementEntranceObligation {
    /// Worker-owned admissions receive a shutdown cancellation view from the
    /// shared activity gate. Foreground admissions deliberately return none;
    /// their statement WorkScope remains the cancellation owner.
    pub fn worker_cancellation(
        &self,
    ) -> Option<novarocks_query_application::cancellation::QueryCancellationView> {
        self.activity
            .as_ref()
            .and_then(MvActivityPermit::cancellation)
    }

    /// Must be called immediately before crossing the provider side-effect
    /// boundary. Dropping after this point conservatively records Unknown.
    pub fn mark_dispatched(
        &mut self,
        responsibility: EffectResponsibility,
    ) -> Result<(), ManagementAdmissionError> {
        let entrance = self
            .entrance
            .upgrade()
            .ok_or(ManagementAdmissionError::EntranceDropped)?;
        if self.request.create_intent.is_some()
            || self.dispatched.is_some()
            || self.request.effect_scope != responsibility.scope()
            || responsibility.dispatching_incarnation() != &entrance.incarnation
            || self
                .request
                .frozen_effect_identity
                .is_some_and(|identity| identity != responsibility.identity())
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        if responsibility.target().catalog() != &self.request.catalog
            || responsibility.target().table() != &self.request.table
            || self
                .request
                .expected_object_id
                .as_ref()
                .is_some_and(|object_id| responsibility.target().object_id() != object_id)
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        let mut state = lock(&entrance.state);
        match self.request.operation {
            ConnectorDocumentManagementOperation::Create => {
                if state.contains_key(&self.request.table) {
                    return Err(ManagementAdmissionError::ReadmissionIncomplete);
                }
            }
            ConnectorDocumentManagementOperation::SingleTargetUpdate
            | ConnectorDocumentManagementOperation::Publication
            | ConnectorDocumentManagementOperation::Drop => {
                let current = state
                    .get_mut(&self.request.table)
                    .ok_or(ManagementAdmissionError::ReadmissionIncomplete)?;
                if current
                    .installed_observation
                    .as_ref()
                    .is_some_and(|observation| !observation.is_open())
                {
                    current.ready = false;
                    current.installed_observation = None;
                }
                if !current.ready
                    || (current.retired_drop_slots.is_some()
                        && self.request.operation != ConnectorDocumentManagementOperation::Drop)
                    || !current.unsettled.is_empty()
                    || current.pending_committed_effect.is_some()
                    || current.pending_observation.is_some()
                {
                    return Err(ManagementAdmissionError::ReadmissionIncomplete);
                }
                if current.target.catalog() != &self.request.catalog
                    || self.request.expected_object_id.as_ref() != Some(current.target.object_id())
                {
                    return Err(ManagementAdmissionError::TargetReplaced);
                }
                if self.request.expected_dependencies.as_ref() != Some(&current.dependencies) {
                    return Err(ManagementAdmissionError::DependencyChanged);
                }
            }
        }
        drop(state);
        register_name_effect(&entrance, &self.request, responsibility.identity())?;
        self.dispatched = Some(DispatchedEffect::Exact(responsibility));
        Ok(())
    }

    /// Mark the single CREATE responsibility immediately before the first
    /// staged provider call, when no physical object identity exists yet.
    /// The lease remains responsible for the stage, final publish, abort, and
    /// any Unknown outcome; [`Self::late_bind_create_target`] only narrows the
    /// target after the provider supplies the exact object.
    pub fn mark_create_intent_dispatched(
        &mut self,
        last_possible_dispatch_at: super::ManagementTimestamp,
    ) -> Result<(), ManagementAdmissionError> {
        let entrance = self
            .entrance
            .upgrade()
            .ok_or(ManagementAdmissionError::EntranceDropped)?;
        let intent = self
            .request
            .create_intent
            .clone()
            .ok_or(ManagementAdmissionError::InvalidEffect)?;
        if self.dispatched.is_some()
            || self.request.frozen_effect_identity != Some(intent.operation_id())
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        let responsibility = CreateIntentResponsibility::new(
            intent.clone(),
            entrance.incarnation.clone(),
            self.request.effect_scope,
            last_possible_dispatch_at,
        );
        let mut unbound = lock(&entrance.unbound_create);
        if unbound.contains_key(intent.table())
            || lock(&entrance.state).contains_key(intent.table())
        {
            return Err(ManagementAdmissionError::ReadmissionIncomplete);
        }
        register_name_effect(&entrance, &self.request, responsibility.identity())?;
        unbound.insert(intent.table().clone(), responsibility.clone());
        self.dispatched = Some(DispatchedEffect::CreateIntent(responsibility));
        Ok(())
    }

    /// Bind the provider-returned exact target without changing the already
    /// frozen effect identity, scope, incarnation, or dispatch timestamp.
    pub fn late_bind_create_target(
        &mut self,
        target: ManagedMvTarget,
    ) -> Result<(), ManagementAdmissionError> {
        let entrance = self
            .entrance
            .upgrade()
            .ok_or(ManagementAdmissionError::EntranceDropped)?;
        let Some(DispatchedEffect::CreateIntent(intent_responsibility)) = self.dispatched.as_ref()
        else {
            return Err(ManagementAdmissionError::EffectNotDispatched);
        };
        let exact = intent_responsibility
            .clone()
            .late_bind(target)
            .map_err(|_| ManagementAdmissionError::TargetReplaced)?;
        let mut unbound = lock(&entrance.unbound_create);
        match unbound.get(intent_responsibility.intent().table()) {
            Some(current) if current == intent_responsibility => {
                unbound.remove(intent_responsibility.intent().table());
            }
            _ => return Err(ManagementAdmissionError::ReadmissionIncomplete),
        }
        self.dispatched = Some(DispatchedEffect::Exact(exact));
        Ok(())
    }

    /// A lost slot-change result retains its provider evidence without closing
    /// admission. Publication/other unknowns keep using record_terminal.
    pub fn record_slot_change_unknown(
        mut self,
        evidence: novarocks_spi::connector::UnknownCommitEvidence,
    ) -> Result<(), ManagementAdmissionError> {
        use novarocks_spi::connector::UnknownCommitIdentity;
        if self.request.operation != ConnectorDocumentManagementOperation::SingleTargetUpdate
            || self.request.effect_scope != EffectScope::CATALOG_COMMIT
            || !matches!(
                evidence.identity,
                UnknownCommitIdentity::SlotWriter { .. }
                    | UnknownCommitIdentity::SlotStorageEffect { .. }
            )
            || evidence.preselected_snapshot <= 0
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        let Some(DispatchedEffect::Exact(responsibility)) = self.dispatched.as_ref() else {
            return Err(ManagementAdmissionError::EffectNotDispatched);
        };
        let entrance = self
            .entrance
            .upgrade()
            .ok_or(ManagementAdmissionError::EntranceDropped)?;
        let mut states = lock(&entrance.state);
        let current = states
            .get_mut(&self.request.table)
            .ok_or(ManagementAdmissionError::ReadmissionIncomplete)?;
        if current.target != *responsibility.target()
            || !current.ready
            || !current.unsettled.is_empty()
            || current.pending_committed_effect.is_some()
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        current
            .pending_slot_changes
            .insert(responsibility.identity(), evidence);
        self.dispatched.take();
        self.activity.take();
        Ok(())
    }

    /// Close one publication that either stayed local or crossed the provider
    /// boundary. A local refusal releases only its activity turn: no external
    /// effect was created and no provider terminal may be invented for it.
    /// All dispatched outcomes retain the ordinary effect settlement rules.
    pub fn record_publication_terminal(
        mut self,
        disposition: EffectDisposition,
    ) -> Result<(), ManagementAdmissionError> {
        if self.request.operation != ConnectorDocumentManagementOperation::Publication {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        if self.dispatched.is_none() {
            if disposition != EffectDisposition::KnownUncommitted {
                return Err(ManagementAdmissionError::EffectNotDispatched);
            }
            self.activity.take();
            return Ok(());
        }
        self.record_terminal(disposition)
    }

    /// Hand off the same publication effect under the existing unresolved
    /// barrier. Only passive evidence survives this transition.
    pub fn record_unknown_publication(
        mut self,
        publication_id: novarocks_spi::connector::LakePublicationId,
        original: &novarocks_spi::connector::ExternalMutationEvidence,
        observation: Option<std::sync::Arc<novarocks_spi::connector::KeyedWriteObservation>>,
    ) -> Result<(), ManagementAdmissionError> {
        use novarocks_spi::connector::{CommitConclusion, UnknownCommitIdentity};
        let Some(DispatchedEffect::Exact(responsibility)) = self.dispatched.as_ref() else {
            return Err(ManagementAdmissionError::EffectNotDispatched);
        };
        if self.request.operation != ConnectorDocumentManagementOperation::Publication
            || responsibility.identity().to_bytes() != publication_id.to_bytes()
            || responsibility.target().table().instance_id != original.descriptor().instance_id
            || observation.as_ref().is_some_and(|observed| {
                observed.publication_id != publication_id
                    || matches!(observed.conclusion, CommitConclusion::Committed(_))
                    || !matches!(&observed.evidence.identity,
                        UnknownCommitIdentity::SnapshotDispatch(dispatch)
                        if dispatch.operation_id == original.operation_id()
                            && &dispatch.target == responsibility.target().object_id()
                            && !dispatch.records.is_empty()
                            && observed.evidence.preselected_snapshot > 0)
            })
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        record_unknown_effect_with_evidence(
            &self.entrance,
            responsibility.clone(),
            Some(super::PublicationRecoveryEvidence {
                original: original.without_process_local_payload(),
                observation,
                marker: None,
            }),
        )?;
        self.dispatched.take();
        self.activity.take();
        Ok(())
    }

    /// The durable marker protocol owns late effects for non-aggregate
    /// refreshes. Release only this exact local update's admission.
    pub fn defer_content_marker_observation(
        mut self,
        original: &novarocks_spi::connector::ExternalMutationEvidence,
        key: novarocks_spi::connector::ConnectorMarkerKey,
        value: novarocks_spi::connector::ConnectorMarkerValue,
    ) -> Result<(), ManagementAdmissionError> {
        let Some(DispatchedEffect::Exact(responsibility)) = self.dispatched.as_ref() else {
            return Err(ManagementAdmissionError::EffectNotDispatched);
        };
        if self.request.operation != ConnectorDocumentManagementOperation::SingleTargetUpdate
            || responsibility.identity().to_bytes() != original.operation_id().to_bytes()
            || responsibility.target().table().instance_id != original.descriptor().instance_id
            || original.operation_kind() != "keyed-documents"
            || !self.exact_non_aggregate_target(responsibility)?
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        record_unknown_effect_with_evidence(
            &self.entrance,
            responsibility.clone(),
            Some(super::PublicationRecoveryEvidence {
                original: original.without_process_local_payload(),
                observation: None,
                marker: Some((key, value)),
            }),
        )?;
        self.dispatched.take();
        self.activity.take();
        Ok(())
    }

    fn exact_non_aggregate_target(
        &self,
        original: &EffectResponsibility,
    ) -> Result<bool, ManagementAdmissionError> {
        let entrance = self
            .entrance
            .upgrade()
            .ok_or(ManagementAdmissionError::EntranceDropped)?;
        let states = lock(&entrance.state);
        let current = states
            .get(&self.request.table)
            .ok_or(ManagementAdmissionError::ReadmissionIncomplete)?;
        if current.target != *original.target() {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        Ok(!current.is_aggregate)
    }

    /// An original staged-publication adjudication releases the name
    /// reservation and requires exact committed Current convergence.
    pub fn observe_applied_create_name(
        &mut self,
        receipt: &novarocks_spi::connector::ConnectorStagedCreateReceipt,
    ) -> Result<(), ManagementAdmissionError> {
        use novarocks_spi::connector::{ConnectorStagedCreateReceiptPhase, ExternalMutationEffect};
        let Some(DispatchedEffect::Exact(responsibility)) = self.dispatched.as_ref() else {
            return Err(ManagementAdmissionError::EffectNotDispatched);
        };
        if self.request.operation != ConnectorDocumentManagementOperation::Create
            || receipt.owner().instance_id != self.request.table.instance_id
            || receipt.phase() != ConnectorStagedCreateReceiptPhase::Published
            || receipt.effect() != ExternalMutationEffect::Applied
            || receipt.operation_id().to_bytes() != responsibility.identity().to_bytes()
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        record_committed(&self.entrance, responsibility.clone())?;
        settle_name_effect(
            &self.entrance,
            &self.request,
            responsibility.identity(),
            EffectDisposition::KnownCommitted,
        );
        self.dispatched.take();
        self.activity.take();
        Ok(())
    }

    pub fn record_terminal(
        mut self,
        disposition: EffectDisposition,
    ) -> Result<(), ManagementAdmissionError> {
        self.record_terminal_in_place(disposition)
    }

    /// Settle through the original stable owner without moving its only lease
    /// into a callback frame. The caller must never replay an unproven call.
    pub fn record_terminal_in_place(
        &mut self,
        disposition: EffectDisposition,
    ) -> Result<(), ManagementAdmissionError> {
        if self.request.operation == ConnectorDocumentManagementOperation::Drop {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        let dispatched = self
            .dispatched
            .take()
            .ok_or(ManagementAdmissionError::EffectNotDispatched)?;
        let responsibility = match dispatched {
            DispatchedEffect::Exact(responsibility) => responsibility,
            DispatchedEffect::CreateIntent(responsibility) => {
                let entrance = self
                    .entrance
                    .upgrade()
                    .ok_or(ManagementAdmissionError::EntranceDropped)?;
                let mut unbound = lock(&entrance.unbound_create);
                if unbound.get(responsibility.intent().table()) != Some(&responsibility) {
                    self.dispatched = Some(DispatchedEffect::CreateIntent(responsibility));
                    return Err(ManagementAdmissionError::ReadmissionIncomplete);
                }
                match disposition {
                    EffectDisposition::KnownCommitted => {
                        self.dispatched = Some(DispatchedEffect::CreateIntent(responsibility));
                        return Err(ManagementAdmissionError::CreateTargetNotBound);
                    }
                    EffectDisposition::KnownUncommitted => {
                        unbound.remove(responsibility.intent().table());
                    }
                    EffectDisposition::CommitUnknown => {}
                }
                settle_name_effect(
                    &self.entrance,
                    &self.request,
                    responsibility.identity(),
                    disposition,
                );
                self.activity.take();
                return Ok(());
            }
        };
        let identity = responsibility.identity();
        match disposition {
            EffectDisposition::KnownCommitted => {
                record_committed(&self.entrance, responsibility)?;
            }
            EffectDisposition::KnownUncommitted => {}
            EffectDisposition::CommitUnknown => {
                if self.request.operation != ConnectorDocumentManagementOperation::Create {
                    record_unknown_effect(&self.entrance, responsibility)?;
                }
            }
        }
        settle_name_effect(&self.entrance, &self.request, identity, disposition);
        self.activity.take();
        Ok(())
    }

    /// Settle one exact DROP while still holding its target's activity turn.
    /// A committed DROP retires the old management target rather than asking
    /// for an observation of an object that no longer exists.
    pub fn record_drop_terminal(
        mut self,
        disposition: EffectDisposition,
    ) -> Result<(), ManagementAdmissionError> {
        if self.request.operation != ConnectorDocumentManagementOperation::Drop
            || self.activity.is_none()
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        let Some(DispatchedEffect::Exact(responsibility)) = self.dispatched.as_ref() else {
            return Err(ManagementAdmissionError::EffectNotDispatched);
        };
        if responsibility.target().catalog() != &self.request.catalog
            || responsibility.target().table() != &self.request.table
            || self.request.expected_object_id.as_ref() != Some(responsibility.target().object_id())
        {
            return Err(ManagementAdmissionError::InvalidEffect);
        }
        match disposition {
            EffectDisposition::KnownCommitted => {
                retire_committed_drop(&self.entrance, &self.request, responsibility)?;
            }
            EffectDisposition::KnownUncommitted => {}
            EffectDisposition::CommitUnknown => {
                record_unknown_drop(&self.entrance, responsibility.clone())?;
            }
        }
        settle_name_effect(
            &self.entrance,
            &self.request,
            responsibility.identity(),
            disposition,
        );
        self.dispatched.take();
        self.activity.take();
        Ok(())
    }
}

fn retire_committed_drop(
    entrance: &Weak<EntranceInner>,
    request: &ManagementRequest,
    responsibility: &EffectResponsibility,
) -> Result<(), ManagementAdmissionError> {
    let entrance = entrance
        .upgrade()
        .ok_or(ManagementAdmissionError::EntranceDropped)?;
    let mut state = lock(&entrance.state);
    let current = state
        .get(&request.table)
        .ok_or(ManagementAdmissionError::ReadmissionIncomplete)?;
    if current.target != *responsibility.target()
        || request.expected_dependencies.as_ref() != Some(&current.dependencies)
        || !current.ready
        || !current.unsettled.is_empty()
        || current.pending_committed_effect.is_some()
        || current.pending_observation.is_some()
        || !current
            .installed_observation
            .as_ref()
            .is_some_and(ManagementObservationLiveness::is_open)
    {
        return Err(ManagementAdmissionError::ReadmissionIncomplete);
    }
    if let Some(observation) = &current.installed_observation {
        observation.close();
    }
    state.remove(&request.table);
    Ok(())
}

fn record_committed(
    entrance: &Weak<EntranceInner>,
    responsibility: EffectResponsibility,
) -> Result<(), ManagementAdmissionError> {
    let entrance = entrance
        .upgrade()
        .ok_or(ManagementAdmissionError::EntranceDropped)?;
    let table = responsibility.target().table().clone();
    let mut state = lock(&entrance.state);
    let target = state.entry(table).or_insert_with(|| TargetAdmissionState {
        observed_by_name: false,
        is_aggregate: true,
        target: responsibility.target().clone(),
        dependencies: ManagementDependencySet::new(
            [0; 32],
            [0; 32],
            None,
            ConnectorControlRuntimeId::from_bytes([0; 16]),
        ),
        unsettled: HashMap::new(),
        pending_slot_changes: HashMap::new(),
        latest_slot_change_conclusion: None,
        pending_committed_effect: None,
        pending_continuation: None,
        pending_observation: None,
        installed_observation: None,
        retired_drop_slots: None,
        ready: false,
        incarnation_mismatch: false,
        owner_mismatch: false,
    });
    if target.target != *responsibility.target()
        || !target.unsettled.is_empty()
        || target.pending_committed_effect.is_some()
        || target.pending_observation.is_some()
    {
        return Err(ManagementAdmissionError::InvalidEffect);
    }
    target.ready = false;
    target.pending_committed_effect = Some(responsibility.identity());
    target.pending_continuation = Some(ManagementContinuation::SameOwner {
        previous_incarnation: responsibility.dispatching_incarnation().clone(),
    });
    target.pending_observation = None;
    target.installed_observation = None;
    Ok(())
}

impl Drop for ManagementEntranceObligation {
    fn drop(&mut self) {
        if let Some(dispatched) = self.dispatched.take() {
            match dispatched {
                DispatchedEffect::Exact(responsibility) => {
                    settle_name_effect(
                        &self.entrance,
                        &self.request,
                        responsibility.identity(),
                        EffectDisposition::CommitUnknown,
                    );
                    match self.request.operation {
                        ConnectorDocumentManagementOperation::Create => {}
                        ConnectorDocumentManagementOperation::Drop => {
                            let _ = record_unknown_drop(&self.entrance, responsibility);
                        }
                        _ => {
                            let _ = record_unknown_effect(&self.entrance, responsibility);
                        }
                    }
                }
                DispatchedEffect::CreateIntent(responsibility) => {
                    settle_name_effect(
                        &self.entrance,
                        &self.request,
                        responsibility.identity(),
                        EffectDisposition::CommitUnknown,
                    );
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ManagementAdmissionError {
    InvalidRequest,
    Stopping,
    Cancelled,
    TargetAlreadyExists,
    TargetReplaced,
    DependencyChanged,
    EffectUnsettled,
    StartupGrace { state: NameStartupGrace },
    NameIsolated,
    ReadmissionIncomplete,
    InvalidEffect,
    EffectNotDispatched,
    CreateTargetNotBound,
    EntranceDropped,
}

impl fmt::Display for ManagementAdmissionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidRequest => "invalid MV management request",
            Self::Stopping => "MV management admission is stopping",
            Self::Cancelled => "MV management admission wait was cancelled",
            Self::TargetAlreadyExists => "MV target already has an observed object",
            Self::TargetReplaced => "MV target generation changed",
            Self::DependencyChanged => "MV dependencies changed during preparation",
            Self::EffectUnsettled => "a prior external effect may still change this MV",
            Self::StartupGrace {
                state: NameStartupGrace::Discovering,
            } => "MV name operations are unavailable while startup discovery is in progress",
            Self::StartupGrace {
                state: NameStartupGrace::Active { until: Some(until) },
            } => {
                return write!(
                    formatter,
                    "MV name operations are isolated until {} Unix milliseconds or a deployment settlement declaration",
                    until.as_unix_millis()
                );
            }
            Self::StartupGrace { .. } => {
                "MV name operations require a deployment settlement declaration"
            }
            Self::NameIsolated => "an unresolved CREATE or DROP still isolates this MV name",
            Self::ReadmissionIncomplete => "MV management readmission is incomplete",
            Self::InvalidEffect => "external effect does not match its management admission",
            Self::EffectNotDispatched => "external effect was not marked dispatched",
            Self::CreateTargetNotBound => "staged create has no exact provider target to settle",
            Self::EntranceDropped => "MV management entrance no longer exists",
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for ManagementAdmissionError {}

impl novarocks_failure_contract::FailureProjection for ManagementAdmissionError {
    fn failure_fact(&self) -> novarocks_failure_contract::FailureFact {
        use novarocks_failure_contract::{FailureClass, FailureFact, FailureReason, domain};
        use std::num::NonZeroU16;

        let (class, code) = match self {
            Self::StartupGrace { .. } => (FailureClass::Dependency, 938),
            Self::NameIsolated => (FailureClass::Dependency, 939),
            Self::Stopping | Self::Cancelled => {
                return FailureFact::stop_observation(FailureReason::new(
                    domain::METADATA,
                    NonZeroU16::new(940).unwrap(),
                ));
            }
            Self::InvalidRequest => (FailureClass::Data, 941),
            Self::TargetAlreadyExists
            | Self::TargetReplaced
            | Self::DependencyChanged
            | Self::EffectUnsettled
            | Self::ReadmissionIncomplete => (FailureClass::Dependency, 942),
            Self::InvalidEffect
            | Self::EffectNotDispatched
            | Self::CreateTargetNotBound
            | Self::EntranceDropped => (FailureClass::Invariant, 943),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::METADATA, NonZeroU16::new(code).unwrap()),
        )
    }
}

impl ManagementAdmissionError {
    pub const fn is_retryable_name_admission(self) -> bool {
        matches!(self, Self::StartupGrace { .. } | Self::NameIsolated)
    }
}

fn is_name_operation(operation: ConnectorDocumentManagementOperation) -> bool {
    matches!(
        operation,
        ConnectorDocumentManagementOperation::Create | ConnectorDocumentManagementOperation::Drop
    )
}

fn check_name_startup_grace(entrance: &EntranceInner) -> Result<(), ManagementAdmissionError> {
    match lock(&entrance.names).state() {
        NameStartupGrace::Ended(_) => Ok(()),
        state => Err(ManagementAdmissionError::StartupGrace { state }),
    }
}

fn register_name_effect(
    entrance: &EntranceInner,
    request: &ManagementRequest,
    identity: EffectIdentity,
) -> Result<(), ManagementAdmissionError> {
    if is_name_operation(request.operation) {
        check_name_startup_grace(entrance)?;
        if !lock(&entrance.names).register(
            &request.catalog,
            &request.table,
            request.expected_object_id.as_ref(),
            identity,
            request.effect_scope,
            request.operation,
        ) {
            return Err(ManagementAdmissionError::NameIsolated);
        }
    }
    Ok(())
}

fn settle_name_effect(
    entrance: &Weak<EntranceInner>,
    request: &ManagementRequest,
    identity: EffectIdentity,
    disposition: EffectDisposition,
) {
    if is_name_operation(request.operation)
        && let Some(entrance) = entrance.upgrade()
    {
        lock(&entrance.names).settle(&request.catalog, &request.table, identity, disposition);
    }
}

fn record_unknown_drop(
    entrance: &Weak<EntranceInner>,
    responsibility: EffectResponsibility,
) -> Result<(), ManagementAdmissionError> {
    let original = entrance
        .upgrade()
        .ok_or(ManagementAdmissionError::EntranceDropped)?;
    let original_state = lock(&original.state);
    let should_retain = original_state
        .get(responsibility.target().table())
        .is_some_and(|state| {
            state.target == *responsibility.target()
                && (state.is_aggregate || state.observed_by_name)
        });
    drop(original_state);
    if should_retain {
        record_unknown_effect(entrance, responsibility)
    } else {
        Ok(())
    }
}

impl From<MvActivityAdmissionError> for ManagementAdmissionError {
    fn from(value: MvActivityAdmissionError) -> Self {
        match value {
            MvActivityAdmissionError::Stopping => Self::Stopping,
            MvActivityAdmissionError::Cancelled => Self::Cancelled,
        }
    }
}

impl From<MvActivityGateError> for ManagementAdmissionError {
    fn from(value: MvActivityGateError) -> Self {
        match value {
            MvActivityGateError::Stopping => Self::Stopping,
        }
    }
}

fn validate_request_against_state(
    entrance: &EntranceInner,
    request: &ManagementRequest,
) -> Result<(), ManagementAdmissionError> {
    if is_name_operation(request.operation) {
        check_name_startup_grace(entrance)?;
        {
            let mut names = lock(&entrance.names);
            if names.isolated(&request.table) {
                return Err(ManagementAdmissionError::NameIsolated);
            }
            names.expire_create(&request.table);
        }
        lock(&entrance.unbound_create).remove(&request.table);
    }
    let mut state = lock(&entrance.state);
    match request.operation {
        ConnectorDocumentManagementOperation::Create => {
            if let Some(current) = state.get(&request.table) {
                return Err(if current.unsettled.is_empty() {
                    ManagementAdmissionError::TargetAlreadyExists
                } else {
                    ManagementAdmissionError::EffectUnsettled
                });
            }
        }
        ConnectorDocumentManagementOperation::SingleTargetUpdate
        | ConnectorDocumentManagementOperation::Publication
        | ConnectorDocumentManagementOperation::Drop => {
            let current = state
                .get_mut(&request.table)
                .ok_or(ManagementAdmissionError::ReadmissionIncomplete)?;
            if current
                .installed_observation
                .as_ref()
                .is_some_and(|observation| !observation.is_open())
            {
                current.ready = false;
                current.installed_observation = None;
            }
            if !current.ready {
                return Err(if current.unsettled.is_empty() {
                    ManagementAdmissionError::ReadmissionIncomplete
                } else {
                    ManagementAdmissionError::EffectUnsettled
                });
            }
            if current.retired_drop_slots.is_some()
                && request.operation != ConnectorDocumentManagementOperation::Drop
            {
                return Err(ManagementAdmissionError::ReadmissionIncomplete);
            }
            if current.target.catalog() != &request.catalog
                || request.expected_object_id.as_ref() != Some(current.target.object_id())
            {
                return Err(ManagementAdmissionError::TargetReplaced);
            }
            if request.expected_dependencies.as_ref() != Some(&current.dependencies) {
                return Err(ManagementAdmissionError::DependencyChanged);
            }
            if !current.unsettled.is_empty() {
                return Err(ManagementAdmissionError::EffectUnsettled);
            }
        }
    }
    Ok(())
}

fn activity_owner(operation: ConnectorDocumentManagementOperation) -> MvActivityOwner {
    match operation {
        ConnectorDocumentManagementOperation::Create => MvActivityOwner::Create,
        ConnectorDocumentManagementOperation::SingleTargetUpdate => MvActivityOwner::Alter,
        ConnectorDocumentManagementOperation::Publication => MvActivityOwner::ManualRefresh,
        ConnectorDocumentManagementOperation::Drop => MvActivityOwner::Drop,
    }
}

fn record_unknown_effect(
    entrance: &Weak<EntranceInner>,
    responsibility: EffectResponsibility,
) -> Result<(), ManagementAdmissionError> {
    record_unknown_effect_with_evidence(entrance, responsibility, None)
}

fn record_unknown_effect_with_evidence(
    entrance: &Weak<EntranceInner>,
    responsibility: EffectResponsibility,
    publication_recovery: Option<super::PublicationRecoveryEvidence>,
) -> Result<(), ManagementAdmissionError> {
    let entrance = entrance
        .upgrade()
        .ok_or(ManagementAdmissionError::EntranceDropped)?;
    let table = responsibility.target().table().clone();
    let mut state = lock(&entrance.state);
    let target = state.entry(table).or_insert_with(|| TargetAdmissionState {
        observed_by_name: false,
        is_aggregate: true,
        target: responsibility.target().clone(),
        dependencies: ManagementDependencySet::new(
            [0; 32],
            [0; 32],
            None,
            ConnectorControlRuntimeId::from_bytes([0; 16]),
        ),
        unsettled: HashMap::new(),
        pending_slot_changes: HashMap::new(),
        latest_slot_change_conclusion: None,
        pending_committed_effect: None,
        pending_continuation: None,
        pending_observation: None,
        installed_observation: None,
        retired_drop_slots: None,
        ready: false,
        incarnation_mismatch: false,
        owner_mismatch: false,
    });
    if target.target != *responsibility.target()
        || target.pending_committed_effect.is_some()
        || target.pending_observation.is_some()
    {
        return Err(ManagementAdmissionError::InvalidEffect);
    }
    target.ready = false;
    target.pending_committed_effect = None;
    target.pending_continuation = Some(ManagementContinuation::SameOwner {
        previous_incarnation: responsibility.dispatching_incarnation().clone(),
    });
    target.pending_observation = None;
    target.installed_observation = None;
    if target.is_aggregate || target.observed_by_name {
        let super::EffectTerminalFact::CommitUnknown(mut unknown) = responsibility
            .clone()
            .record_terminal(EffectDisposition::CommitUnknown)
        else {
            unreachable!("CommitUnknown yields an unsettled effect");
        };
        unknown.publication_recovery = publication_recovery.map(Box::new);
        target
            .unsettled
            .entry(responsibility.identity())
            .or_insert(unknown);
    }
    Ok(())
}

fn retain_retired_target(entrance: &EntranceInner, retired: TargetAdmissionState) {
    if let Some(observation) = retired.installed_observation {
        observation.close();
    }
    if !retired.unsettled.is_empty() {
        lock(&entrance.retained_effects)
            .entry(retired.target)
            .or_default()
            .extend(retired.unsettled);
    }
}

fn matching_authorization(
    expected: Option<&ManagementObservationAuthorization>,
    actual: Option<&ManagementObservationAuthorization>,
) -> bool {
    match (expected, actual) {
        (Some(expected), Some(actual)) => expected.matches(actual),
        (None, None) => true,
        _ => false,
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
