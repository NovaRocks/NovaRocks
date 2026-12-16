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

//! Product-owned keyed Current observation, ordered installation and inventory.
use crate::dependency::MvDependencyObjectIdentity;
use crate::persistence::documents::MvDocumentError;
use crate::process_runtime::{ProcessRuntime, ProjectionOrder, TargetReadiness};
use crate::product::MvTarget;
use crate::repository::{MvProjectionInventoryEntry, MvRepositoryError, MvRepositoryErrorKind};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::CatalogHandle;
use std::sync::Arc;
use uuid::Uuid;
#[derive(Clone)]
pub struct MvCurrentProjectionRequest {
    catalog: CatalogHandle,
    target: MvTarget,
    context: ConnectorRequestContext,
}
impl MvCurrentProjectionRequest {
    pub fn try_new(
        catalog: CatalogHandle,
        target: MvTarget,
        context: ConnectorRequestContext,
    ) -> Result<Self, MvProjectionError> {
        if target.catalog() != Some(catalog.catalog_name().as_str()) {
            return Err(MvProjectionError::new(
                MvProjectionErrorKind::SourceConflict,
                "MV projection target and catalog binding disagree",
            ));
        }
        Ok(Self {
            catalog,
            target,
            context,
        })
    }
    pub fn catalog(&self) -> &CatalogHandle {
        &self.catalog
    }
    pub fn target(&self) -> &MvTarget {
        &self.target
    }
    pub fn context(&self) -> &ConnectorRequestContext {
        &self.context
    }
}

/// Whether plain SQL may read one MV target's storage.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MvQueryAdmission {
    /// Nothing in this process claims this table as an MV.
    NotAnMv,
    /// The projection is sound, whatever its management state.
    Admitted,
    /// The projection itself is in doubt, so its storage must not be read as
    /// though it were a published materialization.
    Quarantined(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MvProjectionErrorKind {
    SourceConflict,
    Unsupported,
    CorruptDocument,
    Unavailable,
    BudgetExceeded,
    Cancelled,
    DeadlineExceeded,
    Repository,
}

#[derive(Debug)]
pub struct MvProjectionError {
    kind: MvProjectionErrorKind,
    message: String,
    original_failure: Option<novarocks_failure_types::SharedFailureCause>,
}
impl MvProjectionError {
    pub fn new(kind: MvProjectionErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            original_failure: None,
        }
    }
    pub fn with_original_failure(
        mut self,
        cause: novarocks_failure_types::SharedFailureCause,
    ) -> Self {
        self.original_failure = Some(cause);
        self
    }
    pub fn original_failure(&self) -> Option<&novarocks_failure_types::SharedFailureCause> {
        self.original_failure.as_ref()
    }
    pub fn kind(&self) -> MvProjectionErrorKind {
        self.kind
    }
}
impl std::fmt::Display for MvProjectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for MvProjectionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.original_failure.as_ref().map(|cause| cause as _)
    }
}
impl From<MvRepositoryError> for MvProjectionError {
    fn from(error: MvRepositoryError) -> Self {
        Self::new(MvProjectionErrorKind::Repository, error.to_string())
            .with_original_failure(novarocks_failure_types::SharedFailureCause::new(error))
    }
}
impl From<MvDocumentError> for MvProjectionError {
    fn from(error: MvDocumentError) -> Self {
        use novarocks_connector_api::connector::KeyedDocumentReadError;
        use novarocks_connector_types::ConnectorErrorKind as K;
        use novarocks_failure_types::SharedFailureCause;
        let message = error.to_string();
        match error {
            MvDocumentError::KeyedStorage(legacy @ KeyedDocumentReadError::LegacyFormat { .. }) => {
                Self::new(MvProjectionErrorKind::Unsupported, message)
                    .with_original_failure(SharedFailureCause::new(legacy))
            }
            MvDocumentError::KeyedStorage(KeyedDocumentReadError::Invalid(error)) => {
                Self::from(MvDocumentError::Connector(error))
            }
            MvDocumentError::Connector(error) => {
                let kind = match error.kind() {
                    K::Unsupported => MvProjectionErrorKind::Unsupported,
                    K::Cancelled => MvProjectionErrorKind::Cancelled,
                    K::DeadlineExceeded => MvProjectionErrorKind::DeadlineExceeded,
                    K::ResourceExhausted => MvProjectionErrorKind::BudgetExceeded,
                    K::NotFound | K::InvalidRequest => MvProjectionErrorKind::SourceConflict,
                    K::CorruptData => MvProjectionErrorKind::CorruptDocument,
                    _ => MvProjectionErrorKind::Unavailable,
                };
                let original = std::error::Error::source(&error)
                    .and_then(|source| source.downcast_ref::<SharedFailureCause>())
                    .cloned()
                    .unwrap_or_else(|| SharedFailureCause::new(error));
                Self::new(kind, message).with_original_failure(original)
            }
            _ => Self::new(MvProjectionErrorKind::CorruptDocument, message),
        }
    }
}

/// Whether this process may manage a projection it can show.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MvListedManageability {
    Manageable,
    /// Queryable, but not this process's to write, and why.
    ReadOnly(String),
    /// This process does not trust its own projection of the target, and why.
    /// The view is still listed: an operator has to see the one that needs
    /// attention, not lose it from the inventory.
    Unavailable(String),
}

pub enum MvDropReadiness<G = MvKeyedProjectionDeleteGuard> {
    ReadyToDrop(G),
    AlreadyAbsent,
}
fn check_context(context: &ConnectorRequestContext) -> Result<(), MvProjectionError> {
    if context.is_cancelled() {
        return Err(MvProjectionError::new(
            MvProjectionErrorKind::Cancelled,
            "MV Current observation cancelled",
        ));
    }
    if std::time::Instant::now() >= context.deadline() {
        return Err(MvProjectionError::new(
            MvProjectionErrorKind::DeadlineExceeded,
            "MV Current observation deadline elapsed",
        ));
    }
    Ok(())
}

/// The sole readiness service for the Accelerator repository and process runtime.
#[derive(Clone)]
pub struct MvKeyedReadinessService {
    repository: Arc<crate::state_store_repository::StateStoreMvRepository>,
    runtime: Arc<ProcessRuntime<MvTarget>>,
}
/// Request-local selection of the repository's existing execution path.
/// Context is a weak borrower; the Action/Residual retains the physical owner.
#[derive(Clone)]
pub struct MvKeyedReadinessExecution {
    repository: ReadinessRepository,
    runtime: Arc<ProcessRuntime<MvTarget>>,
}
#[derive(Clone)]
enum ReadinessExecution {
    Legacy,
    Original(Arc<dyn novarocks_state_store::StateStoreExecutionRequests>),
}
#[derive(Clone)]
struct ReadinessRepository {
    repository: Arc<crate::state_store_repository::StateStoreMvRepository>,
    execution: ReadinessExecution,
}
impl MvKeyedReadinessService {
    pub fn new(
        repository: Arc<crate::state_store_repository::StateStoreMvRepository>,
        runtime: Arc<ProcessRuntime<MvTarget>>,
    ) -> Self {
        Self {
            repository,
            runtime,
        }
    }
    /// Borrow this request's exact owner/deadline without changing the service.
    pub fn in_execution(
        &self,
        execution: &novarocks_state_store::StateStoreExecutionContext,
    ) -> MvKeyedReadinessExecution {
        self.in_requests(Arc::new(execution.clone()))
    }
    /// Retain only the request factory's weak execution view across Provider
    /// observations. Each independent repository operation obtains its context.
    pub fn in_requests(
        &self,
        requests: Arc<dyn novarocks_state_store::StateStoreExecutionRequests>,
    ) -> MvKeyedReadinessExecution {
        self.request(ReadinessExecution::Original(requests))
    }
    fn legacy(&self) -> MvKeyedReadinessExecution {
        self.request(ReadinessExecution::Legacy)
    }
    fn request(&self, execution: ReadinessExecution) -> MvKeyedReadinessExecution {
        MvKeyedReadinessExecution {
            repository: ReadinessRepository {
                repository: Arc::clone(&self.repository),
                execution,
            },
            runtime: Arc::clone(&self.runtime),
        }
    }
    pub async fn observe_and_install(
        &self,
        operation_id: Uuid,
        request: MvCurrentProjectionRequest,
        source: &dyn MvKeyedCurrentProjectionSource,
    ) -> Result<MvKeyedProjectionInstallOutcome, MvProjectionError> {
        self.legacy()
            .observe_and_install(operation_id, request, source)
            .await
    }
    pub async fn load_ready(
        &self,
        target: &MvTarget,
    ) -> Result<
        Option<crate::state_store_repository::keyed::LoadedKeyedMvProjection>,
        MvRepositoryError,
    > {
        self.legacy().load_ready(target).await
    }
    pub fn candidate_reader(&self) -> MvKeyedCandidateReader {
        self.legacy().candidate_reader()
    }
    pub async fn invalidate_current(
        &self,
        target: MvTarget,
        reason: String,
    ) -> Result<(), MvProjectionError> {
        self.legacy().invalidate_current(target, reason).await
    }
    #[cfg(any(test, novarocks_dev_controls))]
    pub async fn wipe_accelerator(&self, operation_id: Uuid) -> Result<(), MvProjectionError> {
        self.legacy().wipe_accelerator(operation_id).await
    }
    pub async fn query_admission(
        &self,
        target: &MvTarget,
    ) -> Result<MvQueryAdmission, MvRepositoryError> {
        self.legacy().query_admission(target).await
    }
    pub async fn load_ready_settled(
        &self,
        target: &MvTarget,
    ) -> Result<
        Option<crate::state_store_repository::keyed::LoadedKeyedMvProjection>,
        MvRepositoryError,
    > {
        self.legacy().load_ready_settled(target).await
    }
    pub async fn projection_inventory(
        &self,
    ) -> Result<MvKeyedProjectionInventory, MvRepositoryError> {
        self.legacy().projection_inventory().await
    }
    pub async fn list_ready_projections(
        &self,
    ) -> Result<Vec<crate::state_store_repository::keyed::LoadedKeyedMvProjection>, MvRepositoryError>
    {
        self.legacy().list_ready_projections().await
    }

    pub async fn ensure_no_ready_downstream_dependencies(
        &self,
        upstream: &MvDependencyObjectIdentity,
    ) -> Result<(), MvRepositoryError> {
        self.legacy()
            .ensure_no_ready_downstream_dependencies(upstream)
            .await
    }
    pub async fn reserve_projection_delete(
        &self,
        target: MvTarget,
    ) -> Result<MvKeyedProjectionDeleteGuard, MvProjectionError> {
        self.legacy().reserve_projection_delete(target).await
    }
    pub async fn delete_after_provider_drop(
        &self,
        operation: Uuid,
        guard: MvKeyedProjectionDeleteGuard,
    ) -> Result<MvKeyedProjectionInstallOutcome, MvProjectionError> {
        self.legacy()
            .delete_after_provider_drop(operation, guard)
            .await
    }
    pub async fn prepare_drop(
        &self,
        target: &MvTarget,
        if_exists: bool,
    ) -> Result<MvKeyedDropReadiness, MvProjectionError> {
        self.legacy().prepare_drop(target, if_exists).await
    }
    pub async fn observe_current_read_only_and_install(
        &self,
        operation_id: Uuid,
        request: MvCurrentProjectionRequest,
        source: &dyn MvKeyedReadOnlyCurrentProjectionSource,
        reason: String,
    ) -> Result<MvKeyedProjectionInstallOutcome, MvProjectionError> {
        self.legacy()
            .observe_current_read_only_and_install(operation_id, request, source, reason)
            .await
    }
    #[cfg(any(test, novarocks_dev_controls))]
    pub async fn seed_projection(
        &self,
        operation: Uuid,
        facts: crate::persistence::keyed_documents::MvKeyedDocumentProjection,
    ) -> Result<MvKeyedProjectionInstallOutcome, MvProjectionError> {
        self.legacy().seed_projection(operation, facts).await
    }
    pub async fn list_ready_dependencies_by_downstream(
        &self,
        loaded: &crate::state_store_repository::keyed::LoadedKeyedMvProjection,
    ) -> Result<Vec<crate::persistence::dependency::StoredMvDependency>, MvRepositoryError> {
        self.legacy()
            .list_ready_dependencies_by_downstream(loaded)
            .await
    }
}
#[async_trait::async_trait]
pub trait MvKeyedCurrentProjectionSource: Send + Sync {
    async fn observe_current_keyed(
        &self,
        request: MvCurrentProjectionRequest,
    ) -> Result<
        crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
        MvProjectionError,
    >;
}
#[derive(Debug)]
pub enum MvKeyedProjectionInstallOutcome {
    AlreadyProjectedElsewhere(MvTarget),
    AlreadyAbsent,
    Removed,
    Installed(crate::state_store_repository::keyed::LoadedKeyedMvProjection),
    Unchanged(crate::state_store_repository::keyed::LoadedKeyedMvProjection),
    Superseded,
}
impl MvKeyedReadinessExecution {
    /// Reserve order before invoking the provider. A slower earlier read can
    /// never overwrite a later observation or an explicit invalidation.
    pub async fn observe_and_install(
        &self,
        operation_id: Uuid,
        request: MvCurrentProjectionRequest,
        source: &dyn MvKeyedCurrentProjectionSource,
    ) -> Result<MvKeyedProjectionInstallOutcome, MvProjectionError> {
        self.install_observation(
            operation_id,
            request.clone(),
            source.observe_current_keyed(request),
            None,
        )
        .await
    }

    // Design: ADR-0333 (docs/adr/ADR-0333-verify-materialized-view-refreshes-within-the-statement.md)
    async fn install_observation(
        &self,
        operation_id: Uuid,
        request: MvCurrentProjectionRequest,
        observation: impl std::future::Future<
            Output = Result<
                crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
                MvProjectionError,
            >,
        >,
        read_only_reason: Option<String>,
    ) -> Result<MvKeyedProjectionInstallOutcome, MvProjectionError> {
        check_context(request.context())?;
        let target = request.target().clone();
        let order = self.runtime.projection_order(target.clone());
        let (generation, expected, managed, installed, _pending) = {
            let mut cell = order.lock().await;
            let generation = cell.advance()?;
            let managed = matches!(self.runtime.readiness(&target), TargetReadiness::Ready);
            let installed = cell.installed.take();
            let pending = cell.reserve();
            self.runtime.set_unavailable(
                target.clone(),
                "fresh keyed Current observation pending".into(),
            );
            let expected = self.repository.find_keyed_by_target(&target).await?;
            (generation, expected, managed, installed, pending)
        };
        let observed = observation.await;
        let mut cell = order.lock().await;
        let observed = observed.inspect_err(|error| {
            if cell.generation == generation {
                self.runtime
                    .set_unavailable(target.clone(), error.to_string());
            }
        })?;
        check_context(request.context())?;
        if observed.management_target.catalog() != request.catalog() {
            return Err(MvProjectionError::new(
                MvProjectionErrorKind::SourceConflict,
                "MV Current catalog changed",
            ));
        }
        let facts =
            crate::persistence::keyed_documents::MvKeyedDocumentProjection::try_from_current(
                observed,
            )
            .map_err(|e| MvProjectionError::new(MvProjectionErrorKind::CorruptDocument, e))?;
        if facts.target() != target {
            return Err(MvProjectionError::new(
                MvProjectionErrorKind::SourceConflict,
                "MV Current target changed",
            ));
        }
        if cell.generation != generation {
            return Ok(MvKeyedProjectionInstallOutcome::Superseded);
        }
        let current = self.repository.find_keyed_by_target(&target).await?;
        check_context(request.context())?;
        if current.as_ref().map(|v| &v.version) != expected.as_ref().map(|v| &v.version) {
            return Ok(MvKeyedProjectionInstallOutcome::Superseded);
        }
        let unchanged = expected
            .as_ref()
            .is_some_and(|old| old.projection.facts.has_same_current_facts(&facts));
        let loaded = if unchanged {
            expected.expect("unchanged requires a root")
        } else if expected.as_ref().is_none_or(|old| {
            old.projection.facts.source_revision().target_object_id
                != facts.source_revision().target_object_id
        }) && let Some(existing) = self
            .repository
            .find_keyed_by_target_object(&facts.source_revision().target_object_id)
            .await?
        {
            check_context(request.context())?;
            let owner = existing.projection.facts.target();
            if expected.is_some() || owner.catalog() != target.catalog() {
                self.runtime.set_unavailable(
                    target,
                    "target object is already projected under another name".into(),
                );
                return Ok(MvKeyedProjectionInstallOutcome::AlreadyProjectedElsewhere(
                    owner,
                ));
            }
            // The public view now points at a renamed storage table. Move its
            // sole projection by exact UUID and version in the install CAS.
            self.repository
                .relocate_keyed_projection(operation_id, facts, existing)
                .await?
        } else {
            self.repository
                .install_keyed_projection(operation_id, facts, expected)
                .await?
        };
        check_context(request.context())?;
        if let Some(reason) = read_only_reason
            && !(managed && unchanged && installed.as_ref() == Some(&loaded.version))
        {
            self.runtime.set_read_only(target, reason);
        } else {
            cell.installed = Some(loaded.version.clone());
            self.runtime.set_ready(target);
        }
        Ok(if unchanged {
            MvKeyedProjectionInstallOutcome::Unchanged(loaded)
        } else {
            MvKeyedProjectionInstallOutcome::Installed(loaded)
        })
    }

    /// Return only the allocated ID. Neither the cached publication nor the
    /// potentially newer publication observed during a cold install is an input
    /// to this statement's refresh plan.
    pub async fn resolve_current_id(
        &self,
        request: MvCurrentProjectionRequest,
        object: &novarocks_connector_types::ConnectorTableObjectId,
        source: &dyn MvKeyedCurrentProjectionSource,
    ) -> Result<i64, MvProjectionError> {
        let exact = |loaded: &crate::state_store_repository::keyed::LoadedKeyedMvProjection| {
            let revision = loaded.projection.facts.source_revision();
            revision.target.instance_id == *request.catalog().catalog_name()
                && loaded.projection.facts.target() == *request.target()
                && &revision.target_object_id == object
        };
        check_context(request.context())?;
        let existing = self
            .repository
            .find_keyed_by_target(request.target())
            .await?;
        check_context(request.context())?;
        if let Some(loaded) = existing.filter(&exact) {
            return Ok(loaded.projection.mv_id);
        }
        let installed = match self
            .observe_and_install(Uuid::now_v7(), request.clone(), source)
            .await?
        {
            MvKeyedProjectionInstallOutcome::Installed(loaded)
            | MvKeyedProjectionInstallOutcome::Unchanged(loaded) => Some(loaded),
            MvKeyedProjectionInstallOutcome::Superseded => {
                self.load_ready_settled(request.target()).await?
            }
            _ => None,
        };
        check_context(request.context())?;
        installed
            .filter(exact)
            .map(|loaded| loaded.projection.mv_id)
            .ok_or_else(|| {
                MvProjectionError::new(
                    MvProjectionErrorKind::SourceConflict,
                    "MV Current did not establish an identity for the observed object",
                )
            })
    }
    pub async fn load_ready(
        &self,
        target: &MvTarget,
    ) -> Result<
        Option<crate::state_store_repository::keyed::LoadedKeyedMvProjection>,
        MvRepositoryError,
    > {
        let order = self.runtime.projection_order(target.clone());
        let cell = order.lock().await;
        let Some(loaded) = self.repository.find_keyed_by_target(target).await? else {
            return Ok(None);
        };
        if !matches!(self.runtime.readiness(target), TargetReadiness::Ready)
            || cell.installed.as_ref() != Some(&loaded.version)
        {
            return Err(MvRepositoryError::new(
                MvRepositoryErrorKind::Unavailable,
                "keyed MV target requires a successful fresh Current observation",
            ));
        }
        Ok(Some(loaded))
    }
}

#[derive(Clone)]
pub struct MvKeyedCandidateReader {
    repository: ReadinessRepository,
}
impl MvKeyedCandidateReader {
    pub async fn list_candidate_definitions(
        &self,
    ) -> Result<Vec<crate::persistence::keyed_documents::StoredKeyedMvProjection>, MvRepositoryError>
    {
        Ok(self
            .repository
            .list_keyed_projections()
            .await?
            .into_iter()
            .map(|v| v.projection)
            .collect())
    }
}
pub struct MvKeyedProjectionInventory {
    service: MvKeyedReadinessExecution,
    entries: std::vec::IntoIter<MvProjectionInventoryEntry>,
}
#[derive(Debug)]
pub struct ListedKeyedMvProjection {
    pub loaded: crate::state_store_repository::keyed::LoadedKeyedMvProjection,
    pub manageability: MvListedManageability,
}
impl MvKeyedProjectionInventory {
    pub fn order_by_namespace_and_name(&mut self) {
        self.entries.as_mut_slice().sort_by(|a, b| {
            a.target
                .namespace()
                .cmp(b.target.namespace())
                .then(a.target.name().cmp(b.target.name()))
        });
    }
    pub async fn next_ready(
        &mut self,
    ) -> Result<
        Option<crate::state_store_repository::keyed::LoadedKeyedMvProjection>,
        MvRepositoryError,
    > {
        for entry in self.entries.by_ref() {
            let order = self.service.runtime.projection_order(entry.target.clone());
            let cell = order.lock().await;
            let Some(loaded) = self
                .service
                .repository
                .find_keyed_by_target(&entry.target)
                .await?
            else {
                continue;
            };
            if matches!(
                self.service.runtime.readiness(&entry.target),
                TargetReadiness::Ready
            ) && cell.installed.as_ref() == Some(&loaded.version)
            {
                return Ok(Some(loaded));
            }
        }
        Ok(None)
    }
    pub async fn next_listable(
        &mut self,
    ) -> Result<Option<ListedKeyedMvProjection>, MvRepositoryError> {
        for entry in self.entries.by_ref() {
            let state = self
                .service
                .runtime
                .with_readiness(&entry.target, |state| match state {
                    TargetReadiness::Ready => Some(MvListedManageability::Manageable),
                    TargetReadiness::ReadOnly(reason) => {
                        Some(MvListedManageability::ReadOnly(reason.clone()))
                    }
                    TargetReadiness::Unavailable(reason) => {
                        Some(MvListedManageability::Unavailable(reason.clone()))
                    }
                    TargetReadiness::Unobserved => None,
                });
            let Some(manageability) = state else {
                continue;
            };
            let order = self.service.runtime.projection_order(entry.target.clone());
            let cell = order.lock().await;
            let Some(loaded) = self
                .service
                .repository
                .find_keyed_by_target(&entry.target)
                .await?
            else {
                continue;
            };
            if manageability == MvListedManageability::Manageable
                && cell.installed.as_ref() != Some(&loaded.version)
            {
                continue;
            }
            return Ok(Some(ListedKeyedMvProjection {
                loaded,
                manageability,
            }));
        }
        Ok(None)
    }
}
pub struct MvKeyedProjectionDeleteGuard {
    request: MvKeyedReadinessExecution,
    target: MvTarget,
    generation: u64,
    _pending: Arc<crate::process_runtime::ProjectionObservation>,
    expected: Option<crate::state_store_repository::keyed::LoadedKeyedMvProjection>,
    order: Arc<tokio::sync::Mutex<ProjectionOrder>>,
}
impl MvKeyedProjectionDeleteGuard {
    pub fn has_projection(&self) -> bool {
        self.expected.is_some()
    }
}
pub type MvKeyedDropReadiness = MvDropReadiness<MvKeyedProjectionDeleteGuard>;
#[async_trait::async_trait]
pub trait MvKeyedReadOnlyCurrentProjectionSource: Send + Sync {
    async fn observe_current_keyed_read_only(
        &self,
        request: MvCurrentProjectionRequest,
    ) -> Result<
        crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
        MvProjectionError,
    >;
}
impl MvKeyedReadinessExecution {
    pub fn candidate_reader(&self) -> MvKeyedCandidateReader {
        MvKeyedCandidateReader {
            repository: self.repository.clone(),
        }
    }
    pub async fn invalidate_current(
        &self,
        target: MvTarget,
        reason: String,
    ) -> Result<(), MvProjectionError> {
        let order = self.runtime.projection_order(target.clone());
        let mut cell = order.lock().await;
        cell.advance()?;
        cell.installed = None;
        cell.supersede();
        self.runtime.set_unavailable(target, reason);
        Ok(())
    }
    #[cfg(any(test, novarocks_dev_controls))]
    pub async fn wipe_accelerator(&self, operation_id: Uuid) -> Result<(), MvProjectionError> {
        for target in self.runtime.projection_targets() {
            self.invalidate_current(target, "MV Accelerator wipe".into())
                .await?;
        }
        self.repository.wipe_accelerator(operation_id).await?;
        Ok(())
    }
    pub async fn query_admission(
        &self,
        target: &MvTarget,
    ) -> Result<MvQueryAdmission, MvRepositoryError> {
        let readiness = self.runtime.readiness(target);
        if self
            .repository
            .find_keyed_by_target(target)
            .await?
            .is_none()
        {
            return Ok(MvQueryAdmission::NotAnMv);
        }
        Ok(match readiness {
            TargetReadiness::Ready | TargetReadiness::ReadOnly(_) => MvQueryAdmission::Admitted,
            TargetReadiness::Unavailable(r) => MvQueryAdmission::Quarantined(r),
            TargetReadiness::Unobserved => MvQueryAdmission::Quarantined(
                "MV target has not been observed in this process".into(),
            ),
        })
    }
    pub async fn load_ready_settled(
        &self,
        target: &MvTarget,
    ) -> Result<
        Option<crate::state_store_repository::keyed::LoadedKeyedMvProjection>,
        MvRepositoryError,
    > {
        self.wait_for_current_observation(target).await;
        self.load_ready(target).await
    }

    async fn wait_for_current_observation(&self, target: &MvTarget) {
        let order = self.runtime.projection_order(target.clone());
        loop {
            let cell = order.lock().await;
            let settled = Arc::clone(&cell.settled);
            let notified = settled.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let pending = cell.pending();
            drop(cell);
            if !pending {
                break;
            }
            notified.await;
        }
    }
    pub async fn projection_inventory(
        &self,
    ) -> Result<MvKeyedProjectionInventory, MvRepositoryError> {
        Ok(MvKeyedProjectionInventory {
            service: self.clone(),
            entries: self
                .repository
                .list_keyed_projection_inventory()
                .await?
                .into_iter(),
        })
    }
    pub async fn list_ready_projections(
        &self,
    ) -> Result<Vec<crate::state_store_repository::keyed::LoadedKeyedMvProjection>, MvRepositoryError>
    {
        let mut values = Vec::new();
        for loaded in self.repository.list_keyed_projections().await? {
            match self.load_ready(&loaded.projection.facts.target()).await {
                Ok(Some(v)) => values.push(v),
                Ok(None) => {}
                Err(e) if e.kind() == MvRepositoryErrorKind::Unavailable => {}
                Err(e) => return Err(e),
            }
        }
        Ok(values)
    }

    pub async fn ensure_no_ready_downstream_dependencies(
        &self,
        upstream: &MvDependencyObjectIdentity,
    ) -> Result<(), MvRepositoryError> {
        for loaded in self.list_ready_projections().await? {
            for r in &loaded.projection.facts.binding().occurrences {
                if r.catalog_at_binding == upstream.catalog_instance.as_str()
                    && crate::persistence::exact_revision::persisted_object_names(
                        &r.object_id,
                        &upstream.object_id,
                    )
                    .map_err(|e| {
                        MvRepositoryError::new(MvRepositoryErrorKind::Corruption, e.to_string())
                    })?
                {
                    return Err(MvRepositoryError::new(
                        MvRepositoryErrorKind::Conflict,
                        "exact object has downstream materialized views",
                    ));
                }
            }
        }
        Ok(())
    }
    pub async fn reserve_projection_delete(
        &self,
        target: MvTarget,
    ) -> Result<MvKeyedProjectionDeleteGuard, MvProjectionError> {
        let order = self.runtime.projection_order(target.clone());
        let mut cell = order.lock().await;
        let generation = cell.advance()?;
        cell.installed = None;
        let pending = cell.reserve();
        self.runtime
            .set_unavailable(target.clone(), "MV deletion pending".into());
        let expected = match self.repository.find_keyed_by_target(&target).await {
            Ok(v) => v,
            Err(e) => {
                return Err(e.into());
            }
        };
        drop(cell);
        Ok(MvKeyedProjectionDeleteGuard {
            request: self.clone(),
            target,
            generation,
            expected,
            order,
            _pending: pending,
        })
    }

    /// Retire the exact storage projection and any earlier physical names.
    /// An applied public DROP also supplies the captured public view UUID.
    pub async fn retire_storage_projection(
        &self,
        operation: Uuid,
        catalog: &novarocks_connector_types::ConnectorInstanceId,
        object: &novarocks_connector_types::ConnectorTableObjectId,
        public_view_uuid: Option<[u8; 16]>,
    ) -> Result<(), MvProjectionError> {
        let matches_identity =
            |row: &crate::state_store_repository::keyed::LoadedKeyedMvProjection| {
                let facts = &row.projection.facts;
                facts.source_revision().target.instance_id == *catalog
                    && facts.source_revision().target_object_id == *object
                    && public_view_uuid.is_none_or(|uuid| facts.public_view().version.uuid == uuid)
            };
        for expected in self.repository.list_keyed_projections().await? {
            if !matches_identity(&expected) {
                continue;
            }
            let target = expected.projection.facts.target();
            let order = self.runtime.projection_order(target.clone());
            let mut cell = order.lock().await;
            let Some(current) = self.repository.find_keyed_by_target(&target).await? else {
                continue;
            };
            if current.version != expected.version || !matches_identity(&current) {
                continue;
            }
            cell.advance()?;
            cell.supersede();
            cell.installed = None;
            self.runtime
                .set_unavailable(target, "MV target was removed".into());
            self.repository
                .delete_keyed_projection(operation, current)
                .await?;
        }
        Ok(())
    }

    pub async fn delete_after_provider_drop(
        &self,
        operation: Uuid,
        guard: MvKeyedProjectionDeleteGuard,
    ) -> Result<MvKeyedProjectionInstallOutcome, MvProjectionError> {
        let mut cell = guard.order.lock().await;
        // The guard retains its original weak borrower, even if a caller uses
        // another service entry to finish the provider-side deletion.
        let request = &guard.request;
        if cell.generation != guard.generation {
            return Ok(MvKeyedProjectionInstallOutcome::Superseded);
        }
        let current = request
            .repository
            .find_keyed_by_target(&guard.target)
            .await?;
        if current.as_ref().map(|v| &v.version) != guard.expected.as_ref().map(|v| &v.version) {
            return Ok(MvKeyedProjectionInstallOutcome::Superseded);
        }
        let Some(expected) = guard.expected else {
            return Ok(MvKeyedProjectionInstallOutcome::AlreadyAbsent);
        };
        let removed = request
            .repository
            .delete_keyed_projection(operation, expected)
            .await?;
        cell.installed = None;
        request
            .runtime
            .set_unavailable(guard.target, "MV target was removed".into());
        Ok(if removed {
            MvKeyedProjectionInstallOutcome::Removed
        } else {
            MvKeyedProjectionInstallOutcome::AlreadyAbsent
        })
    }
    pub async fn prepare_drop(
        &self,
        target: &MvTarget,
        if_exists: bool,
    ) -> Result<MvKeyedDropReadiness, MvProjectionError> {
        let Some(loaded) = self.load_ready(target).await? else {
            return if if_exists {
                Ok(MvKeyedDropReadiness::AlreadyAbsent)
            } else {
                Err(MvProjectionError::new(
                    MvProjectionErrorKind::SourceConflict,
                    "materialized view does not exist",
                ))
            };
        };
        self.ensure_no_ready_downstream_dependencies(&MvDependencyObjectIdentity::new(
            loaded
                .projection
                .facts
                .source_revision()
                .target
                .instance_id
                .as_str(),
            loaded
                .projection
                .facts
                .source_revision()
                .target_object_id
                .clone(),
        ))
        .await?;
        Ok(MvKeyedDropReadiness::ReadyToDrop(
            self.reserve_projection_delete(target.clone()).await?,
        ))
    }
    pub async fn observe_current_read_only_and_install(
        &self,
        operation_id: Uuid,
        request: MvCurrentProjectionRequest,
        source: &dyn MvKeyedReadOnlyCurrentProjectionSource,
        reason: String,
    ) -> Result<MvKeyedProjectionInstallOutcome, MvProjectionError> {
        self.install_observation(
            operation_id,
            request.clone(),
            source.observe_current_keyed_read_only(request),
            Some(reason),
        )
        .await
    }
    #[cfg(any(test, novarocks_dev_controls))]
    pub async fn seed_projection(
        &self,
        operation: Uuid,
        facts: crate::persistence::keyed_documents::MvKeyedDocumentProjection,
    ) -> Result<MvKeyedProjectionInstallOutcome, MvProjectionError> {
        let target = facts.target();
        let order = self.runtime.projection_order(target.clone());
        let mut cell = order.lock().await;
        cell.advance()?;
        cell.supersede();
        let expected = self.repository.find_keyed_by_target(&target).await?;
        let loaded = self
            .repository
            .install_keyed_projection(operation, facts, expected)
            .await?;
        cell.installed = Some(loaded.version.clone());
        self.runtime.set_ready(target);
        Ok(MvKeyedProjectionInstallOutcome::Installed(loaded))
    }
}

#[cfg(test)]
mod keyed_tests {
    use super::*;
    use crate::persistence::{
        keyed_documents::MvKeyedObservedCurrentDocuments,
        test_support::{KeyedProjectionFixture, observed_current_keyed},
    };
    struct Source(MvKeyedObservedCurrentDocuments);
    #[async_trait::async_trait]
    impl MvKeyedCurrentProjectionSource for Source {
        async fn observe_current_keyed(
            &self,
            _: MvCurrentProjectionRequest,
        ) -> Result<MvKeyedObservedCurrentDocuments, MvProjectionError> {
            Ok(self.0.clone())
        }
    }
    #[async_trait::async_trait]
    impl MvKeyedReadOnlyCurrentProjectionSource for Source {
        async fn observe_current_keyed_read_only(
            &self,
            _: MvCurrentProjectionRequest,
        ) -> Result<MvKeyedObservedCurrentDocuments, MvProjectionError> {
            Ok(self.0.clone())
        }
    }
    async fn service() -> MvKeyedReadinessService {
        let store = Arc::new(
            novarocks_state_store_testkit::testing::InMemoryStateStore::new(format!(
                "keyed-readiness-{}",
                Uuid::now_v7()
            )),
        );
        let repository = crate::state_store_repository::StateStoreMvRepository::open(
            store,
            novarocks_state_store_runtime::StateStoreRunPolicy::default(),
        )
        .await
        .unwrap();
        MvKeyedReadinessService::new(repository, Arc::new(ProcessRuntime::default()))
    }
    fn input(published: bool) -> (MvCurrentProjectionRequest, Source) {
        let target = MvTarget::from_parts(Some("ice"), "sales", "mv");
        let facts = KeyedProjectionFixture::repeated(target.clone(), published.then_some(17))
            .build()
            .unwrap();
        let catalog = CatalogHandle::new(
            facts.source_revision().target.instance_id.clone(),
            novarocks_connector_types::CatalogVersion::from_bytes([1; 32]),
        );
        let decoded = observed_current_keyed(&facts, catalog.clone());
        let stop = novarocks_connector_api::connector::ConnectorStopOwner::new();
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            stop.view(),
            novarocks_connector_types::MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
            novarocks_connector_types::MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        (
            MvCurrentProjectionRequest::try_new(catalog, target, context).unwrap(),
            Source(decoded),
        )
    }
    #[tokio::test]
    async fn named_current_installs_a_new_view_version_with_the_same_storage_publication() {
        let service = service().await.legacy();
        let (request, mut source) = input(true);
        let MvKeyedProjectionInstallOutcome::Installed(before) = service
            .observe_and_install(Uuid::now_v7(), request.clone(), &source)
            .await
            .unwrap()
        else {
            panic!("the original view was not installed");
        };
        let view = &mut source.0.public_view;
        view.version.version_id += 1;
        let current_version = view.version;
        let MvKeyedProjectionInstallOutcome::Installed(after) = service
            .observe_and_install(Uuid::now_v7(), request, &source)
            .await
            .unwrap()
        else {
            panic!("the newly observed view version was not installed");
        };
        assert_eq!(
            before.projection.facts.source_revision(),
            after.projection.facts.source_revision(),
        );
        assert_eq!(
            before.projection.facts.publication(),
            after.projection.facts.publication(),
        );
        assert_eq!(
            after.projection.facts.public_view().version,
            current_version,
        );
    }

    #[tokio::test]
    async fn keyed_ready_inventory_candidate_read_only_and_delete_share_one_root() {
        let service = service().await;
        let (request, source) = input(true);
        let target = request.target().clone();
        assert!(matches!(
            service
                .observe_and_install(Uuid::now_v7(), request.clone(), &source)
                .await
                .unwrap(),
            MvKeyedProjectionInstallOutcome::Installed(_)
        ));
        let loaded = service.load_ready_settled(&target).await.unwrap().unwrap();
        assert_eq!(loaded.projection.facts.publication_snapshot(), Some(17));
        assert!(matches!(
            service.query_admission(&target).await.unwrap(),
            MvQueryAdmission::Admitted
        ));
        assert_eq!(
            service
                .candidate_reader()
                .list_candidate_definitions()
                .await
                .unwrap()
                .len(),
            1
        );

        let mut inventory = service.projection_inventory().await.unwrap();
        assert!(inventory.next_ready().await.unwrap().is_some());
        assert!(inventory.next_ready().await.unwrap().is_none());
        let dependencies = service
            .list_ready_dependencies_by_downstream(&loaded)
            .await
            .unwrap();
        assert_eq!(dependencies.len(), 2);
        assert_eq!(
            service
                .list_ready_dependencies_by_downstream(&loaded)
                .await
                .unwrap(),
            dependencies
        );
        assert!(matches!(
            service
                .observe_current_read_only_and_install(
                    Uuid::now_v7(),
                    request,
                    &source,
                    "foreign".into()
                )
                .await
                .unwrap(),
            MvKeyedProjectionInstallOutcome::Unchanged(_)
        ));
        assert!(service.load_ready(&target).await.unwrap().is_some());
        let guard = service
            .reserve_projection_delete(target.clone())
            .await
            .unwrap();
        assert!(matches!(
            service
                .delete_after_provider_drop(Uuid::now_v7(), guard)
                .await
                .unwrap(),
            MvKeyedProjectionInstallOutcome::Removed
        ));
        assert!(service.load_ready(&target).await.unwrap().is_none());
    }
}

impl MvKeyedReadinessExecution {
    pub async fn list_ready_dependencies_by_downstream(
        &self,
        loaded: &crate::state_store_repository::keyed::LoadedKeyedMvProjection,
    ) -> Result<Vec<crate::persistence::dependency::StoredMvDependency>, MvRepositoryError> {
        let target = loaded.projection.facts.target();
        let order = self.runtime.projection_order(target.clone());
        let cell = order.lock().await;
        if !matches!(self.runtime.readiness(&target), TargetReadiness::Ready)
            || cell.installed.as_ref() != Some(&loaded.version)
        {
            return Err(MvRepositoryError::new(
                MvRepositoryErrorKind::Unavailable,
                "keyed dependency root is not ready",
            ));
        }
        self.repository
            .list_keyed_dependencies_by_downstream(loaded)
            .await
    }
}

#[cfg(test)]
#[path = "readiness_tests.rs"]
mod readiness_tests;

// Only send differs; both paths retain the repository's one algorithm.
impl ReadinessRepository {
    async fn find_keyed_by_target(
        &self,
        target: &MvTarget,
    ) -> Result<
        Option<crate::state_store_repository::keyed::LoadedKeyedMvProjection>,
        MvRepositoryError,
    > {
        match &self.execution {
            ReadinessExecution::Legacy => self.repository.find_keyed_by_target(target).await,
            ReadinessExecution::Original(execution) => {
                self.repository
                    .in_requests(execution.as_ref())
                    .find_keyed_by_target(target)
                    .await
            }
        }
    }
    async fn find_keyed_by_target_object(
        &self,
        object: &novarocks_connector_types::ConnectorTableObjectId,
    ) -> Result<
        Option<crate::state_store_repository::keyed::LoadedKeyedMvProjection>,
        MvRepositoryError,
    > {
        match &self.execution {
            ReadinessExecution::Legacy => self.repository.find_keyed_by_target_object(object).await,
            ReadinessExecution::Original(execution) => {
                self.repository
                    .in_requests(execution.as_ref())
                    .find_keyed_by_target_object(object)
                    .await
            }
        }
    }

    async fn list_keyed_projections(
        &self,
    ) -> Result<Vec<crate::state_store_repository::keyed::LoadedKeyedMvProjection>, MvRepositoryError>
    {
        match &self.execution {
            ReadinessExecution::Legacy => self.repository.list_keyed_projections().await,
            ReadinessExecution::Original(execution) => {
                self.repository
                    .in_requests(execution.as_ref())
                    .list_keyed_projections()
                    .await
            }
        }
    }
    async fn list_keyed_projection_inventory(
        &self,
    ) -> Result<Vec<MvProjectionInventoryEntry>, MvRepositoryError> {
        match &self.execution {
            ReadinessExecution::Legacy => self.repository.list_keyed_projection_inventory().await,
            ReadinessExecution::Original(execution) => {
                self.repository
                    .in_requests(execution.as_ref())
                    .list_keyed_projection_inventory()
                    .await
            }
        }
    }

    async fn list_keyed_dependencies_by_downstream(
        &self,
        loaded: &crate::state_store_repository::keyed::LoadedKeyedMvProjection,
    ) -> Result<Vec<crate::persistence::dependency::StoredMvDependency>, MvRepositoryError> {
        match &self.execution {
            ReadinessExecution::Legacy => {
                self.repository
                    .list_keyed_dependencies_by_downstream(loaded)
                    .await
            }
            ReadinessExecution::Original(execution) => {
                self.repository
                    .in_requests(execution.as_ref())
                    .list_keyed_dependencies_by_downstream(loaded)
                    .await
            }
        }
    }
    async fn install_keyed_projection(
        &self,
        operation_id: Uuid,
        facts: crate::persistence::keyed_documents::MvKeyedDocumentProjection,
        expected: Option<crate::state_store_repository::keyed::LoadedKeyedMvProjection>,
    ) -> Result<crate::state_store_repository::keyed::LoadedKeyedMvProjection, MvRepositoryError>
    {
        match &self.execution {
            ReadinessExecution::Legacy => {
                self.repository
                    .install_keyed_projection(operation_id, facts, expected)
                    .await
            }
            ReadinessExecution::Original(execution) => {
                self.repository
                    .in_requests(execution.as_ref())
                    .install_keyed_projection(operation_id, facts, expected)
                    .await
            }
        }
    }
    async fn relocate_keyed_projection(
        &self,
        operation_id: Uuid,
        facts: crate::persistence::keyed_documents::MvKeyedDocumentProjection,
        expected: crate::state_store_repository::keyed::LoadedKeyedMvProjection,
    ) -> Result<crate::state_store_repository::keyed::LoadedKeyedMvProjection, MvRepositoryError>
    {
        match &self.execution {
            ReadinessExecution::Legacy => {
                self.repository
                    .relocate_keyed_projection(operation_id, facts, expected)
                    .await
            }
            ReadinessExecution::Original(execution) => {
                self.repository
                    .in_requests(execution.as_ref())
                    .relocate_keyed_projection(operation_id, facts, expected)
                    .await
            }
        }
    }
    async fn delete_keyed_projection(
        &self,
        operation_id: Uuid,
        expected: crate::state_store_repository::keyed::LoadedKeyedMvProjection,
    ) -> Result<bool, MvRepositoryError> {
        match &self.execution {
            ReadinessExecution::Legacy => {
                self.repository
                    .delete_keyed_projection(operation_id, expected)
                    .await
            }
            ReadinessExecution::Original(execution) => {
                self.repository
                    .in_requests(execution.as_ref())
                    .delete_keyed_projection(operation_id, expected)
                    .await
            }
        }
    }
    #[cfg(any(test, novarocks_dev_controls))]
    async fn wipe_accelerator(&self, operation_id: Uuid) -> Result<(), MvRepositoryError> {
        match &self.execution {
            ReadinessExecution::Legacy => self.repository.wipe_accelerator(operation_id).await,
            ReadinessExecution::Original(execution) => {
                self.repository
                    .in_requests(execution.as_ref())
                    .wipe_accelerator(operation_id)
                    .await
            }
        }
    }
}

#[cfg(test)]
mod keyed_original_failure_tests {
    use super::*;
    use novarocks_connector_api::connector::KeyedDocumentReadError;
    use novarocks_connector_types::ConnectorError;
    use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause, domain};

    #[test]
    fn document_projection_keeps_connector_origin_for_both_actual_envelopes() {
        let error = ConnectorError::compile_interruption(
            novarocks_scalar_types::CompileControlError::Cancelled,
        );
        let cause = std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<SharedFailureCause>())
            .unwrap()
            .clone();
        for envelope in [
            MvDocumentError::Connector(error.clone()),
            MvDocumentError::KeyedStorage(KeyedDocumentReadError::Invalid(error)),
        ] {
            let projected = MvProjectionError::from(envelope);
            assert_eq!(projected.kind(), MvProjectionErrorKind::Cancelled);
            assert_eq!(projected.original_failure(), Some(&cause));
            assert_eq!(
                projected.original_failure().unwrap().failure_fact(),
                cause.failure_fact()
            );
            assert_eq!(
                std::error::Error::source(&projected)
                    .and_then(|source| source.downcast_ref::<SharedFailureCause>()),
                Some(&cause)
            );
        }
    }

    #[test]
    fn document_projection_keeps_the_actual_legacy_codec_source() {
        let legacy = KeyedDocumentReadError::LegacyFormat {
            key: "original-legacy-key".into(),
        };
        let projected = MvProjectionError::from(MvDocumentError::KeyedStorage(legacy.clone()));
        assert_eq!(projected.kind(), MvProjectionErrorKind::Unsupported);
        let cause = projected.original_failure().unwrap();
        assert_eq!(
            cause.downcast_ref::<KeyedDocumentReadError>(),
            Some(&legacy)
        );
        assert_eq!(cause.failure_fact(), legacy.failure_fact());
        assert_eq!(cause.failure_fact().class(), FailureClass::Unsupported);
        assert_eq!(
            cause.failure_fact().reason().domain(),
            domain::METADATA.get()
        );
        assert_eq!(cause.failure_fact().reason().code(), 916);
        assert_eq!(
            std::error::Error::source(&projected)
                .and_then(|source| source.downcast_ref::<SharedFailureCause>()),
            Some(cause)
        );
        assert_eq!(
            projected.to_string(),
            MvDocumentError::KeyedStorage(legacy).to_string()
        );
    }
}
