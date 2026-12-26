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

//! Statement-local snapshot custody. Borrowed waits only drive its original
//! finite I/O operation; they never own an SDK future or inventory cursor.
mod orphan_storage;
mod show;
pub(crate) use show::{PreparedShowQuery, ShowInput};

use super::*;
use crate::catalog_application::query_catalog::relation::{
    NamedViewStorage, observe_public_view, observe_public_view_storage,
};
use crate::mv::domain::iceberg_guard::inventory::PublicMvViewCursor;
use novarocks_connector_types::{ConnectorCurrentView, ConnectorObjectKind, ConnectorViewIdentity};

use crate::mv::domain::{
    freshness::{
        CurrentSourceCapture, CurrentSourceObservationError, observe_current_source_with_pin,
        observe_current_sources,
    },
    lake_rebuild::current_from_storage_documents,
    staged_create::{CurrentBindingMetadataCpu, CurrentMetadataCapture},
};
use crate::system_tables::{
    CoordinatorSystemTableProvider, ListingAccess, MaterializedViewFacts,
    MaterializedViewInventory, MaterializedViewStateFacts, MetadataNames, MvStorageOrphanFacts,
    MvStorageOrphanInventory, PinnedCatalogListing, RowStage, StatementSystemTableSource,
};
use crate::wake::NotifyWake;
use novarocks_connector_api::connector::{
    ConnectorMetadataCpuPort, ConnectorOperationControl, DiscoveredColumn, DiscoveredRelation,
    DiscoveryProjection, DiscoveryRelationKind,
};
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorTableIdentity, ConnectorTableObjectId,
};
use novarocks_mv::{
    freshness::{MvReadFreshness, MvSourceObservation, MvSourceState},
    persistence::{
        codec::{BindingDependency, BindingDocument, BindingOccurrence},
        exact_revision::restore_persisted_object,
    },
};
use novarocks_query::{
    api::StatementBackendHealthFailure,
    preparation::SystemTableSnapshotFactPort,
    system_tables::{
        SystemTableError, SystemTableProvider, SystemTableRequest, SystemTableSnapshot,
    },
};
use novarocks_sql::compiler::{SqlCompileError, SystemTableSnapshotFact, SystemTableSnapshotNeed};
use novarocks_sql::system_table::{SystemTableKeyConstraint, SystemTableKeyValues};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll},
};

#[derive(Clone, Copy)]
enum InventoryKind {
    Public {
        freshness: bool,
        definition: bool,
        states: bool,
    },
    OrphanStorage,
}

enum InventoryRow {
    Public(Box<MaterializedViewFacts>),
    OrphanStorage(MvStorageOrphanFacts),
}
#[async_trait]
trait OwnedMvInventory: Send {
    async fn next(&mut self) -> Result<Option<InventoryRow>, SystemTableError>;
}
type Operation = Pin<Box<dyn Future<Output = Response> + Send>>;
enum Response {
    Names(Result<Vec<String>, SystemTableError>),
    MetadataNames(Result<MetadataNames, SystemTableError>),
    Discovery(Result<Option<Box<DiscoveredRelation>>, SystemTableError>),
    PublicView(Result<Option<Box<ConnectorCurrentView>>, SystemTableError>),
    Exists(Result<bool, SystemTableError>),
    // Keep the loaded row and the original cursor in the same response.
    Next(
        Box<dyn OwnedMvInventory>,
        Result<Option<InventoryRow>, SystemTableError>,
    ),
    Current(Result<Vec<MvSourceObservation>, SystemTableError>),
}
#[derive(Default)]
struct IoState {
    future: Option<Operation>,
    response: Option<Response>,
    inventory: Option<Box<dyn OwnedMvInventory>>,
    in_foreign: bool,
    exited: bool,
    closing: bool,
    joined: bool,
    pins: BTreeMap<String, Arc<PinnedCatalogListing>>,
    ports: BTreeMap<String, Arc<dyn ConnectorMetadataCpuPort>>,
    health: Option<StatementBackendHealthFailure>,
}
#[derive(Debug)]
struct IoExitUnproven;
impl std::fmt::Display for IoExitUnproven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("system table original I/O exit is unproven")
    }
}
impl std::error::Error for IoExitUnproven {}
#[derive(Debug)]
struct HealthCause(StatementBackendHealthFailure);
impl std::fmt::Display for HealthCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0.detail())
    }
}
impl novarocks_failure_types::FailureProjection for HealthCause {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureProjection::failure_fact(
            &novarocks_query::execution_error::QueryFailureReason::ExecutorSourceContract,
        )
    }
}
impl std::error::Error for HealthCause {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.cause())
    }
}
fn health_error(health: StatementBackendHealthFailure) -> SystemTableError {
    ConnectorError::from_domain_static(
        ConnectorErrorKind::Internal,
        novarocks_failure_types::SharedFailureCause::new(HealthCause(health)),
        "system table original exit is unproven",
    )
    .into()
}
fn work_error(error: novarocks_workload_control::WorkError) -> SystemTableError {
    crate::system_tables::control_error(novarocks_scalar_types::CompileControlError::Source(
        novarocks_failure_types::SharedFailureCause::new(error),
    ))
}
fn sql_error(error: SystemTableError) -> SqlCompileError {
    match error {
        SystemTableError::Access(error) => {
            SqlCompileError::access(error, novarocks_sql_parser::SYNTHETIC)
        }
        SystemTableError::Connector(error) => {
            use std::error::Error;
            if let Some(cause) = error
                .source()
                .and_then(|e| e.downcast_ref::<novarocks_failure_types::SharedFailureCause>())
            {
                if let Some(control) =
                    cause.downcast_ref::<novarocks_scalar_types::CompileControlError>()
                {
                    SqlCompileError::from(control.clone())
                } else {
                    SqlCompileError::CompilationSource(cause.clone())
                }
            } else {
                SqlCompileError::CompilationSource(
                    novarocks_failure_types::SharedFailureCause::new(error),
                )
            }
        }
        SystemTableError::InvalidRequest(message) | SystemTableError::Internal(message) => {
            SqlCompileError::Compilation(message)
        }
    }
}
/// The receiving header is data owned by CoordinatorCompletionCustody. It has no
/// runtime, task identity, alternate resource window or background driver.
pub(super) struct CoordinatorSystemTableFacts {
    owners: CompletionFactOwners,
    scope: StatementFactScope,
    local_views: novarocks_query::view::LocalViewSnapshot,
    notify: Arc<tokio::sync::Notify>,
    // Strong custody of the original admitted I/O owner; context itself is weak.
    _io: Option<Arc<dyn novarocks_connector_api::connector::ConnectorIoAdmissionPort>>,
    io: Mutex<IoState>,
    capture: Arc<CurrentMetadataCapture>,
    self_ref: std::sync::Weak<CoordinatorSystemTableFacts>,
    show: Mutex<Option<show::ShowFacts>>,
    resolving: tokio::sync::Mutex<()>,
    unproven: StatementBackendHealthFailure,
}
struct OperationLoan<'a> {
    original: &'a CoordinatorSystemTableFacts,
    future: Option<Operation>,
}
impl Drop for OperationLoan<'_> {
    fn drop(&mut self) {
        if let Some(future) = self.future.take() {
            let mut state = self.original.io.lock().unwrap_or_else(|p| p.into_inner());
            assert!(state.future.is_none(), "one original system I/O future");
            state.future = Some(future);
        }
    }
}
impl CoordinatorSystemTableFacts {
    async fn open_mv_inventory(
        &self,
        kind: InventoryKind,
        keys: &SystemTableKeyConstraint,
    ) -> Result<InventoryBorrow, SystemTableError> {
        let source = self.self_ref.clone();
        let mut catalog_names = self.catalog_names()?;
        if matches!(kind, InventoryKind::Public { .. }) {
            let access = self.access()?;
            let visible = ListingAccess::new(&access, &self.scope.connector_context)
                .catalogs(catalog_names.iter().cloned().collect())
                .await?;
            catalog_names.retain_visible(&visible);
        }
        let inventory = Box::new(LakeMvInventory {
            source,
            keys: keys.clone(),
            catalogs: catalog_names,
            catalog_index: 0,
            scopes: None,
            kind,
        });
        // The exhausted previous cursor is retired outside the original mutex.
        let retired = self
            .io
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .inventory
            .replace(inventory);
        drop(retired);
        Ok(InventoryBorrow {
            source: self
                .self_ref
                .upgrade()
                .expect("same original snapshot source"),
        })
    }
    pub(super) fn new(
        owners: CompletionFactOwners,
        scope: StatementFactScope,
    ) -> Result<Arc<Self>, SqlCompileError> {
        let local_views = scope
            .bindings
            .capture_local_views(|| owners.view_service.catalog_snapshot())?;
        let io = scope
            .connector_context
            .io_admission()
            .and_then(|p| p.upgrade());
        Ok(Arc::new_cyclic(|this| Self {
            owners,
            scope,
            local_views,
            notify: Arc::new(tokio::sync::Notify::new()),
            _io: io,
            io: Mutex::new(IoState::default()),
            capture: crate::mv::domain::staged_create::new_current_metadata_capture(),
            self_ref: this.clone(),
            show: Mutex::new(None),
            resolving: tokio::sync::Mutex::const_new(()),
            unproven: StatementBackendHealthFailure::actual_exit_unproven(
                "system table original I/O exit is unproven",
                Arc::new(IoExitUnproven),
            ),
        }))
    }
    fn planning(&self) -> Result<&StatementPlanningInputs, SystemTableError> {
        self.scope.planning.as_ref().ok_or_else(|| {
            SystemTableError::InvalidRequest(
                "system snapshot has no original planning source".into(),
            )
        })
    }
    fn cpu(&self) -> Result<&Arc<CoordinatorPlanningCpuSource>, SystemTableError> {
        self.planning()?.cpu.as_ref().ok_or_else(|| {
            SystemTableError::Internal(
                "system snapshot original CPU source is not installed".into(),
            )
        })
    }
    /// INSERT and CTAS can first pin an external catalog while materializing
    /// a system table. This is their final observation before writer lowering.
    pub(super) async fn resolve_write_snapshots(
        &self,
        needs: &[SystemTableSnapshotNeed],
    ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError> {
        let snapshots = self.resolve_system_tables(needs).await;
        self.scope.bindings.seal_catalog_observations().await;
        snapshots
    }
    fn catalog_application(
        &self,
    ) -> Result<&dyn novarocks_catalog::CatalogApplicationPort, SystemTableError> {
        self.owners
            .catalog_application
            .as_deref()
            .ok_or_else(|| SystemTableError::Internal("catalog application is unavailable".into()))
    }

    fn pin(&self, catalog: &str) -> Result<Arc<PinnedCatalogListing>, SystemTableError> {
        {
            let state = self.io.lock().unwrap_or_else(|p| p.into_inner());
            if state.closing {
                return Err(SystemTableError::InvalidRequest(
                    "system snapshot is closing".into(),
                ));
            }
            if let Some(pin) = state.pins.get(catalog) {
                return Ok(Arc::clone(pin));
            }
        }
        self.scope
            .bindings
            .require_catalog_observation_allowed()
            .map_err(SystemTableError::Internal)?;
        if self._io.is_none() {
            return Err(work_error(novarocks_workload_control::WorkError::NotReady));
        }
        let pin = crate::connector::metadata_binding_typed(
            self.owners.connector_control.as_ref(),
            catalog,
        )?;
        // A named system relation was admitted during SQL binding. Independent
        // inventory enumeration does not establish a statement catalog binding.
        let name = &pin.binding().descriptor().catalog_name;
        if self.scope.bindings.bound_catalog(name).is_some() {
            let current = self
                .catalog_application()?
                .admit_catalog_configuration(name)
                .require_ready(name)
                .map_err(|error| SystemTableError::Internal(error.to_string()))?;
            if pin.control_runtime_id() != current.control_runtime_id {
                return Err(SystemTableError::Internal(
                    "catalog generation changed while acquiring its planning pin".into(),
                ));
            }
            self.scope
                .bindings
                .bind_catalog(&current.runtime)
                .map_err(|error| SystemTableError::Internal(error.into()))?;
        }
        let pin = Arc::new(PinnedCatalogListing::new(
            pin,
            self.scope.connector_context.clone(),
        )?);
        let mut state = self.io.lock().unwrap_or_else(|p| p.into_inner());
        if state.closing {
            return Err(SystemTableError::InvalidRequest(
                "system snapshot is closing".into(),
            ));
        }
        Ok(Arc::clone(
            state.pins.entry(catalog.to_owned()).or_insert(pin),
        ))
    }
    fn factory(&self) -> Result<CurrentBindingMetadataCpu, SystemTableError> {
        let planning = self.planning()?;
        Ok(CurrentBindingMetadataCpu::business(
            self.owners
                .blocking
                .connector_creator_cpu()
                .map_err(work_error)?,
            self.scope.capacity.scope().clone(),
            self.scope.capacity.try_window_alias().map_err(work_error)?,
            planning.cancellation.clone(),
            self.owners.blocking.runtime().clone(),
            Arc::new(NotifyWake::new(Arc::clone(&self.notify))),
        ))
    }
    fn metadata_cpu(
        &self,
        catalog: &str,
        pin: &PinnedCatalogListing,
    ) -> Result<Arc<dyn ConnectorMetadataCpuPort>, SystemTableError> {
        {
            let state = self.io.lock().unwrap_or_else(|p| p.into_inner());
            if state.closing {
                return Err(SystemTableError::InvalidRequest(
                    "system snapshot is closing".into(),
                ));
            }
            if let Some(port) = state.ports.get(catalog) {
                return Ok(Arc::clone(port));
            }
        }
        let port = self.factory()?.port_for(pin.pin()).map_err(work_error)?;
        let mut state = self.io.lock().unwrap_or_else(|p| p.into_inner());
        if state.closing {
            return Err(SystemTableError::InvalidRequest(
                "system snapshot is closing".into(),
            ));
        }
        Ok(Arc::clone(
            state.ports.entry(catalog.to_owned()).or_insert(port),
        ))
    }

    fn install(&self, future: Operation) -> Result<(), SystemTableError> {
        let mut state = self.io.lock().unwrap_or_else(|p| p.into_inner());
        if state.closing || state.in_foreign || state.future.is_some() || state.response.is_some() {
            return Err(SystemTableError::Internal(
                "system snapshot original I/O receiving is occupied".into(),
            ));
        }
        state.future = Some(future);
        state.exited = false;
        Ok(())
    }
    fn poll_progress(&self, cx: &mut Context<'_>) -> Poll<()> {
        let future = {
            let mut state = self.io.lock().unwrap_or_else(|p| p.into_inner());
            if state.in_foreign {
                return Poll::Pending;
            }
            let Some(future) = state.future.take() else {
                return Poll::Ready(());
            };
            state.in_foreign = true;
            future
        };
        let mut loan = OperationLoan {
            original: self,
            future: Some(future),
        };
        match loan.future.as_mut().unwrap().as_mut().poll(cx) {
            Poll::Pending => {
                let mut state = self.io.lock().unwrap_or_else(|p| p.into_inner());
                state.future = loan.future.take();
                state.in_foreign = false;
                Poll::Pending
            }
            Poll::Ready(response) => {
                self.io.lock().unwrap_or_else(|p| p.into_inner()).response = Some(response);
                // Stabilize the result before the actual foreign future destructor.
                drop(loan.future.take());
                let mut state = self.io.lock().unwrap_or_else(|p| p.into_inner());
                state.exited = true;
                state.in_foreign = false;
                Poll::Ready(())
            }
        }
    }
    async fn wait_progress(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            tokio::select! {
                () = std::future::poll_fn(|cx| self.poll_progress(cx)) => return,
                () = &mut notified => {}
            }
        }
    }
    async fn receive(&self) -> Response {
        self.wait_progress().await;
        let mut state = self.io.lock().unwrap_or_else(|p| p.into_inner());
        assert!(
            state.exited && !state.in_foreign,
            "actual system I/O exit before handoff"
        );
        state
            .response
            .take()
            .expect("same original system I/O response")
    }
    pub(super) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        let (foreign, retained, ports) = {
            let state = self.io.lock().unwrap_or_else(|p| p.into_inner());
            (
                state.in_foreign,
                state.health.clone(),
                state.ports.values().cloned().collect::<Vec<_>>(),
            )
        };
        retained
            .or_else(|| foreign.then(|| self.unproven.clone()))
            .or_else(|| self.capture.local_health_failure())
            .or_else(|| {
                ports.iter().find_map(|p| p.local_failure()).map(|cause| {
                    StatementBackendHealthFailure::actual_exit_unproven(
                        "system metadata CPU exit is unproven",
                        cause,
                    )
                })
            })
    }
    pub(super) async fn close(&self) -> Result<(), StatementBackendHealthFailure> {
        self.io.lock().unwrap_or_else(|p| p.into_inner()).closing = true;
        self.wait_progress().await;
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            tokio::select! {
                () = std::future::poll_fn(|cx| self.capture.poll_closed(cx)) => break,
                () = &mut notified => {}
            }
        }
        let ports = self
            .io
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .ports
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for port in ports {
            if let Err(error) = std::future::poll_fn(|cx| port.poll_closed(cx)).await {
                let mut state = self.io.lock().unwrap_or_else(|p| p.into_inner());
                state.health.get_or_insert_with(|| {
                    StatementBackendHealthFailure::actual_exit_unproven(
                        "system metadata CPU close failed",
                        Arc::new(error),
                    )
                });
            }
        }
        if let Some(health) = self.local_health_failure() {
            return Err(health);
        }
        let retired = {
            let mut state = self.io.lock().unwrap_or_else(|p| p.into_inner());
            if state.joined {
                return Ok(());
            }
            state.in_foreign = true;
            (
                state.response.take(),
                state.inventory.take(),
                std::mem::take(&mut state.ports),
                std::mem::take(&mut state.pins),
            )
        };
        let show = self.show.lock().unwrap_or_else(|p| p.into_inner()).take();
        drop((retired, show));
        let mut state = self.io.lock().unwrap_or_else(|p| p.into_inner());
        state.in_foreign = false;
        state.joined = true;
        Ok(())
    }
    async fn next_inventory(&self) -> Result<Option<InventoryRow>, SystemTableError> {
        let inventory = self
            .io
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .inventory
            .take()
            .ok_or_else(|| {
                SystemTableError::Internal("original MV inventory cursor is absent".into())
            })?;
        self.install(Box::pin(async move {
            let mut inventory = inventory;
            let result = inventory.next().await;
            Response::Next(inventory, result)
        }))?;
        let Response::Next(inventory, result) = self.receive().await else {
            panic!("original MV inventory response");
        };
        self.io.lock().unwrap_or_else(|p| p.into_inner()).inventory = Some(inventory);
        result
    }
}
struct InventoryBorrow {
    source: Arc<CoordinatorSystemTableFacts>,
}
#[async_trait]
impl MaterializedViewInventory for InventoryBorrow {
    async fn next(&mut self) -> Result<Option<MaterializedViewFacts>, SystemTableError> {
        match self.source.next_inventory().await? {
            Some(InventoryRow::Public(row)) => Ok(Some(*row)),
            Some(InventoryRow::OrphanStorage(_)) => Err(invalid_inventory_row()),
            None => Ok(None),
        }
    }
}

#[async_trait]
impl MvStorageOrphanInventory for InventoryBorrow {
    async fn next(&mut self) -> Result<Option<MvStorageOrphanFacts>, SystemTableError> {
        match self.source.next_inventory().await? {
            Some(InventoryRow::OrphanStorage(row)) => Ok(Some(row)),
            Some(InventoryRow::Public(_)) => Err(invalid_inventory_row()),
            None => Ok(None),
        }
    }
}

fn invalid_inventory_row() -> SystemTableError {
    SystemTableError::Internal("original MV inventory returned another row type".into())
}

/// One namespace of public names at a time under the original catalog pin.
struct LakeMvInventory {
    source: std::sync::Weak<CoordinatorSystemTableFacts>,
    keys: SystemTableKeyConstraint,
    catalogs: MetadataNames,
    catalog_index: usize,
    scopes: Option<LakeCatalogScope>,
    kind: InventoryKind,
}

struct LakeCatalogScope {
    pin: Arc<PinnedCatalogListing>,
    schemas: MetadataNames,
    schema_index: usize,
    views: Option<PublicMvViewCursor>,
    visible: std::vec::IntoIter<ConnectorViewIdentity>,
    exact_loaded: bool,
    orphans: Option<orphan_storage::NamespaceCandidates>,
}

fn system_mv_document_error(
    error: novarocks_mv::persistence::documents::MvDocumentError,
) -> SystemTableError {
    use novarocks_connector_api::connector::KeyedDocumentReadError;
    use novarocks_mv::persistence::documents::MvDocumentError;

    match error {
        MvDocumentError::Connector(error)
        | MvDocumentError::KeyedStorage(KeyedDocumentReadError::Invalid(error)) => error.into(),
        error => ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string()).into(),
    }
}

fn lake_inventory_closed() -> SystemTableError {
    SystemTableError::Internal("original system MV inventory is closed".into())
}

fn unavailable_view_inventory_item(kind: ConnectorErrorKind) -> bool {
    matches!(
        kind,
        ConnectorErrorKind::CorruptData
            | ConnectorErrorKind::NotFound
            | ConnectorErrorKind::Unsupported
            | ConnectorErrorKind::PermissionDenied
            | ConnectorErrorKind::Unavailable
    )
}

// Check only public names before loading definitions, storage or state. The
// orphan inventory instead requires the unfiltered reference graph.
async fn retain_visible_views(
    listing: &ListingAccess<'_>,
    catalog: &str,
    schema: &str,
    views: &mut Vec<ConnectorViewIdentity>,
) -> Result<(), SystemTableError> {
    views.retain(|view| !novarocks_connector_api::connector::is_private_mv_table_name(&view.view));
    let visible = listing
        .tables(
            catalog,
            schema,
            views.iter().map(|view| view.view.to_string()).collect(),
        )
        .await?;
    views.retain(|view| visible.contains(view.view.as_ref()));
    Ok(())
}

#[async_trait]
impl OwnedMvInventory for LakeMvInventory {
    async fn next(&mut self) -> Result<Option<InventoryRow>, SystemTableError> {
        let source = self.source.upgrade().ok_or_else(lake_inventory_closed)?;
        let context = &source.scope.connector_context;
        let access = source.access()?;
        let listing = ListingAccess::new(&access, context);
        let window = source
            .scope
            .capacity
            .try_window_alias()
            .map_err(work_error)?;
        loop {
            context.original_operation_control().check_active()?;
            let Some(scope) = self.scopes.as_mut() else {
                let Some(catalog) = self.catalogs.get(self.catalog_index) else {
                    return Ok(None);
                };
                self.catalog_index += 1;
                if !self.keys.allows(0, catalog)
                    || matches!(
                        catalog.as_str(),
                        novarocks_catalog_types::naming::DEFAULT_CATALOG
                            | novarocks_catalog_types::naming::SYSTEM_CATALOG
                    )
                {
                    continue;
                }
                let pin = source.pin(catalog)?;
                if pin.pin().binding().descriptor().connector_name.as_str() != "iceberg" {
                    continue;
                }
                let mut schemas =
                    if let Some(SystemTableKeyValues::Values(values)) = self.keys.values_for(1) {
                        MetadataNames::copy(&window, context, || values.iter().map(|s| s.as_str()))?
                    } else {
                        pin.schema_names(&window).await?
                    };
                if matches!(self.kind, InventoryKind::Public { .. }) {
                    let visible = listing
                        .schemas(catalog, schemas.iter().cloned().collect())
                        .await?;
                    schemas.retain_visible(&visible);
                }
                self.scopes = Some(LakeCatalogScope {
                    pin,
                    schemas,
                    schema_index: 0,
                    views: None,
                    visible: Vec::new().into_iter(),
                    exact_loaded: false,
                    orphans: None,
                });
                continue;
            };
            let Some(schema) = scope.schemas.get(scope.schema_index) else {
                self.scopes = None;
                continue;
            };
            let catalog = scope.pin.pin().binding().descriptor().catalog_name.clone();
            let typed_context = crate::connector::context_for_planning_pin_typed(
                scope.pin.pin(),
                context
                    .clone()
                    .with_metadata_cpu(source.metadata_cpu(catalog.as_str(), &scope.pin)?),
            )?;
            let InventoryKind::Public {
                freshness,
                definition,
                states,
            } = self.kind
            else {
                if scope.orphans.is_none() {
                    scope.orphans = Some(
                        orphan_storage::namespace_candidates(
                            &listing,
                            &scope.pin,
                            schema,
                            &typed_context,
                            &window,
                        )
                        .await?,
                    );
                }
                if let Some(row) = scope
                    .orphans
                    .as_mut()
                    .and_then(|candidates| candidates.next())
                {
                    return Ok(Some(InventoryRow::OrphanStorage(row)));
                }
                scope.orphans = None;
                scope.schema_index += 1;
                continue;
            };
            let Some(identity) = scope.visible.next() else {
                let page =
                    if let Some(SystemTableKeyValues::Values(names)) = self.keys.values_for(2) {
                        if scope.exact_loaded {
                            None
                        } else {
                            scope.exact_loaded = true;
                            Some(
                                names
                                    .iter()
                                    .map(|name| ConnectorViewIdentity {
                                        catalog_name: catalog.clone(),
                                        namespace: schema.as_str().into(),
                                        view: name.as_str().into(),
                                    })
                                    .collect(),
                            )
                        }
                    } else {
                        match scope
                            .views
                            .get_or_insert_with(|| {
                                PublicMvViewCursor::new(
                                    schema,
                                    novarocks_connector_api::connector::ConnectorListingMode::Page(
                                        None,
                                    ),
                                )
                            })
                            .next_page(scope.pin.pin(), &typed_context)
                            .await
                        {
                            Ok(page) => page,
                            Err(error)
                                if matches!(
                                    error.kind(),
                                    ConnectorErrorKind::Unsupported | ConnectorErrorKind::NotFound
                                ) =>
                            {
                                None
                            }
                            Err(error) => return Err(error.into()),
                        }
                    };
                if let Some(mut page) = page {
                    retain_visible_views(&listing, catalog.as_str(), schema, &mut page).await?;
                    scope.visible = page.into_iter();
                } else {
                    scope.views = None;
                    scope.exact_loaded = false;
                    scope.schema_index += 1;
                }
                continue;
            };
            let observed =
                observe_public_view(scope.pin.pin(), identity, typed_context, None).await;
            let public = match observed {
                Ok(Some(public)) => public,
                Ok(None) => continue,
                Err(error) if unavailable_view_inventory_item(error.kind()) => {
                    tracing::debug!(%error, "Public view classification is unavailable during MV inventory");
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            if let Some(facts) = source
                .project_mv_public_view(&scope.pin, public, freshness, definition, states)
                .await?
            {
                return Ok(Some(InventoryRow::Public(Box::new(facts))));
            }
        }
    }
}

type UpstreamViewStorage = BTreeMap<[u8; 16], BTreeMap<String, ConnectorTableObjectId>>;

// Source occurrences locate physical scans. The nested-view dependencies
// identify which public objects are eligible for the inventory projection.
fn upstream_view_storage(
    binding: &BindingDocument,
) -> Result<BTreeMap<(String, String), UpstreamViewStorage>, SystemTableError> {
    let mut occurrences = BTreeMap::<_, Vec<_>>::new();
    for occurrence in &binding.occurrences {
        occurrences
            .entry(&occurrence.object_id)
            .or_default()
            .push(occurrence);
    }
    let mut namespaces: BTreeMap<_, UpstreamViewStorage> = BTreeMap::new();
    for dependency in &binding.dependencies {
        let BindingDependency::NestedMvView {
            view_uuid,
            object_id,
            ..
        } = dependency
        else {
            continue;
        };
        let Some(sources) = occurrences.get(object_id) else {
            continue;
        };
        let object = restore_persisted_object(object_id)
            .map_err(|error| SystemTableError::Internal(error.to_string()))?;
        for occurrence in sources {
            namespaces
                .entry((
                    occurrence.catalog_at_binding.clone(),
                    occurrence.namespace_at_binding.clone(),
                ))
                .or_default()
                .entry(*view_uuid)
                .or_default()
                .insert(occurrence.relation_at_binding.clone(), object.clone());
        }
    }
    Ok(namespaces)
}

impl CoordinatorSystemTableFacts {
    async fn upstream_names_in_namespace(
        &self,
        catalog: &str,
        schema: &str,
        mut expected: UpstreamViewStorage,
        names: &mut BTreeSet<String>,
    ) -> Result<(), SystemTableError> {
        let pin = self.pin(catalog)?;
        let context = crate::connector::context_for_planning_pin_typed(
            pin.pin(),
            self.scope
                .connector_context
                .clone()
                .with_metadata_cpu(self.metadata_cpu(catalog, &pin)?),
        )?;
        let mut views = PublicMvViewCursor::new(
            schema,
            novarocks_connector_api::connector::ConnectorListingMode::Page(None),
        );
        while !expected.is_empty() {
            let identity = match views.next(pin.pin(), &context).await {
                Ok(Some(identity)) => identity,
                Ok(None) => return Ok(()),
                Err(error)
                    if matches!(
                        error.kind(),
                        ConnectorErrorKind::Unsupported | ConnectorErrorKind::NotFound
                    ) =>
                {
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
            };
            let public = match observe_public_view(pin.pin(), identity, context.clone(), None).await
            {
                Ok(Some(public)) => public,
                Ok(None) => continue,
                Err(error) if unavailable_view_inventory_item(error.kind()) => continue,
                Err(error) => return Err(error.into()),
            };
            let ConnectorObjectKind::MaterializedView { storage_table } = &public.kind else {
                continue;
            };
            let Some(object) = expected
                .get(&public.version.uuid)
                .and_then(|objects| objects.get(storage_table.name.as_ref()))
            else {
                continue;
            };
            if public.metadata.is_err()
                || storage_table.catalog.is_some()
                || !matches!(storage_table.namespace.as_ref(), [name] if name.as_ref() == schema)
            {
                continue;
            }
            match observe_public_view_storage(pin.pin(), &public, context.clone(), None).await {
                Ok(NamedViewStorage::Managed { documents, .. })
                    if &documents.object_id == object =>
                {
                    names.insert(format!("{catalog}.{schema}.{}", public.identity.view));
                    expected.remove(&public.version.uuid);
                }
                Ok(_) => {}
                Err(error) => {
                    let error = system_mv_document_error(error);
                    if !matches!(&error, SystemTableError::Connector(error) if unavailable_view_inventory_item(error.kind()))
                    {
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
    }
}

impl CoordinatorSystemTableFacts {
    async fn qualified_mv_freshness(
        &self,
        current: &novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    ) -> Result<&'static str, SystemTableError> {
        let public = &current.public_view;
        let Some(publication) = current.servable_publication() else {
            return Ok("STALE");
        };
        if publication
            .refresh_state
            .as_ref()
            .is_none_or(|state| state.view_version_id != public.version.version_id)
        {
            return Ok("STALE");
        }
        if self.owners.view_read_functions.is_none() {
            return Ok("UNKNOWN");
        }
        let catalog = CoordinatorCatalogFacts::new(self.owners.clone(), self.scope.clone());
        let qualified = catalog
            .qualify_inventory_storage(public)
            .await
            .map_err(|error| {
                use novarocks_scalar_types::CompileControlError as Control;
                match error {
                    SqlCompileError::Cancelled => {
                        crate::system_tables::control_error(Control::Cancelled)
                    }
                    SqlCompileError::DeadlineExceeded => {
                        crate::system_tables::control_error(Control::DeadlineExceeded)
                    }
                    SqlCompileError::ResourceExhausted => {
                        crate::system_tables::control_error(Control::ResourceExhausted)
                    }
                    error => match error.source_failure() {
                        Some(cause) => ConnectorError::from_domain(
                            ConnectorErrorKind::Unavailable,
                            cause.clone(),
                        )
                        .into(),
                        None => SystemTableError::Internal(error.to_string()),
                    },
                }
            })?;
        self.scope.connector_context.check_active()?;
        if qualified.is_some_and(|qualified| {
            qualified.freshness == MvReadFreshness::Exact
                && &qualified.current.public_view == public
                && qualified.current.view.object_id == current.view.object_id
                && qualified.current.publication_revision == current.publication_revision
                && qualified.current.publication_snapshot == current.publication_snapshot
                && qualified.current.scan_snapshot == current.scan_snapshot
        }) {
            return Ok("FRESH");
        }

        // A changed endpoint without a replace-only proof is stale for
        // serving. A match without current field-use and row-visibility proof
        // leaves freshness unknown.
        let mut pins = BTreeMap::new();
        for occurrence in &current.versions.binding_document.occurrences {
            let catalog = &occurrence.catalog_at_binding;
            if !pins.contains_key(catalog) {
                pins.insert(catalog.clone(), self.pin(catalog)?);
            }
        }
        let source = CurrentSources {
            pins,
            factory: self.factory()?,
            capture: Arc::clone(&self.capture),
            observer: Arc::clone(&self.owners.mv_storage_observation),
        };
        let occurrences = &current.versions.binding_document.occurrences;
        let observed = match observe_current_sources(
            &source,
            occurrences,
            &self.scope.connector_context,
        )
        .await
        {
            Ok(observed) => observed,
            Err(error) => {
                let error = error.into_connector();
                if matches!(
                    error.kind(),
                    ConnectorErrorKind::Cancelled
                        | ConnectorErrorKind::DeadlineExceeded
                        | ConnectorErrorKind::ResourceExhausted
                ) {
                    return Err(error.into());
                }
                tracing::debug!(%error, "Current MV source evidence is unavailable during freshness inventory");
                return Ok("UNKNOWN");
            }
        };
        use novarocks_mv::freshness::{MvPublicationFreshness, mv_publication_freshness};
        match mv_publication_freshness(Some(&publication.inputs), occurrences, &observed) {
            Ok(MvPublicationFreshness::Stale) => Ok("STALE"),
            Ok(MvPublicationFreshness::Fresh) => Ok("UNKNOWN"),
            Err(error) => Err(SystemTableError::Internal(error.to_string())),
        }
    }

    async fn project_mv_public_view(
        &self,
        pin: &PinnedCatalogListing,
        public: ConnectorCurrentView,
        freshness: bool,
        definition: bool,
        states: bool,
    ) -> Result<Option<MaterializedViewFacts>, SystemTableError> {
        use novarocks_mv::{
            management::MvListedManageability,
            persistence::keyed_documents::MvKeyedDocumentProjection,
        };
        let ConnectorObjectKind::MaterializedView { storage_table } = &public.kind else {
            return Ok(None);
        };
        let mut row = MaterializedViewFacts {
            catalog: public.identity.catalog_name.as_str().to_owned(),
            schema: public.identity.namespace.to_string(),
            name: public.identity.view.to_string(),
            storage_catalog: storage_table
                .catalog
                .as_deref()
                .or(Some(public.identity.catalog_name.as_str()))
                .map(str::to_owned),
            storage_schema: match storage_table.namespace.as_ref() {
                [name] => Some(name.to_string()),
                _ => None,
            },
            storage_table: Some(storage_table.name.to_string()),
            target_uuid: None,
            definition: public
                .metadata
                .as_ref()
                .ok()
                .filter(|_| definition)
                .map(|v| v.definition.raw_sql.to_string()),
            comment: public
                .metadata
                .as_ref()
                .ok()
                .and_then(|v| v.comment.as_deref().map(str::to_owned)),
            unavailable: false,
            manageability: None,
            qualified_freshness: None,
            occurrences: Vec::new(),
            publication: None,
            state: None,
        };
        if let Err(error) = &public.metadata {
            row.unavailable = true;
            row.manageability = Some(MvListedManageability::Unavailable(error.to_string()));
        }
        if !(freshness || states) {
            return Ok(Some(row));
        }
        let context = crate::connector::context_for_planning_pin_typed(
            pin.pin(),
            self.scope
                .connector_context
                .clone()
                .with_metadata_cpu(self.metadata_cpu(&row.catalog, pin)?),
        )?;
        let (original, documents) =
            match observe_public_view_storage(pin.pin(), &public, context.clone(), None).await {
                Ok(NamedViewStorage::Managed {
                    original,
                    documents,
                }) => (original, documents),
                Ok(NamedViewStorage::Foreign(_)) => {
                    row.unavailable = true;
                    row.manageability.get_or_insert_with(|| {
                        MvListedManageability::ReadOnly("Foreign materialized view".into())
                    });
                    return Ok(Some(row));
                }
                Ok(NamedViewStorage::CannotResolve) => {
                    row.unavailable = true;
                    row.manageability = Some(MvListedManageability::Unavailable(
                        "Materialized view storage cannot be resolved".into(),
                    ));
                    return Ok(Some(row));
                }
                Ok(NamedViewStorage::OrdinaryView) => return Ok(None),
                Err(error) => {
                    let error = system_mv_document_error(error);
                    self.scope.connector_context.check_active()?;
                    row.unavailable = true;
                    row.manageability = Some(MvListedManageability::Unavailable(error.to_string()));
                    return Ok(Some(row));
                }
            };
        row.target_uuid = Some(
            std::str::from_utf8(documents.object_id.as_bytes())
                .map_err(|_| SystemTableError::Internal("invalid MV storage UUID".into()))?
                .to_owned(),
        );
        let current = match current_from_storage_documents(
            pin.pin(),
            &original,
            *documents,
            &public,
            context.clone(),
        ) {
            Ok(current) => current,
            Err(error) => {
                let error = system_mv_document_error(error);
                if matches!(&error, SystemTableError::Connector(cause) if matches!(cause.kind(),
                    ConnectorErrorKind::Cancelled | ConnectorErrorKind::DeadlineExceeded | ConnectorErrorKind::ResourceExhausted))
                {
                    return Err(error);
                }
                row.unavailable = true;
                row.manageability = Some(MvListedManageability::Unavailable(error.to_string()));
                return Ok(Some(row));
            }
        };
        if freshness {
            row.qualified_freshness = Some(self.qualified_mv_freshness(&current).await?);
        }
        if states {
            if row.manageability.is_none()
                && let Ok(definition) = &public.metadata
            {
                row.manageability = match validate_current_mv_storage_properties(
                    pin.pin().binding().metadata().as_ref(),
                    &original,
                    &definition.definition,
                    &context,
                ) {
                    Ok(()) => None,
                    Err(error)
                        if matches!(
                            error.kind(),
                            ConnectorErrorKind::Cancelled
                                | ConnectorErrorKind::DeadlineExceeded
                                | ConnectorErrorKind::ResourceExhausted
                        ) =>
                    {
                        return Err(error.into());
                    }
                    Err(error) if error.kind() == ConnectorErrorKind::InvalidRequest => {
                        Some(MvListedManageability::ReadOnly(error.to_string()))
                    }
                    Err(error) => Some(MvListedManageability::Unavailable(error.to_string())),
                };
            }
            row.state = Some(MaterializedViewStateFacts {
                projection: MvKeyedDocumentProjection::try_from_current(current)
                    .map_err(SystemTableError::Internal)?,
                manageability: row
                    .manageability
                    .take()
                    .unwrap_or(MvListedManageability::Manageable),
            });
        }
        Ok(Some(row))
    }
}

fn validate_current_mv_storage_properties(
    connector: &dyn novarocks_connector_api::connector::ConnectorMetadata,
    original: &novarocks_connector_api::connector::ConnectorTableMetadata,
    definition: &novarocks_connector_types::ConnectorViewDefinition,
    context: &ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    use novarocks_connector_types::ConnectorColumnDefinition;
    let mut columns = Vec::with_capacity(definition.columns.len());
    let mut types = Vec::with_capacity(definition.columns.len());
    let error = |message: String| ConnectorError::new(ConnectorErrorKind::Unsupported, message);
    for column in definition.columns.iter() {
        context.check_active()?;
        let sql = novarocks_sql::column_value_type::sql_type_from_value_type(&column.value_type)
            .map_err(|cause| error(cause.to_string()))?;
        let data_type =
            crate::catalog_application::statement::connector_data_type(&sql).map_err(error)?;
        columns.push(ConnectorColumnDefinition {
            name: column.name.clone(),
            data_type,
            nullable: column.value_type.nullable(),
            default: None,
        });
        types.push(column.value_type.value_type().clone());
    }
    connector.validate_mv_storage_properties(original, &columns, &types, context)
}

struct CurrentSources {
    pins: BTreeMap<String, Arc<PinnedCatalogListing>>,
    factory: CurrentBindingMetadataCpu,
    capture: Arc<CurrentMetadataCapture>,
    observer: Arc<dyn MvStorageObservationPort>,
}
#[async_trait]
impl CurrentSourceCapture for CurrentSources {
    async fn observe(
        &self,
        table: novarocks_connector_types::ConnectorTableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<MvSourceState, CurrentSourceObservationError> {
        let pin = self
            .pins
            .get(table.catalog_name.as_str())
            .expect("selected original source catalog");
        observe_current_source_with_pin(
            pin.pin(),
            self.observer.as_ref(),
            &self.factory,
            &self.capture,
            table,
            context,
        )
        .await
    }
}
#[async_trait]
impl StatementSystemTableSource for CoordinatorSystemTableFacts {
    fn access(&self) -> Result<novarocks_access_control::StatementAccess, SystemTableError> {
        statement_access(&self.owners, &self.scope)
            .map_err(|error| SystemTableError::Internal(error.to_string()))
    }

    fn query_id(&self) -> Option<&str> {
        let planning = self.scope.planning.as_ref()?;
        Some(planning.cancellation.decision()?.query_id().as_ref())
    }

    fn runtime_metadata(&self) -> Option<crate::system_tables::RuntimeMetadataObservation<'_>> {
        self.owners.runtime_metadata.as_deref().map(|metadata| {
            crate::system_tables::RuntimeMetadataObservation {
                metadata,
                capacity: &self.scope.capacity,
            }
        })
    }

    fn catalog_names(&self) -> Result<MetadataNames, SystemTableError> {
        use novarocks_catalog_types::naming::{DEFAULT_CATALOG, SYSTEM_CATALOG};

        let window = self.scope.capacity.try_window_alias().map_err(work_error)?;
        let names = self
            .catalog_application()?
            .current_catalog_names()
            .map_err(|error| SystemTableError::Internal(error.to_string()))?;
        MetadataNames::copy(&window, &self.scope.connector_context, || {
            names
                .iter()
                .map(|name| name.as_str())
                .filter(|name| !matches!(*name, DEFAULT_CATALOG | SYSTEM_CATALOG))
                .chain([DEFAULT_CATALOG, SYSTEM_CATALOG])
        })
    }

    fn supports_discovery(&self, catalog: &str) -> Result<bool, SystemTableError> {
        let local = catalog == novarocks_catalog_types::naming::DEFAULT_CATALOG;
        Ok(local || self.pin(catalog)?.supports_discovery())
    }

    fn can_probe_discovery_name(
        &self,
        catalog: &str,
        name: &str,
    ) -> Result<bool, SystemTableError> {
        Ok(catalog == novarocks_catalog_types::naming::DEFAULT_CATALOG
            || self.pin(catalog)?.can_probe_discovery_name(name))
    }

    fn has_public_iceberg_views(&self, catalog: &str) -> Result<bool, SystemTableError> {
        Ok(catalog != novarocks_catalog_types::naming::DEFAULT_CATALOG
            && self
                .pin(catalog)?
                .pin()
                .binding()
                .descriptor()
                .connector_name
                .as_str()
                == "iceberg")
    }

    async fn observed_public_iceberg_view(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
    ) -> Result<Option<ConnectorCurrentView>, SystemTableError> {
        let pin = self.pin(catalog)?;
        let context = self
            .scope
            .connector_context
            .clone()
            .with_metadata_cpu(self.metadata_cpu(catalog, &pin)?);
        let view = ConnectorViewIdentity {
            catalog_name: pin.pin().binding().descriptor().catalog_name.clone(),
            namespace: schema.into(),
            view: name.into(),
        };
        self.install(Box::pin(async move {
            Response::PublicView(
                observe_public_view(pin.pin(), view, context, None)
                    .await
                    .map(|value| value.map(Box::new))
                    .map_err(Into::into),
            )
        }))?;
        let Response::PublicView(result) = self.receive().await else {
            panic!("original public view discovery response");
        };
        result.map(|value| value.map(|boxed| *boxed))
    }

    async fn discover_relation(
        &self,
        catalog: &str,
        schema: &str,
        name: &str,
        kind: Option<DiscoveryRelationKind>,
        projection: DiscoveryProjection,
    ) -> Result<Option<DiscoveredRelation>, SystemTableError> {
        self.scope
            .connector_context
            .original_operation_control()
            .check_active()?;
        {
            let mut show = self.show.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(facts) = show.as_mut()
                && facts.relation.as_ref().is_some_and(|cached| {
                    cached.identity.catalog_name.as_str() == catalog
                        && cached.identity.namespace.as_ref() == schema
                        && cached.identity.table.as_ref() == name
                        && kind.is_none_or(|kind| cached.kind == kind)
                })
            {
                return Ok(facts.relation.take());
            }
        }
        if catalog == novarocks_catalog_types::naming::DEFAULT_CATALOG {
            if kind == Some(DiscoveryRelationKind::Table) {
                return Ok(None);
            }
            use novarocks_connector_api::connector::{
                DiscoveryAllocation, read_stack::ConnectorReadSchemaCreation,
            };

            let target = novarocks_catalog_types::naming::TableIdentity::new(catalog, schema, name);
            let Some(view) = self.local_views.get(&target) else {
                return Ok(None);
            };
            let storage = crate::system_tables::DiscoveryStorage::try_new(
                &self.scope.capacity.window_alias(),
            )
            .map_err(work_error)?;
            let control = self.scope.connector_context.original_operation_control();
            let mut request = |layout| storage.request(layout);
            let mut work = |_| {
                control.check_active().map_err(|error| match error.kind() {
                    ConnectorErrorKind::Cancelled => {
                        novarocks_scalar_types::CompileControlError::Cancelled
                    }
                    ConnectorErrorKind::DeadlineExceeded => {
                        novarocks_scalar_types::CompileControlError::DeadlineExceeded
                    }
                    _ => {
                        unreachable!("the operation control exposes only cancellation and deadline")
                    }
                })
            };
            let mut creation = ConnectorReadSchemaCreation::new(
                Arc::clone(&storage).retention(),
                &mut request,
                &mut work,
            );
            let schema = DiscoveredColumn::copy_text(schema, &mut creation)
                .map_err(crate::connector::schema_creation::connector_schema_error)?;
            let name = DiscoveredColumn::copy_text(name, &mut creation)
                .map_err(crate::connector::schema_creation::connector_schema_error)?;
            let columns = if let Some(projection) = projection.columns {
                let mut columns = creation
                    .reserve(view.columns.len())
                    .map_err(crate::connector::schema_creation::connector_schema_error)?;
                for column in view.columns.iter() {
                    creation
                        .work(1)
                        .map_err(crate::connector::schema_creation::connector_schema_error)?;
                    columns.push(DiscoveredColumn {
                        name: Arc::clone(&column.name),
                        data_type: projection.data_type.then(|| column.value_type.clone()),
                        nullable: column.value_type.nullable(),
                        comment: None,
                        default_expression: None,
                    });
                }
                columns
            } else {
                Vec::new()
            };
            return Ok(Some(DiscoveredRelation {
                identity: ConnectorTableIdentity {
                    catalog_name: CatalogName::try_from_canonical(catalog)
                        .expect("the built-in default catalog is a valid catalog name"),
                    namespace: schema,
                    table: name,
                },
                kind: DiscoveryRelationKind::View,
                columns,
                view_definition: projection
                    .view_definition
                    .then(|| Arc::clone(&view.raw_sql)),
                version: Some(Arc::clone(&view.version)),
                retention: creation.storage(),
            }));
        }
        let pin = self.pin(catalog)?;
        let cpu = self.metadata_cpu(catalog, &pin)?;
        let schema = schema.to_owned();
        let name = name.to_owned();
        self.install(Box::pin(async move {
            Response::Discovery(
                pin.discover_relation(&schema, &name, kind, projection, cpu)
                    .await
                    .map(|result| result.map(Box::new))
                    .map_err(Into::into),
            )
        }))?;
        let Response::Discovery(result) = self.receive().await else {
            panic!("original relation discovery response");
        };
        result.map(|value| value.map(|boxed| *boxed))
    }

    async fn schema_names(
        &self,
        catalog: &str,
        _: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        let window = self.scope.capacity.try_window_alias().map_err(work_error)?;
        if catalog == novarocks_catalog_types::naming::DEFAULT_CATALOG {
            let local = self.owners.catalog_service.local().read().map_err(|_| {
                SystemTableError::Internal("local catalog snapshot lock poisoned".into())
            })?;
            return MetadataNames::copy(&window, &self.scope.connector_context, || {
                local.database_names()
            });
        }
        let pin = self.pin(catalog)?;
        self.install(Box::pin(async move {
            Response::MetadataNames(pin.schema_names(&window).await)
        }))?;
        let Response::MetadataNames(result) = self.receive().await else {
            panic!("original namespace listing response");
        };
        result
    }
    async fn schema_exists(
        &self,
        catalog: &str,
        schema: &str,
        _: &ConnectorRequestContext,
    ) -> Result<bool, SystemTableError> {
        if self
            .show
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|facts| facts.schema.as_ref())
            .is_some_and(|(cached_catalog, cached_schema)| {
                cached_catalog == catalog && cached_schema == schema
            })
        {
            return Ok(true);
        }
        if catalog == novarocks_catalog_types::naming::DEFAULT_CATALOG {
            let local = self.owners.catalog_service.local().read().map_err(|_| {
                SystemTableError::Internal("local catalog snapshot lock poisoned".into())
            })?;
            return Ok(local.database_names().any(|name| name == schema));
        }
        let pin = self.pin(catalog)?;
        let schema = schema.to_owned();
        self.install(Box::pin(async move {
            Response::Exists(pin.schema_exists(&schema).await.map_err(Into::into))
        }))?;
        let Response::Exists(result) = self.receive().await else {
            panic!("original namespace existence response");
        };
        result
    }
    async fn table_names(
        &self,
        catalog: &str,
        schema: &str,
        _: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        let window = self.scope.capacity.try_window_alias().map_err(work_error)?;
        let pin = self.pin(catalog)?;
        let schema = schema.to_owned();
        self.install(Box::pin(async move {
            Response::MetadataNames(pin.table_names(&schema, &window).await)
        }))?;
        let Response::MetadataNames(result) = self.receive().await else {
            panic!("original table listing response");
        };
        result
    }
    async fn view_names(
        &self,
        catalog: &str,
        schema: &str,
        _: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        let window = self.scope.capacity.try_window_alias().map_err(work_error)?;
        let pin = self.pin(catalog)?;
        let schema = schema.to_owned();
        let cpu = self.metadata_cpu(catalog, &pin)?;
        self.install(Box::pin(async move {
            Response::MetadataNames(pin.view_names(&schema, cpu, &window).await)
        }))?;
        let Response::MetadataNames(result) = self.receive().await else {
            panic!("original view listing response");
        };
        result
    }
    fn local_view_snapshot(&self) -> &novarocks_query::view::LocalViewSnapshot {
        &self.local_views
    }
    async fn materialized_views(
        &self,
        freshness: bool,
        definition: bool,
        keys: &SystemTableKeyConstraint,
        _: &ConnectorRequestContext,
    ) -> Result<Box<dyn MaterializedViewInventory>, SystemTableError> {
        Ok(Box::new(
            self.open_mv_inventory(
                InventoryKind::Public {
                    freshness,
                    definition,
                    states: false,
                },
                keys,
            )
            .await?,
        ))
    }

    async fn materialized_view_states(
        &self,
        keys: &SystemTableKeyConstraint,
        _: &ConnectorRequestContext,
    ) -> Result<Box<dyn MaterializedViewInventory>, SystemTableError> {
        Ok(Box::new(
            self.open_mv_inventory(
                InventoryKind::Public {
                    freshness: false,
                    definition: false,
                    states: true,
                },
                keys,
            )
            .await?,
        ))
    }

    async fn mv_storage_orphans(
        &self,
        keys: &SystemTableKeyConstraint,
        _: &ConnectorRequestContext,
    ) -> Result<Box<dyn MvStorageOrphanInventory>, SystemTableError> {
        Ok(Box::new(
            self.open_mv_inventory(InventoryKind::OrphanStorage, keys)
                .await?,
        ))
    }

    async fn upstream_materialized_views(
        &self,
        binding: &BindingDocument,
        _: &ConnectorRequestContext,
    ) -> Result<Vec<String>, SystemTableError> {
        let source = self.self_ref.clone();
        let namespaces = upstream_view_storage(binding)?;
        self.install(Box::pin(async move {
            let result = async {
                let source = source.upgrade().ok_or_else(lake_inventory_closed)?;
                let mut names = BTreeSet::new();
                for ((catalog, schema), expected) in namespaces {
                    source
                        .upstream_names_in_namespace(&catalog, &schema, expected, &mut names)
                        .await?;
                }
                Ok(names.into_iter().collect())
            }
            .await;
            Response::Names(result)
        }))?;
        let Response::Names(result) = self.receive().await else {
            panic!("original MV dependency response");
        };
        result
    }
    async fn current_sources(
        &self,
        occurrences: &[BindingOccurrence],
        _: &ConnectorRequestContext,
    ) -> Result<Vec<MvSourceObservation>, SystemTableError> {
        let mut pins = BTreeMap::new();
        for occurrence in occurrences {
            let catalog = &occurrence.catalog_at_binding;
            if !pins.contains_key(catalog) {
                pins.insert(catalog.clone(), self.pin(catalog)?);
            }
        }
        let source = CurrentSources {
            pins,
            factory: self.factory()?,
            capture: Arc::clone(&self.capture),
            observer: Arc::clone(&self.owners.mv_storage_observation),
        };
        let occurrences = occurrences.to_vec();
        let context = self.scope.connector_context.clone();
        self.install(Box::pin(async move {
            Response::Current(
                observe_current_sources(&source, &occurrences, &context)
                    .await
                    .map_err(|e| e.into_connector().into()),
            )
        }))?;
        let Response::Current(result) = self.receive().await else {
            panic!("original Current source response");
        };
        result
    }
    fn begin_snapshot(
        &self,
        declaration: Arc<novarocks_sql::system_table::SystemTableDeclaration>,
        required_columns: &[usize],
    ) -> Result<(), SystemTableError> {
        self.cpu()?
            .begin_system_snapshot(
                declaration,
                required_columns,
                &self.scope.capacity,
                self.planning()?.control.clone(),
            )
            .map_err(health_error)?
    }
    fn stage_row(
        &self,
        values: &[crate::system_tables::SystemValueRef<'_>],
    ) -> Result<RowStage, SystemTableError> {
        self.cpu()?.stage_system_row(values).map_err(health_error)?
    }
    async fn materialize_batch(&self) -> Result<(), SystemTableError> {
        self.cpu()?
            .materialize_system_batch()
            .await
            .map_err(health_error)?
    }
    async fn finish_snapshot(&self) -> Result<SystemTableSnapshot, SystemTableError> {
        self.cpu()?
            .finish_system_snapshot()
            .await
            .map_err(health_error)?
    }
}
#[async_trait]
// Design: ADR-0226 (docs/adr/ADR-0226-engine-metadata-through-typed-system-relations.md)
impl SystemTableSnapshotFactPort for CoordinatorSystemTableFacts {
    async fn resolve_system_tables(
        &self,
        needs: &[SystemTableSnapshotNeed],
    ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError> {
        let _round = self.resolving.lock().await;
        let source = self
            .self_ref
            .upgrade()
            .expect("same original snapshot source");
        let connector =
            CoordinatorSystemTableProvider::new(Arc::clone(&self.owners.system_relations), source);
        let mut facts = Vec::with_capacity(needs.len());
        for need in needs {
            let request = SystemTableRequest::try_new(
                Arc::clone(need.declaration()),
                need.required_columns().to_vec(),
                need.key_constraint().clone(),
                &self.scope.connector_context,
                self.planning().map_err(sql_error)?.batch_target_rows,
            )
            .map_err(sql_error)?;
            let snapshot = match need.statement_relation() {
                Some(kind) => self.snapshot_show(kind, &request).await,
                None => connector.snapshot(&request).await,
            }
            .map_err(sql_error)?;
            facts.push(
                SystemTableSnapshotFact::try_new(need, snapshot.batches, snapshot.storage)
                    .map_err(|e| SqlCompileError::Compilation(e.to_string()))?,
            );
        }
        Ok(facts)
    }
}

#[cfg(test)]
mod tests;
