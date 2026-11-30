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
mod show;
pub(crate) use show::{PreparedShowQuery, ShowInput};

use super::*;
use crate::mv::domain::{
    freshness::{
        CurrentSourceCapture, CurrentSourceObservationError, observe_current_source_with_pin,
        observe_current_sources,
    },
    staged_create::{CurrentMetadataCapture, CurrentProjectionMetadataCpu},
};
use crate::system_tables::{
    FrontendSystemTableProvider, MaterializedViewFacts, MaterializedViewInventory,
    MaterializedViewStateFacts, MetadataNames, PinnedCatalogListing, RowStage,
    StatementSystemTableSource,
};
use crate::wake::NotifyWake;
use novarocks_mv_application::{
    freshness::{MvSourceObservation, MvSourceState},
    persistence::codec::BindingOccurrence,
};
use novarocks_query_application::{
    api::StatementNativeHealthFailure,
    preparation::SystemTableSnapshotFactPort,
    system_tables::{
        SystemTableError, SystemTableProvider, SystemTableRequest, SystemTableSnapshot,
    },
};
use novarocks_spi::connector::{
    ConnectorError, ConnectorErrorKind, ConnectorInstanceId, ConnectorOperationControl,
    ConnectorTableIdentity, ConnectorTableObjectBinding, ConnectorTableObjectCaptureRequest,
    ConnectorTableObjectSelector, ConnectorTableResolution, DiscoveredColumn, DiscoveredRelation,
    DiscoveryProjection, DiscoveryRelationKind, ProviderMetadataCpuPort,
};
use novarocks_sql::compiler::{SqlCompileError, SystemTableSnapshotFact, SystemTableSnapshotNeed};
use novarocks_sql::system_table::{SystemTableKeyConstraint, SystemTableKeyValues};
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll},
};

type Inventory = Box<dyn MaterializedViewInventory>;
type Operation = Pin<Box<dyn Future<Output = Response> + Send>>;
enum Response {
    Names(Result<Vec<String>, SystemTableError>),
    MetadataNames(Result<MetadataNames, SystemTableError>),
    Discovery(Result<Option<Box<DiscoveredRelation>>, SystemTableError>),
    Exists(Result<bool, SystemTableError>),
    // Keep one loaded row with the original response without inflating every
    // other receiving variant. The Box changes layout, not payload custody.
    Next(
        Inventory,
        Result<Option<Box<MaterializedViewFacts>>, SystemTableError>,
    ),
    Current(Result<Vec<MvSourceObservation>, SystemTableError>),
}
#[derive(Default)]
struct IoState {
    future: Option<Operation>,
    response: Option<Response>,
    inventory: Option<Inventory>,
    in_foreign: bool,
    exited: bool,
    closing: bool,
    joined: bool,
    pins: BTreeMap<String, Arc<PinnedCatalogListing>>,
    ports: BTreeMap<String, Arc<dyn ProviderMetadataCpuPort>>,
    health: Option<StatementNativeHealthFailure>,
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
struct HealthCause(StatementNativeHealthFailure);
impl std::fmt::Display for HealthCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0.detail())
    }
}
impl novarocks_failure_contract::FailureProjection for HealthCause {
    fn failure_fact(&self) -> novarocks_failure_contract::FailureFact {
        novarocks_failure_contract::FailureProjection::failure_fact(&novarocks_query_application::execution_error::QueryFailureReason::BlockingSourceContract)
    }
}
impl std::error::Error for HealthCause {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.cause())
    }
}
fn health_error(health: StatementNativeHealthFailure) -> SystemTableError {
    ConnectorError::from_domain_static(
        ConnectorErrorKind::Internal,
        novarocks_failure_contract::SharedFailureCause::new(HealthCause(health)),
        "system table original exit is unproven",
    )
    .into()
}
fn work_error(error: novarocks_workload_control::WorkError) -> SystemTableError {
    crate::system_tables::control_error(novarocks_type_contract::CompileControlError::Source(
        novarocks_failure_contract::SharedFailureCause::new(error),
    ))
}
fn sql_error(error: SystemTableError) -> SqlCompileError {
    match error {
        SystemTableError::Provider(error) => {
            use std::error::Error;
            if let Some(cause) = error
                .source()
                .and_then(|e| e.downcast_ref::<novarocks_failure_contract::SharedFailureCause>())
            {
                if let Some(control) =
                    cause.downcast_ref::<novarocks_type_contract::CompileControlError>()
                {
                    SqlCompileError::from(control.clone())
                } else {
                    SqlCompileError::CompilationSource(cause.clone())
                }
            } else {
                SqlCompileError::CompilationSource(
                    novarocks_failure_contract::SharedFailureCause::new(error),
                )
            }
        }
        SystemTableError::InvalidRequest(message) | SystemTableError::Internal(message) => {
            SqlCompileError::Compilation(message)
        }
    }
}
/// The receiving header is data owned by FrontendCompletionCustody. It has no
/// runtime, task identity, alternate resource window or background driver.
pub(super) struct FrontendSystemTableFacts {
    owners: CompletionFactOwners,
    scope: StatementFactScope,
    local_views: novarocks_query_application::view::LocalViewSnapshot,
    notify: Arc<tokio::sync::Notify>,
    // Strong custody of the original admitted I/O owner; context itself is weak.
    _io: Option<Arc<dyn novarocks_spi::connector::ConnectorIoAdmissionPort>>,
    io: Mutex<IoState>,
    capture: Arc<CurrentMetadataCapture>,
    self_ref: std::sync::Weak<FrontendSystemTableFacts>,
    show: Mutex<Option<show::ShowFacts>>,
    resolving: tokio::sync::Mutex<()>,
    unproven: StatementNativeHealthFailure,
}
struct OperationLoan<'a> {
    original: &'a FrontendSystemTableFacts,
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
impl FrontendSystemTableFacts {
    async fn open_materialized_views(
        &self,
        include_freshness: bool,
        include_definition: bool,
        states: bool,
        keys: &SystemTableKeyConstraint,
    ) -> Result<Inventory, SystemTableError> {
        let source = self.self_ref.clone();
        let catalog_names = self.catalog_names()?;
        let inventory = Box::new(LakeMaterializedViews {
            source,
            keys: keys.clone(),
            catalogs: catalog_names,
            catalog_index: 0,
            scopes: None,
            include_freshness,
            include_definition,
            states,
        }) as Inventory;
        // The exhausted previous cursor is retired outside the original mutex.
        let retired = self
            .io
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .inventory
            .replace(inventory);
        drop(retired);
        Ok(Box::new(InventoryBorrow {
            source: self
                .self_ref
                .upgrade()
                .expect("same original snapshot source"),
        }))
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
            unproven: StatementNativeHealthFailure::actual_exit_unproven(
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
    fn cpu(&self) -> Result<&Arc<FrontendPlanningCpuSource>, SystemTableError> {
        self.planning()?.cpu.as_ref().ok_or_else(|| {
            SystemTableError::Internal(
                "system snapshot original CPU source is not installed".into(),
            )
        })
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
    fn factory(&self) -> Result<CurrentProjectionMetadataCpu, SystemTableError> {
        let planning = self.planning()?;
        Ok(CurrentProjectionMetadataCpu::business(
            self.owners
                .blocking
                .provider_creator_cpu()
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
    ) -> Result<Arc<dyn ProviderMetadataCpuPort>, SystemTableError> {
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
    pub(super) fn local_health_failure(&self) -> Option<StatementNativeHealthFailure> {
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
                    StatementNativeHealthFailure::actual_exit_unproven(
                        "system metadata CPU exit is unproven",
                        cause,
                    )
                })
            })
    }
    pub(super) async fn close(&self) -> Result<(), StatementNativeHealthFailure> {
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
                    StatementNativeHealthFailure::actual_exit_unproven(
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
    async fn next_inventory(&self) -> Result<Option<MaterializedViewFacts>, SystemTableError> {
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
            Response::Next(inventory, result.map(|facts| facts.map(Box::new)))
        }))?;
        let Response::Next(inventory, result) = self.receive().await else {
            panic!("original MV inventory response");
        };
        self.io.lock().unwrap_or_else(|p| p.into_inner()).inventory = Some(inventory);
        result.map(|facts| facts.map(|facts| *facts))
    }
}
struct InventoryBorrow {
    source: Arc<FrontendSystemTableFacts>,
}
#[async_trait]
impl MaterializedViewInventory for InventoryBorrow {
    async fn next(&mut self) -> Result<Option<MaterializedViewFacts>, SystemTableError> {
        self.source.next_inventory().await
    }
}
/// The cursor holds only the named catalog, namespace and one table-name
/// window. Individual table observations use the original statement ports.
struct LakeMaterializedViews {
    source: std::sync::Weak<FrontendSystemTableFacts>,
    keys: SystemTableKeyConstraint,
    catalogs: MetadataNames,
    catalog_index: usize,
    scopes: Option<LakeCatalogScope>,
    include_freshness: bool,
    include_definition: bool,
    states: bool,
}

struct LakeCatalogScope {
    pin: Arc<PinnedCatalogListing>,
    schemas: MetadataNames,
    schema_index: usize,
    tables: Option<(MetadataNames, usize)>,
}

fn system_mv_document_error(
    error: novarocks_mv_application::persistence::documents::MvDocumentError,
) -> SystemTableError {
    use novarocks_mv_application::persistence::documents::MvDocumentError;
    use novarocks_spi::connector::KeyedDocumentReadError;

    match error {
        MvDocumentError::Connector(error)
        | MvDocumentError::KeyedStorage(KeyedDocumentReadError::Invalid(error)) => error.into(),
        error => ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string()).into(),
    }
}

fn lake_inventory_closed() -> SystemTableError {
    SystemTableError::Internal("original system MV inventory is closed".into())
}

#[async_trait]
impl MaterializedViewInventory for LakeMaterializedViews {
    async fn next(&mut self) -> Result<Option<MaterializedViewFacts>, SystemTableError> {
        let source = self.source.upgrade().ok_or_else(lake_inventory_closed)?;
        let context = &source.scope.connector_context;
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
                        novarocks_types::naming::DEFAULT_CATALOG
                            | novarocks_types::naming::SYSTEM_CATALOG
                    )
                {
                    continue;
                }
                let pin = source.pin(catalog)?;
                if pin.pin().binding().descriptor().provider_id.as_str() != "iceberg" {
                    continue;
                }
                let schemas =
                    if let Some(SystemTableKeyValues::Values(values)) = self.keys.values_for(1) {
                        MetadataNames::copy(&window, context, || values.iter().map(|s| s.as_str()))?
                    } else {
                        pin.schema_names(&window).await?
                    };
                self.scopes = Some(LakeCatalogScope {
                    pin,
                    schemas,
                    schema_index: 0,
                    tables: None,
                });
                continue;
            };
            let Some(schema) = scope.schemas.get(scope.schema_index) else {
                self.scopes = None;
                continue;
            };
            if scope.tables.is_none() {
                let tables =
                    if let Some(SystemTableKeyValues::Values(values)) = self.keys.values_for(2) {
                        MetadataNames::copy(&window, context, || values.iter().map(|s| s.as_str()))?
                    } else {
                        scope.pin.table_names(schema, &window).await?
                    };
                scope.tables = Some((tables, 0));
            }
            let (tables, table_index) = scope.tables.as_mut().expect("active namespace");
            let Some(name) = tables.get(*table_index) else {
                scope.tables = None;
                scope.schema_index += 1;
                continue;
            };
            *table_index += 1;
            let binding = match source.capture_named_table(&scope.pin, schema, name).await {
                Err(SystemTableError::Provider(error))
                    if error.kind() == ConnectorErrorKind::PermissionDenied
                        && self.keys.values_for(2).is_none() =>
                {
                    continue;
                }
                binding => binding?,
            };
            let Some(binding) = binding else {
                continue;
            };
            let Some(view) = source.project_mv_view(&scope.pin, &binding)? else {
                continue;
            };
            return source
                .materialized_view_facts(
                    &scope.pin,
                    view,
                    self.include_freshness,
                    self.include_definition,
                    self.states,
                )
                .map(Some);
        }
    }
}

impl FrontendSystemTableFacts {
    async fn capture_named_table(
        &self,
        pin: &PinnedCatalogListing,
        schema: &str,
        table: &str,
    ) -> Result<Option<ConnectorTableObjectBinding>, SystemTableError> {
        use crate::mv::domain::staged_create::CaptureFailure;

        let result = self
            .capture
            .capture(
                pin.pin(),
                &self.factory()?,
                ConnectorTableObjectCaptureRequest {
                    table: ConnectorTableIdentity {
                        instance_id: pin.pin().binding().descriptor().instance_id.clone(),
                        namespace: schema.into(),
                        table: table.into(),
                    },
                    resolution: ConnectorTableResolution::StrictBaseTable,
                    selector: ConnectorTableObjectSelector::Current,
                    context: self.scope.connector_context.clone(),
                },
            )
            .await;
        match result {
            Ok(binding) => Ok(Some(binding)),
            Err(CaptureFailure::Provider(error))
                if error.kind() == ConnectorErrorKind::NotFound =>
            {
                Ok(None)
            }
            Err(CaptureFailure::Provider(error)) => Err(error.into()),
            Err(CaptureFailure::Admission(error)) => Err(work_error(error)),
        }
    }

    fn project_mv_view(
        &self,
        pin: &PinnedCatalogListing,
        binding: &ConnectorTableObjectBinding,
    ) -> Result<Option<novarocks_spi::connector::KeyedDocumentView>, SystemTableError> {
        crate::mv::domain::lake_rebuild::named_document_view(
            pin.pin(),
            &binding.metadata,
            self.scope.connector_context.clone(),
        )
        .map_err(system_mv_document_error)
    }

    fn materialized_view_facts(
        &self,
        pin: &PinnedCatalogListing,
        view: novarocks_spi::connector::KeyedDocumentView,
        freshness: bool,
        definition: bool,
        states: bool,
    ) -> Result<MaterializedViewFacts, SystemTableError> {
        use novarocks_mv_application::{
            management::MvManagementPhase,
            persistence::{
                documents::MvDocumentError,
                keyed_documents::{MvKeyedDocumentProjection, resolve_current_keyed_documents},
            },
            readiness::MvListedManageability,
        };
        use novarocks_spi::connector::KeyedDocumentReadError;

        let catalog = pin.pin().binding().catalog_handle()?.clone();
        let mut row = MaterializedViewFacts {
            catalog: view.table.instance_id.as_str().to_owned(),
            schema: view.table.namespace.to_string(),
            name: view.table.table.to_string(),
            target_uuid: std::str::from_utf8(view.object_id.as_bytes())
                .map_err(|_| SystemTableError::Internal("invalid MV object UUID".into()))?
                .to_owned(),
            definition: String::new(),
            unavailable: false,
            occurrences: Vec::new(),
            publication: None,
            state: None,
            retired: false,
        };
        let current = match resolve_current_keyed_documents(view, catalog) {
            Ok(current) => current,
            Err(MvDocumentError::KeyedStorage(KeyedDocumentReadError::LegacyFormat { .. })) => {
                row.unavailable = true;
                row.retired = true;
                return Ok(row);
            }
            Err(error) => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    error.to_string(),
                )
                .into());
            }
        };
        if definition {
            row.definition = current.definition.query.effective_sql.clone();
        }
        if freshness {
            row.occurrences = current.versions.binding_document.occurrences.clone();
            row.publication = current.servable_publication().map(|p| p.inputs.clone());
        }
        if states {
            let manageability = if current.interpretation.is_aggregate() {
                MvListedManageability::ReadOnly("Aggregate maintenance is unavailable".into())
            } else {
                MvListedManageability::Manageable
            };
            let unsettled_effects = self
                .owners
                .materialized_view_management()
                .observed_unsettled_effect_count(&current.management_target)
                .map(i64::try_from)
                .transpose()
                .map_err(|_| {
                    SystemTableError::Internal("MV unsettled effect count exceeds BIGINT".into())
                })?;
            let projection = MvKeyedDocumentProjection::try_from_current(current)
                .map_err(SystemTableError::Internal)?;
            row.state = Some(MaterializedViewStateFacts {
                projection,
                manageability,
                phase: MvManagementPhase::NotObserved,
                unsettled_effects,
            });
        }
        Ok(row)
    }
}

struct CurrentSources {
    pins: BTreeMap<String, Arc<PinnedCatalogListing>>,
    factory: CurrentProjectionMetadataCpu,
    capture: Arc<CurrentMetadataCapture>,
    observer: Arc<dyn MvStorageObservationPort>,
}
#[async_trait]
impl CurrentSourceCapture for CurrentSources {
    async fn observe(
        &self,
        table: novarocks_spi::connector::ConnectorTableIdentity,
        context: &ConnectorRequestContext,
    ) -> Result<MvSourceState, CurrentSourceObservationError> {
        let pin = self
            .pins
            .get(table.instance_id.as_str())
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
impl StatementSystemTableSource for FrontendSystemTableFacts {
    fn runtime_metadata(&self) -> Option<crate::system_tables::RuntimeMetadataObservation<'_>> {
        self.owners.runtime_metadata.as_deref().map(|metadata| {
            crate::system_tables::RuntimeMetadataObservation {
                metadata,
                capacity: &self.scope.capacity,
                principal: self.scope.query_observer_principal.as_deref(),
            }
        })
    }

    fn catalog_names(&self) -> Result<MetadataNames, SystemTableError> {
        use novarocks_types::naming::{DEFAULT_CATALOG, SYSTEM_CATALOG};

        let window = self.scope.capacity.try_window_alias().map_err(work_error)?;
        let registry = self.owners.catalog_service.registry().read().map_err(|_| {
            SystemTableError::Internal("catalog declaration registry lock poisoned".into())
        })?;
        MetadataNames::copy(&window, &self.scope.connector_context, || {
            registry
                .names()
                .filter(|name| !matches!(*name, DEFAULT_CATALOG | SYSTEM_CATALOG))
                .chain([DEFAULT_CATALOG, SYSTEM_CATALOG])
        })
    }

    fn supports_discovery(&self, catalog: &str) -> Result<bool, SystemTableError> {
        let local = catalog == novarocks_types::naming::DEFAULT_CATALOG;
        Ok(local || self.pin(catalog)?.supports_discovery())
    }

    fn can_probe_discovery_name(
        &self,
        catalog: &str,
        name: &str,
    ) -> Result<bool, SystemTableError> {
        Ok(catalog == novarocks_types::naming::DEFAULT_CATALOG
            || self.pin(catalog)?.can_probe_discovery_name(name))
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
                    cached.identity.instance_id.as_str() == catalog
                        && cached.identity.namespace.as_ref() == schema
                        && cached.identity.table.as_ref() == name
                        && kind.is_none_or(|kind| cached.kind == kind)
                })
            {
                return Ok(facts.relation.take());
            }
        }
        if catalog == novarocks_types::naming::DEFAULT_CATALOG {
            if kind == Some(DiscoveryRelationKind::Table) {
                return Ok(None);
            }
            use novarocks_spi::connector::{
                DiscoveryAllocation, read_stack::ConnectorReadSchemaCreation,
            };

            let target = novarocks_types::naming::TableIdentity::new(catalog, schema, name);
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
                        novarocks_type_contract::CompileControlError::Cancelled
                    }
                    ConnectorErrorKind::DeadlineExceeded => {
                        novarocks_type_contract::CompileControlError::DeadlineExceeded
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
                    instance_id: ConnectorInstanceId::try_from_canonical(catalog)
                        .expect("the built-in default catalog is a valid instance id"),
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
        if catalog == novarocks_types::naming::DEFAULT_CATALOG {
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
        if catalog == novarocks_types::naming::DEFAULT_CATALOG {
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
    fn local_view_snapshot(&self) -> &novarocks_query_application::view::LocalViewSnapshot {
        &self.local_views
    }
    async fn materialized_views(
        &self,
        include_freshness: bool,
        include_definition: bool,
        keys: &SystemTableKeyConstraint,
        _: &ConnectorRequestContext,
    ) -> Result<Inventory, SystemTableError> {
        self.open_materialized_views(include_freshness, include_definition, false, keys)
            .await
    }
    async fn materialized_view_states(
        &self,
        keys: &SystemTableKeyConstraint,
        _: &ConnectorRequestContext,
    ) -> Result<Inventory, SystemTableError> {
        self.open_materialized_views(false, false, true, keys).await
    }
    async fn upstream_materialized_views(
        &self,
        occurrences: &[BindingOccurrence],
        _: &ConnectorRequestContext,
    ) -> Result<Vec<String>, SystemTableError> {
        let source = self.self_ref.clone();
        let occurrences = occurrences.to_vec();
        self.install(Box::pin(async move {
            let result = async {
                use novarocks_mv_application::persistence::exact_revision::restore_persisted_object;
                let source = source.upgrade().ok_or_else(lake_inventory_closed)?;
                let mut names = Vec::new();
                let mut seen = std::collections::BTreeSet::new();
                for occurrence in &occurrences {
                    let target = (
                        &occurrence.catalog_at_binding,
                        &occurrence.namespace_at_binding,
                        &occurrence.relation_at_binding,
                    );
                    if !seen.insert(target) {
                        continue;
                    }
                    let pin = source.pin(target.0)?;
                    if pin.pin().binding().descriptor().provider_id.as_str() != "iceberg" {
                        continue;
                    }
                    let Some(binding) =
                        source.capture_named_table(&pin, target.1, target.2).await?
                    else {
                        continue;
                    };
                    let expected = restore_persisted_object(&occurrence.object_id)
                        .map_err(|error| SystemTableError::Internal(error.to_string()))?;
                    if expected == binding.object_id
                        && source.project_mv_view(&pin, &binding)?.is_some()
                    {
                        names.push(format!("{}.{}.{}", target.0, target.1, target.2));
                    }
                }
                Ok(names)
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
impl SystemTableSnapshotFactPort for FrontendSystemTableFacts {
    async fn resolve_system_tables(
        &self,
        needs: &[SystemTableSnapshotNeed],
    ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError> {
        let _round = self.resolving.lock().await;
        let source = self
            .self_ref
            .upgrade()
            .expect("same original snapshot source");
        let provider =
            FrontendSystemTableProvider::new(Arc::clone(&self.owners.system_relations), source);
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
                None => provider.snapshot(&request).await,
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
