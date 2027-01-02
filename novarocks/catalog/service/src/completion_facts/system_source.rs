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
use novarocks_query::completion_custody::{PreparedShowQuery, ShowInput, SystemPlanning};
use novarocks_query::show;
use novarocks_query::system_tables::{sql_error, work_error};

use super::*;
use crate::query_catalog::relation::observe_public_view;
use novarocks_connector_api::connector::{
    ConnectorMetadataCpuPort, ConnectorOperationControl, DiscoveredColumn, DiscoveredRelation,
    DiscoveryProjection, DiscoveryRelationKind, ListedRelation,
};
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorTableIdentity,
};
use novarocks_connector_types::{ConnectorCurrentView, ConnectorViewIdentity};
use novarocks_query::wake::NotifyWake;
use novarocks_query::{
    metadata_cpu::CurrentBindingMetadataCpu,
    system_tables::{
        CoordinatorSystemTableProvider, MetadataNames, PinnedCatalogListing, RowStage,
        StatementSystemTableSource,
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

use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll},
};

#[async_trait]
pub trait InventoryCursor<R>: Send {
    async fn next(&mut self) -> Result<Option<R>, SystemTableError>;
}
pub type Operation<R> = Pin<Box<dyn Future<Output = Response<R>> + Send>>;
pub enum Response<R> {
    Redirect(Result<Option<String>, SqlCompileError>),
    Names(Result<Vec<String>, SystemTableError>),
    MetadataNames(Result<MetadataNames, SystemTableError>),
    Relations(Result<Option<Vec<ListedRelation>>, SystemTableError>),
    Discovery(Result<Option<Box<DiscoveredRelation>>, SystemTableError>),
    PublicView(Result<Option<Box<ConnectorCurrentView>>, SystemTableError>),
    Exists(Result<bool, SystemTableError>),
    Prefetch(Result<(), SystemTableError>),
    // Keep the loaded row and the original cursor in the same response.
    Next(
        Box<dyn InventoryCursor<R>>,
        Result<Option<R>, SystemTableError>,
    ),
}
pub struct IoState<R> {
    pub future: Option<Operation<R>>,
    pub response: Option<Response<R>>,
    pub inventory: Option<Box<dyn InventoryCursor<R>>>,
    pub in_foreign: bool,
    pub exited: bool,
    pub closing: bool,
    pub joined: bool,
    pub pins: BTreeMap<String, Arc<PinnedCatalogListing>>,
    pub ports: BTreeMap<String, Arc<dyn ConnectorMetadataCpuPort>>,
    pub health: Option<StatementBackendHealthFailure>,
}

impl<R> Default for IoState<R> {
    fn default() -> Self {
        Self {
            future: None,
            response: None,
            inventory: None,
            in_foreign: false,
            exited: false,
            closing: false,
            joined: false,
            pins: BTreeMap::new(),
            ports: BTreeMap::new(),
            health: None,
        }
    }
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
/// The receiving header is data owned by CoordinatorCompletionCustody. It has no
/// runtime, task identity, alternate resource window or background driver.
pub struct CoordinatorSystemTableFacts<V: CatalogViews> {
    pub owners: CompletionFactOwners<V>,
    pub scope: StatementFactScope<V>,
    local_views: novarocks_query::view::LocalViewSnapshot,
    notify: Arc<tokio::sync::Notify>,
    // Strong custody of the original admitted I/O owner; context itself is weak.
    _io: Option<Arc<dyn novarocks_connector_api::connector::ConnectorIoAdmissionPort>>,
    io: Mutex<IoState<V::InventoryRow>>,
    self_ref: std::sync::Weak<CoordinatorSystemTableFacts<V>>,
    show: Mutex<Option<show::ShowFacts>>,
    resolving: tokio::sync::Mutex<()>,
    unproven: StatementBackendHealthFailure,
}
struct OperationLoan<'a, V: CatalogViews> {
    original: &'a CoordinatorSystemTableFacts<V>,
    future: Option<Operation<V::InventoryRow>>,
}
impl<V: CatalogViews> Drop for OperationLoan<'_, V> {
    fn drop(&mut self) {
        if let Some(future) = self.future.take() {
            let mut state = self.original.io.lock().unwrap_or_else(|p| p.into_inner());
            assert!(state.future.is_none(), "one original system I/O future");
            state.future = Some(future);
        }
    }
}
impl<V: CatalogViews> CoordinatorSystemTableFacts<V> {
    pub fn new(
        owners: CompletionFactOwners<V>,
        scope: StatementFactScope<V>,
    ) -> Result<Arc<Self>, SqlCompileError> {
        let local_views = scope
            .access
            .bindings()
            .capture_local_views(|| owners.view_service.catalog_snapshot())?;
        let io = scope
            .access
            .connector_context()
            .io_admission()
            .and_then(|p| p.upgrade());
        Ok(Arc::new_cyclic(|this| Self {
            owners,
            scope,
            local_views,
            notify: Arc::new(tokio::sync::Notify::new()),
            _io: io,
            io: Mutex::new(IoState::default()),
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
    fn catalog_application(&self) -> Result<&dyn crate::CatalogApplicationPort, SystemTableError> {
        self.owners
            .catalog_application
            .as_deref()
            .ok_or_else(|| SystemTableError::Internal("catalog application is unavailable".into()))
    }

    pub fn pin(&self, catalog: &str) -> Result<Arc<PinnedCatalogListing>, SystemTableError> {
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
            .access
            .bindings()
            .require_catalog_observation_allowed()
            .map_err(SystemTableError::Internal)?;
        if self._io.is_none() {
            return Err(work_error(
                novarocks_query::statement_error::StatementError::NotReady,
            ));
        }
        let pin = crate::connector::metadata_binding_typed(
            self.owners.connector_control.as_ref(),
            catalog,
        )?;
        // A named system relation was admitted during SQL binding. Independent
        // inventory enumeration does not establish a statement catalog binding.
        let name = &pin.binding().descriptor().catalog_name;
        if self.scope.access.bindings().bound_catalog(name).is_some() {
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
                .access
                .bindings()
                .bind_catalog(&current.runtime)
                .map_err(|error| SystemTableError::Internal(error.into()))?;
        }
        let pin = Arc::new(PinnedCatalogListing::new(
            pin,
            self.scope.access.connector_context().clone(),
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
            self.scope.access.capacity().scope().clone(),
            self.scope
                .access
                .capacity()
                .try_window_alias()
                .map_err(work_error)?,
            planning.cancellation.clone(),
            self.owners.blocking.runtime().clone(),
            Arc::new(NotifyWake::new(Arc::clone(&self.notify))),
        ))
    }
    pub fn metadata_cpu(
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

    fn install(&self, future: Operation<V::InventoryRow>) -> Result<(), SystemTableError> {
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
    async fn receive(&self) -> Response<V::InventoryRow> {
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
    pub fn replace_inventory(&self, inventory: Box<dyn InventoryCursor<V::InventoryRow>>) {
        let retired = self
            .io
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .inventory
            .replace(inventory);
        drop(retired);
    }
    pub fn reference(&self) -> std::sync::Weak<Self> {
        self.self_ref.clone()
    }
    pub async fn load_names(
        &self,
        work: impl Future<Output = Result<Vec<String>, SystemTableError>> + Send + 'static,
    ) -> Result<Vec<String>, SystemTableError> {
        self.install(Box::pin(async move { Response::Names(work.await) }))?;
        let Response::Names(result) = self.receive().await else {
            panic!("original name lookup response")
        };
        result
    }
    #[cfg(feature = "test-support")]
    pub fn test_state(&self) -> std::sync::MutexGuard<'_, IoState<V::InventoryRow>> {
        self.io.lock().unwrap()
    }
    pub async fn next_inventory(&self) -> Result<Option<V::InventoryRow>, SystemTableError> {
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
#[async_trait]
impl<V: CatalogViews> StatementSystemTableSource for CoordinatorSystemTableFacts<V> {
    fn access(&self) -> Result<novarocks_access_control::StatementAccess, SystemTableError> {
        statement_access(&self.owners, &self.scope)
            .map_err(|error| SystemTableError::Internal(error.to_string()))
    }

    fn query_id(&self) -> Option<&str> {
        let planning = self.scope.planning.as_ref()?;
        Some(planning.cancellation.decision()?.query_id().as_ref())
    }

    fn runtime_metadata(
        &self,
    ) -> Option<novarocks_query::system_tables::RuntimeMetadataObservation<'_>> {
        self.owners.runtime_metadata.as_deref().map(|metadata| {
            novarocks_query::system_tables::RuntimeMetadataObservation {
                metadata,
                capacity: self.scope.access.capacity(),
            }
        })
    }

    fn catalog_names(&self) -> Result<MetadataNames, SystemTableError> {
        use novarocks_catalog_types::naming::{DEFAULT_CATALOG, SYSTEM_CATALOG};

        let window = self
            .scope
            .access
            .capacity()
            .try_window_alias()
            .map_err(work_error)?;
        let names = self
            .catalog_application()?
            .current_catalog_names()
            .map_err(|error| SystemTableError::Internal(error.to_string()))?;
        MetadataNames::copy(&window, self.scope.access.connector_context(), || {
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

    fn may_inherit_column_permissions(
        &self,
        catalog: &str,
        name: &str,
    ) -> Result<bool, SystemTableError> {
        Ok(catalog != novarocks_catalog_types::naming::DEFAULT_CATALOG
            && self
                .pin(catalog)?
                .pin()
                .binding()
                .metadata()
                .may_inherit_column_permissions(name))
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
            .access
            .connector_context()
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

    async fn redirected_catalog(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<String>, SqlCompileError> {
        let Some(app) = self.owners.catalog_application.clone() else {
            return Ok(None);
        };
        use novarocks_catalog_types::naming::{
            DEFAULT_CATALOG, INFORMATION_SCHEMA, SYSTEM_CATALOG,
        };
        if matches!(catalog, DEFAULT_CATALOG | SYSTEM_CATALOG) || schema == INFORMATION_SCHEMA {
            return Ok(None);
        }
        // Independent inventory enumeration must not acquire a statement
        // binding for a catalog that cannot redirect.
        let source_pin = self
            .pin(catalog)
            .map_err(novarocks_query::system_tables::sql_error)?;
        if !crate::quoted_metadata_qualification::can_redirect(
            source_pin.pin().binding().session_defaults(),
        ) {
            return Ok(None);
        }
        let bindings = Arc::clone(self.scope.access.bindings());
        let controls = self.owners.connector_control.clone();
        let context = self.scope.access.connector_context().clone();
        let source = novarocks_catalog_types::naming::TableIdentity::new(catalog, schema, table);
        self.install(Box::pin(async move {
            let result = crate::query_materializer::redirection::resolve(
                &bindings,
                app.as_ref(),
                controls.as_ref(),
                &context,
                &novarocks_sql::compiler::CheckSubject::Statement,
                &source,
            )
            .await;
            Response::Redirect(result.map(|target| {
                target
                    .map(|t| t.binding.catalog_name.as_str().to_owned())
                    .filter(|name| name != &source.catalog)
            }))
        }))
        .map_err(novarocks_query::system_tables::sql_error)?;
        let Response::Redirect(result) = self.receive().await else {
            panic!("original table redirection response");
        };
        result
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
            .access
            .connector_context()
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
            let storage = novarocks_query::system_tables::DiscoveryStorage::try_new(
                &self.scope.access.capacity().window_alias(),
            )
            .map_err(work_error)?;
            let control = self
                .scope
                .access
                .connector_context()
                .original_operation_control();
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
                .map_err(novarocks_query::schema_creation::connector_schema_error)?;
            let name = DiscoveredColumn::copy_text(name, &mut creation)
                .map_err(novarocks_query::schema_creation::connector_schema_error)?;
            let columns = if let Some(projection) = projection.columns {
                let mut columns = creation
                    .reserve(view.columns.len())
                    .map_err(novarocks_query::schema_creation::connector_schema_error)?;
                for column in view.columns.iter() {
                    creation
                        .work(1)
                        .map_err(novarocks_query::schema_creation::connector_schema_error)?;
                    columns.push(DiscoveredColumn {
                        extra_info: None,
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
                connector_column_source: None,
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

    async fn list_relations(
        &self,
        catalog: &str,
        schemas: &[String],
        listing: novarocks_connector_api::connector::RelationListing,
    ) -> Result<Option<Vec<ListedRelation>>, SystemTableError> {
        if catalog == novarocks_catalog_types::naming::DEFAULT_CATALOG {
            return Ok(None);
        }
        let pin = self.pin(catalog)?;
        let cpu = self.metadata_cpu(catalog, &pin)?;
        let schemas = schemas.to_owned();
        self.install(Box::pin(async move {
            Response::Relations(
                pin.list_relations(schemas, listing, cpu)
                    .await
                    .map_err(Into::into),
            )
        }))?;
        let Response::Relations(result) = self.receive().await else {
            panic!("original relation listing response")
        };
        result
    }

    async fn discover_listed_relation(
        &self,
        entry: ListedRelation,
        projection: DiscoveryProjection,
    ) -> Result<Option<DiscoveredRelation>, SystemTableError> {
        let catalog = entry.identity.catalog_name.as_str();
        let pin = self.pin(catalog)?;
        let cpu = self.metadata_cpu(catalog, &pin)?;
        self.install(Box::pin(async move {
            Response::Discovery(
                pin.discover_listed_relation(entry, projection, cpu)
                    .await
                    .map(|v| v.map(Box::new))
                    .map_err(Into::into),
            )
        }))?;
        let Response::Discovery(result) = self.receive().await else {
            panic!("original listed relation response")
        };
        result.map(|value| value.map(|boxed| *boxed))
    }

    async fn schema_names(
        &self,
        catalog: &str,
        _: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        let window = self
            .scope
            .access
            .capacity()
            .try_window_alias()
            .map_err(work_error)?;
        if catalog == novarocks_catalog_types::naming::DEFAULT_CATALOG {
            let local = self.owners.catalog_service.local().read().map_err(|_| {
                SystemTableError::Internal("local catalog snapshot lock poisoned".into())
            })?;
            return MetadataNames::copy(&window, self.scope.access.connector_context(), || {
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
    async fn prefetch_table_columns(
        &self,
        catalog: &str,
        schema: &str,
        tables: Vec<String>,
    ) -> Result<(), SystemTableError> {
        let pin = self.pin(catalog)?;
        let schema = schema.to_owned();
        self.install(Box::pin(async move {
            Response::Prefetch(
                pin.prefetch_table_columns(&schema, tables)
                    .await
                    .map_err(Into::into),
            )
        }))?;
        let Response::Prefetch(result) = self.receive().await else {
            panic!("original column prefetch response")
        };
        result
    }
    async fn table_names(
        &self,
        catalog: &str,
        schema: &str,
        _: &ConnectorRequestContext,
    ) -> Result<MetadataNames, SystemTableError> {
        let window = self
            .scope
            .access
            .capacity()
            .try_window_alias()
            .map_err(work_error)?;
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
        let window = self
            .scope
            .access
            .capacity()
            .try_window_alias()
            .map_err(work_error)?;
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
    async fn project_product_rows(
        &self,
        request: &novarocks_query::system_tables::SystemTableRequest<'_>,
        batches: &mut novarocks_query::system_tables::Batches<'_>,
    ) -> Result<(), novarocks_query::system_tables::SystemTableError> {
        V::project_rows(self, request, batches).await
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
                self.scope.access.capacity(),
                self.planning()?.control.clone(),
            )
            .map_err(health_error)?
    }
    fn stage_row(
        &self,
        values: &[novarocks_query::system_tables::SystemValueRef<'_>],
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
impl<V: CatalogViews> SystemTableSnapshotFactPort for CoordinatorSystemTableFacts<V> {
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
                self.scope.access.connector_context(),
                self.planning().map_err(sql_error)?.batch_target_rows,
            )
            .map_err(sql_error)?;
            let snapshot = match need.statement_relation() {
                Some(kind) => self.statement_show().snapshot_show(kind, &request).await,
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

impl<V: CatalogViews> CoordinatorSystemTableFacts<V> {
    pub fn statement_show(&self) -> show::StatementShow<'_> {
        show::StatementShow {
            source: self,
            context: self.scope.access.connector_context(),
            capacity: self.scope.access.capacity(),
            system_relations: &self.owners.system_relations,
            show: &self.show,
        }
    }
}
#[async_trait]
impl<V: CatalogViews> SystemPlanning for CoordinatorSystemTableFacts<V> {
    async fn check_plan_names(
        &self,
        names: &novarocks_sql::compiler::PlanNames,
    ) -> Result<(), SqlCompileError> {
        let access = statement_access(&self.owners, &self.scope)?;
        novarocks_query::preparation::access_checks::check_plan_names(
            self.scope.access.connector_context().stop(),
            &access,
            names,
        )
        .await
    }

    async fn prepare_show_query(
        &self,
        show: ShowInput,
        functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        inputs: &novarocks_query::sql::session::registry::SessionPropertyInputs,
    ) -> Result<PreparedShowQuery, novarocks_query::planning_cpu::CoordinatorQueryCompilerError>
    {
        self.statement_show()
            .prepare_show_query(show, functions, inputs)
            .await
    }
    async fn resolve_write_snapshots(
        &self,
        needs: &[SystemTableSnapshotNeed],
    ) -> Result<Vec<SystemTableSnapshotFact>, SqlCompileError> {
        let snapshots = self.resolve_system_tables(needs).await;
        self.scope
            .access
            .bindings()
            .seal_catalog_observations()
            .await;
        snapshots
    }
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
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
            .or_else(|| {
                ports.iter().find_map(|p| p.local_failure()).map(|cause| {
                    StatementBackendHealthFailure::actual_exit_unproven(
                        "system metadata CPU exit is unproven",
                        cause,
                    )
                })
            })
    }
    async fn close(&self) -> Result<(), StatementBackendHealthFailure> {
        self.io.lock().unwrap_or_else(|p| p.into_inner()).closing = true;
        self.wait_progress().await;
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
}

#[cfg(feature = "test-support")]
impl<V: CatalogViews> CoordinatorSystemTableFacts<V> {
    pub fn test_install(&self, future: Operation<V::InventoryRow>) -> Result<(), SystemTableError> {
        self.install(future)
    }
    pub async fn test_receive(&self) -> Response<V::InventoryRow> {
        self.receive().await
    }
    pub fn test_progress(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.poll_progress(cx)
    }
}
