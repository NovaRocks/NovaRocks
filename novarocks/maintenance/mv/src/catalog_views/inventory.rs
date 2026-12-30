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

mod orphan_storage;
use super::{CoordinatorCatalogFacts, CoordinatorSystemTableFacts, StorageReaderExt};
use crate::storage::{NamedViewStorage, observe_public_view_storage};
use crate::{
    domain::{
        iceberg_guard::inventory::PublicMvViewCursor, lake_rebuild::current_from_storage_documents,
    },
    freshness::MvReadFreshness,
    inventory_dependencies::{
        InventoryDependencies, system_mv_document_error, unavailable_inventory_storage,
        unavailable_view_inventory_item,
    },
    persistence::codec::BindingDocument,
    system_tables::{
        MaterializedViewFacts, MaterializedViewInventory, MaterializedViewStateFacts,
        MvStorageOrphanFacts, MvStorageOrphanInventory,
    },
};
use async_trait::async_trait;
use novarocks_catalog::completion_facts::system_source::InventoryCursor;
use novarocks_catalog::query_catalog::relation::observe_public_view;
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{
    ConnectorCurrentView, ConnectorError, ConnectorErrorKind, ConnectorObjectKind,
    ConnectorTableIdentity, ConnectorViewIdentity,
};
use novarocks_query::system_tables::work_error;
use novarocks_query::system_tables::{
    ListingAccess, MetadataNames, PinnedCatalogListing, StatementSystemTableSource,
    SystemTableError,
};
use novarocks_sql::{
    compiler::SqlCompileError,
    system_table::{SystemTableKeyConstraint, SystemTableKeyValues},
};
use std::sync::Arc;
#[derive(Clone, Copy)]
enum InventoryKind {
    Public {
        freshness: bool,
        definition: bool,
        states: bool,
    },
    OrphanStorage,
}

pub enum InventoryRow {
    Public(Box<MaterializedViewFacts>),
    OrphanStorage(MvStorageOrphanFacts),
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

fn inventory_compile_error(error: SqlCompileError) -> SystemTableError {
    use novarocks_scalar_types::CompileControlError as Control;
    let control = match &error {
        SqlCompileError::Cancelled => Some(Control::Cancelled),
        SqlCompileError::DeadlineExceeded => Some(Control::DeadlineExceeded),
        SqlCompileError::ResourceExhausted => Some(Control::ResourceExhausted),
        SqlCompileError::Analyze(cause) => cause.control_error(),
        _ => None,
    };
    if let Some(control) = control {
        return novarocks_query::system_tables::control_error(control);
    }
    match error.source_failure() {
        Some(cause) => match cause.downcast_ref::<ConnectorError>() {
            Some(connector) => connector.clone().into(),
            None => novarocks_query::system_tables::control_error(Control::Source(cause.clone())),
        },
        None => SystemTableError::Internal(error.to_string()),
    }
}

fn lake_inventory_closed() -> SystemTableError {
    SystemTableError::Internal("original system MV inventory is closed".into())
}

// Check only public names before loading definitions, storage or state. The
// orphan inventory instead requires the unfiltered reference graph.
pub async fn retain_visible_views(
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
impl InventoryCursor<InventoryRow> for LakeMvInventory {
    async fn next(&mut self) -> Result<Option<InventoryRow>, SystemTableError> {
        let source = self.source.upgrade().ok_or_else(lake_inventory_closed)?;
        let context = source.scope.access.connector_context();
        let access = source.access()?;
        let listing = ListingAccess::new(&access, context);
        let window = source
            .scope
            .access
            .capacity()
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
            let typed_context =
                novarocks_query::preparation::request::context_for_planning_pin_typed(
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
        let data_type = novarocks_catalog::statement::connector_data_type(&sql).map_err(error)?;
        columns.push(ConnectorColumnDefinition {
            comment: None,
            name: column.name.clone(),
            data_type,
            nullable: column.value_type.nullable(),
            default: None,
        });
        types.push(column.value_type.value_type().clone());
    }
    connector.validate_mv_storage_properties(original, &columns, &types, context)
}

#[async_trait]
impl crate::system_tables::MaterializedViewSource for CoordinatorSystemTableFacts {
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
        let source = self.reference();
        let dependencies = InventoryDependencies::from_binding(binding)?;
        self.load_names(async move {
            let source = source.upgrade().ok_or_else(lake_inventory_closed)?;
            dependencies
                .resolve(|catalog| {
                    let pin = source.pin(catalog)?;
                    let cpu = source.metadata_cpu(catalog, &pin)?;
                    let request = source
                        .scope
                        .access
                        .connector_context()
                        .clone()
                        .with_metadata_cpu(cpu);
                    let context =
                        novarocks_query::preparation::request::context_for_planning_pin_typed(
                            pin.pin(),
                            request,
                        )?;
                    Ok((pin, context))
                })
                .await
        })
        .await
    }
}

#[async_trait]
trait Observation {
    async fn open_mv_inventory(
        &self,
        kind: InventoryKind,
        keys: &SystemTableKeyConstraint,
    ) -> Result<InventoryBorrow, SystemTableError>;
    async fn qualified_mv_freshness(
        &self,
        pin: &PinnedCatalogListing,
        public: &ConnectorCurrentView,
        current: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    ) -> Result<(&'static str, Option<u64>), SystemTableError>;
    async fn project_mv_public_view(
        &self,
        pin: &PinnedCatalogListing,
        public: ConnectorCurrentView,
        freshness: bool,
        definition: bool,
        states: bool,
    ) -> Result<Option<MaterializedViewFacts>, SystemTableError>;
}
#[async_trait]
impl Observation for CoordinatorSystemTableFacts {
    async fn open_mv_inventory(
        &self,
        kind: InventoryKind,
        keys: &SystemTableKeyConstraint,
    ) -> Result<InventoryBorrow, SystemTableError> {
        let source = self.reference();
        let mut catalog_names = self.catalog_names()?;
        if matches!(kind, InventoryKind::Public { .. }) {
            let access = self.access()?;
            let visible = ListingAccess::new(&access, self.scope.access.connector_context())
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
        self.replace_inventory(inventory);
        Ok(InventoryBorrow {
            source: self
                .reference()
                .upgrade()
                .expect("same original snapshot source"),
        })
    }
    async fn qualified_mv_freshness(
        &self,
        pin: &PinnedCatalogListing,
        public: &ConnectorCurrentView,
        current: &crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    ) -> Result<(&'static str, Option<u64>), SystemTableError> {
        use novarocks_catalog::query_catalog::relation::project_view;
        use novarocks_sql::analyze_error::AnalyzeErrorKind;

        self.scope.access.connector_context().check_active()?;
        // Use the public definition and S already loaded for this row. A fresh
        // name lookup can see a concurrent publication under the same V UUID.
        let view = project_view(
            public.metadata.clone()?,
            pin.pin().clone(),
            &ConnectorTableIdentity {
                catalog_name: public.identity.catalog_name.clone(),
                namespace: public.identity.namespace.clone(),
                table: public.identity.view.clone(),
            },
        )
        .map_err(|error| inventory_compile_error(error.into_compile()))?;
        let catalog = CoordinatorCatalogFacts::new(self.owners.clone(), self.scope.clone());
        let result = catalog
            .storage()
            .qualify_inventory_storage(current, &view.definition)
            .await;
        self.scope.access.connector_context().check_active()?;
        match result {
            Ok((MvReadFreshness::Exact, _)) => Ok(("FRESH", None)),
            Ok((MvReadFreshness::Stale { .. } | MvReadFreshness::Ineligible(_), time)) => {
                Ok(("STALE", time))
            }
            Ok((MvReadFreshness::Unknown { .. } | MvReadFreshness::Unavailable, time)) => {
                Ok(("UNKNOWN", time))
            }
            Err(SqlCompileError::Analyze(cause))
                if cause.control_error().is_none()
                    && matches!(
                        cause.kind(),
                        AnalyzeErrorKind::PermissionDenied
                            | AnalyzeErrorKind::UnavailableImplementation
                    ) =>
            {
                tracing::warn!(view = ?public.identity, %cause, "Cannot assess materialized view freshness");
                Ok(("UNKNOWN", None))
            }
            Err(error) => Err(inventory_compile_error(error)),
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
        use crate::{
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
            last_fresh_ms: None,
            state: None,
        };
        if let Err(error) = &public.metadata {
            row.unavailable = true;
            row.manageability = Some(MvListedManageability::Unavailable(error.to_string()));
        }
        if !(freshness || states) {
            return Ok(Some(row));
        }
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            pin.pin(),
            self.scope
                .access
                .connector_context()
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
                    self.scope.access.connector_context().check_active()?;
                    if freshness && !unavailable_inventory_storage(&error) {
                        return Err(error);
                    }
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
                self.scope.access.connector_context().check_active()?;
                if (freshness && !unavailable_inventory_storage(&error))
                    || matches!(&error, SystemTableError::Connector(cause) if matches!(cause.kind(),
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
            let (status, time) = self.qualified_mv_freshness(pin, &public, &current).await?;
            row.qualified_freshness = Some(status);
            row.last_fresh_ms = time;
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

#[cfg(feature = "test-support")]
/// Supply a fixed catalog name and use the original cursor for every lookup.
pub async fn inventory_row(
    source: &Arc<CoordinatorSystemTableFacts>,
    name: &str,
    freshness: bool,
    states: bool,
) -> Result<MaterializedViewFacts, SystemTableError> {
    let mut keys = SystemTableKeyConstraint::default();
    for (column, key) in [(0, "ice"), (1, "sales"), (2, name)] {
        keys.set_values(
            column,
            SystemTableKeyValues::Values([key.to_owned()].into_iter().collect()),
        );
    }
    let window = source.scope.access.capacity().try_window_alias().unwrap();
    let catalogs = MetadataNames::copy(&window, source.scope.access.connector_context(), || {
        std::iter::once("ice")
    })?;
    let inventory = LakeMvInventory {
        source: Arc::downgrade(source),
        keys,
        catalogs,
        catalog_index: 0,
        scopes: None,
        kind: InventoryKind::Public {
            freshness,
            definition: false,
            states,
        },
    };
    source.replace_inventory(Box::new(inventory));
    let mut rows = InventoryBorrow {
        source: source.clone(),
    };
    Ok(MaterializedViewInventory::next(&mut rows)
        .await?
        .expect("visible MV row"))
}
