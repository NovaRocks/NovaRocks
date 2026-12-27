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

use std::{collections::HashSet, sync::Arc};

use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorDocumentStorage, ConnectorListTablesRequest,
    ConnectorListViewsRequest, ConnectorListingMode, ConnectorListingPageSize,
    ConnectorMvInventoryTablePageRequest, ConnectorOperationControl, ConnectorRequestContext,
    ConnectorTableRequest, ConnectorViewPageRequest, KeyedDocumentReadError, KeyedDocumentView,
    aggregate_state_storage_owner, is_aggregate_state_table_name, is_mv_storage_table_name,
};
use novarocks_connector_types::ConnectorViewIdentity;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorNamespaceIdentity, ConnectorTableIdentity,
    ConnectorTableObjectBindingFailure, ConnectorTableObjectId,
};
use novarocks_mv::persistence::{
    aggregate_state::AggregateStateBinding,
    codec::BindingDocument,
    keyed_documents::{MV_DOCUMENT_OWNER, decode_view_keyed_versions},
};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StorageRole {
    Result {
        bound_state: Option<AggregateStateBinding>,
    },
    State {
        owner: ConnectorTableObjectId,
    },
}

/// Decode only the current result root. A publication may name a different
/// binding and cannot establish the current storage owner.
pub(crate) fn qualified_result_binding(
    view: &KeyedDocumentView,
) -> Result<BindingDocument, ConnectorError> {
    let Some(root) = view
        .roots
        .get(MV_DOCUMENT_OWNER)
        .filter(|root| !root.dangling)
    else {
        return Err(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "MV result storage has an absent or dangling binding root",
        ));
    };
    if !is_mv_storage_table_name(&view.table.table)
        || aggregate_state_storage_owner(&view.slots)?.is_some()
    {
        return Err(inconsistent_ownership());
    }
    let (_, versions) = decode_view_keyed_versions(view, root.identity)
        .map_err(|error| ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string()))?;
    Ok(versions.binding_document)
}

fn inconsistent_ownership() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        "Iceberg private MV table has inconsistent ownership facts",
    )
}

pub(crate) fn qualified_private_role(
    view: &KeyedDocumentView,
) -> Result<Option<StorageRole>, ConnectorError> {
    if view.roots.contains_key(MV_DOCUMENT_OWNER) {
        return Ok(Some(StorageRole::Result {
            bound_state: qualified_result_binding(view)?.aggregate_state,
        }));
    }
    match aggregate_state_storage_owner(&view.slots)? {
        Some(owner)
            if is_aggregate_state_table_name(&view.table.table)
                && owner != view.object_id
                && canonical_iceberg_uuid(&owner) =>
        {
            Ok(Some(StorageRole::State { owner }))
        }
        None => Ok(None),
        Some(_) => Err(inconsistent_ownership()),
    }
}

fn canonical_iceberg_uuid(object: &ConnectorTableObjectId) -> bool {
    std::str::from_utf8(object.as_bytes())
        .ok()
        .is_some_and(|name| {
            uuid::Uuid::parse_str(name).is_ok_and(|uuid| {
                uuid.hyphenated()
                    .encode_lower(&mut uuid::Uuid::encode_buffer())
                    == name
            })
        })
}

pub(crate) fn current_binding_references_state(
    binding: &AggregateStateBinding,
    state: &ConnectorTableObjectId,
) -> bool {
    // An exact UUID still known to the owner's current root blocks cleanup
    // even where an outside actor moved the table from the original name.
    std::str::from_utf8(state.as_bytes())
        .ok()
        .and_then(|value| uuid::Uuid::parse_str(value).ok())
        == Some(binding.table_uuid)
}

fn check_target(
    view: &KeyedDocumentView,
    target: &ConnectorTableIdentity,
    expected: &ConnectorTableObjectId,
) -> Result<(), ConnectorError> {
    if &view.table != target || &view.object_id != expected {
        return Err(ConnectorError::table_object_binding(
            ConnectorTableObjectBindingFailure::Replaced,
            "private MV table no longer matches the original name and UUID",
        ));
    }
    Ok(())
}

// Confirm physical target identity and role before the REST scan, independently
// verify no V references its name in the complete catalog, and recheck the
// original object/role after it. An exact T owner scan must close every raw
// namespace page and preserve the exact owner outcome, including typed refusal.
// The author of the actual purge receives target KeyedDocumentView and any
// owner KeyedDocumentView, consumes their same-lease predicates, and dispatches
// the existing catalog operation only after checking locally observed activity.

pub(crate) struct ConfirmedPrivateMvDrop {
    target: KeyedDocumentView,
    storage_owner: Option<KeyedDocumentView>,
}

impl ConfirmedPrivateMvDrop {
    pub(crate) fn storage_owner(&self) -> Option<&KeyedDocumentView> {
        self.storage_owner.as_ref()
    }
    pub(crate) fn into_parts(self) -> (KeyedDocumentView, Option<KeyedDocumentView>) {
        (self.target, self.storage_owner)
    }
}

fn orphan_refused(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message.into())
}

fn keyed_error(error: KeyedDocumentReadError) -> ConnectorError {
    match error {
        KeyedDocumentReadError::Invalid(error) => error,
        error @ KeyedDocumentReadError::LegacyFormat { .. } => {
            ConnectorError::new(ConnectorErrorKind::Unsupported, error.to_string())
        }
    }
}

async fn read_exact_documents(
    lease: &ConnectorDocumentStorage,
    table: ConnectorTableIdentity,
    expected: ConnectorTableObjectId,
    context: &ConnectorRequestContext,
) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
    let view = lease
        .observe_keyed_documents_async(crate::mv::domain::staged_create::keyed_request(
            lease,
            table.clone(),
            expected.clone(),
            context.clone(),
        ))
        .await?;
    check_target(&view, &table, &expected)?;
    Ok(view)
}

async fn observe_exact_documents(
    lease: &ConnectorDocumentStorage,
    table: ConnectorTableIdentity,
    expected: ConnectorTableObjectId,
    context: &ConnectorRequestContext,
) -> Result<KeyedDocumentView, ConnectorError> {
    read_exact_documents(lease, table, expected, context)
        .await
        .map_err(keyed_error)
}

/// A failed page invalidates this inventory. The caller must discard the
/// entire cursor and its observations on error, including earlier pages.
struct Inventory {
    request: Option<ConnectorListingMode>,
    tokens: HashSet<Arc<str>>,
    names: HashSet<Arc<str>>,
}

impl Inventory {
    fn new(first: ConnectorListingMode) -> Self {
        Self {
            request: Some(first),
            tokens: HashSet::new(),
            names: HashSet::new(),
        }
    }

    fn accept_page(&mut self, next: Option<Arc<str>>, count: usize) -> Result<(), ConnectorError> {
        let mode = self.request.take().expect("inventory request in progress");
        if let Some(token) = next {
            if mode == ConnectorListingMode::Complete
                || token.is_empty()
                || !self.tokens.insert(token.clone())
                || count > ConnectorListingPageSize::DEFAULT.get()
            {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "Invalid continuation in MV inventory",
                ));
            }
            self.request = Some(ConnectorListingMode::Page(Some(token)));
        }
        Ok(())
    }

    fn accept_name(
        &mut self,
        namespace: &ConnectorNamespaceIdentity,
        selected_catalog_name: &novarocks_connector_types::CatalogName,
        schema: &str,
        name: &Arc<str>,
    ) -> Result<(), ConnectorError> {
        if selected_catalog_name != &namespace.catalog_name
            || schema != namespace.namespace.as_ref()
            || name.is_empty()
            || !self.names.insert(name.clone())
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "MV inventory repeated a name or escaped its namespace",
            ));
        }
        Ok(())
    }
}

pub(crate) struct PublicMvViewCursor {
    namespace: Arc<str>,
    page: std::vec::IntoIter<ConnectorViewIdentity>,
    inventory: Inventory,
}

impl PublicMvViewCursor {
    pub(crate) fn new(namespace: &str, mode: ConnectorListingMode) -> Self {
        Self {
            namespace: namespace.into(),
            page: Vec::new().into_iter(),
            inventory: Inventory::new(mode),
        }
    }

    pub(crate) fn has_next_page(&self) -> bool {
        self.inventory.request.is_some()
    }

    /// A background reader creates a fresh context for every page, even
    /// when the previous page contained no names.
    pub(crate) async fn next_page(
        &mut self,
        pin: &ConnectorControlPlanningPin,
        context: &ConnectorRequestContext,
    ) -> Result<Option<Vec<ConnectorViewIdentity>>, ConnectorError> {
        let Some(mode) = self.inventory.request.clone() else {
            return Ok(None);
        };
        context.check_active()?;
        let views = pin.binding().view_metadata().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Catalog lacks a public view inventory",
            )
        })?;
        let namespace = ConnectorNamespaceIdentity {
            catalog_name: pin.binding().descriptor().catalog_name.clone(),
            namespace: self.namespace.clone(),
        };
        let page = views
            .list_view_page(ConnectorViewPageRequest {
                listing: ConnectorListViewsRequest {
                    namespace: namespace.clone(),
                    page_size: ConnectorListingPageSize::DEFAULT,
                    context: context.clone(),
                },
                mode,
            })
            .await?;
        self.inventory
            .accept_page(page.next_page_token, page.views.len())?;
        for item in &page.views {
            context.check_active()?;
            self.inventory.accept_name(
                &namespace,
                &item.catalog_name,
                &item.namespace,
                &item.view,
            )?;
        }
        Ok(Some(page.views))
    }

    pub(crate) async fn next(
        &mut self,
        pin: &ConnectorControlPlanningPin,
        context: &ConnectorRequestContext,
    ) -> Result<Option<ConnectorViewIdentity>, ConnectorError> {
        while self.page.len() == 0 {
            let Some(page) = self.next_page(pin, context).await? else {
                break;
            };
            self.page = page.into_iter();
        }
        Ok(self.page.next())
    }
}

pub(crate) struct RawMvTableCursor {
    namespace: ConnectorNamespaceIdentity,
    current: std::vec::IntoIter<ConnectorTableIdentity>,
    inventory: Inventory,
}

impl RawMvTableCursor {
    pub(crate) fn new(
        pin: &ConnectorControlPlanningPin,
        namespace: &str,
        mode: ConnectorListingMode,
    ) -> Self {
        Self {
            namespace: ConnectorNamespaceIdentity {
                catalog_name: pin.binding().descriptor().catalog_name.clone(),
                namespace: namespace.into(),
            },
            current: Vec::new().into_iter(),
            inventory: Inventory::new(mode),
        }
    }

    pub(crate) async fn next(
        &mut self,
        pin: &ConnectorControlPlanningPin,
        context: &ConnectorRequestContext,
    ) -> Result<Option<ConnectorTableIdentity>, ConnectorError> {
        let inventory = pin
            .binding()
            .view_metadata()
            .ok_or_else(|| orphan_refused("Catalog lacks MV inventory"))?;
        while self.current.len() == 0 {
            let Some(mode) = self.inventory.request.clone() else {
                break;
            };
            context.check_active()?;
            let page = inventory
                .list_mv_inventory_table_page(ConnectorMvInventoryTablePageRequest {
                    listing: ConnectorListTablesRequest {
                        namespace: self.namespace.clone(),
                        page_size: ConnectorListingPageSize::DEFAULT,
                        context: context.clone(),
                    },
                    mode,
                })
                .await?;
            self.inventory
                .accept_page(page.next_page_token, page.tables.len())?;
            for table in &page.tables {
                context.check_active()?;
                self.inventory.accept_name(
                    &self.namespace,
                    &table.catalog_name,
                    &table.namespace,
                    &table.table,
                )?;
            }
            self.current = page.tables.into_iter();
        }
        Ok(self.current.next())
    }
}

#[cfg(test)]
mod tests;

async fn find_same_namespace_owner(
    pin: &ConnectorControlPlanningPin,
    lease: &ConnectorDocumentStorage,
    target: &ConnectorTableIdentity,
    owner: &ConnectorTableObjectId,
    context: &ConnectorRequestContext,
) -> Result<Option<KeyedDocumentView>, ConnectorError> {
    let inventory = pin
        .binding()
        .view_metadata()
        .ok_or_else(|| orphan_refused("Catalog lacks MV inventory"))?;
    let mut cursor = RawMvTableCursor::new(pin, &target.namespace, ConnectorListingMode::Complete);
    let mut found = None;
    while let Some(table) = cursor.next(pin, context).await? {
        context.check_active()?;
        // A manually renamed S may be in the same namespace under an
        // ordinary name. Only an all-name inventory can prove absence.
        let observed = inventory
            .observe_mv_inventory_table_id(ConnectorTableRequest {
                table: table.clone(),
                resolution:
                    novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
                context: context.clone(),
            })
            .await?;
        if &observed == owner {
            let view = observe_exact_documents(lease, table, observed, context).await?;
            if found.replace(view).is_some() {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "Iceberg MV state owner has more than one catalog identity",
                ));
            }
        }
    }
    Ok(found)
}

pub(crate) async fn confirm_private_mv_drop(
    pin: &ConnectorControlPlanningPin,
    target: &ConnectorTableIdentity,
    expected: &ConnectorTableObjectId,
    context: ConnectorRequestContext,
) -> Result<ConfirmedPrivateMvDrop, ConnectorError> {
    use novarocks_connector_api::connector::ConnectorMvStorageReferenceRequest;
    use novarocks_connector_types::ConnectorMvStorageReferenceSearch;
    let context =
        novarocks_query::preparation::request::context_for_planning_pin_typed(pin, context)?;
    let lease = pin.derive_document_storage_lease()?;
    let before =
        observe_exact_documents(&lease, target.clone(), expected.clone(), &context).await?;
    let role = qualified_private_role(&before)?.ok_or_else(|| {
        orphan_refused("The reserved table name has no exact NovaRocks MV storage ownership")
    })?;
    let inventory = pin
        .binding()
        .view_metadata()
        .ok_or_else(|| orphan_refused("Catalog lacks MV inventory"))?;
    if let ConnectorMvStorageReferenceSearch::Referenced {
        namespace, view, ..
    } = inventory
        .find_mv_storage_reference(ConnectorMvStorageReferenceRequest {
            storage: target.clone(),
            context: context.clone(),
        })
        .await?
    {
        return Err(orphan_refused(format!(
            "Private MV storage is referenced by view {}.{}",
            namespace.join("."),
            view
        )));
    }
    let storage_owner = match &role {
        StorageRole::Result { .. } => None,
        StorageRole::State { owner } => {
            let observed = find_same_namespace_owner(pin, &lease, target, owner, &context).await?;
            let observed = match observed {
                Some(owner_view) => Some(
                    observe_exact_documents(
                        &lease,
                        owner_view.table,
                        owner_view.object_id,
                        &context,
                    )
                    .await?,
                ),
                None => None,
            };
            if let Some(observed) = &observed {
                let root = observed
                    .roots
                    .get(MV_DOCUMENT_OWNER)
                    .filter(|root| !root.dangling)
                    .ok_or_else(|| {
                        orphan_refused(
                            "The aggregate state owner has no proven current MV binding root",
                        )
                    })?;
                let (_, versions) =
                    decode_view_keyed_versions(observed, root.identity).map_err(|error| {
                        ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string())
                    })?;
                if versions
                    .binding_document
                    .aggregate_state
                    .as_ref()
                    .is_some_and(|bound| current_binding_references_state(bound, &before.object_id))
                {
                    return Err(orphan_refused(
                        "Private aggregate state is still referenced by its storage owner's current root",
                    ));
                }
            }
            observed
        }
    };
    let after = observe_exact_documents(&lease, target.clone(), expected.clone(), &context).await?;
    if after.metadata_version != before.metadata_version
        || qualified_private_role(&after)? != Some(role)
    {
        return Err(orphan_refused(
            "Private MV storage changed during its deletion preflight",
        ));
    }
    context.check_active()?;
    Ok(ConfirmedPrivateMvDrop {
        target: after,
        storage_owner,
    })
}

pub(crate) async fn recheck_ordinary_cascade_table(
    pin: &ConnectorControlPlanningPin,
    table: &ConnectorTableIdentity,
    expected: ConnectorTableObjectId,
    context: &ConnectorRequestContext,
) -> Result<bool, ConnectorError> {
    let lease = pin.derive_document_storage_lease()?;
    match observe_exact_documents(&lease, table.clone(), expected, context).await {
        Ok(observed) => {
            if super::is_materialized_view_documents(&observed)
                || aggregate_state_storage_owner(&observed.slots)?.is_some()
            {
                return Err(orphan_refused(
                    "Iceberg CASCADE table changed storage category after inventory",
                ));
            }
            Ok(true)
        }
        Err(error)
            if error.kind() == ConnectorErrorKind::NotFound
                && error.table_object_binding_failure()
                    != Some(ConnectorTableObjectBindingFailure::Replaced) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

pub(crate) enum IcebergCascadeChild {
    MaterializedView(Box<novarocks_connector_types::ConnectorCurrentView>),
    View {
        identity: ConnectorViewIdentity,
        version: novarocks_connector_types::ConnectorIcebergViewVersion,
    },
    Table {
        table: ConnectorTableIdentity,
        object_id: ConnectorTableObjectId,
    },
}

pub(crate) struct PreparedNamespaceCascade {
    pub(crate) operation_id: novarocks_connector_types::ConnectorMutationOperationId,
    pub(crate) children: Vec<IcebergCascadeChild>,
}

/// Enumerated children in MV, ordinary view and ordinary table order.
/// Reserved storage names and current MV roots never authorize independent
/// table removal. Closing the entire scope before applying any mutation
/// prevents known lookup, pagination and classification failures from
/// dispatching a partial cascade.
pub(crate) async fn prepare_namespace_cascade(
    pin: &ConnectorControlPlanningPin,
    namespace: ConnectorNamespaceIdentity,
    if_exists: bool,
    context: ConnectorRequestContext,
) -> Result<Option<PreparedNamespaceCascade>, ConnectorError> {
    use crate::catalog_application::query_catalog::relation::observe_public_view;
    use novarocks_connector_api::connector::{
        ConnectorCatalogMutationOperation, ConnectorNamespaceRequest,
    };
    use novarocks_connector_types::ConnectorMutationOperationId;
    use novarocks_connector_types::{ConnectorObjectKind, DropPolicy};
    let context =
        novarocks_query::preparation::request::context_for_planning_pin_typed(pin, context)?;
    if namespace.catalog_name != pin.binding().descriptor().catalog_name {
        return Err(orphan_refused(
            "Iceberg CASCADE must use its original catalog binding",
        ));
    }
    let operation_id = ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes());
    pin.derive_mutation_lease()?.admit_operation(
        operation_id,
        ConnectorCatalogMutationOperation::DropNamespace {
            namespace: namespace.clone(),
            policy: if if_exists {
                DropPolicy::NoOpIfMissing
            } else {
                DropPolicy::FailIfMissing
            },
        },
        context.clone(),
    )?;
    if !pin
        .binding()
        .metadata()
        .namespace_exists_async(ConnectorNamespaceRequest {
            namespace: namespace.clone(),
            context: context.clone(),
        })
        .await?
    {
        return if if_exists {
            Ok(None)
        } else {
            Err(ConnectorError::new(
                ConnectorErrorKind::NotFound,
                "Iceberg CASCADE namespace is absent",
            ))
        };
    }
    let mut mvs = Vec::new();
    let mut views = Vec::new();
    let mut tables = Vec::new();
    let mut local_storage = HashSet::new();
    let mut view_cursor =
        PublicMvViewCursor::new(&namespace.namespace, ConnectorListingMode::Complete);
    while let Some(identity) = view_cursor.next(pin, &context).await? {
        let view = observe_public_view(pin, identity, context.clone(), None)
            .await?
            .ok_or_else(|| {
                orphan_refused("Listed Iceberg view disappeared during CASCADE preflight")
            })?;
        if view.version_timestamp_ms.is_none() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Iceberg CASCADE could not classify the complete original view metadata",
            ));
        }
        context.check_active()?;
        match &view.kind {
            ConnectorObjectKind::MaterializedView { storage_table } => {
                if storage_table.catalog.is_none()
                    && storage_table.namespace.as_ref() == [namespace.namespace.clone()]
                {
                    local_storage.insert(storage_table.name.clone());
                }
                mvs.push(IcebergCascadeChild::MaterializedView(Box::new(view)));
            }
            ConnectorObjectKind::View => views.push(IcebergCascadeChild::View {
                identity: view.identity,
                version: view.version,
            }),
            ConnectorObjectKind::Table => unreachable!("public view observer excludes tables"),
        }
    }
    let inventory = pin
        .binding()
        .view_metadata()
        .ok_or_else(|| orphan_refused("Catalog lacks MV inventory"))?;
    let lease = pin.derive_document_storage_lease()?;
    let mut table_cursor =
        RawMvTableCursor::new(pin, &namespace.namespace, ConnectorListingMode::Complete);
    while let Some(table) = table_cursor.next(pin, &context).await? {
        context.check_active()?;
        // Iceberg validates the address of every listed child before returning the complete list.
        if is_mv_storage_table_name(&table.table)
            || is_aggregate_state_table_name(&table.table)
            || local_storage.contains(&table.table)
        {
            continue;
        }
        let object_id = inventory
            .observe_mv_inventory_table_id(ConnectorTableRequest {
                table: table.clone(),
                resolution:
                    novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
                context: context.clone(),
            })
            .await?;
        context.check_active()?;
        match read_exact_documents(&lease, table.clone(), object_id.clone(), &context).await {
            Ok(observed)
                if super::is_materialized_view_documents(&observed)
                    || aggregate_state_storage_owner(&observed.slots)?.is_some() =>
            {
                return Err(orphan_refused(format!(
                    "Schema contains a protected managed table '{}.{}.{}'",
                    table.catalog_name.as_str(),
                    table.namespace,
                    table.table
                )));
            }
            Ok(_) => tables.push(IcebergCascadeChild::Table { table, object_id }),
            Err(error) => return Err(keyed_error(error)),
        }
    }
    context.check_active()?;
    mvs.extend(views);
    mvs.extend(tables);
    Ok(Some(PreparedNamespaceCascade {
        operation_id,
        children: mvs,
    }))
}
