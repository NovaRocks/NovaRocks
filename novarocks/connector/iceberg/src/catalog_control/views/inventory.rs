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

use super::{IcebergMetadata, ensure_request};
use crate::catalog::rest::check_inventory_response;
use crate::iceberg::NamespaceIdent;
use crate::rest_protocol::binding::SessionBinding;
use crate::rest_protocol::http::RequestContext;
use novarocks_connector_api::connector::{
    ConnectorListingMode, ConnectorListingPageSize, ConnectorMvInventoryTablePageRequest,
    ConnectorMvStorageReferenceRequest, ConnectorOperationControl,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorTableIdentity};
use novarocks_connector_types::{
    ConnectorIcebergViewVersion, ConnectorMvInventoryTablePage, ConnectorMvStorageReferenceSearch,
};

fn corrupt(message: &'static str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message)
}

fn valid_namespace_child(child: &NamespaceIdent, parent: Option<&NamespaceIdent>) -> bool {
    let parts = child.as_ref();
    let parent = parent.map_or(&[][..], |parent| parent.as_ref().as_slice());
    parts.len() == parent.len().saturating_add(1)
        && parts.starts_with(parent)
        && parts
            .iter()
            .all(|name| !name.is_empty() && !name.contains('\u{1f}'))
}

pub(super) async fn list_tables(
    connector: &IcebergMetadata,
    request: ConnectorMvInventoryTablePageRequest,
) -> Result<ConnectorMvInventoryTablePage, ConnectorError> {
    let listing = request.listing;
    ensure_request(connector, &listing.namespace.catalog_name, &listing.context)?;
    let catalog = connector.runtime().novarocks_catalog();
    let rest = catalog.rest_view_endpoints().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Iceberg catalog cannot enumerate raw MV storage tables",
        )
    })?;
    let namespace = NamespaceIdent::new(listing.namespace.namespace.to_string());
    let context = RequestContext::from_connector(&listing.context);
    let page = catalog
        .listing_admission()
        .run(
            &listing.context,
            rest.list_inventory_tables_page_in(
                &namespace,
                &request.mode,
                listing.page_size.get(),
                &context,
            ),
        )
        .await?;
    check_inventory_response(
        &request.mode,
        listing.page_size,
        page.identifiers.len(),
        page.next_page_token.as_deref(),
    )?;
    let mut names = HashSet::new();
    let mut tables = Vec::with_capacity(page.identifiers.len());
    for table in &page.identifiers {
        listing.context.check_active()?;
        if table.namespace() != &namespace || table.name.is_empty() || !names.insert(table.name()) {
            return Err(corrupt(
                "Iceberg MV inventory returned an out-of-scope or repeated table",
            ));
        }
        // CASCADE may skip protected storage names without loading them.
        // Refuse an unaddressable entry before returning any deletion evidence.
        if request.mode == ConnectorListingMode::Complete {
            SessionBinding::validate_name(table.name())?;
        }
    }
    for table in page.identifiers {
        listing.context.check_active()?;
        tables.push(ConnectorTableIdentity {
            catalog_name: listing.namespace.catalog_name.clone(),
            namespace: listing.namespace.namespace.clone(),
            table: table.name.into(),
        });
    }
    Ok(ConnectorMvInventoryTablePage {
        tables,
        next_page_token: page.next_page_token.map(Arc::from),
    })
}

pub(super) async fn observe_table_id(
    connector: &IcebergMetadata,
    request: novarocks_connector_api::connector::ConnectorTableRequest,
) -> Result<novarocks_connector_types::ConnectorTableObjectId, ConnectorError> {
    ensure_request(connector, &request.table.catalog_name, &request.context)?;
    if request.resolution
        != novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "MV inventory identity requires an exact base table",
        ));
    }
    let observed = connector
        .runtime()
        .observe_discovery_table(
            &request.table.namespace,
            &request.table.table,
            &request.context,
        )
        .await?;
    crate::document_storage::observation::table_object_id(observed.into_table().metadata())
}

fn could_name_same_table(reference: &str, exact: &str) -> bool {
    use novarocks_catalog_types::naming::normalize_identifier;
    reference == exact
        || normalize_identifier(reference)
            .ok()
            .zip(normalize_identifier(exact).ok())
            .is_some_and(|(reference, exact)| reference == exact)
}

// Orchestrate exact original catalog calls. Retain no FE dot-joined identity.
// The caller owns the original operation context and qualified service binding.
pub(super) async fn find_current_ref(
    connector: &IcebergMetadata,
    request: ConnectorMvStorageReferenceRequest,
) -> Result<ConnectorMvStorageReferenceSearch, ConnectorError> {
    let target = request.storage;
    let original = &request.context;
    ensure_request(connector, &target.catalog_name, original)?;
    if target.namespace.is_empty() || target.table.is_empty() || target.namespace.contains('\u{1f}')
    {
        return Err(corrupt(
            "Iceberg MV reference search received an invalid table name",
        ));
    }
    let catalog = connector.runtime().novarocks_catalog();
    let rest = catalog.rest_view_endpoints().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Iceberg catalog cannot prove complete view reference coverage",
        )
    })?;
    let context = RequestContext::from_connector(original);
    let page_size = ConnectorListingPageSize::DEFAULT;
    let admission = catalog.listing_admission();
    let mode = ConnectorListingMode::Complete;
    let mut pending = vec![None];
    while let Some(parent) = pending.pop() {
        original.check_active()?;
        let children = admission
            .run(
                original,
                rest.list_inventory_namespaces_page_in(
                    parent.as_ref(),
                    &mode,
                    page_size.get(),
                    &context,
                ),
            )
            .await?;
        check_inventory_response(
            &mode,
            page_size,
            children.namespaces.len(),
            children.next_page_token.as_deref(),
        )?;
        let mut seen_namespaces = HashSet::new();
        for namespace in &children.namespaces {
            original.check_active()?;
            if !valid_namespace_child(namespace, parent.as_ref())
                || !seen_namespaces.insert(namespace)
            {
                return Err(corrupt(
                    "Iceberg MV inventory returned an out-of-scope or repeated namespace",
                ));
            }
            SessionBinding::validate_namespace(namespace)?;
        }
        for namespace in children.namespaces {
            original.check_active()?;
            let page = admission
                .run(
                    original,
                    rest.list_inventory_views_page_in(&namespace, &mode, page_size.get(), &context),
                )
                .await?;
            check_inventory_response(
                &mode,
                page_size,
                page.identifiers.len(),
                page.next_page_token.as_deref(),
            )?;
            let mut seen_views = HashSet::new();
            for view in &page.identifiers {
                original.check_active()?;
                if view.namespace() != &namespace
                    || view.name().is_empty()
                    || !seen_views.insert(view.name())
                {
                    return Err(corrupt(
                        "Iceberg MV inventory returned an out-of-scope or repeated view",
                    ));
                }
                SessionBinding::validate_name(view.name())?;
            }
            for view in page.identifiers {
                original.check_active()?;
                let doc = admission
                    .run(original, rest.load_view_document_in(&view, &context))
                    .await?;
                let observed = doc.decode(original)?;
                let version = observed.current_version();
                let Some(storage) = version.storage_table() else {
                    continue;
                };
                if let [schema] = storage.namespace.as_slice()
                    && could_name_same_table(schema, &target.namespace)
                    && could_name_same_table(&storage.name, &target.table)
                {
                    if storage.catalog.is_some()
                        || schema != target.namespace.as_ref()
                        || storage.name != target.table.as_ref()
                    {
                        return Err(ConnectorError::new(
                            ConnectorErrorKind::Unsupported,
                            "A possible MV storage reference cannot be resolved to an exact local table",
                        ));
                    }
                    return Ok(ConnectorMvStorageReferenceSearch::Referenced {
                        namespace: namespace
                            .as_ref()
                            .iter()
                            .map(|part| Arc::from(part.as_str()))
                            .collect(),
                        view: Arc::from(view.name()),
                        version: ConnectorIcebergViewVersion {
                            uuid: *observed.uuid().as_bytes(),
                            version_id: version.version_id(),
                        },
                    });
                }
            }
            pending.push(Some(namespace));
        }
    }
    original.check_active()?;
    Ok(ConnectorMvStorageReferenceSearch::CompleteNoReference)
}

#[cfg(test)]
#[path = "inventory/tests/mod.rs"]
mod tests;
