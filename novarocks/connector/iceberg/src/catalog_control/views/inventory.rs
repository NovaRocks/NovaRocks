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
use crate::iceberg::NamespaceIdent;
use crate::rest_protocol::http::RequestContext;
use novarocks_connector_api::connector::{
    ConnectorListingPageSize, ConnectorMvInventoryTablePageRequest,
    ConnectorMvStorageReferenceRequest, ConnectorOperationControl, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorTableIdentity};
use novarocks_connector_types::{
    ConnectorIcebergViewVersion, ConnectorMvInventoryTablePage, ConnectorMvStorageReferenceSearch,
};

struct Continuation {
    current: Option<String>,
    seen: HashSet<String>,
}

impl Continuation {
    fn new() -> Self {
        Self {
            current: None,
            seen: HashSet::new(),
        }
    }

    fn accept(
        &mut self,
        next: Option<String>,
        budget: &mut InventoryBudget<'_>,
    ) -> Result<bool, ConnectorError> {
        if let Some(token) = &next {
            if token.is_empty() || self.seen.contains(token) {
                return Err(corrupt(
                    "Iceberg MV inventory returned an empty or repeated page token",
                ));
            }
            budget.charge(token.len())?;
            self.seen.insert(token.clone());
        }
        self.current = next;
        Ok(self.current.is_some())
    }
}

struct InventoryBudget<'a> {
    remaining: usize,
    context: &'a ConnectorRequestContext,
}

impl InventoryBudget<'_> {
    fn charge(&mut self, size: usize) -> Result<(), ConnectorError> {
        self.context.check_active()?;
        self.remaining = self.remaining.checked_sub(size).ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "Iceberg MV inventory exceeds the statement metadata budget",
            )
        })?;
        Ok(())
    }
}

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

fn require_addressable_table_part(value: &str) -> Result<(), ConnectorError> {
    if value.is_empty()
        || matches!(value, "." | "..")
        || value
            .chars()
            .any(|c| c.is_control() || matches!(c, '/' | '\\' | '#' | '?' | '%'))
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Iceberg MV table inventory cannot represent an exact table path",
        ));
    }
    Ok(())
}

pub(super) async fn list_tables(
    provider: &IcebergMetadata,
    request: ConnectorMvInventoryTablePageRequest,
) -> Result<ConnectorMvInventoryTablePage, ConnectorError> {
    let listing = request.listing;
    ensure_request(provider, &listing.namespace.instance_id, &listing.context)?;
    require_addressable_table_part(&listing.namespace.namespace)?;
    let catalog = provider.runtime().novarocks_catalog();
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
                request.page_token.as_deref(),
                listing.page_size.get(),
                &context,
            ),
        )
        .await?;
    if page.next_page_token.is_some() && page.identifiers.len() > listing.page_size.get() {
        return Err(corrupt(
            "Iceberg raw MV table inventory returned an oversized continuing page",
        ));
    }
    let mut tables = Vec::with_capacity(page.identifiers.len());
    for table in page.identifiers {
        listing.context.check_active()?;
        if table.namespace() != &namespace || table.name.is_empty() {
            return Err(corrupt(
                "Iceberg MV inventory returned an out-of-scope table",
            ));
        }
        tables.push(ConnectorTableIdentity {
            instance_id: listing.namespace.instance_id.clone(),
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
    provider: &IcebergMetadata,
    request: novarocks_connector_api::connector::ConnectorTableRequest,
) -> Result<novarocks_connector_types::ConnectorTableObjectId, ConnectorError> {
    ensure_request(provider, &request.table.instance_id, &request.context)?;
    if request.resolution
        != novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "MV inventory identity requires an exact base table",
        ));
    }
    require_addressable_table_part(&request.table.namespace)?;
    require_addressable_table_part(&request.table.table)?;
    let observed = provider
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
    provider: &IcebergMetadata,
    request: ConnectorMvStorageReferenceRequest,
) -> Result<ConnectorMvStorageReferenceSearch, ConnectorError> {
    let target = request.storage;
    let original = &request.context;
    ensure_request(provider, &target.instance_id, original)?;
    if target.namespace.is_empty() || target.table.is_empty() || target.namespace.contains('\u{1f}')
    {
        return Err(corrupt(
            "Iceberg MV reference search received an invalid table name",
        ));
    }
    let catalog = provider.runtime().novarocks_catalog();
    let rest = catalog.rest_view_endpoints().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Iceberg catalog cannot prove complete view reference coverage",
        )
    })?;
    let context = RequestContext::from_connector(original);
    let page_size = ConnectorListingPageSize::DEFAULT.get();
    let admission = catalog.listing_admission();
    let mut budget = InventoryBudget {
        remaining: original.max_total_payload_bytes(),
        context: original,
    };
    let mut pending = vec![None];
    while let Some(parent) = pending.pop() {
        original.check_active()?;
        let mut namespace_pages = Continuation::new();
        let mut seen_namespaces = HashSet::new();
        loop {
            let page = admission
                .run(
                    original,
                    rest.list_inventory_namespaces_page_in(
                        parent.as_ref(),
                        namespace_pages.current.as_deref(),
                        page_size,
                        &context,
                    ),
                )
                .await?;
            if page.namespaces.len() > page_size && page.next_page_token.is_some() {
                return Err(corrupt(
                    "Iceberg MV inventory returned an oversized continuing namespace page",
                ));
            }
            for namespace in page.namespaces {
                budget.charge(
                    namespace.as_ref().iter().map(String::len).sum::<usize>()
                        + std::mem::size_of::<NamespaceIdent>(),
                )?;
                if !valid_namespace_child(&namespace, parent.as_ref())
                    || !seen_namespaces.insert(namespace.clone())
                {
                    return Err(corrupt(
                        "Iceberg MV inventory returned an out-of-scope or repeated namespace",
                    ));
                }
                let mut view_pages = Continuation::new();
                let mut seen_views = HashSet::new();
                loop {
                    let page = admission
                        .run(
                            original,
                            rest.list_inventory_views_page_in(
                                &namespace,
                                view_pages.current.as_deref(),
                                page_size,
                                &context,
                            ),
                        )
                        .await?;
                    if page.identifiers.len() > page_size && page.next_page_token.is_some() {
                        return Err(corrupt(
                            "Iceberg MV inventory returned an oversized continuing view page",
                        ));
                    }
                    for view in page.identifiers {
                        budget.charge(view.name().len() + std::mem::size_of::<String>())?;
                        if view.namespace() != &namespace
                            || view.name().is_empty()
                            || !seen_views.insert(view.name().to_owned())
                        {
                            return Err(corrupt(
                                "Iceberg MV inventory returned an out-of-scope or repeated view",
                            ));
                        }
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
                    if !view_pages.accept(page.next_page_token, &mut budget)? {
                        break;
                    }
                }
                pending.push(Some(namespace));
            }
            if !namespace_pages.accept(page.next_page_token, &mut budget)? {
                break;
            }
        }
    }
    original.check_active()?;
    Ok(ConnectorMvStorageReferenceSearch::CompleteNoReference)
}
