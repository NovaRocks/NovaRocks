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

//! Current view facts and one-page discovery for materialized-view callers.

use super::*;
use crate::catalog::CatalogNamespaceName;
use crate::rest_protocol::http::RequestContext;
use novarocks_connector_api::connector::{
    ConnectorListingMode, ConnectorRequestContext, ConnectorViewPageRequest,
};
use novarocks_connector_types::{
    ConnectorClassifiedViewEntry, ConnectorClassifiedViewPage, ConnectorCurrentView,
    ConnectorIcebergViewVersion, ConnectorStorageTableIdentifier, ConnectorViewCapabilities,
    ConnectorViewListPage,
};

pub(in crate::catalog_control) const MV_CREATE_OPERATION: &str = "novarocks.mv.create-operation";

pub(super) async fn capabilities(
    connector: &IcebergMetadata,
    context: ConnectorRequestContext,
) -> Result<ConnectorViewCapabilities, ConnectorError> {
    context.check_active()?;
    let catalog = connector.runtime().novarocks_catalog();
    let Some(rest) = catalog.rest_view_endpoints() else {
        return Ok(ConnectorViewCapabilities::default());
    };
    rest.view_capabilities(&RequestContext::from_connector(&context))
        .await
}

pub(in crate::catalog_control) async fn observe(
    connector: &IcebergMetadata,
    request: &ConnectorViewRequest,
) -> Result<Option<LoadedViewDocument>, ConnectorError> {
    ensure_request(connector, &request.view.catalog_name, &request.context)?;
    let table =
        CatalogTableName::discovery(request.view.namespace.clone(), request.view.view.clone());
    let result = connector
        .runtime()
        .novarocks_catalog()
        .load_view_document_for_request(table, request.context.clone())
        .await;
    match result {
        Ok(document) => Ok(Some(document)),
        Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
            request.context.check_active()?;
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub(super) async fn load(
    connector: &IcebergMetadata,
    request: ConnectorViewRequest,
) -> Result<Option<ConnectorCurrentView>, ConnectorError> {
    // An HMS GetTable observation covers the shared namespace, including
    // views. There is no independent Iceberg view definition to probe after
    // a miss. A present Hive view was already classified at the table lookup.
    if connector.runtime().control_state().configuration().kind
        == crate::catalog_config::IcebergCatalogKind::Hive
    {
        ensure_request(connector, &request.view.catalog_name, &request.context)?;
        return Ok(None);
    }
    let Some(document) = observe(connector, &request).await? else {
        return Ok(None);
    };
    let view = project_document(request.clone(), &document)?;
    request.context.check_active()?;
    Ok(Some(view))
}

pub(in crate::catalog_control) fn project_document(
    request: ConnectorViewRequest,
    document: &LoadedViewDocument,
) -> Result<ConnectorCurrentView, ConnectorError> {
    match document.decode_response() {
        Ok(metadata) => project(request, &metadata),
        Err(error) => {
            let identity = document.identify()?;
            Ok(ConnectorCurrentView {
                identity: request.view,
                version: identity.version,
                version_timestamp_ms: None,
                kind: connector_object_kind(identity.kind),
                creation_operation: None,
                metadata_location: None,
                storage_catalog_present: identity.storage_catalog_present,
                metadata: Err(error),
            })
        }
    }
}

pub(in crate::catalog_control) fn project(
    request: ConnectorViewRequest,
    metadata: &ViewMetadata,
) -> Result<ConnectorCurrentView, ConnectorError> {
    let version = metadata.current_version();
    let kind = match version.storage_table() {
        Some(storage_table) => storage_table.materialized_view_kind(),
        None => ConnectorObjectKind::View,
    };
    let identity = request.view.clone();
    let definition =
        crate::metadata::with_pure_schema_creation(&request.context.clone(), |creation| {
            materialize_view_metadata(request, metadata, creation)
                .map_err(crate::metadata::metadata_creation_error)
        });
    Ok(ConnectorCurrentView {
        identity,
        version: ConnectorIcebergViewVersion {
            uuid: *metadata.uuid().as_bytes(),
            version_id: version.version_id(),
        },
        version_timestamp_ms: Some(version.timestamp_ms()),
        kind,
        creation_operation: metadata
            .properties()
            .get(MV_CREATE_OPERATION)
            .and_then(|id| uuid::Uuid::parse_str(id).ok())
            .map(|id| {
                novarocks_connector_types::ConnectorMutationOperationId::from_bytes(*id.as_bytes())
            }),
        metadata_location: Some(metadata.metadata_location.clone()),
        storage_catalog_present: version.storage_catalog_present(),
        metadata: definition,
    })
}

pub(super) fn preview(
    definition: &ConnectorViewDefinition,
    storage_table: &ConnectorStorageTableIdentifier,
    context: &ConnectorRequestContext,
) -> Result<Arc<[novarocks_connector_types::ConnectorViewColumn]>, ConnectorError> {
    let (definition, _) = prepare_definition(definition, None, &[], context)?;
    crate::catalog::view_request::owned_storage_table(storage_table).map_err(|error| {
        ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.message())
    })?;
    declaration_columns(&definition.schema, context)
}

pub(in crate::catalog_control) fn declaration_columns(
    schema: &crate::iceberg::spec::Schema,
    context: &ConnectorRequestContext,
) -> Result<Arc<[novarocks_connector_types::ConnectorViewColumn]>, ConnectorError> {
    crate::metadata::with_pure_schema_creation(context, |creation| {
        declaration_projection::columns(schema, creation)
            .map(Into::into)
            .map_err(crate::metadata::metadata_creation_error)
    })
}

pub(super) async fn list(
    connector: &IcebergMetadata,
    request: ConnectorViewPageRequest,
) -> Result<ConnectorViewListPage, ConnectorError> {
    let ConnectorViewPageRequest { listing, mode } = request;
    ensure_request(connector, &listing.namespace.catalog_name, &listing.context)?;
    if listing.namespace.namespace.is_empty() {
        return Err(invalid_view_request(
            "Iceberg view listing has an empty namespace".into(),
        ));
    }
    if matches!(&mode, ConnectorListingMode::Page(Some(token)) if token.is_empty()) {
        return Err(invalid_view_request(
            "Iceberg view listing has an empty page token".into(),
        ));
    }
    let catalog = connector.runtime().novarocks_catalog();
    let rest = catalog.rest_view_endpoints().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "catalog cannot enumerate Iceberg views",
        )
    })?;
    let namespace = crate::catalog::names::namespace_ident(&CatalogNamespaceName::discovery(
        listing.namespace.namespace.clone(),
    ))?;
    let context = RequestContext::from_connector(&listing.context);
    let raw = catalog
        .listing_admission()
        .run(
            &listing.context,
            rest.list_views_page_bytes_in(&namespace, &mode, listing.page_size.get(), &context),
        )
        .await?;
    let page: crate::rest_protocol::wire::ListTablesResponse = serde_json::from_slice(&raw)
        .map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Iceberg REST view page is invalid",
            )
        })?;
    crate::catalog::rest::check_inventory_response(
        &mode,
        listing.page_size,
        page.identifiers.len(),
        page.next_page_token.as_deref(),
    )?;
    let mut names = std::collections::HashSet::with_capacity(page.identifiers.len());
    for view in &page.identifiers {
        listing.context.check_active()?;
        if view.namespace() != &namespace
            || view.name.is_empty()
            || !names.insert(view.name.as_str())
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Iceberg REST catalog returned an invalid or repeated view identifier",
            ));
        }
        if mode == ConnectorListingMode::Complete {
            crate::rest_protocol::binding::SessionBinding::validate_name(view.name())?;
        }
    }
    listing.context.check_active()?;
    Ok(ConnectorViewListPage {
        views: page
            .identifiers
            .into_iter()
            .map(|ident| ConnectorViewIdentity {
                catalog_name: listing.namespace.catalog_name.clone(),
                namespace: listing.namespace.namespace.clone(),
                view: ident.name.into(),
            })
            .collect(),
        next_page_token: page.next_page_token.map(Arc::from),
    })
}

pub(super) async fn classify(
    connector: &IcebergMetadata,
    request: ConnectorViewPageRequest,
) -> Result<ConnectorClassifiedViewPage, ConnectorError> {
    let context = request.listing.context.clone();
    let page = list(connector, request).await?;
    let mut views = Vec::with_capacity(page.views.len());
    for view in page.views {
        context.check_active()?;
        let request = ConnectorViewRequest {
            view: view.clone(),
            context: context.clone(),
        };
        let kind = match observe(connector, &request).await {
            Ok(Some(raw)) => raw.classify(&context).map(connector_object_kind),
            Ok(None) => Err(ConnectorError::new(
                ConnectorErrorKind::NotFound,
                "listed view disappeared before classification",
            )),
            Err(error) => Err(error),
        };
        views.push(ConnectorClassifiedViewEntry { view, kind });
    }
    context.check_active()?;
    Ok(ConnectorClassifiedViewPage {
        views,
        next_page_token: page.next_page_token,
    })
}
