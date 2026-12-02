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
use crate::iceberg::spec::{NestedField, Schema, Type};
use crate::rest_protocol::http::RequestContext;
use crate::rest_protocol::view_metadata::StorageTableIdentifier;
use novarocks_spi::connector::{
    ConnectorClassifiedViewEntry, ConnectorClassifiedViewPage, ConnectorCurrentView,
    ConnectorIcebergViewVersion, ConnectorListingCollector, ConnectorRequestContext,
    ConnectorStorageTableIdentifier, ConnectorViewCapabilities, ConnectorViewListPage,
    ConnectorViewPageRequest,
};
use novarocks_type_contract::CanonicalFactWriter;
use sha2::{Digest, Sha256};

pub(super) async fn capabilities(
    provider: &IcebergMetadata,
    context: ConnectorRequestContext,
) -> Result<ConnectorViewCapabilities, ConnectorError> {
    context.check_active()?;
    let catalog = provider.runtime().novarocks_catalog();
    let Some(rest) = catalog.rest_view_endpoints() else {
        return Ok(ConnectorViewCapabilities::default());
    };
    rest.view_capabilities(&RequestContext::from_connector(&context))
        .await
}

pub(in crate::catalog_control) async fn observe(
    provider: &IcebergMetadata,
    request: &ConnectorViewRequest,
) -> Result<Option<LoadedViewDocument>, ConnectorError> {
    ensure_request(provider, &request.view.instance_id, &request.context)?;
    let table =
        CatalogTableName::discovery(request.view.namespace.clone(), request.view.view.clone());
    let result = provider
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
    provider: &IcebergMetadata,
    request: ConnectorViewRequest,
) -> Result<Option<ConnectorCurrentView>, ConnectorError> {
    let Some(document) = observe(provider, &request).await? else {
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
                storage_catalog_present: identity.storage_catalog_present,
                definition_digest: Err(error.clone()),
                metadata: Err(error),
            })
        }
    }
}

pub(in crate::catalog_control) fn project(
    request: ConnectorViewRequest,
    metadata: &ViewMetadata,
) -> Result<ConnectorCurrentView, ConnectorError> {
    let ident = TableIdent::new(
        NamespaceIdent::new(request.view.namespace.to_string()),
        request.view.view.to_string(),
    );
    let version = metadata.current_version();
    let kind = match version.storage_table() {
        Some(storage_table) => storage_table.materialized_view_kind(),
        None => ConnectorObjectKind::View,
    };
    let definition_digest = trino_view_sql(version, &ident).map(|sql| {
        digest(
            &sql.sql,
            metadata.current_schema(),
            version.default_catalog().map(String::as_str),
            version.default_namespace(),
            version
                .storage_table()
                .map(|storage| (storage, version.storage_catalog_present())),
        )
    });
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
        storage_catalog_present: version.storage_catalog_present(),
        definition_digest,
        metadata: definition,
    })
}

pub(super) fn preview(
    definition: &ConnectorViewDefinition,
    storage_table: &ConnectorStorageTableIdentifier,
    context: &ConnectorRequestContext,
) -> Result<[u8; 32], ConnectorError> {
    let (definition, _) = prepare_definition(definition, None, &[], context)?;
    let storage =
        crate::catalog::view_request::owned_storage_table(storage_table).map_err(|error| {
            ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.message())
        })?;
    Ok(new_definition_digest(&definition, &storage))
}

pub(in crate::catalog_control) fn new_definition_digest(
    definition: &ViewDefinition,
    storage: &StorageTableIdentifier,
) -> [u8; 32] {
    digest(
        &definition.sql,
        &definition.schema,
        definition.default_catalog.as_deref(),
        &definition.default_namespace,
        Some((storage, false)),
    )
}

fn digest(
    sql: &str,
    schema: &Schema,
    catalog: Option<&str>,
    namespace: &NamespaceIdent,
    storage: Option<(&StorageTableIdentifier, bool)>,
) -> [u8; 32] {
    let mut writer = CanonicalFactWriter::new("novarocks.mv.view-definition/v1", 1);
    writer.text(sql);
    writer.sequence(schema.as_struct().fields().len());
    for field in schema.as_struct().fields() {
        field_fact(&mut writer, field);
    }
    writer.boolean(catalog.is_some());
    if let Some(catalog) = catalog {
        writer.text(catalog);
    }
    writer.sequence(namespace.as_ref().len());
    for component in namespace.iter() {
        writer.text(component);
    }
    writer.boolean(storage.is_some());
    if let Some((storage, catalog_present)) = storage {
        writer.sequence(storage.namespace.len());
        for component in &storage.namespace {
            writer.text(component);
        }
        writer.text(&storage.name);
        writer.boolean(catalog_present);
        if catalog_present {
            writer.boolean(storage.catalog.is_some());
            if let Some(catalog) = &storage.catalog {
                writer.text(catalog);
            }
        }
    }
    Sha256::digest(writer.finish()).into()
}

fn field_fact(writer: &mut CanonicalFactWriter, field: &NestedField) {
    writer.text(&field.name);
    writer.boolean(field.required);
    match field.field_type.as_ref() {
        Type::Primitive(kind) => {
            writer.text("primitive");
            writer.text(&kind.to_string());
        }
        Type::Struct(fields) => {
            writer.text("struct");
            writer.sequence(fields.fields().len());
            for child in fields.fields() {
                field_fact(writer, child);
            }
        }
        Type::List(list) => {
            writer.text("list");
            field_fact(writer, &list.element_field);
        }
        Type::Map(map) => {
            writer.text("map");
            field_fact(writer, &map.key_field);
            field_fact(writer, &map.value_field);
        }
        Type::Variant(_) => writer.text("variant"),
    }
}

pub(super) async fn list(
    provider: &IcebergMetadata,
    request: ConnectorViewPageRequest,
) -> Result<ConnectorViewListPage, ConnectorError> {
    let ConnectorViewPageRequest {
        listing,
        page_token,
    } = request;
    ensure_request(provider, &listing.namespace.instance_id, &listing.context)?;
    if listing.namespace.namespace.is_empty() {
        return Err(invalid_view_request(
            "Iceberg view listing has an empty namespace".into(),
        ));
    }
    if page_token.as_deref().is_some_and(str::is_empty) {
        return Err(invalid_view_request(
            "Iceberg view listing has an empty page token".into(),
        ));
    }
    let catalog = provider.runtime().novarocks_catalog();
    let rest = catalog.rest_view_endpoints().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "catalog cannot enumerate Iceberg views",
        )
    })?;
    let namespace = crate::catalog::delegate::namespace_ident(&CatalogNamespaceName::discovery(
        listing.namespace.namespace.clone(),
    ))?;
    let context = RequestContext::from_connector(&listing.context);
    let raw = catalog
        .listing_admission()
        .run(
            &listing.context,
            rest.list_views_page_bytes_in(
                &namespace,
                page_token.as_deref(),
                listing.page_size.get(),
                &context,
            ),
        )
        .await?;
    let page: crate::rest_protocol::wire::ListTablesResponse = serde_json::from_slice(&raw)
        .map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Iceberg REST view page is invalid",
            )
        })?;
    let mut seen = std::collections::HashSet::new();
    if let Some(token) = page_token {
        seen.insert(token.to_string());
    }
    crate::catalog::rest::preflight_rest_page(
        &ConnectorListingCollector::<String>::new(listing.page_size)?,
        page.identifiers.iter().map(|view| view.name.as_str()),
        page.next_page_token.as_deref(),
        &seen,
    )?;
    let mut names = std::collections::HashSet::with_capacity(page.identifiers.len());
    if page.identifiers.iter().any(|view| {
        view.namespace() != &namespace || view.name.is_empty() || !names.insert(view.name.as_str())
    }) {
        return Err(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "Iceberg REST catalog returned an invalid or repeated view identifier",
        ));
    }
    listing.context.check_active()?;
    Ok(ConnectorViewListPage {
        views: page
            .identifiers
            .into_iter()
            .map(|ident| ConnectorViewIdentity {
                instance_id: listing.namespace.instance_id.clone(),
                namespace: listing.namespace.namespace.clone(),
                view: ident.name.into(),
            })
            .collect(),
        next_page_token: page.next_page_token.map(Arc::from),
    })
}

pub(super) async fn classify(
    provider: &IcebergMetadata,
    request: ConnectorViewPageRequest,
) -> Result<ConnectorClassifiedViewPage, ConnectorError> {
    let context = request.listing.context.clone();
    let page = list(provider, request).await?;
    let mut views = Vec::with_capacity(page.views.len());
    for view in page.views {
        context.check_active()?;
        let request = ConnectorViewRequest {
            view: view.clone(),
            context: context.clone(),
        };
        let kind = match observe(provider, &request).await {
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
