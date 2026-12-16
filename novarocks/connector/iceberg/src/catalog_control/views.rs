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

use std::collections::HashMap;
use std::sync::Arc;

use novarocks_catalog_types::naming::{normalize_catalog_name, normalize_identifier};
use novarocks_connector_types::{ConnectorViewColumn, ConnectorViewDefinition};

#[cfg(test)]
use crate::catalog::CatalogNamespaceName;
use crate::catalog::CatalogTableName;
#[cfg(test)]
use crate::catalog::error::CatalogOutcome;
pub(crate) use crate::catalog::view_request::VIEW_DIALECT_TRINO;
use crate::catalog::view_request::ViewDefinition;
#[cfg(test)]
use crate::catalog::view_request::{ValidatedViewReplace, ViewCreate};
use crate::iceberg::{NamespaceIdent, TableIdent};
use crate::metadata_context::IcebergMetadataContext;
use crate::rest_protocol::endpoints::LoadedViewDocument;
use crate::rest_protocol::view_metadata::{
    SqlViewRepresentation, ViewMetadata, ViewObjectKind, ViewRepresentation, ViewVersion,
};

#[path = "views/async_listing.rs"]
pub(crate) mod async_listing;
#[path = "views/current.rs"]
pub(super) mod current;
#[path = "views/declaration_projection.rs"]
mod declaration_projection;
#[path = "views/inventory.rs"]
mod inventory;
#[path = "views/version_identity.rs"]
mod version_identity;

const NOVAROCKS_ENGINE_NAME: &str = "novarocks";

/// Poll one catalog call on the generation's runtime.
///
/// The bridge wraps the request, so a bridge failure says nothing about
/// whether the request reached the catalog. Reads have no publication frontier,
/// so `Unavailable` is the honest answer here.
fn bridge<F, T>(runtime: &IcebergMetadataContext, future: F) -> Result<T, ConnectorError>
where
    F: std::future::Future<Output = Result<T, ConnectorError>> + Send + 'static,
    T: Send + 'static,
{
    runtime
        .resources()
        .catalog_runtime()
        .block_on(future)
        .map_err(|error| {
            ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                format!("Iceberg catalog runtime bridge: {error}"),
            )
        })?
}

fn view_ident(namespace: &str, view: &str) -> Result<(NamespaceIdent, TableIdent), String> {
    let namespace = normalize_identifier(namespace)?;
    let view = normalize_identifier(view)?;
    let ident = TableIdent::from_strs([namespace.as_str(), view.as_str()])
        .map_err(|error| format!("build view identity: {error}"))?;
    Ok((NamespaceIdent::new(namespace), ident))
}

fn novarocks_source_context(
    definition: &ConnectorViewDefinition,
) -> Result<(String, NamespaceIdent), String> {
    if definition.dialect != ConnectorViewDialect::Trino {
        return Err("unsupported SQL dialect for NovaRocks Iceberg view creation".to_string());
    }
    if definition.raw_sql.is_empty() {
        return Err("NovaRocks Iceberg view source SQL is empty".to_string());
    }
    let source_catalog = definition
        .default_catalog
        .as_ref()
        .ok_or_else(|| "NovaRocks Iceberg view source is missing default catalog".to_string())?;
    let source_catalog = normalize_catalog_name(source_catalog)
        .map_err(|error| format!("normalize NovaRocks view source catalog: {error}"))?;
    let source_namespace = normalize_identifier(&definition.default_namespace)
        .map_err(|error| format!("normalize NovaRocks view source namespace: {error}"))?;
    Ok((source_catalog, NamespaceIdent::new(source_namespace)))
}

pub(super) fn prepare_definition(
    definition: &ConnectorViewDefinition,
    comment: Option<&str>,
    extra_properties: &[(String, String)],
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(ViewDefinition, HashMap<String, String>), ConnectorError> {
    crate::metadata::with_pure_schema_creation(context, |creation| {
        let invalid = |message| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);
        let (source_catalog, source_namespace) =
            novarocks_source_context(definition).map_err(invalid)?;
        definition
            .validate_output_declaration()
            .map_err(|message| invalid(message.to_owned()))?;
        let schema = declaration_projection::schema(definition, creation)
            .map_err(crate::metadata::metadata_creation_error)?;
        let summary = HashMap::from([("engine-name".to_owned(), NOVAROCKS_ENGINE_NAME.to_owned())]);
        // The summary and this exact schema publish in one version operation.
        let mut properties = extra_properties.iter().cloned().collect::<HashMap<_, _>>();
        if let Some(comment) = comment
            && properties
                .insert("comment".to_string(), comment.to_string())
                .is_some()
        {
            return Err(invalid(
                "duplicate Iceberg view comment property".to_string(),
            ));
        }
        let timestamp_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| invalid(format!("system clock before epoch: {error}")))?
            .as_millis() as i64;
        let definition = ViewDefinition {
            schema,
            sql: definition.raw_sql.to_string(),
            summary,
            default_catalog: Some(source_catalog),
            default_namespace: source_namespace,
            timestamp_ms,
        };
        Ok((definition, properties))
    })
}

#[cfg(test)]
pub(crate) fn create_view(
    runtime: &IcebergMetadataContext,
    namespace: &str,
    view: &str,
    definition: &ConnectorViewDefinition,
    comment: Option<&str>,
    replace: bool,
    extra_properties: &[(String, String)],
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<CatalogOutcome<crate::catalog::transaction::CommitProof>, String> {
    let (namespace_ident, ident) = view_ident(namespace, view)?;
    let owner = Arc::clone(runtime.novarocks_catalog());

    let target = CatalogTableName::from_identifier(&ident);
    let operation = if replace {
        crate::catalog::admission::CatalogOperation::ReplaceView
    } else {
        crate::catalog::admission::CatalogOperation::CreateView
    };
    if let Err(reason) = owner.admit_operation(&operation, &target.into()) {
        return Ok(CatalogOutcome::Unsupported(reason));
    }
    let (definition, properties) =
        prepare_definition(definition, comment, extra_properties, context)
            .map_err(|error| error.to_string())?;
    if replace {
        let target = CatalogTableName::new(ident.namespace().to_url_string(), ident.name());
        let current = runtime
            .resources()
            .catalog_runtime()
            .block_on({
                let owner = Arc::clone(&owner);
                let context = context.clone();
                async move { owner.load_view_document(target).await?.decode(&context) }
            })?
            .map_err(|error| match error.kind() {
                ConnectorErrorKind::NotFound => format!("unknown view: {ident}"),
                _ => format!("load Iceberg view {ident}: {error}"),
            })?;
        // Semantic validation precedes send: a refusal here is certain,
        // while the same refusal from the server would be an unknown outcome.
        let replace = match ValidatedViewReplace::validate(
            ident,
            &current,
            definition,
            properties,
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
        ) {
            Ok(replace) => replace,
            Err(failure) => return Ok(CatalogOutcome::KnownUncommitted { failure }),
        };
        return publish_view_fixture(
            runtime,
            crate::catalog::catalog_request::CatalogPublicationRequest::ReplaceView(replace),
        );
    }

    let creation = match ViewCreate::validate(ident.name.clone(), definition, properties, None) {
        Ok(creation) => creation,
        Err(message) => return Ok(locally_refused(message)),
    };
    let namespace = CatalogNamespaceName::new(namespace_ident.to_url_string());
    publish_view_fixture(
        runtime,
        crate::catalog::catalog_request::CatalogPublicationRequest::CreateView {
            namespace,
            creation,
        },
    )
}

/// A view mutation refused before send is known not to have committed.
#[cfg(test)]
fn locally_refused(message: String) -> CatalogOutcome<crate::catalog::transaction::CommitProof> {
    CatalogOutcome::uncommitted(
        novarocks_connector_api::connector::ConnectorMutationFailureKind::InvalidRequest,
        message,
    )
}

/// Load a view. The owner's error reaches the caller with its kind intact:
/// a catalog that cannot hold views answers `Unsupported`, which callers read
/// as "no such view". Only failures this module produces itself are
/// classified from their text.
pub(crate) fn load_view(
    runtime: &IcebergMetadataContext,
    namespace: &str,
    view: &str,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<ViewMetadata, ConnectorError> {
    load_view_metadata_for_request(runtime, namespace, view, context)
}

pub(super) fn load_view_metadata_for_request(
    runtime: &IcebergMetadataContext,
    namespace: &str,
    view: &str,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<ViewMetadata, ConnectorError> {
    load_required_view_document_for_request(runtime, namespace, view, context)?.decode(context)
}

pub(super) fn load_view_document_for_request(
    runtime: &IcebergMetadataContext,
    namespace: &str,
    view: &str,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<Option<LoadedViewDocument>, ConnectorError> {
    match load_required_view_document_for_request(runtime, namespace, view, context) {
        Ok(document) => Ok(Some(document)),
        Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
            context.check_active()?;
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn load_required_view_document_for_request(
    runtime: &IcebergMetadataContext,
    namespace: &str,
    view: &str,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<LoadedViewDocument, ConnectorError> {
    let (_, ident) = view_ident(namespace, view).map_err(invalid_view_request)?;
    let owner = std::sync::Arc::clone(runtime.novarocks_catalog());
    let target =
        crate::catalog::CatalogTableName::new(ident.namespace().to_url_string(), ident.name());
    let context = context.clone();
    runtime
        .resources()
        .catalog_runtime()
        .block_on(async move { owner.load_view_document_for_request(target, context).await })
        .map_err(unavailable)?
        .map_err(|error| match error.kind() {
            // Absence is read from the error's kind. The owner classifies it,
            // so there is nothing here to recognize by substring.
            ConnectorErrorKind::NotFound => ConnectorError::new(
                ConnectorErrorKind::NotFound,
                format!("unknown view: {ident}"),
            ),
            _ => error,
        })
}

pub(super) async fn load_view_metadata_for_request_async(
    runtime: &IcebergMetadataContext,
    namespace: &str,
    view: &str,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<ViewMetadata, ConnectorError> {
    let (_, ident) = view_ident(namespace, view).map_err(invalid_view_request)?;
    let target = CatalogTableName::new(ident.namespace().to_url_string(), ident.name());
    observe_view_metadata_async(runtime, target, context).await
}

async fn observe_view_metadata_async(
    runtime: &IcebergMetadataContext,
    target: CatalogTableName,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<ViewMetadata, ConnectorError> {
    let owner = std::sync::Arc::clone(runtime.novarocks_catalog());
    owner
        .load_view_document_for_request(target.clone(), context.clone())
        .await
        .map_err(|error| match error.kind() {
            ConnectorErrorKind::NotFound => ConnectorError::new(
                ConnectorErrorKind::NotFound,
                format!("unknown view: {target}"),
            ),
            _ => error,
        })?
        .decode(context)
}

#[cfg(test)]
fn publish_view_fixture(
    runtime: &IcebergMetadataContext,
    request: crate::catalog::catalog_request::CatalogPublicationRequest,
) -> Result<CatalogOutcome<crate::catalog::transaction::CommitProof>, String> {
    let publication = runtime.clone();
    runtime.resources().catalog_runtime().block_on(async move {
        crate::catalog::admission_test_support::publish_catalog_fixture(
            &publication,
            novarocks_connector_types::ProviderBindingEpoch::from_bytes([68; 16]),
            request,
        )
        .await
    })
}

/// Whether the view exists.
///
/// A catalog that cannot answer says so. This used to short-circuit to
/// `Ok(false)` whenever the generation had no REST client, which turned
/// "this catalog cannot hold views" into "this catalog says there is no such
/// view" — the same sentence a caller gets for a name that genuinely is not a
/// view. Callers that only want a hint may still treat `Unsupported` as "not a
/// view"; callers that need an authoritative answer now get to know they did
/// not receive one.
pub(crate) fn view_exists(
    runtime: &IcebergMetadataContext,
    namespace: &str,
    view: &str,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<bool, ConnectorError> {
    let catalog = Arc::clone(runtime.novarocks_catalog());
    let name = crate::catalog::CatalogTableName::new(namespace, view);
    let context = context.clone();
    bridge(runtime, async move {
        catalog.view_exists_for_request(name, context).await
    })
}

/// Enumerate views in a namespace.
///
/// This used to return an empty vector whenever the generation had no REST
/// client, with the reasoning that a catalog which cannot create views holds
/// none. That is true of the catalog and false of the answer: an empty list is
/// indistinguishable from an authoritative "no views here", and
/// `DROP DATABASE ... FORCE` consumed it as exactly that. It now reports what
/// the catalog actually said.
///
/// The listing is refused as a whole when it would exceed `bound`.
pub(crate) fn list_views(
    runtime: &IcebergMetadataContext,
    namespace: &str,
    bound: novarocks_connector_api::connector::ConnectorListingPageSize,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<Vec<String>, ConnectorError> {
    let catalog = Arc::clone(runtime.novarocks_catalog());
    let name = crate::catalog::CatalogNamespaceName::new(namespace);
    let context = context.clone();
    bridge(runtime, async move {
        catalog.list_views_for_request(name, context, bound).await
    })
}

fn trino_view_sql<'a>(
    version: &'a ViewVersion,
    ident: &TableIdent,
) -> Result<&'a SqlViewRepresentation, ConnectorError> {
    let representations = || {
        version
            .representations()
            .iter()
            .filter_map(ViewRepresentation::as_sql)
    };
    representations()
        .find(|sql| sql.dialect.eq_ignore_ascii_case(VIEW_DIALECT_TRINO))
        .ok_or_else(|| {
            let available = representations()
                .map(|sql| sql.dialect.as_str())
                .collect::<std::collections::BTreeSet<_>>();
            let unknown = version.representations().iter().filter_map(|representation| {
                match representation {
                    ViewRepresentation::Sql(_) => None,
                    ViewRepresentation::Unknown { representation_type } => Some(representation_type.as_str()),
                }
            }).collect::<std::collections::BTreeSet<_>>();
            let mut message = format!(
                "Iceberg view {ident} has no supported SQL representation for dialect '{VIEW_DIALECT_TRINO}'; available dialects: {available:?}"
            );
            if !unknown.is_empty() {
                use std::fmt::Write;
                let _ = write!(message, "; unknown representation types: {unknown:?}");
            }
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                message,
            )
        })
}

pub(crate) fn discover_view_metadata(
    identity: ConnectorViewIdentity,
    metadata: &ViewMetadata,
    projection: novarocks_connector_api::connector::DiscoveryProjection,
    creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
) -> Result<
    novarocks_connector_api::connector::DiscoveredRelation,
    novarocks_connector_types::PureProviderCompileError<ConnectorError>,
> {
    use novarocks_connector_api::connector::{
        DiscoveredColumn, DiscoveredRelation, DiscoveryRelationKind,
    };
    use novarocks_connector_types::ConnectorTableIdentity;

    creation.work(1)?;
    let version = metadata.current_version();
    let schema = metadata.current_schema();
    let columns = if let Some(projection) = projection.columns {
        let fields = schema.as_struct().fields();
        let mut columns = creation.reserve(fields.len())?;
        for field in fields {
            creation.work(1)?;
            let data_type = projection
                .data_type
                .then(|| declaration_projection::column_type(field, creation))
                .transpose()?;
            let comment = if projection.comment {
                field
                    .doc
                    .as_deref()
                    .map(|comment| DiscoveredColumn::copy_text(comment, creation))
                    .transpose()?
            } else {
                None
            };
            columns.push(DiscoveredColumn {
                name: DiscoveredColumn::copy_text(&field.name, creation)?,
                data_type,
                nullable: true,
                comment,
                default_expression: None,
            });
        }
        columns
    } else {
        Vec::new()
    };
    let view_definition = if projection.view_definition {
        let ident = TableIdent::from_strs([identity.namespace.as_ref(), identity.view.as_ref()])
            .map_err(|error| invalid_view_request(error.to_string()))?;
        let selected = trino_view_sql(version, &ident)?;
        Some(DiscoveredColumn::copy_text(&selected.sql, creation)?)
    } else {
        None
    };
    let version = version_identity::observed(metadata, version, schema, creation)?;
    Ok(DiscoveredRelation {
        identity: ConnectorTableIdentity {
            instance_id: identity.instance_id,
            namespace: identity.namespace,
            table: identity.view,
        },
        kind: DiscoveryRelationKind::View,
        columns,
        view_definition,
        version: Some(version),
        retention: creation.storage(),
    })
}

pub(crate) fn materialize_view_metadata(
    request: ConnectorViewRequest,
    metadata: &ViewMetadata,
    creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
) -> Result<
    ConnectorViewMetadataValue,
    novarocks_connector_types::PureProviderCompileError<ConnectorError>,
> {
    creation.work(0)?;
    let (_, ident) =
        view_ident(&request.view.namespace, &request.view.view).map_err(invalid_view_request)?;
    let version = metadata.current_version();
    let selected = trino_view_sql(version, &ident)?;
    let schema = metadata.current_schema();
    if version.default_namespace().iter().count() != 1 {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Iceberg view requires one exact default namespace component",
        )
        .into());
    }
    let columns = declaration_projection::columns(schema, creation)?;
    let version_identity = version_identity::observed(metadata, version, schema, creation)?;
    ConnectorViewMetadataValue::try_new(
        request.view,
        ConnectorViewDefinition {
            dialect: ConnectorViewDialect::Trino,
            raw_sql: selected.sql.as_str().into(),
            default_catalog: version.default_catalog().map(|value| value.as_str().into()),
            default_namespace: version
                .default_namespace()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(".")
                .into(),
            columns: columns.into(),
        },
        version_identity,
        Some(novarocks_connector_types::ConnectorIcebergViewVersion {
            uuid: *metadata.uuid().as_bytes(),
            version_id: metadata.current_version_id(),
        }),
        metadata
            .properties()
            .get("comment")
            .map(|value| value.as_str().into()),
        metadata
            .properties()
            .iter()
            .map(|(key, value)| (key.as_str().into(), value.as_str().into()))
            .collect(),
        request.context.max_total_payload_bytes(),
    )
    .map_err(Into::into)
}

use crate::metadata::IcebergMetadata;
use novarocks_connector_api::connector::{
    ConnectorListViewsRequest, ConnectorOperationControl, ConnectorViewMetadata,
    ConnectorViewRequest,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorInstanceDescriptor, ProviderBindingEpoch,
};
use novarocks_connector_types::{
    ConnectorObjectKind, ConnectorViewDialect, ConnectorViewIdentity, ConnectorViewMetadataValue,
};

fn connector_object_kind(kind: ViewObjectKind) -> ConnectorObjectKind {
    match kind {
        ViewObjectKind::View => ConnectorObjectKind::View,
        ViewObjectKind::MaterializedView { storage_table } => {
            storage_table.materialized_view_kind()
        }
    }
}

impl ConnectorViewMetadata for IcebergMetadata {
    fn descriptor(&self) -> &ConnectorInstanceDescriptor {
        self.descriptor()
    }

    fn incarnation(&self) -> ProviderBindingEpoch {
        self.incarnation()
    }

    fn view_capabilities(
        &self,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_types::ConnectorViewCapabilities, ConnectorError>,
    > {
        Box::pin(current::capabilities(self, context))
    }

    fn preview_materialized_view_definition(
        &self,
        definition: &ConnectorViewDefinition,
        storage_table: &novarocks_connector_types::ConnectorStorageTableIdentifier,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Arc<[ConnectorViewColumn]>, ConnectorError> {
        current::preview(definition, storage_table, context)
    }

    fn preflight_materialized_view_replace(
        &self,
        operation: novarocks_connector_api::connector::ConnectorMaterializedViewMutation,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> futures::future::BoxFuture<'_, Result<Arc<[ConnectorViewColumn]>, ConnectorError>> {
        Box::pin(
            super::catalog_mutation::materialized_views::preflight_replace(
                self, operation, context,
            ),
        )
    }

    fn current_view(
        &self,
        request: ConnectorViewRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<Option<novarocks_connector_types::ConnectorCurrentView>, ConnectorError>,
    > {
        Box::pin(current::load(self, request))
    }

    fn list_view_page(
        &self,
        request: novarocks_connector_api::connector::ConnectorViewPageRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_types::ConnectorViewListPage, ConnectorError>,
    > {
        Box::pin(current::list(self, request))
    }

    fn classify_view_page(
        &self,
        request: novarocks_connector_api::connector::ConnectorViewPageRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_types::ConnectorClassifiedViewPage, ConnectorError>,
    > {
        Box::pin(current::classify(self, request))
    }

    /// Unfiltered original table names for explicit MV storage inventory.
    /// This page never substitutes for ordinary listing or grants deletion.
    fn list_mv_inventory_table_page(
        &self,
        request: novarocks_connector_api::connector::ConnectorMvInventoryTablePageRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_types::ConnectorMvInventoryTablePage, ConnectorError>,
    > {
        Box::pin(inventory::list_tables(self, request))
    }

    fn observe_mv_inventory_table_id(
        &self,
        request: novarocks_connector_api::connector::ConnectorTableRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_types::ConnectorTableObjectId, ConnectorError>,
    > {
        Box::pin(inventory::observe_table_id(self, request))
    }

    /// The provider visits the actual complete namespace and view domains of
    /// the original catalog binding. Provider, pagination, authorization, or
    /// identification failure cannot yield CompleteNoReference.
    fn find_mv_storage_reference(
        &self,
        request: novarocks_connector_api::connector::ConnectorMvStorageReferenceRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_types::ConnectorMvStorageReferenceSearch, ConnectorError>,
    > {
        Box::pin(inventory::find_current_ref(self, request))
    }

    fn view_exists(&self, request: ConnectorViewRequest) -> Result<bool, ConnectorError> {
        ensure_request(self, &request.view.instance_id, &request.context)?;
        // The typed result reaches the caller intact. Flattening it to
        // Unavailable here would tell a caller "ask again later" about a
        // catalog that will never be able to answer.
        view_exists(
            self.runtime(),
            &request.view.namespace,
            &request.view.view,
            &request.context,
        )
    }

    fn classify_view(
        &self,
        request: ConnectorViewRequest,
    ) -> Result<Option<ConnectorObjectKind>, ConnectorError> {
        ensure_request(self, &request.view.instance_id, &request.context)?;
        load_view_document_for_request(
            self.runtime(),
            &request.view.namespace,
            &request.view.view,
            &request.context,
        )?
        .map(|document| {
            document
                .classify(&request.context)
                .map(connector_object_kind)
        })
        .transpose()
    }

    fn list_classified_views(
        &self,
        request: ConnectorListViewsRequest,
    ) -> Result<Vec<(ConnectorViewIdentity, ConnectorObjectKind)>, ConnectorError> {
        let context = request.context.clone();
        self.list_views(request)?
            .into_iter()
            .map(|view| {
                let kind = self
                    .classify_view(ConnectorViewRequest {
                        view: view.clone(),
                        context: context.clone(),
                    })?
                    .ok_or_else(|| {
                        ConnectorError::new(
                            ConnectorErrorKind::NotFound,
                            "listed Iceberg view disappeared before classification",
                        )
                    })?;
                Ok((view, kind))
            })
            .collect()
    }

    fn load_view(
        &self,
        request: ConnectorViewRequest,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorViewMetadataValue,
        novarocks_connector_types::PureProviderCompileError<ConnectorError>,
    > {
        ensure_request(self, &request.view.instance_id, &request.context)?;
        let metadata = load_view(
            self.runtime(),
            &request.view.namespace,
            &request.view.view,
            &request.context,
        )?;
        self.create_prepared_view_metadata(self.prepared_view_facts(request, metadata), creation)
    }

    fn prepare_view(
        &self,
        request: ConnectorViewRequest,
    ) -> novarocks_connector_api::connector::ConnectorViewPreparationFuture<'_> {
        Box::pin(async move {
            ensure_request(self, &request.view.instance_id, &request.context)?;
            let metadata = load_view_metadata_for_request_async(
                self.runtime(),
                &request.view.namespace,
                &request.view.view,
                &request.context,
            )
            .await?;
            Ok(self.prepared_view_facts(request, metadata))
        })
    }

    fn create_prepared_view(
        &self,
        preparation: novarocks_connector_api::connector::ConnectorViewPreparation,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorViewMetadataValue,
        novarocks_connector_types::PureProviderCompileError<ConnectorError>,
    > {
        self.create_prepared_view_metadata(preparation, creation)
    }

    fn discover_view_async(
        &self,
        request: ConnectorViewRequest,
        projection: novarocks_connector_api::connector::DiscoveryProjection,
        cpu: Arc<dyn novarocks_connector_api::connector::ProviderMetadataCpuPort>,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_api::connector::DiscoveredRelation, ConnectorError>,
    > {
        use crate::catalog_control::statistics::scoped_cpu::{
            DiscoveryPreparation, IcebergMetadataCpuOriginal, run_provider_metadata,
        };
        Box::pin(async move {
            let context = request.context.clone();
            ensure_request(self, &request.view.instance_id, &context)?;
            let target = CatalogTableName::discovery(&*request.view.namespace, &*request.view.view);
            let metadata = observe_view_metadata_async(self.runtime(), target, &context).await?;
            let preparation = self.prepared_view_facts(request, metadata);
            let source = IcebergMetadataCpuOriginal::discovery(
                self.clone(),
                DiscoveryPreparation::View(preparation),
                projection,
                context,
                cpu.discovery_allocation()?,
            );
            run_provider_metadata(&cpu, &source).await?;
            source.take_discovery_result()
        })
    }

    fn list_views(
        &self,
        request: ConnectorListViewsRequest,
    ) -> Result<Vec<ConnectorViewIdentity>, ConnectorError> {
        ensure_request(self, &request.namespace.instance_id, &request.context)?;
        let listed = list_views(
            self.runtime(),
            &request.namespace.namespace,
            request.page_size,
            &request.context,
        );
        listed_view_identities(self, &request, listed)
    }

    fn list_views_async(
        &self,
        request: ConnectorListViewsRequest,
        cpu: Arc<dyn novarocks_connector_api::connector::ProviderMetadataCpuPort>,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorViewIdentity>, ConnectorError>> {
        Box::pin(async move {
            ensure_request(self, &request.namespace.instance_id, &request.context)?;
            let catalog = Arc::clone(self.runtime().novarocks_catalog());
            let source = crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal::view_listing(self.clone(), request, async_listing::Listing::Views);
            catalog.list_views_with_metadata_cpu(source, cpu).await
        })
    }

    fn namespace_occupancy_async(
        &self,
        request: ConnectorListViewsRequest,
        cpu: Arc<dyn novarocks_connector_api::connector::ProviderMetadataCpuPort>,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_types::ConnectorNamespaceOccupancy, ConnectorError>,
    > {
        Box::pin(async move {
            use crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal;
            use async_listing::{Listed, Listing};
            ensure_request(self, &request.namespace.instance_id, &request.context)?;
            let catalog = self.runtime().novarocks_catalog();
            let rest = catalog.rest_view_endpoints().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "Iceberg catalog cannot inspect physical namespace occupancy",
                )
            })?;
            let context = request.context.clone();
            let source = IcebergMetadataCpuOriginal::view_listing(
                self.clone(),
                request,
                Listing::NamespaceOccupancy,
            );
            match catalog
                .listing_admission()
                .run_with_original(
                    &context,
                    async_listing::run(rest, source.clone(), cpu),
                    source.as_ref(),
                )
                .await?
            {
                Listed::Occupancy(occupancy) => Ok(occupancy),
                _ => Err(ConnectorError::new(
                    ConnectorErrorKind::Internal,
                    "Iceberg namespace occupancy returned a view listing",
                )),
            }
        })
    }
}

fn listed_view_identities(
    provider: &IcebergMetadata,
    request: &ConnectorListViewsRequest,
    listed: Result<Vec<String>, ConnectorError>,
) -> Result<Vec<ConnectorViewIdentity>, ConnectorError> {
    // The catalog selected this original cause before any later local stop.
    let listed = listed?;
    ensure_request(provider, &request.namespace.instance_id, &request.context)?;
    listed
        .into_iter()
        .map(|view| {
            ensure_request(provider, &request.namespace.instance_id, &request.context)?;
            Ok(ConnectorViewIdentity {
                instance_id: provider.descriptor().instance_id.clone(),
                namespace: request.namespace.namespace.clone(),
                view: view.into(),
            })
        })
        .collect()
}

fn ensure_request(
    provider: &IcebergMetadata,
    owner: &novarocks_connector_types::ConnectorInstanceId,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    if owner != &provider.descriptor().instance_id {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Iceberg view request belongs to another connector instance",
        ));
    }
    if context.is_cancelled() {
        return Err(ConnectorError::observed_cancellation(
            "connector request was cancelled",
        ));
    }
    if std::time::Instant::now() >= context.deadline() {
        return Err(ConnectorError::observed_deadline(
            "connector request deadline elapsed",
        ));
    }
    Ok(())
}

fn unavailable(error: String) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unavailable, error)
}
fn invalid_view_request(error: String) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, error)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::access_binding::IcebergReadBinding;
    use crate::catalog_control::IcebergCatalogControlState;
    use crate::resources::IcebergMetadataResources;

    pub(super) fn novarocks_definition(raw_sql: &str) -> ConnectorViewDefinition {
        ConnectorViewDefinition {
            dialect: ConnectorViewDialect::Trino,
            raw_sql: raw_sql.into(),
            default_catalog: Some("source_catalog".into()),
            default_namespace: "source_namespace".into(),
            columns: vec![novarocks_connector_types::ConnectorViewColumn {
                name: "a".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int32,
                    true,
                ),
            }]
            .into(),
        }
    }

    pub(super) fn test_context() -> novarocks_connector_api::connector::ConnectorRequestContext {
        novarocks_connector_api::connector::ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            65536,
            262144,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
    }

    pub(super) fn rest_runtime() -> (
        tokio::runtime::Runtime,
        crate::testkit::rest_catalog::RestTestCatalog,
        IcebergMetadataContext,
    ) {
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let mut properties = warehouse.catalog_properties().to_vec();
        properties.push((
            crate::catalog_config::REST_VIEW_ENDPOINTS_ENABLED_PROPERTY.into(),
            "false".into(),
        ));
        let (executor, runtime) = runtime_for_view_tests(&properties);
        (executor, warehouse, runtime)
    }

    fn runtime_for_view_tests(
        properties: &[(String, String)],
    ) -> (tokio::runtime::Runtime, IcebergMetadataContext) {
        let executor = tokio::runtime::Runtime::new().expect("runtime");
        let configuration = crate::catalog_config::parse_catalog_configuration("ice", properties)
            .expect("configuration");
        let binding = IcebergReadBinding::new(
            None,
            novarocks_fs::FsAccessResolver::new(),
            Arc::new(novarocks_fs::TokioFileIoRuntime::new(
                executor.handle().clone(),
            )),
            novarocks_fs::TokioRefreshExecutor::shared(executor.handle().clone()),
            Arc::new(novarocks_fs::TokioFileIoSpawner::new(
                executor.handle().clone(),
            )),
        );
        let runtime = IcebergMetadataContext::try_new(
            IcebergCatalogControlState::new(configuration),
            IcebergMetadataResources::new(binding, executor.handle().clone()),
        )
        .expect("control runtime");
        (executor, runtime)
    }

    #[test]
    fn bridge_diagnostics_are_not_reclassified_as_sql_or_provider_facts() {
        for message in [
            "view operations require a REST iceberg catalog",
            "unsupported SQL dialect: spark",
            "unknown view: db.v",
            "corrupt NovaRocks Iceberg view db.v: missing format",
            "unsupported NovaRocks Iceberg view db.v: unknown format",
            "REST response lost",
        ] {
            assert_eq!(
                unavailable(message.to_owned()).kind(),
                ConnectorErrorKind::Unavailable
            );
        }
    }

    #[test]
    fn novarocks_view_source_context_is_frozen_independently_of_target() {
        let definition = novarocks_definition("SELECT  /* preserve */ 1 AS a");
        let (catalog, namespace) =
            novarocks_source_context(&definition).expect("valid NovaRocks source context");

        assert_eq!(catalog, "source_catalog");
        assert_eq!(namespace.to_string(), "source_namespace");
        assert_eq!(definition.raw_sql.as_ref(), "SELECT  /* preserve */ 1 AS a");
    }

    mod local_refusal {
        use super::*;
        use crate::catalog::error::CatalogOutcome;
        use crate::rest_protocol::test_server::{Reply, Script, TestServer};
        use novarocks_connector_api::connector::ConnectorMutationFailureKind as Kind;

        /// `db.v`, whose current version also carries a Spark definition.
        fn load_view_value() -> serde_json::Value {
            serde_json::json!({
                "metadata-location": "s3://warehouse/db/v/metadata/00001.json",
                "config": {},
                "metadata": {
                    "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
                    "format-version": 1,
                    "location": "s3://warehouse/db/v",
                    "current-version-id": 1,
                    "versions": [{
                        "version-id": 1,
                        "schema-id": 0,
                        "timestamp-ms": 1_600_000_000_000i64,
                        "summary": {"engine-name": "novarocks"},
                        "representations": [
                            {"type": "sql", "sql": "select 1 as a", "dialect": "trino"},
                            {"type": "sql", "sql": "select 1 as a", "dialect": "spark"}
                        ],
                        "default-namespace": ["db"]
                    }],
                    "version-log": [{"version-id": 1, "timestamp-ms": 1_600_000_000_000i64}],
                    "schemas": [{
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [{"id": 1, "name": "a", "required": false, "type": "int"}]
                    }],
                    "properties": {}
                }
            })
        }

        fn load_view_reply() -> Reply {
            Reply::json(200, &load_view_value())
        }

        fn rest_runtime(server: &TestServer) -> (tokio::runtime::Runtime, IcebergMetadataContext) {
            let executor = tokio::runtime::Runtime::new().expect("runtime");
            let handle = executor.handle().clone();
            let endpoints = executor
                .block_on(async {
                    crate::catalog_runtime::build_vended_rest_generation_for_test(
                        HashMap::from([("uri".to_string(), server.url())]),
                        None,
                        crate::iceberg::Runtime::try_current().expect("test runtime"),
                    )
                    .await
                })
                .expect("REST generation");
            let configuration = crate::catalog_config::parse_catalog_configuration(
                "ice",
                &[
                    ("iceberg.catalog.type".to_string(), "rest".to_string()),
                    ("uri".to_string(), server.url()),
                    ("warehouse".to_string(), "s3://warehouse".to_string()),
                ],
            )
            .expect("configuration");
            let binding = IcebergReadBinding::new(
                None,
                novarocks_fs::FsAccessResolver::new(),
                Arc::new(novarocks_fs::TokioFileIoRuntime::new(handle.clone())),
                novarocks_fs::TokioRefreshExecutor::shared(handle.clone()),
                Arc::new(novarocks_fs::TokioFileIoSpawner::new(handle.clone())),
            );
            let runtime = IcebergMetadataContext::with_catalog_for_test(
                IcebergCatalogControlState::new(configuration),
                IcebergMetadataResources::new(binding, handle),
                crate::catalog::factory::NovaRocksCatalogFactory::adopt_vended_rest_for_test(
                    endpoints,
                    "s3://warehouse",
                ),
            );
            (executor, runtime)
        }

        #[test]
        fn asynchronous_view_listing_keeps_original_paging_bound_and_exact_identities() {
            let server = TestServer::start(
                Script::new()
                    .on("GET", "/v1/config", Reply::config(&[], &[], None))
                    .on_sequence(
                        "GET",
                        "/v1/namespaces/db/views",
                        vec![
                            Reply::json(
                                200,
                                &serde_json::json!({
                                    "identifiers": [{"namespace": ["db"], "name": "first"}],
                                    "next-page-token": "p1"
                                }),
                            ),
                            Reply::json(
                                200,
                                &serde_json::json!({
                                    "identifiers": [{"namespace": ["db"], "name": "second"}]
                                }),
                            ),
                        ],
                    ),
            );
            let (executor, runtime) = rest_runtime(&server);
            let provider = view_provider(runtime);
            let mut request = listing_request(&provider, test_context());
            request.page_size =
                novarocks_connector_api::connector::ConnectorListingPageSize::new(1).unwrap();
            let identities = executor
                .block_on(provider.list_views_async(request.clone(), listing_cpu(&provider)))
                .expect("the complete original bounded listing is returned");
            assert_eq!(
                identities,
                ["first", "second"]
                    .into_iter()
                    .map(|name| ConnectorViewIdentity {
                        instance_id: request.namespace.instance_id.clone(),
                        namespace: request.namespace.namespace.clone(),
                        view: Arc::from(name),
                    })
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                server
                    .requests_to("GET", "/v1/namespaces/db/views")
                    .iter()
                    .map(|request| request.target.as_str())
                    .collect::<Vec<_>>(),
                [
                    "/v1/namespaces/db/views?pageSize=1",
                    "/v1/namespaces/db/views?pageSize=1&pageToken=p1"
                ]
            );
        }

        #[test]
        fn governed_view_pages_keep_decode_namespace_and_page_protocol_failures() {
            for (reply, entries, expected) in [
                (
                    Reply::bytes(200, b"not-json".to_vec()),
                    2,
                    ConnectorErrorKind::Unavailable,
                ),
                (
                    Reply::json(
                        200,
                        &serde_json::json!({"identifiers":[{"namespace":["other"],"name":"v"}]}),
                    ),
                    2,
                    ConnectorErrorKind::CorruptData,
                ),
                (
                    Reply::json(
                        200,
                        &serde_json::json!({"identifiers":[{"namespace":["db"],"name":"a"},{"namespace":["db"],"name":"b"}],"next-page-token":"next"}),
                    ),
                    1,
                    ConnectorErrorKind::CorruptData,
                ),
            ] {
                let server = TestServer::start(
                    Script::new()
                        .on("GET", "/v1/config", Reply::config(&[], &[], None))
                        .on("GET", "/v1/namespaces/db/views", reply),
                );
                let (executor, runtime) = rest_runtime(&server);
                let provider = view_provider(runtime);
                let mut request = listing_request(&provider, test_context());
                request.page_size =
                    novarocks_connector_api::connector::ConnectorListingPageSize::new(entries)
                        .unwrap();
                let error = executor
                    .block_on(provider.list_views_async(request, listing_cpu(&provider)))
                    .unwrap_err();
                assert_eq!(error.kind(), expected);
                assert_eq!(server.count("GET", "/v1/namespaces/db/views"), 1);
            }
        }

        fn occupancy_page(names: &[&str], next: Option<&str>) -> Reply {
            let identifiers = names
                .iter()
                .map(|name| serde_json::json!({"namespace": ["db"], "name": name}))
                .collect::<Vec<_>>();
            Reply::json(
                200,
                &serde_json::json!({"identifiers": identifiers, "next-page-token": next}),
            )
        }

        fn occupancy(
            server: &TestServer,
        ) -> Result<novarocks_connector_types::ConnectorNamespaceOccupancy, ConnectorError>
        {
            let (executor, runtime) = rest_runtime(server);
            let provider = view_provider(runtime);
            let mut request = listing_request(&provider, test_context());
            request.page_size =
                novarocks_connector_api::connector::ConnectorListingPageSize::new(2).unwrap();
            executor.block_on(provider.namespace_occupancy_async(request, listing_cpu(&provider)))
        }

        fn assert_occupancy_requests(server: &TestServer, expected: &[&str]) {
            let recorded = server
                .requests()
                .into_iter()
                .filter(|request| request.path() != "/v1/config")
                .map(|request| format!("{} {}", request.method, request.target))
                .collect::<Vec<_>>();
            assert_eq!(
                recorded.iter().map(String::as_str).collect::<Vec<_>>(),
                expected
            );
        }

        #[test]
        fn namespace_occupancy_stops_after_the_first_physical_table_in_received_order() {
            use novarocks_connector_types::ConnectorNamespaceOccupancy::{
                PrivateMvStorage, PublicRelation,
            };

            let result_storage = "__novarocks_mv_storage_result";
            let aggregate_state = "__novarocks_mv_state_aggregate";
            for (names, expected) in [
                (&["base"][..], PublicRelation),
                (&[result_storage][..], PrivateMvStorage),
                (&[aggregate_state][..], PrivateMvStorage),
                (&["base", result_storage][..], PublicRelation),
                (&[aggregate_state, "base"][..], PrivateMvStorage),
            ] {
                let server = TestServer::start(
                    Script::new()
                        .on("GET", "/v1/config", Reply::config(&[], &[], None))
                        .on_sequence(
                            "GET",
                            "/v1/namespaces/db/tables",
                            vec![occupancy_page(names, Some("unused")), Reply::status(403)],
                        )
                        .on("GET", "/v1/namespaces/db/views", Reply::status(403)),
                );
                assert_eq!(occupancy(&server).unwrap(), expected, "{names:?}");
                assert_occupancy_requests(&server, &["GET /v1/namespaces/db/tables?pageSize=2"]);
            }
        }

        #[test]
        fn namespace_occupancy_checks_view_names_after_exhausting_empty_table_pages() {
            use novarocks_connector_types::ConnectorNamespaceOccupancy::{Empty, PublicRelation};

            for (view_names, expected) in [
                (&[][..], Empty),
                (&["ordinary_view"][..], PublicRelation),
                (&["public_mv"][..], PublicRelation),
            ] {
                let server = TestServer::start(
                    Script::new()
                        .on("GET", "/v1/config", Reply::config(&[], &[], None))
                        .on_sequence(
                            "GET",
                            "/v1/namespaces/db/tables",
                            vec![
                                occupancy_page(&[], Some("next +")),
                                occupancy_page(&[], None),
                            ],
                        )
                        .on_sequence(
                            "GET",
                            "/v1/namespaces/db/views",
                            vec![
                                occupancy_page(&[], Some("next +")),
                                occupancy_page(
                                    view_names,
                                    (!view_names.is_empty()).then_some("unused"),
                                ),
                                Reply::status(403),
                            ],
                        ),
                );
                assert_eq!(occupancy(&server).unwrap(), expected);
                assert_occupancy_requests(
                    &server,
                    &[
                        "GET /v1/namespaces/db/tables?pageSize=2",
                        "GET /v1/namespaces/db/tables?pageSize=2&pageToken=next+%2B",
                        "GET /v1/namespaces/db/views?pageSize=2",
                        "GET /v1/namespaces/db/views?pageSize=2&pageToken=next+%2B",
                    ],
                );
            }
        }

        #[test]
        fn namespace_drop_rejects_a_registration_after_empty_preflight() {
            use novarocks_connector_api::connector::{
                ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceiving,
                ConnectorCatalogMutationSession, ConnectorListingPageSize, ConnectorMetadata,
                ConnectorNamespaceRequest, ExternalMutationFinalization, ExternalMutationOutcome,
            };
            use novarocks_connector_types::ConnectorControlRuntimeId;
            use novarocks_connector_types::{ConnectorNamespaceOccupancy, DropPolicy};
            use std::sync::Mutex;

            let registered = Arc::new(Mutex::new(None::<String>));
            let tables = Arc::clone(&registered);
            let writer = Arc::clone(&registered);
            let delete = Arc::clone(&registered);
            let server = TestServer::start(
                Script::new()
                    .on("GET", "/v1/config", Reply::config(&[], &[], None))
                    .on(
                        "GET",
                        "/v1/namespaces/db",
                        Reply::json(
                            200,
                            &serde_json::json!({"namespace": ["db"], "properties": {}}),
                        ),
                    )
                    .on_fn("GET", "/v1/namespaces/db/tables", move |_, _| match tables
                        .lock()
                        .unwrap()
                        .as_deref()
                    {
                        Some(name) => occupancy_page(&[name], None),
                        None => occupancy_page(&[], None),
                    })
                    .on("GET", "/v1/namespaces/db/views", occupancy_page(&[], None))
                    .on_fn("POST", "/v1/namespaces/db/tables", move |request, _| {
                        let body: serde_json::Value =
                            serde_json::from_slice(&request.body).unwrap();
                        let name = body["name"].as_str().unwrap().to_owned();
                        assert!(writer.lock().unwrap().replace(name).is_none());
                        Reply::status(200)
                    })
                    .on_fn("DELETE", "/v1/namespaces/db", move |_, _| {
                        if delete.lock().unwrap().is_some() {
                            Reply::status(409)
                        } else {
                            Reply::status(204)
                        }
                    }),
            );
            let (executor, runtime) = rest_runtime(&server);
            let provider = view_provider(runtime);
            let lease = ConnectorCatalogMutationSession::new(
                provider.descriptor().clone(),
                ConnectorControlRuntimeId::from_bytes([1; 16]),
                provider.incarnation(),
                Arc::new(provider.clone()),
                || {},
            )
            .unwrap();
            let mut listing = listing_request(&provider, test_context());
            listing.page_size = ConnectorListingPageSize::new(2).unwrap();
            let original = lease.operation_request(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
                ConnectorCatalogMutationOperation::DropNamespace {
                    namespace: listing.namespace.clone(),
                    policy: DropPolicy::FailIfMissing,
                },
                listing.context.clone(),
            );
            let receiving = ConnectorCatalogMutationReceiving::new();
            executor.block_on(async {
                lease.admit_request(&original).unwrap();
                assert!(
                    provider
                        .namespace_exists_async(ConnectorNamespaceRequest {
                            namespace: listing.namespace.clone(),
                            context: original.context.clone(),
                        })
                        .await
                        .unwrap()
                );
                assert_eq!(
                    provider
                        .namespace_occupancy_async(listing.clone(), listing_cpu(&provider))
                        .await
                        .unwrap(),
                    ConnectorNamespaceOccupancy::Empty
                );
                assert_eq!(server.count("DELETE", "/v1/namespaces/db"), 0);

                // A separate client changes the catalog only after the
                // original Provider has consumed both empty terminal pages.
                reqwest::Client::new()
                    .post(format!("{}/v1/namespaces/db/tables", server.url()))
                    .header("content-type", "application/json")
                    .body(r#"{"name":"concurrent_table"}"#)
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap();
                lease.execute_async_in(original, &receiving).await.unwrap();
                {
                    let observed = receiving.observation();
                    assert!(observed.provider_exited());
                    assert!(matches!(
                        observed.validated_outcome(),
                        Some(Ok(ExternalMutationOutcome::KnownUncommitted {
                            failure,
                            cleanup: ExternalMutationFinalization::Complete
                        })) if failure.kind() == Kind::NamespaceNotEmpty
                    ));
                }
                assert_eq!(
                    provider
                        .namespace_occupancy_async(listing, listing_cpu(&provider))
                        .await
                        .unwrap(),
                    ConnectorNamespaceOccupancy::PublicRelation
                );
            });
            assert_eq!(
                registered.lock().unwrap().as_deref(),
                Some("concurrent_table")
            );
            assert_eq!(server.count("DELETE", "/v1/namespaces/db"), 1);
            assert_occupancy_requests(
                &server,
                &[
                    "GET /v1/namespaces/db",
                    "GET /v1/namespaces/db/tables?pageSize=2",
                    "GET /v1/namespaces/db/views?pageSize=2",
                    "POST /v1/namespaces/db/tables",
                    "GET /v1/namespaces/db",
                    "DELETE /v1/namespaces/db",
                    "GET /v1/namespaces/db/tables?pageSize=2",
                ],
            );
        }

        #[test]
        fn namespace_occupancy_rejects_bad_pages_before_using_a_member() {
            use serde_json::json;

            for (reply, expected) in [
                (
                    occupancy_page(&["base"], Some("")),
                    ConnectorErrorKind::CorruptData,
                ),
                (
                    occupancy_page(&["base"], Some("advance")),
                    ConnectorErrorKind::CorruptData,
                ),
                (
                    occupancy_page(&["base", "another", "third"], Some("oversized")),
                    ConnectorErrorKind::CorruptData,
                ),
                (
                    Reply::json(
                        200,
                        &json!({"identifiers": [
                            {"namespace": ["db"], "name": "valid"},
                            {"namespace": ["other"], "name": "out_of_scope"}
                        ]}),
                    ),
                    ConnectorErrorKind::CorruptData,
                ),
                (
                    Reply::bytes(200, b"not-json".to_vec()),
                    ConnectorErrorKind::Unavailable,
                ),
                (Reply::status(403), ConnectorErrorKind::PermissionDenied),
            ] {
                let server = TestServer::start(
                    Script::new()
                        .on("GET", "/v1/config", Reply::config(&[], &[], None))
                        .on_sequence(
                            "GET",
                            "/v1/namespaces/db/tables",
                            vec![occupancy_page(&[], Some("advance")), reply],
                        ),
                );
                assert_eq!(occupancy(&server).unwrap_err().kind(), expected);
                assert_occupancy_requests(
                    &server,
                    &[
                        "GET /v1/namespaces/db/tables?pageSize=2",
                        "GET /v1/namespaces/db/tables?pageSize=2&pageToken=advance",
                    ],
                );
            }
        }

        #[test]
        fn namespace_occupancy_preserves_view_listing_denial_stop_and_deadline() {
            use crate::rest_protocol::test_server::wait_until_requests;
            use novarocks_connector_api::connector::{ConnectorRequestContext, ConnectorStopOwner};
            use std::time::{Duration, Instant};

            for (view_reply, expected) in [
                (Reply::status(403), ConnectorErrorKind::PermissionDenied),
                (Reply::NeverAnswer, ConnectorErrorKind::Cancelled),
                (Reply::NeverAnswer, ConnectorErrorKind::DeadlineExceeded),
            ] {
                let server = TestServer::start(
                    Script::new()
                        .on("GET", "/v1/config", Reply::config(&[], &[], None))
                        .on("GET", "/v1/namespaces/db/tables", occupancy_page(&[], None))
                        .on("GET", "/v1/namespaces/db/views", view_reply),
                );
                let (executor, runtime) = rest_runtime(&server);
                let provider = view_provider(runtime);
                let stop = ConnectorStopOwner::new();
                let budget = if expected == ConnectorErrorKind::DeadlineExceeded {
                    Duration::from_secs(2)
                } else {
                    Duration::from_secs(15)
                };
                let context = ConnectorRequestContext::try_new(
                    Instant::now() + budget,
                    stop.view(),
                    65536,
                    262144,
                    novarocks_connector_types::testkit::statement_operation_identity(),
                )
                .unwrap();
                let mut request = listing_request(&provider, context);
                request.page_size =
                    novarocks_connector_api::connector::ConnectorListingPageSize::new(2).unwrap();
                let result = executor.block_on(async {
                    let observe =
                        provider.namespace_occupancy_async(request, listing_cpu(&provider));
                    let cancel = async {
                        if expected == ConnectorErrorKind::Cancelled {
                            wait_until_requests(&server, Duration::from_secs(5), |requests| {
                                requests
                                    .iter()
                                    .any(|request| request.path() == "/v1/namespaces/db/views")
                            })
                            .await;
                            stop.request_stop();
                        }
                    };
                    let (result, ()) = tokio::join!(observe, cancel);
                    result
                });
                assert_eq!(result.unwrap_err().kind(), expected);
                assert_occupancy_requests(
                    &server,
                    &[
                        "GET /v1/namespaces/db/tables?pageSize=2",
                        "GET /v1/namespaces/db/views?pageSize=2",
                    ],
                );
            }
        }

        #[test]
        fn mv_reference_inventory_preserves_exact_nested_namespace_and_page_tokens() {
            use novarocks_connector_api::connector::ConnectorMvStorageReferenceRequest;
            use novarocks_connector_types::ConnectorMvStorageReferenceSearch;
            use novarocks_connector_types::ConnectorTableIdentity;
            use serde_json::json;

            let mut view = load_view_value();
            view["metadata"]["versions"][0]["storage-table"] =
                json!({"namespace": ["a"], "name": "__novarocks_mv_storage_kept", "catalog": null});
            let server = TestServer::start(
                Script::new()
                    .on("GET", "/v1/config", Reply::config(&[], &[], None))
                    .on_sequence(
                        "GET",
                        "/v1/namespaces",
                        vec![
                            Reply::json(
                                200,
                                &json!({"namespaces": [["a"]], "next-page-token": "root +"}),
                            ),
                            Reply::json(200, &json!({"namespaces": [["b"]]})),
                            Reply::json(200, &json!({"namespaces": [["b", "nested"]]})),
                        ],
                    )
                    .on(
                        "GET",
                        "/v1/namespaces/a/views",
                        Reply::json(200, &json!({"identifiers": []})),
                    )
                    .on(
                        "GET",
                        "/v1/namespaces/b/views",
                        Reply::json(200, &json!({"identifiers": []})),
                    )
                    .on(
                        "GET",
                        "/v1/namespaces/b%1Fnested/views",
                        Reply::json(
                            200,
                            &json!({
                                "identifiers": [{"namespace": ["b", "nested"], "name": "v"}]
                            }),
                        ),
                    )
                    .on(
                        "GET",
                        "/v1/namespaces/b%1Fnested/views/v",
                        Reply::json(200, &view),
                    ),
            );
            let (executor, runtime) = rest_runtime(&server);
            let provider = view_provider(runtime);
            let request = listing_request(&provider, test_context());
            let outcome = executor
                .block_on(
                    provider.find_mv_storage_reference(ConnectorMvStorageReferenceRequest {
                        storage: ConnectorTableIdentity {
                            instance_id: request.namespace.instance_id,
                            namespace: Arc::from("a"),
                            table: Arc::from("__novarocks_mv_storage_kept"),
                        },
                        context: request.context,
                    }),
                )
                .unwrap();
            let ConnectorMvStorageReferenceSearch::Referenced {
                namespace, view, ..
            } = outcome
            else {
                panic!("the nested view retains the exact original private table");
            };
            assert_eq!(namespace.as_ref(), [Arc::from("b"), Arc::from("nested")]);
            assert_eq!(view.as_ref(), "v");
            let requests = server.requests_to("GET", "/v1/namespaces");
            assert_eq!(requests.len(), 3);
            assert!(requests[1].target.contains("pageToken=root+%2B"));
            assert!(requests[2].target.contains("parent=b"));
        }

        #[test]
        fn mv_reference_inventory_requires_closed_and_authorized_pages() {
            use novarocks_connector_api::connector::ConnectorMvStorageReferenceRequest;
            use novarocks_connector_types::ConnectorMvStorageReferenceSearch;
            use novarocks_connector_types::ConnectorTableIdentity;
            use serde_json::json;
            for (terminal, expected) in [
                (Reply::json(200, &json!({"identifiers": []})), None),
                (
                    Reply::status(403),
                    Some(ConnectorErrorKind::PermissionDenied),
                ),
                (
                    Reply::json(200, &json!({"identifiers": [], "next-page-token": "next"})),
                    Some(ConnectorErrorKind::CorruptData),
                ),
            ] {
                let server = TestServer::start(
                    Script::new()
                        .on("GET", "/v1/config", Reply::config(&[], &[], None))
                        .on_sequence(
                            "GET",
                            "/v1/namespaces",
                            vec![
                                Reply::json(200, &json!({"namespaces": [["db"]]})),
                                Reply::json(200, &json!({"namespaces": []})),
                            ],
                        )
                        .on_sequence(
                            "GET",
                            "/v1/namespaces/db/views",
                            vec![
                                Reply::json(
                                    200,
                                    &json!({"identifiers": [], "next-page-token": "next"}),
                                ),
                                terminal,
                            ],
                        ),
                );
                let (executor, runtime) = rest_runtime(&server);
                let provider = view_provider(runtime);
                let request = listing_request(&provider, test_context());
                let outcome = executor.block_on(provider.find_mv_storage_reference(
                    ConnectorMvStorageReferenceRequest {
                        storage: ConnectorTableIdentity {
                            instance_id: request.namespace.instance_id,
                            namespace: request.namespace.namespace,
                            table: Arc::from("__novarocks_mv_storage_unreferenced"),
                        },
                        context: request.context,
                    },
                ));
                if let Some(kind) = expected {
                    assert_eq!(outcome.unwrap_err().kind(), kind);
                } else {
                    assert_eq!(
                        outcome.unwrap(),
                        ConnectorMvStorageReferenceSearch::CompleteNoReference
                    );
                }
                assert_eq!(server.count("GET", "/v1/namespaces/db/views"), 2);
            }
        }

        #[test]
        fn mv_reference_inventory_refuses_unclassified_views_and_unresolved_local_aliases() {
            use novarocks_connector_api::connector::ConnectorMvStorageReferenceRequest;
            use novarocks_connector_types::ConnectorTableIdentity;
            use serde_json::json;
            let malformed =
                json!({"metadata": {"view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385"}});
            for (view, expected) in [
                (malformed, ConnectorErrorKind::CorruptData),
                (
                    {
                        let mut view = load_view_value();
                        view["metadata"]["versions"][0]["storage-table"] = json!({
                            "namespace": ["db"], "name": "__novarocks_mv_storage_target", "catalog": "outside"
                        });
                        view
                    },
                    ConnectorErrorKind::Unsupported,
                ),
                (
                    {
                        let mut view = load_view_value();
                        view["metadata"]["versions"][0]["storage-table"] = json!({
                            "namespace": ["DB"], "name": "__novarocks_mv_storage_TARGET"
                        });
                        view
                    },
                    ConnectorErrorKind::Unsupported,
                ),
            ] {
                let server = TestServer::start(
                    Script::new()
                        .on("GET", "/v1/config", Reply::config(&[], &[], None))
                        .on(
                            "GET",
                            "/v1/namespaces",
                            Reply::json(200, &json!({"namespaces": [["db"]]})),
                        )
                        .on(
                            "GET",
                            "/v1/namespaces/db/views",
                            Reply::json(
                                200,
                                &json!({
                                    "identifiers": [{"namespace": ["db"], "name": "v"}]
                                }),
                            ),
                        )
                        .on("GET", "/v1/namespaces/db/views/v", Reply::json(200, &view)),
                );
                let (executor, runtime) = rest_runtime(&server);
                let provider = view_provider(runtime);
                let request = listing_request(&provider, test_context());
                let refusal = executor
                    .block_on(provider.find_mv_storage_reference(
                        ConnectorMvStorageReferenceRequest {
                            storage: ConnectorTableIdentity {
                                instance_id: request.namespace.instance_id,
                                namespace: request.namespace.namespace,
                                table: Arc::from("__novarocks_mv_storage_target"),
                            },
                            context: request.context,
                        },
                    ))
                    .unwrap_err();
                assert_eq!(refusal.kind(), expected);
            }
        }

        #[test]
        fn mv_raw_table_inventory_preserves_private_names_and_denied_continuations() {
            use novarocks_connector_api::connector::{
                ConnectorListTablesRequest, ConnectorListingPageSize,
                ConnectorMvInventoryTablePageRequest,
            };
            use serde_json::json;
            let server = TestServer::start(
                Script::new()
                    .on("GET", "/v1/config", Reply::config(&[], &[], None))
                    .on_sequence(
                        "GET",
                        "/v1/namespaces/db/tables",
                        vec![
                            Reply::json(200, &json!({
                                "identifiers": [
                                    {"namespace": ["db"], "name": "__novarocks_mv_storage_private"},
                                    {"namespace": ["db"], "name": "__novarocks_mv_state_private"},
                                ],
                                "next-page-token": "next"
                            })),
                            Reply::status(403),
                        ],
                    ),
            );
            let (executor, runtime) = rest_runtime(&server);
            let provider = view_provider(runtime);
            let request = listing_request(&provider, test_context());
            let listing = ConnectorListTablesRequest {
                namespace: request.namespace,
                page_size: ConnectorListingPageSize::new(2).unwrap(),
                context: request.context,
            };
            let page = executor
                .block_on(provider.list_mv_inventory_table_page(
                    ConnectorMvInventoryTablePageRequest {
                        listing: listing.clone(),
                        page_token: None,
                    },
                ))
                .unwrap();
            assert_eq!(
                page.tables
                    .iter()
                    .map(|table| table.table.as_ref())
                    .collect::<Vec<_>>(),
                [
                    "__novarocks_mv_storage_private",
                    "__novarocks_mv_state_private",
                ]
            );
            let denied = executor
                .block_on(provider.list_mv_inventory_table_page(
                    ConnectorMvInventoryTablePageRequest {
                        listing,
                        page_token: page.next_page_token,
                    },
                ))
                .unwrap_err();
            assert_eq!(denied.kind(), ConnectorErrorKind::PermissionDenied);
            assert_eq!(server.count("GET", "/v1/namespaces/db/tables"), 2);
        }

        fn refused_as_invalid(
            outcome: Result<CatalogOutcome<crate::catalog::transaction::CommitProof>, String>,
        ) -> String {
            match outcome.expect("the refusal is an outcome") {
                CatalogOutcome::KnownUncommitted { failure } => {
                    assert_eq!(failure.kind(), Kind::InvalidRequest);
                    failure.to_string()
                }
                other => panic!("expected a local InvalidRequest refusal, got {other:?}"),
            }
        }

        #[test]
        fn java_create_rebuilds_summary_before_the_first_spi_load() {
            let published = Arc::new(std::sync::Mutex::new(None::<serde_json::Value>));
            let for_create = published.clone();
            let for_load = published.clone();
            let server = TestServer::start(Script::new()
                .on("GET", "/v1/config", Reply::config(&[], &[], None))
                .on_fn("POST", "/v1/namespaces/db/views", move |request, _| {
                    let sent: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                    let mut version = sent["view-version"].clone();
                    assert_eq!(version["representations"][0]["sql"], "SELECT CAST(NULL AS integer) AS a");
                    assert_eq!(sent["schema"]["fields"][0]["required"], true);
                    version["summary"] = serde_json::json!({"engine-name":"Apache Iceberg"});
                    let response = serde_json::json!({
                        "metadata-location":"s3://warehouse/db/v/metadata/1.json",
                        "metadata": {
                            "view-uuid":"fa6506c3-7681-40c8-86dc-e36561f83385", "format-version":1,
                            "location":"s3://warehouse/db/v", "current-version-id":1,
                            "version-log":[{"version-id":1,"timestamp-ms":version["timestamp-ms"]}],
                            "versions":[version], "schemas":[sent["schema"]], "properties":{}
                        }
                    });
                    *for_create.lock().unwrap() = Some(response.clone());
                    Reply::json(200, &response)
                })
                .on_fn("GET", "/v1/namespaces/db/views/v", move |_, _| {
                    Reply::json(200, for_load.lock().unwrap().as_ref().unwrap())
                }));
            let (executor, runtime) = rest_runtime(&server);
            let provider = view_provider(runtime.clone());
            let definition = novarocks_definition("SELECT CAST(NULL AS integer) AS a");
            let (prepared, properties) =
                prepare_definition(&definition, None, &[], &test_context()).unwrap();
            let creation = ViewCreate::validate("v".into(), prepared, properties, None).unwrap();
            // This original catalog client is already bound to the provider.
            // Publish with that same generation, not the unrelated fixed epoch
            // used by the old create_view convenience fixture.
            let outcome = executor.block_on(
                crate::catalog::admission_test_support::publish_catalog_fixture(
                    &runtime,
                    provider.incarnation(),
                    crate::catalog::catalog_request::CatalogPublicationRequest::CreateView {
                        namespace: CatalogNamespaceName::new("db"),
                        creation,
                    },
                ),
            );
            assert!(matches!(outcome, CatalogOutcome::KnownCommitted { .. }));
            let request = ConnectorViewRequest {
                view: ConnectorViewIdentity {
                    instance_id: provider.descriptor().instance_id.clone(),
                    namespace: "db".into(),
                    view: "v".into(),
                },
                context: test_context(),
            };
            let value =
                crate::metadata::with_pure_schema_creation(&request.context.clone(), |creation| {
                    provider
                        .load_view(request, creation)
                        .map_err(crate::metadata::metadata_creation_error)
                })
                .unwrap();
            assert_eq!(value.definition.raw_sql, definition.raw_sql);
            assert_eq!(value.definition.default_catalog, definition.default_catalog);
            assert_eq!(
                value.definition.default_namespace,
                definition.default_namespace
            );
            assert_eq!(
                value.definition.columns[0].value_type,
                novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int32,
                    true
                )
            );
            assert_eq!(server.count("POST", "/v1/namespaces/db/views"), 1);
            assert_eq!(server.count("POST", "/v1/namespaces/db/views/v"), 0);
        }

        #[test]
        fn dropping_a_dialect_is_refused_before_send() {
            let server = TestServer::start(
                Script::new()
                    .on("GET", "/v1/config", Reply::config(&[], &[], None))
                    .on("GET", "/v1/namespaces/db/views/v", load_view_reply())
                    .on("POST", "/v1/namespaces/db/views/v", Reply::status(200)),
            );
            let (_executor, runtime) = rest_runtime(&server);
            let message = refused_as_invalid(create_view(
                &runtime,
                "db",
                "v",
                &novarocks_definition("select 2 as a"),
                None,
                true,
                &[],
                &test_context(),
            ));
            assert!(message.contains("spark"), "{message}");
            assert!(
                message.contains("replace.drop-dialect.allowed"),
                "{message}"
            );
            assert_eq!(server.count("GET", "/v1/namespaces/db/views/v"), 1);
            assert_eq!(
                server.count("POST", "/v1/namespaces/db/views/v"),
                0,
                "no commit request is sent"
            );
        }

        #[test]
        fn an_invalid_history_property_is_refused_before_send() {
            let server = TestServer::start(
                Script::new()
                    .on("GET", "/v1/config", Reply::config(&[], &[], None))
                    .on("GET", "/v1/namespaces/db/views/v", load_view_reply())
                    .on("POST", "/v1/namespaces/db/views", Reply::status(200))
                    .on("POST", "/v1/namespaces/db/views/v", Reply::status(200)),
            );
            let (_executor, runtime) = rest_runtime(&server);
            let invalid = [("version.history.num-entries".to_string(), "0".to_string())];
            for replace in [false, true] {
                let message = refused_as_invalid(create_view(
                    &runtime,
                    "db",
                    "v",
                    &novarocks_definition("select 2 as a"),
                    None,
                    replace,
                    &invalid,
                    &test_context(),
                ));
                assert!(message.contains("version.history.num-entries"), "{message}");
            }
            assert_eq!(server.count("POST", "/v1/namespaces/db/views"), 0);
            assert_eq!(server.count("POST", "/v1/namespaces/db/views/v"), 0);
        }
    }

    pub(super) fn view_provider(runtime: IcebergMetadataContext) -> IcebergMetadata {
        IcebergMetadata::new(
            ConnectorInstanceDescriptor {
                provider_id: novarocks_connector_types::ConnectorProviderId::parse("iceberg")
                    .unwrap(),
                instance_id: novarocks_connector_types::ConnectorInstanceId::parse("ice").unwrap(),
            },
            novarocks_connector_types::testkit::provider_binding_epoch(),
            Arc::new(runtime),
        )
    }

    struct ListingCpu {
        descriptor: ConnectorInstanceDescriptor,
        incarnation: ProviderBindingEpoch,
    }
    impl novarocks_connector_api::connector::ProviderMetadataCpuPort for ListingCpu {
        fn submit_metadata_in(
            &self,
            input: &mut Option<novarocks_connector_api::connector::ProviderMetadataCpuInput>,
        ) -> Result<(), ConnectorError> {
            let phase = input.as_ref().expect("one original listing CPU input");
            assert_eq!(phase.descriptor(), &self.descriptor);
            assert_eq!(phase.incarnation(), self.incarnation);
            assert_eq!(
                phase.original_source_type_id(),
                std::any::TypeId::of::<
                    crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal,
                >()
            );
            input.take().unwrap().run_original_phase();
            Ok(())
        }
        fn poll_finished(
            &self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), ConnectorError>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_closed(
            &self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), ConnectorError>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
            None
        }
    }
    // Provider algorithm fixture only. The FE owner tests the actual worker,
    // queue grant, footer and Root lifetime; this fixture grants none of them.
    fn listing_cpu(
        provider: &IcebergMetadata,
    ) -> Arc<dyn novarocks_connector_api::connector::ProviderMetadataCpuPort> {
        Arc::new(ListingCpu {
            descriptor: provider.descriptor().clone(),
            incarnation: provider.incarnation(),
        })
    }

    fn listing_request(
        provider: &IcebergMetadata,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> ConnectorListViewsRequest {
        ConnectorListViewsRequest {
            namespace: novarocks_connector_types::ConnectorNamespaceIdentity {
                instance_id: provider.descriptor().instance_id.clone(),
                namespace: Arc::from("db"),
            },
            page_size: novarocks_connector_api::connector::ConnectorListingPageSize::DEFAULT,
            context,
        }
    }

    #[test]
    fn asynchronous_view_listing_keeps_real_unsupported_instead_of_empty_success() {
        let (executor, _warehouse, runtime) = rest_runtime();
        let provider = view_provider(runtime);
        let synchronous = provider
            .list_views(listing_request(&provider, test_context()))
            .expect_err("REST view listing is disabled in this fixture");
        let asynchronous = executor
            .block_on(provider.list_views_async(
                listing_request(&provider, test_context()),
                listing_cpu(&provider),
            ))
            .expect_err("the async path cannot fabricate authoritative absence");
        assert_eq!(asynchronous.kind(), ConnectorErrorKind::Unsupported);
        assert_eq!(asynchronous.kind(), synchronous.kind());
        assert_eq!(asynchronous.message(), synchronous.message());
    }

    #[test]
    fn asynchronous_view_listing_rejects_foreign_owner_stop_and_deadline_before_catalog() {
        let (executor, _warehouse, runtime) = rest_runtime();
        let provider = view_provider(runtime);
        let mut foreign = listing_request(&provider, test_context());
        foreign.namespace.instance_id =
            novarocks_connector_types::ConnectorInstanceId::parse("other").unwrap();
        let error = executor
            .block_on(provider.list_views_async(foreign, listing_cpu(&provider)))
            .expect_err("the exact provider owner is checked before catalog work");
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);

        let stop = novarocks_connector_api::connector::ConnectorStopOwner::new();
        let stopped = novarocks_connector_api::connector::ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            stop.view(),
            65536,
            262144,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        stop.request_stop();
        let error = executor
            .block_on(
                provider
                    .list_views_async(listing_request(&provider, stopped), listing_cpu(&provider)),
            )
            .expect_err("the original stop cannot reach an unsupported catalog call");
        assert_eq!(error.kind(), ConnectorErrorKind::Cancelled);

        let expired = novarocks_connector_api::connector::ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(30),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            65536,
            262144,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        // Use the existing deadline projection rather than changing a live clock.
        let expired = expired.with_earlier_deadline(std::time::Instant::now());
        let error = executor
            .block_on(
                provider
                    .list_views_async(listing_request(&provider, expired), listing_cpu(&provider)),
            )
            .expect_err("the original expired deadline cannot reach the catalog");
        assert_eq!(error.kind(), ConnectorErrorKind::DeadlineExceeded);
    }

    #[test]
    fn view_listing_mapping_keeps_exact_identity_and_rechecks_original_control() {
        let (_executor, _warehouse, runtime) = rest_runtime();
        let provider = view_provider(runtime);
        let request = listing_request(&provider, test_context());
        let identities = listed_view_identities(
            &provider,
            &request,
            Ok(vec!["v2".to_owned(), "v1".to_owned()]),
        )
        .unwrap();
        assert_eq!(
            identities
                .iter()
                .map(|view| view.view.as_ref())
                .collect::<Vec<_>>(),
            ["v2", "v1"],
            "Provider identity projection does not invent ordering or drop names"
        );
        assert!(identities.iter().all(|view| {
            view.instance_id == provider.descriptor().instance_id
                && view.namespace == request.namespace.namespace
        }));
        let stop = novarocks_connector_api::connector::ConnectorStopOwner::new();
        let stopped = listing_request(
            &provider,
            novarocks_connector_api::connector::ConnectorRequestContext::try_new(
                std::time::Instant::now() + std::time::Duration::from_secs(30),
                stop.view(),
                65536,
                262144,
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap(),
        );
        stop.request_stop();
        assert_eq!(
            listed_view_identities(&provider, &stopped, Ok(Vec::new()))
                .expect_err("even an empty result must recheck the original stop")
                .kind(),
            ConnectorErrorKind::Cancelled
        );
    }

    #[test]
    fn selected_view_listing_error_keeps_original_source_before_later_stop() {
        use novarocks_failure_types::FailureProjection;

        let (_executor, _warehouse, runtime) = rest_runtime();
        let provider = view_provider(runtime);
        let stop = novarocks_connector_api::connector::ConnectorStopOwner::new();
        let request = listing_request(
            &provider,
            novarocks_connector_api::connector::ConnectorRequestContext::try_new(
                std::time::Instant::now() + std::time::Duration::from_secs(30),
                stop.view(),
                65536,
                262144,
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap(),
        );
        let original_source = novarocks_scalar_types::CompileControlError::from_domain(
            novarocks_scalar_types::owned_resources::layout::LayoutResourceError::SourceModel,
        );
        let original = ConnectorError::compile_interruption(original_source.clone());
        let expected_fact = original.failure_fact();
        let selected = Err(original.clone());
        stop.request_stop();
        let actual = listed_view_identities(&provider, &request, selected)
            .expect_err("later stop cannot overwrite a catalog-selected Source");
        assert_eq!(actual, original, "including the same opaque cause identity");
        assert_eq!(actual.failure_fact(), expected_fact);
        let preserved = std::error::Error::source(&actual)
            .unwrap()
            .downcast_ref::<novarocks_failure_types::SharedFailureCause>()
            .unwrap()
            .downcast_ref::<novarocks_scalar_types::CompileControlError>();
        assert_eq!(preserved, Some(&original_source));
        let mut work = async_listing::Work::new(
            provider.clone(),
            request.clone(),
            async_listing::Listing::Views,
        );
        work.receive(Err(actual.clone()));
        work.run();
        assert_eq!(
            work.error(),
            Some(actual),
            "the closed phase also preserves raw Err before later stop/CPU work"
        );
        assert_eq!(
            listed_view_identities(&provider, &request, Ok(Vec::new()))
                .expect_err("a successful empty listing still observes the original stop")
                .kind(),
            ConnectorErrorKind::Cancelled
        );
    }
}

#[cfg(test)]
mod declaration_tests {
    use super::*;
    use crate::rest_protocol::view_metadata::decode_test_metadata;
    use arrow::datatypes::{DataType, Field, TimeUnit};
    use novarocks_connector_types::ConnectorViewColumn;
    use novarocks_scalar_types::{
        CharacterKind, CharacterType, FunctionValueType, ValueKind, ValueLayout, ValueLogicalType,
        ValueTypeRef, ValueTypeStorageLifetime,
    };

    fn definition(value: FunctionValueType) -> ConnectorViewDefinition {
        let mut result = super::tests::novarocks_definition(
            "SELECT  /* exact source */ CAST(NULL AS integer) AS a",
        );
        result.columns = vec![ConnectorViewColumn {
            name: "a".into(),
            value_type: value,
        }]
        .into();
        result
    }
    fn prepared(value: FunctionValueType) -> ViewDefinition {
        let (value, properties) =
            prepare_definition(&definition(value), None, &[], &request().context).unwrap();
        assert!(properties.is_empty());
        assert_eq!(value.summary.len(), 1);
        value
    }
    fn metadata(definition: ViewDefinition, version: i32) -> ViewMetadata {
        decode_test_metadata(metadata_json(definition, version))
    }
    fn metadata_json(mut definition: ViewDefinition, version: i32) -> serde_json::Value {
        // Java REST rebuilds the first version; it does not echo client summary.
        definition.summary = HashMap::new();
        serde_json::json!({
            "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385", "format-version":1,
            "location":"s3://warehouse/db/v", "current-version-id":version,
            "versions":[{"version-id":version, "schema-id":definition.schema.schema_id(),
                "timestamp-ms":1_600_000_000_000_i64, "summary":definition.summary,
                "representations":[{"type":"sql", "sql":definition.sql, "dialect":"trino"}],
                "default-catalog":definition.default_catalog,
                "default-namespace":definition.default_namespace}],
            "version-log":[{"version-id":version,"timestamp-ms":1_600_000_000_000_i64}],
            "schemas":[definition.schema], "properties":{}
        })
    }
    fn request() -> ConnectorViewRequest {
        ConnectorViewRequest {
            view: ConnectorViewIdentity {
                instance_id: novarocks_connector_types::ConnectorInstanceId::parse("ice").unwrap(),
                namespace: "db".into(),
                view: "v".into(),
            },
            context: super::tests::test_context(),
        }
    }
    fn load(metadata: &ViewMetadata) -> Result<ConnectorViewMetadataValue, ConnectorError> {
        let request = request();
        crate::metadata::with_pure_schema_creation(&request.context.clone(), |creation| {
            materialize_view_metadata(request, metadata, creation)
                .map_err(crate::metadata::metadata_creation_error)
        })
    }

    #[test]
    fn view_schema_preserves_the_typed_row_name_rejections() {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection};
        let declared = |name: &str| {
            let fields = ["Entry", name]
                .into_iter()
                .map(|name| Field::new(name, DataType::Int32, true))
                .collect::<Vec<_>>();
            definition(FunctionValueType::new(
                DataType::Struct(fields.into()),
                true,
            ))
        };
        let context = request().context;
        let anonymous = prepare_definition(&declared(""), None, &[], &context)
            .expect_err("anonymous ROW field is rejected");
        assert_eq!(anonymous.kind(), ConnectorErrorKind::Unsupported);
        let duplicate = prepare_definition(&declared("entry"), None, &[], &context)
            .expect_err("duplicate ROW field is rejected");
        assert_eq!(
            duplicate.failure_fact(),
            FailureFact::new(
                FailureClass::Data,
                novarocks_failure_types::connector_reason::ICEBERG_DUPLICATE_ROW_FIELD_NAME,
            ),
        );
        assert!(prepare_definition(&declared("other"), None, &[], &context).is_ok());
    }

    #[test]
    fn java_created_view_without_client_summary_keeps_named_sql_context_and_nullable_type() {
        let stored = prepared(FunctionValueType::new(DataType::Int32, true));
        let (_, schema, version, _) =
            ViewCreate::validate("v".into(), stored.clone(), HashMap::new(), None)
                .unwrap()
                .into_parts();
        assert_eq!(schema.schema_id(), version.schema_id);
        let [crate::rest_protocol::mutation::ViewRepresentationWire::Sql(sql)] =
            version.representations.as_slice()
        else {
            panic!("NovaRocks creations author exactly one SQL representation");
        };
        assert_eq!(sql.dialect, "trino");
        assert_eq!(
            sql.sql,
            "SELECT  /* exact source */ CAST(NULL AS integer) AS a"
        );
        assert!(schema.as_struct().fields()[0].required);
        let observed = load(&metadata(stored, 1)).unwrap();
        assert_eq!(
            observed.definition.raw_sql.as_ref(),
            "SELECT  /* exact source */ CAST(NULL AS integer) AS a"
        );
        assert_eq!(
            observed.definition.default_catalog.as_deref(),
            Some("source_catalog")
        );
        assert_eq!(
            observed.definition.default_namespace.as_ref(),
            "source_namespace"
        );
        assert_eq!(observed.definition.columns[0].name.as_ref(), "a");
        assert_eq!(
            observed.definition.columns[0].value_type,
            FunctionValueType::new(DataType::Int32, true)
        );
    }
    #[test]
    fn metadata_discovery_uses_the_same_view_version_for_columns_and_sql() {
        use novarocks_connector_api::connector::{DiscoveryColumnProjection, DiscoveryProjection};
        let declaration = metadata(prepared(FunctionValueType::new(DataType::Int32, true)), 4);
        let original = load(&declaration).unwrap();
        let request = request();
        let discovery = crate::metadata::with_pure_schema_creation(&request.context, |creation| {
            discover_view_metadata(
                request.view.clone(),
                &declaration,
                DiscoveryProjection {
                    columns: Some(DiscoveryColumnProjection {
                        data_type: true,
                        ..Default::default()
                    }),
                    view_definition: true,
                },
                creation,
            )
            .map_err(crate::metadata::metadata_creation_error)
        })
        .unwrap();
        assert_eq!(
            original.iceberg_version,
            Some(novarocks_connector_types::ConnectorIcebergViewVersion {
                uuid: [
                    0xfa, 0x65, 0x06, 0xc3, 0x76, 0x81, 0x40, 0xc8, 0x86, 0xdc, 0xe3, 0x65, 0x61,
                    0xf8, 0x33, 0x85,
                ],
                version_id: 4,
            }),
        );
        assert_eq!(discovery.version.as_ref(), Some(&original.version));
        assert_eq!(
            discovery.view_definition.as_ref(),
            Some(&original.definition.raw_sql)
        );
        assert_eq!(discovery.columns.len(), 1);
        assert_eq!(discovery.columns[0].name.as_ref(), "a");
        assert_eq!(
            discovery.columns[0].data_type.as_ref(),
            Some(&original.definition.columns[0].value_type)
        );
        assert!(discovery.columns[0].nullable);
    }

    #[test]
    fn stored_view_selects_the_trino_representation_case_insensitively() {
        let stored = prepared(FunctionValueType::new(DataType::Int32, true));
        let mut json = metadata_json(stored, 1);
        let version = &mut json["versions"][0];
        version["representations"] = serde_json::json!([
            {"type": "future-plan"},
            {"type": "sql", "dialect": "starrocks", "sql": "SELECT 9 AS a"},
            {"type": "sql", "dialect": "TrInO", "sql": "SELECT  /* authored */ 1 AS a"},
            {"type": "sql", "dialect": "spark", "sql": "SELECT 8 AS a"}
        ]);
        version.as_object_mut().unwrap().remove("default-catalog");
        let metadata: ViewMetadata = decode_test_metadata(json);
        let observed = load(&metadata).unwrap();
        assert_eq!(observed.definition.dialect, ConnectorViewDialect::Trino);
        assert_eq!(
            observed.definition.raw_sql.as_ref(),
            "SELECT  /* authored */ 1 AS a"
        );
        assert_eq!(observed.definition.default_catalog, None);
        assert_eq!(
            observed.definition.default_namespace.as_ref(),
            "source_namespace"
        );
    }

    #[test]
    fn stored_view_rejects_foreign_sql_representations_with_available_dialects() {
        let stored = prepared(FunctionValueType::new(DataType::Int32, true));
        let mut json = metadata_json(stored, 1);
        for dialects in [vec!["starrocks"], vec!["starrocks", "Spark"]] {
            json["versions"][0]["representations"] = serde_json::json!(
                dialects
                    .iter()
                    .map(|dialect| serde_json::json!({
                        "type": "sql", "dialect": dialect, "sql": "SELECT 9 AS a",
                    }))
                    .collect::<Vec<_>>()
            );
            let metadata: ViewMetadata = decode_test_metadata(json.clone());
            let error = load(&metadata).unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            assert!(
                error
                    .message()
                    .contains("no supported SQL representation for dialect 'trino'")
            );
            for dialect in dialects {
                assert!(error.message().contains(dialect));
            }
        }
    }

    #[test]
    fn stored_view_without_sql_reports_the_unknown_representation_type() {
        let mut document =
            metadata_json(prepared(FunctionValueType::new(DataType::Int32, true)), 1);
        document["versions"][0]["representations"] = serde_json::json!([{"type":"future-plan"}]);
        let error = load(&decode_test_metadata(document)).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert!(error.message().contains("future-plan"));
    }

    #[test]
    fn declaration_identity_includes_the_complete_current_storage_table() {
        let mut document =
            metadata_json(prepared(FunctionValueType::new(DataType::Int32, true)), 1);
        let plain = load(&decode_test_metadata(document.clone())).unwrap();
        document["versions"][0]["storage-table"] =
            serde_json::json!({"namespace":["db"], "name":"storage"});
        let materialized = load(&decode_test_metadata(document.clone())).unwrap();
        assert_eq!(plain.definition, materialized.definition);
        assert_ne!(plain.version, materialized.version);
        for (field, value) in [
            ("name", serde_json::json!("other")),
            ("namespace", serde_json::json!(["other", "db"])),
            ("catalog", serde_json::json!("other")),
        ] {
            let mut changed = document.clone();
            changed["versions"][0]["storage-table"][field] = value;
            assert_ne!(
                materialized.version,
                load(&decode_test_metadata(changed)).unwrap().version
            );
        }
    }

    #[test]
    fn standard_view_types_do_not_require_an_engine_or_private_type_summary() {
        use novarocks_scalar_types::{
            TemporalPrecision, TemporalType, ValueKind, ValueLayout, ValueTypeRef,
            ValueTypeStorageLifetime,
        };
        let temporal = |ty: TemporalType| {
            FunctionValueType::try_from_value(
                ValueTypeRef::try_new(
                    ValueKind::Temporal(ty),
                    false,
                    ValueTypeStorageLifetime::pure(),
                )
                .unwrap(),
                ValueLayout::try_new(&ty.carrier(), ValueTypeStorageLifetime::pure()).unwrap(),
            )
            .unwrap()
        };
        for value in [
            FunctionValueType::new(DataType::Boolean, false),
            FunctionValueType::new(DataType::Int32, false),
            FunctionValueType::new(DataType::Int64, false),
            FunctionValueType::new(DataType::Float32, false),
            FunctionValueType::new(DataType::Float64, false),
            FunctionValueType::new(DataType::Decimal128(20, 3), false),
            FunctionValueType::new(DataType::Utf8, false),
            FunctionValueType::new(DataType::Binary, false),
            FunctionValueType::new(DataType::LargeUtf8, true),
            FunctionValueType::new(DataType::Utf8View, true),
            FunctionValueType::new(DataType::LargeBinary, true),
            FunctionValueType::new(DataType::BinaryView, true),
            FunctionValueType::new(
                DataType::List(Arc::new(Field::new("item", DataType::LargeUtf8, true))),
                true,
            ),
            FunctionValueType::new(DataType::Date32, false),
            temporal(TemporalType::Time(TemporalPrecision::MICROSECONDS)),
            temporal(TemporalType::Timestamp(TemporalPrecision::MICROSECONDS)),
            temporal(TemporalType::Timestamp(TemporalPrecision::NANOSECONDS)),
            temporal(TemporalType::TimestampWithTimeZone(
                TemporalPrecision::MICROSECONDS,
            )),
            temporal(TemporalType::TimestampWithTimeZone(
                TemporalPrecision::NANOSECONDS,
            )),
            FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                false,
                ValueLogicalType::Uuid,
            )
            .unwrap(),
            FunctionValueType::try_with_logical_type(
                DataType::LargeBinary,
                false,
                ValueLogicalType::Variant,
            )
            .unwrap(),
        ] {
            let raw = metadata(prepared(value.clone()), 1);
            let observed = load(&raw).unwrap();
            assert!(observed.definition.columns[0].value_type.nullable());
            assert_eq!(
                observed.definition.columns[0]
                    .value_type
                    .value_type()
                    .kind(),
                value.value_type().kind()
            );
        }
    }

    fn character_view_value(kind: CharacterKind, list: bool) -> FunctionValueType {
        let storage = ValueTypeStorageLifetime::pure();
        let character = ValueTypeRef::try_new(
            ValueKind::BoundedCharacter(CharacterType::new(kind, 6).unwrap()),
            true,
            storage.clone(),
        )
        .unwrap();
        let (declaration, layout) = if list {
            (
                ValueTypeRef::try_new(ValueKind::List(character), true, storage.clone()).unwrap(),
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            )
        } else {
            (character, DataType::Utf8)
        };
        FunctionValueType::try_from_value(
            declaration,
            ValueLayout::try_new(&layout, storage).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn icebergs_standard_view_schema_publishes_unbounded_varchar_recursively() {
        for nested in [false, true] {
            let value = character_view_value(CharacterKind::Varchar, nested);
            let stored = metadata(prepared(value), 1);
            let observed = load(&stored).unwrap();
            let ty = observed.definition.columns[0].value_type.value_type();
            if nested {
                let ValueKind::List(child) = ty.kind() else {
                    panic!("expected a persisted list");
                };
                assert_eq!(child.kind(), &ValueKind::String);
            } else {
                assert_eq!(ty.kind(), &ValueKind::String);
            }
        }
    }

    #[test]
    fn iceberg_view_char_is_unsupported_before_preparing_publication() {
        for nested in [false, true] {
            let original = character_view_value(CharacterKind::Char, nested);
            let error = prepare_definition(&definition(original), None, &[], &request().context)
                .unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            assert!(error.message().contains("view types do not support CHAR"));
        }
    }
    #[test]
    fn unsupported_types_are_refused_before_any_view_publication() {
        let mut values = vec![
            FunctionValueType::new(DataType::Int8, true),
            FunctionValueType::new(DataType::Int16, true),
            FunctionValueType::new(DataType::UInt32, true),
            FunctionValueType::new(DataType::Null, true),
            FunctionValueType::new(DataType::Time64(TimeUnit::Nanosecond), true),
            FunctionValueType::new(DataType::Timestamp(TimeUnit::Millisecond, None), true),
            FunctionValueType::new(DataType::FixedSizeBinary(16), true),
            FunctionValueType::new(
                DataType::Timestamp(TimeUnit::Microsecond, Some("Europe/Paris".into())),
                true,
            ),
            FunctionValueType::new(
                DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                true,
            ),
        ];
        for (carrier, domain) in [
            (DataType::LargeBinary, ValueLogicalType::Json),
            (DataType::Binary, ValueLogicalType::Hll),
            (DataType::Binary, ValueLogicalType::Bitmap),
            (DataType::FixedSizeBinary(16), ValueLogicalType::LargeInt),
        ] {
            values.push(FunctionValueType::try_with_logical_type(carrier, true, domain).unwrap());
        }
        for value in values {
            let error =
                prepare_definition(&definition(value), None, &[], &request().context).unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        }
    }
    #[test]
    fn nested_view_nullability_is_canonical_while_identity_keeps_original_required_bits() {
        let ty = DataType::Struct(
            vec![
                Arc::new(Field::new(
                    "items",
                    DataType::List(Arc::new(Field::new("item", DataType::Int32, false))),
                    false,
                )),
                Arc::new(Field::new(
                    "pairs",
                    DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(
                                vec![
                                    Field::new("key", DataType::Int64, false),
                                    Field::new("value", DataType::Utf8, false),
                                ]
                                .into(),
                            ),
                            false,
                        )),
                        false,
                    ),
                    false,
                )),
            ]
            .into(),
        );
        let mut changed = metadata_json(prepared(FunctionValueType::new(ty, false)), 1);
        let raw = decode_test_metadata(changed.clone());
        changed["schemas"][0]["fields"][0]["required"] = false.into();
        let members = &mut changed["schemas"][0]["fields"][0]["type"]["fields"];
        members[0]["required"] = true.into();
        members[0]["type"]["element-required"] = true.into();
        members[1]["required"] = true.into();
        members[1]["type"]["value-required"] = true.into();
        let changed: ViewMetadata = decode_test_metadata(changed);
        let first = load(&raw).unwrap();
        let second = load(&changed).unwrap();
        assert_ne!(first.version, second.version);
        assert_eq!(first.definition.columns, second.definition.columns);
        let top = first.definition.columns[0].value_type.value_type();
        assert!(top.nullable());
        let novarocks_scalar_types::ValueKind::Struct(fields) = top.kind() else {
            panic!("struct")
        };
        assert!(fields.iter().all(|f| f.value_type().nullable()));
        let novarocks_scalar_types::ValueKind::List(item) = fields[0].value_type().kind() else {
            panic!("list")
        };
        assert!(item.nullable());
        let novarocks_scalar_types::ValueKind::Map { key, value } = fields[1].value_type().kind()
        else {
            panic!("map")
        };
        assert!(!key.nullable());
        assert!(value.nullable());
    }
    #[test]
    fn standard_fixed_binary_never_recovers_a_nova_nominal_domain() {
        let mut value = metadata_json(prepared(FunctionValueType::new(DataType::Binary, true)), 1);
        value["schemas"][0]["fields"][0]["type"] = "fixed[16]".into();
        value["versions"][0]["summary"] =
            serde_json::json!({"engine-name":"novarocks", "novarocks.source-format":"future"});
        let observed = load(&decode_test_metadata(value)).unwrap();
        assert_eq!(
            observed.definition.columns[0].value_type,
            FunctionValueType::new(DataType::Binary, true)
        );
    }
    #[test]
    fn reused_numeric_ids_bind_the_observed_schema_sql_and_context() {
        let original = metadata_json(prepared(FunctionValueType::new(DataType::Int32, true)), 1);
        let other_type = metadata(prepared(FunctionValueType::new(DataType::Int64, true)), 1);
        let baseline = load(&decode_test_metadata(original.clone()))
            .unwrap()
            .version;
        assert_ne!(baseline, load(&other_type).unwrap().version);
        for field in ["sql", "default-catalog", "default-namespace"] {
            let mut value = original.clone();
            match field {
                "sql" => value["versions"][0]["representations"][0]["sql"] = "SELECT 2 AS a".into(),
                "default-catalog" => value["versions"][0][field] = "another".into(),
                _ => value["versions"][0][field] = serde_json::json!(["another"]),
            }
            assert_ne!(
                baseline,
                load(&decode_test_metadata(value)).unwrap().version
            );
        }
    }
    #[test]
    fn declaration_identity_canonicalizes_identifier_order_without_discarding_ids() {
        let mut value = metadata_json(prepared(FunctionValueType::new(DataType::Int32, true)), 1);
        let mut second = value["schemas"][0]["fields"][0].clone();
        second["id"] = 2.into();
        second["name"] = "b".into();
        value["schemas"][0]["fields"]
            .as_array_mut()
            .unwrap()
            .push(second);
        value["schemas"][0]["identifier-field-ids"] = serde_json::json!([1, 2]);
        let original: ViewMetadata = decode_test_metadata(value.clone());
        let identity = load(&original).unwrap().version;
        value["schemas"][0]["identifier-field-ids"] = serde_json::json!([2, 1]);
        assert_eq!(
            identity,
            load(&decode_test_metadata(value.clone())).unwrap().version
        );
        value["schemas"][0]["identifier-field-ids"] = serde_json::json!([1]);
        assert_ne!(
            identity,
            load(&decode_test_metadata(value)).unwrap().version
        );
    }
    #[test]
    fn same_descriptor_and_epoch_do_not_substitute_for_the_original_generation_owner() {
        let (_executor, _warehouse, runtime) = super::tests::rest_runtime();
        let provider = super::tests::view_provider(runtime.clone());
        let other = IcebergMetadata::new(
            provider.descriptor().clone(),
            provider.incarnation(),
            Arc::new(runtime),
        );
        let raw = || metadata(prepared(FunctionValueType::new(DataType::Int32, true)), 1);
        let preparation = provider.prepared_view_facts(request(), raw());
        let error = crate::metadata::with_pure_schema_creation(&request().context, |creation| {
            other
                .create_prepared_view(preparation, creation)
                .map_err(crate::metadata::metadata_creation_error)
        })
        .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        let preparation = provider.prepared_view_facts(request(), raw());
        crate::metadata::with_pure_schema_creation(&request().context, |creation| {
            provider
                .clone()
                .create_prepared_view(preparation, creation)
                .map_err(crate::metadata::metadata_creation_error)
        })
        .unwrap();
    }

    #[test]
    fn original_schema_control_and_source_refusals_survive_without_reclassification() {
        use novarocks_connector_types::PureProviderCompileError;
        use novarocks_scalar_types::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        let raw = metadata(prepared(FunctionValueType::new(DataType::Int32, true)), 1);
        for expected in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
            CompileControlError::from_domain(LayoutResourceError::SourceModel),
        ] {
            let mut allocations = |_: std::alloc::Layout| Ok(());
            let mut work = |units: usize| {
                if units > 0 {
                    Err(expected.clone())
                } else {
                    Ok(())
                }
            };
            let mut creation =
                novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                    ValueTypeStorageLifetime::pure(),
                    &mut allocations,
                    &mut work,
                );
            let error = materialize_view_metadata(request(), &raw, &mut creation).unwrap_err();
            assert!(
                matches!(error, PureProviderCompileError::Control(actual) if actual == expected)
            );
        }
    }

    #[test]
    fn public_column_name_arc_refusal_keeps_the_original_source_cause() {
        use novarocks_connector_types::PureProviderCompileError;
        use novarocks_scalar_types::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        let name = "a".repeat(277);
        let mut value = metadata_json(prepared(FunctionValueType::new(DataType::Int32, true)), 1);
        value["schemas"][0]["fields"][0]["name"] = name.clone().into();
        let raw: ViewMetadata = decode_test_metadata(value);
        let requested = novarocks_scalar_types::owned_resources::layout::arc_layout(
            std::alloc::Layout::array::<u8>(name.len()).unwrap(),
        )
        .unwrap();
        let expected = CompileControlError::from_domain(LayoutResourceError::SourceModel);
        let refused = std::cell::Cell::new(false);
        let mut allocations = |layout: std::alloc::Layout| {
            if layout == requested {
                refused.set(true);
                Err(expected.clone())
            } else {
                Ok(())
            }
        };
        let mut work = |_: usize| Ok(());
        let mut creation =
            novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut allocations,
                &mut work,
            );
        let error = materialize_view_metadata(request(), &raw, &mut creation).unwrap_err();
        assert!(
            refused.get(),
            "the public name Arc has its own original request"
        );
        assert!(matches!(error, PureProviderCompileError::Control(actual) if actual == expected));
    }
    #[test]
    fn declaration_identity_observer_preserves_the_original_source_and_stops_before_later_bytes() {
        use novarocks_connector_types::PureProviderCompileError;
        use novarocks_scalar_types::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        let raw = metadata(prepared(FunctionValueType::new(DataType::Int32, true)), 1);
        let expected = CompileControlError::from_domain(LayoutResourceError::SourceModel);
        let successful_calls = std::cell::Cell::new(0usize);
        let mut allocations = |_: std::alloc::Layout| Ok(());
        let mut observe = |_: usize| {
            successful_calls.set(successful_calls.get() + 1);
            Ok(())
        };
        let mut creation =
            novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut allocations,
                &mut observe,
            );
        version_identity::observed(
            &raw,
            raw.current_version(),
            raw.current_schema(),
            &mut creation,
        )
        .unwrap();
        // The final observed write is inside the raw schema declaration observer.
        for refusal in [4, successful_calls.get()] {
            let calls = std::cell::Cell::new(0usize);
            let mut work = |_: usize| {
                calls.set(calls.get() + 1);
                assert!(
                    calls.get() <= refusal,
                    "identity callback after primary refusal"
                );
                if calls.get() == refusal {
                    Err(expected.clone())
                } else {
                    Ok(())
                }
            };
            let mut creation =
                novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                    ValueTypeStorageLifetime::pure(),
                    &mut allocations,
                    &mut work,
                );
            let error = version_identity::observed(
                &raw,
                raw.current_version(),
                raw.current_schema(),
                &mut creation,
            )
            .unwrap_err();
            assert!(
                matches!(error, PureProviderCompileError::Control(actual) if actual == expected)
            );
            assert_eq!(calls.get(), refusal);
        }
    }
}
