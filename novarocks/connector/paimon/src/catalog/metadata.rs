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

use super::{
    Catalog, Error, Kind, Result, ordinary, suspended,
    view::{AuthorizedTable, Binding, unsupported},
};
use arrow::datatypes::{DataType, Field, Schema};
use futures::future::BoxFuture;
use novarocks_connector_api::connector::{read_stack::ConnectorReadSchemaCreation as Creation, *};
use novarocks_connector_types::{
    CatalogName, ConnectorExactSemanticRevision, ConnectorNamespaceIdentity,
    ConnectorReadChangeWindow, ConnectorReadExecutionSchema, ConnectorReadReferenceFacts,
    ConnectorReadSelector, ConnectorTableDefinitionFacts, ConnectorTableHandle,
    ConnectorTableIdentity, ConnectorTableObjectId, ConnectorTablePlanningFacts,
    PureConnectorCompileError as Compile,
};
use novarocks_scalar_types::{
    CompileControlError, FunctionValueType, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
};
use paimon::spec::DataField;
use std::sync::Arc;

type Created<T> = std::result::Result<T, Compile<Error>>;

fn failure(cause: Compile<Error>) -> Error {
    match cause {
        Compile::Connector(error) => error,
        Compile::Control(reason) => Error::compile_interruption(reason),
    }
}

fn active(ctx: &ConnectorRequestContext) -> std::result::Result<(), CompileControlError> {
    if ctx.is_cancelled() {
        Err(CompileControlError::Cancelled)
    } else if std::time::Instant::now() >= ctx.deadline() {
        Err(CompileControlError::DeadlineExceeded)
    } else {
        Ok(())
    }
}

pub(crate) fn typed(
    field: &DataField,
    creation: &mut Creation<'_>,
) -> Created<(Field, FunctionValueType)> {
    creation.work(field.name().len() + 1)?;
    let logical =
        crate::schema::PaimonDataType::from_sdk(field.data_type()).map_err(|_| unsupported())?;
    let arrow = paimon::arrow::paimon_type_to_arrow_field(field.name(), field.data_type())
        .map_err(|_| unsupported())?;
    if !logical.accepts(arrow.data_type()) {
        return Err(unsupported().into());
    }
    creation.request(ValueTypeRef::storage_allocation_layout().map_err(|_| unsupported())?)?;
    let semantic = ValueTypeRef::try_from_external_field(&arrow, creation.storage())
        .map_err(|_| unsupported())?;
    let carrier = match arrow.data_type() {
        DataType::Utf8 => DataType::Utf8View,
        DataType::Binary => DataType::BinaryView,
        other => other.clone(),
    };
    let layout = ValueLayout::try_new(&carrier, creation.storage()).map_err(|_| unsupported())?;
    let binding = FunctionValueType::try_from_value(semantic, layout).map_err(|_| unsupported())?;
    Ok((
        Field::new(field.name(), carrier, arrow.is_nullable()),
        binding,
    ))
}

impl AuthorizedTable {
    fn discover(
        &self,
        p: DiscoveryProjection,
        creation: &mut Creation<'_>,
    ) -> Created<DiscoveredRelation> {
        let mut columns = Vec::new();
        if let Some(projection) = p.columns {
            columns = creation.reserve(self.schema.fields().len())?;
            for field in self.schema.fields() {
                let data_type = projection
                    .data_type
                    .then(|| typed(field, creation))
                    .transpose()?
                    .map(|pair| pair.1);
                let comment = field
                    .description()
                    .filter(|_| projection.comment)
                    .map(|v| DiscoveredColumn::copy_text(v, creation))
                    .transpose()?;
                columns.push(DiscoveredColumn {
                    extra_info: None,
                    name: DiscoveredColumn::copy_text(field.name(), creation)?,
                    data_type,
                    nullable: field.data_type().is_nullable(),
                    comment,
                    default_expression: None,
                });
            }
        }
        Ok(DiscoveredRelation {
            connector_column_source: None,
            identity: self.identity.clone(),
            kind: DiscoveryRelationKind::Table,
            columns,
            view_definition: None,
            version: None,
            retention: creation.storage(),
        })
    }
}

impl Binding {
    fn metadata(self, creation: &mut Creation<'_>) -> Created<ConnectorTableMetadata> {
        let source = &self.view.schema;
        let mut fields = creation.reserve(source.fields().len())?;
        let mut types = creation.reserve(source.fields().len())?;
        for field in source.fields() {
            let (arrow, ty) = typed(field, creation)?;
            fields.push(creation.arc(arrow)?);
            types.push(ty);
        }
        let schema = creation.arc(Schema::new(fields))?;
        let execution = ConnectorReadExecutionSchema::try_new(
            schema.clone(),
            types.into_boxed_slice(),
            creation.storage(),
        )?;
        let identity = self.view.table.identity.clone();
        let revision = self.view.revision()?;
        let version = bytes::Bytes::from(revision);
        let header = ConnectorTableMetadataHeader {
            table: ConnectorTableHandle::try_new(identity.catalog_name.clone(), version.clone())?,
            planning_facts: if crate::pushdown::append(source) {
                ConnectorTablePlanningFacts::empty()
                    .with_relation_pushdown(novarocks_connector_types::RelationPushdown::Unary)
            } else {
                ConnectorTablePlanningFacts::empty()
            },
            definition_facts: ConnectorTableDefinitionFacts::empty(),
            version: Some(version),
            statistics_data_version: None,
            identity,
        };
        let facts = ConnectorProcessLocalPayload::try_new_with_creation(
            self.key.clone(),
            creation.arc(self)?,
            creation,
        )?;
        Ok(
            ConnectorTableMetadata::try_new_typed(header, schema, execution, creation)?
                .with_source_read_facts(facts),
        )
    }
}

impl Catalog {
    fn binding<'a>(&self, metadata: &'a ConnectorTableMetadata) -> Result<&'a Binding> {
        let facts = metadata.source_read_facts().ok_or_else(unsupported)?;
        facts.validate_owner(&self.key)?;
        let binding = facts.value::<Binding>(self.key.catalog_name.as_str())?;
        if binding.key != self.key || binding.view.table.identity != metadata.identity {
            return Err(unsupported());
        }
        Ok(binding)
    }

    pub(super) async fn capture(&self, request: ConnectorTableRequest) -> Result<Binding> {
        let session = self.session(&request.table.catalog_name, &request.context)?;
        let table = session.authorize(request.table).await?;
        let view = match request.resolution {
            ConnectorTableResolution::HistoricalSnapshot(n) => {
                crate::history::select(
                    Arc::new(table),
                    &session.io,
                    &ConnectorHistorySelector::SnapshotId(n),
                )
                .await?
            }
            _ => session.current(table).await?,
        };
        request
            .context
            .original_operation_control()
            .check_active()?;
        Ok(Binding {
            key: self.key.clone(),
            reader: request
                .context
                .access_identity()
                .ok_or_else(unsupported)?
                .clone(),
            view,
        })
    }
}

impl ConnectorMetadata for Catalog {
    fn read_planning_initial_dependencies(
        &self,
    ) -> Result<Vec<novarocks_resource_api::SharedDependency>> {
        let installed = self.installation.as_ref().ok_or_else(suspended)?;
        let mut routes = vec![installed.dependency()?];
        if let Some(hms) = installed.metastore() {
            routes.push(novarocks_resource_api::SharedDependency::Thrift(
                hms.endpoint().clone(),
            ));
        }
        Ok(routes)
    }
    fn catalog_name(&self) -> &CatalogName {
        &self.key.catalog_name
    }
    fn supports_table_discovery(&self) -> bool {
        self.installation.is_some()
    }
    fn can_probe_discovery_name(&self, name: &str) -> bool {
        self.installation.is_some() && ordinary(name)
    }

    fn list_namespace_page(
        &self,
        r: ConnectorNamespacePageRequest,
    ) -> BoxFuture<'_, Result<ConnectorNamespaceListPage>> {
        Box::pin(async move {
            if r.page_token.is_some() {
                return Err(Error::new(
                    Kind::InvalidRequest,
                    "invalid Paimon namespace page",
                ));
            }
            Ok(ConnectorNamespaceListPage {
                namespaces: self.list_namespaces_async(r.listing).await?,
                next_page_token: None,
            })
        })
    }
    fn list_namespaces_async(
        &self,
        r: ConnectorListNamespacesRequest,
    ) -> BoxFuture<'_, Result<Vec<ConnectorNamespaceIdentity>>> {
        Box::pin(async move {
            let names = self
                .session(&r.catalog_name, &r.context)?
                .databases()
                .await?;
            Ok(names
                .into_iter()
                .map(|namespace| ConnectorNamespaceIdentity {
                    catalog_name: r.catalog_name.clone(),
                    namespace: namespace.into(),
                })
                .collect())
        })
    }
    fn namespace_exists_async(&self, r: ConnectorNamespaceRequest) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            let session = self.session(&r.namespace.catalog_name, &r.context)?;
            let name = super::component(&r.namespace.namespace)?;
            Ok(session.databases().await?.contains(name))
        })
    }
    fn list_tables_async(
        &self,
        r: ConnectorListTablesRequest,
    ) -> BoxFuture<'_, Result<Vec<ConnectorTableIdentity>>> {
        Box::pin(async move {
            let names = self
                .session(&r.namespace.catalog_name, &r.context)?
                .tables(&r.namespace.namespace)
                .await?;
            Ok(names
                .into_iter()
                .map(|table| ConnectorTableIdentity {
                    catalog_name: r.namespace.catalog_name.clone(),
                    namespace: r.namespace.namespace.clone(),
                    table: table.into(),
                })
                .collect())
        })
    }
    fn table_exists_async(&self, r: ConnectorTableRequest) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            let session = self.session(&r.table.catalog_name, &r.context)?;
            if matches!(
                r.resolution,
                ConnectorTableResolution::HistoricalSnapshot(_)
            ) {
                return Err(unsupported());
            }
            let path = match session.location(&r.table).await {
                Ok(path) => path,
                Err(e) if e.kind() == Kind::NotFound => return Ok(false),
                Err(e) => return Err(e),
            };
            let found = session.exists(&path).await?;
            if !found && session.registration.is_some() {
                return Err(Error::new(
                    Kind::CorruptData,
                    "registered Paimon table has no schema at its authorized location",
                ));
            }
            Ok(found)
        })
    }
    fn discover_table_async(
        &self,
        r: ConnectorTableRequest,
        p: DiscoveryProjection,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> BoxFuture<'_, Result<DiscoveredRelation>> {
        Box::pin(async move {
            let session = self.session(&r.table.catalog_name, &r.context)?;
            if matches!(
                r.resolution,
                ConnectorTableResolution::HistoricalSnapshot(_)
            ) {
                return Err(unsupported());
            }
            let table = session.authorize(r.table).await?;
            let storage = cpu.discovery_allocation()?;
            let mut request = |layout| storage.request(layout);
            let mut work = |_| active(&r.context);
            let mut creation = Creation::new(storage.clone().retention(), &mut request, &mut work);
            table.discover(p, &mut creation).map_err(failure)
        })
    }
    fn supports_native_history(&self) -> bool {
        true
    }
    fn prepare_observed_history<'a>(
        &'a self,
        original: &'a ConnectorTableMetadata,
        selector: ConnectorHistorySelector,
        ctx: ConnectorRequestContext,
    ) -> BoxFuture<'a, Result<(i64, ConnectorTablePreparation)>> {
        Box::pin(async move {
            let binding = self.binding(original)?;
            if binding.view.historical || ctx.access_identity() != Some(&binding.reader) {
                return Err(Error::new(
                    Kind::PermissionDenied,
                    "invalid Paimon history authorization",
                ));
            }
            let session = self.session(&original.identity.catalog_name, &ctx)?;
            let view =
                crate::history::select(binding.view.table.clone(), &session.io, &selector).await?;
            ctx.original_operation_control().check_active()?;
            let id = view.snapshot.as_ref().ok_or_else(unsupported)?.id();
            Ok((
                id,
                ConnectorTablePreparation::new(
                    self.key.catalog_name.clone(),
                    Binding {
                        view,
                        ..binding.clone()
                    },
                ),
            ))
        })
    }
    fn prepare_table(&self, r: ConnectorTableRequest) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            Ok(ConnectorTablePreparation::new(
                self.key.catalog_name.clone(),
                self.capture(r).await?,
            ))
        })
    }
    fn create_prepared_table(
        &self,
        p: ConnectorTablePreparation,
        creation: &mut Creation<'_>,
    ) -> Created<ConnectorTableMetadata> {
        self.installation.as_ref().ok_or_else(suspended)?;
        let binding = p.into_facts::<Binding>(&self.key.catalog_name)?;
        if binding.key != self.key {
            return Err(
                Error::new(Kind::PermissionDenied, "stale Paimon catalog preparation").into(),
            );
        }
        binding.metadata(creation)
    }
    fn bind_observed_input(
        &self,
        first: &ConnectorTableMetadata,
        authorized: &ConnectorTableMetadata,
        window: Option<ConnectorReadChangeWindow>,
        ctx: &ConnectorRequestContext,
        creation: &mut Creation<'_>,
    ) -> Created<ConnectorTableMetadata> {
        ctx.original_operation_control().check_active()?;
        if window.is_some() {
            return Err(unsupported().into());
        }
        let first = self.binding(first)?;
        let current = self.binding(authorized)?;
        if Some(&current.reader) != ctx.access_identity() {
            return Err(Error::new(
                Kind::PermissionDenied,
                "Paimon authorization belongs to another reader",
            )
            .into());
        }
        first.view.reauthorize(&current.view)?;
        Binding {
            view: first.view.clone(),
            ..current.clone()
        }
        .metadata(creation)
    }
    fn capture_table_object_binding_async(
        &self,
        r: ConnectorTableObjectCaptureRequest,
    ) -> BoxFuture<'_, Result<ConnectorTableObjectBinding>> {
        Box::pin(async move {
            let binding = self
                .capture(ConnectorTableRequest {
                    table: r.table,
                    resolution: r.resolution,
                    context: r.context.clone(),
                })
                .await?;
            let object_id = ConnectorTableObjectId::try_new(bytes::Bytes::copy_from_slice(
                &binding.view.table.origin,
            ))?;
            let mut request = |_| active(&r.context);
            let mut work = |_| active(&r.context);
            let mut creation =
                Creation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut work);
            Ok(ConnectorTableObjectBinding {
                metadata: binding.metadata(&mut creation).map_err(failure)?,
                object_id,
            })
        })
    }
    // Synchronous callbacks cannot open storage. A filesystem schema fingerprint
    // is not a persistent catalog UUID, so it cannot certify an exact revision.
    fn list_namespaces(
        &self,
        _: ConnectorListNamespacesRequest,
    ) -> Result<Vec<ConnectorNamespaceIdentity>> {
        Err(suspended())
    }
    fn namespace_exists(&self, _: ConnectorNamespaceRequest) -> Result<bool> {
        Err(suspended())
    }
    fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool> {
        Err(suspended())
    }
    fn list_tables(&self, _: ConnectorListTablesRequest) -> Result<Vec<ConnectorTableIdentity>> {
        Err(suspended())
    }
    fn load_table(
        &self,
        _: ConnectorTableRequest,
        _: &mut Creation<'_>,
    ) -> Created<ConnectorTableMetadata> {
        Err(suspended().into())
    }
    fn read_reference_facts(
        &self,
        _: ConnectorReadReferenceFactsRequest,
    ) -> Result<ConnectorReadReferenceFacts> {
        Err(suspended())
    }
    fn read_reference_facts_async(
        &self,
        _: ConnectorReadReferenceFactsRequest,
    ) -> BoxFuture<'_, Result<ConnectorReadReferenceFacts>> {
        Box::pin(async { Err(suspended()) })
    }
    fn capture_table_object_binding(
        &self,
        _: ConnectorTableObjectCaptureRequest,
    ) -> Result<ConnectorTableObjectBinding> {
        Err(suspended())
    }
    fn exact_semantic_revision(
        &self,
        _: &ConnectorTableHandle,
        _: ConnectorReadSelector,
    ) -> Result<ConnectorExactSemanticRevision> {
        Err(suspended())
    }
}
