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

//! Discovery and planning consume the same per-statement mapping.
mod primary_key;
use crate::{
    columns::{BoundColumn, ColumnFacts},
    metadata::Catalog,
};
use arrow_schema::{DataType, Field, Schema};
use futures::future::BoxFuture;
use novarocks_connector_api::connector::{read_stack::ConnectorReadSchemaCreation as Creation, *};
use novarocks_connector_types::{
    CatalogName, ConnectorError as Error, ConnectorErrorKind as Kind, ConnectorNamespaceIdentity,
    ConnectorReadExecutionSchema, ConnectorTableDefinitionFacts, ConnectorTableHandle,
    ConnectorTableIdentity, ConnectorTablePlanningFacts, LocalConnectorBindingKey,
    PureConnectorCompileError as Compile,
};
use novarocks_scalar_types::{
    CompileControlError, FunctionValueType, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
};
pub(crate) use primary_key::PrimaryKey;
use std::sync::Arc;

type Result<T> = std::result::Result<T, Error>;
type SchemaResult<T> = std::result::Result<T, Compile<Error>>;
fn unsupported() -> Error {
    Error::new(
        Kind::Unsupported,
        "MySQL metadata requires asynchronous current-table access",
    )
}
fn schema_error(error: Compile<Error>) -> Error {
    match error {
        Compile::Connector(e) => e,
        Compile::Control(e) => Error::compile_interruption(e),
    }
}
fn invalid() -> Error {
    Error::new(Kind::CorruptData, "Invalid MySQL column mapping")
}
pub(crate) fn column_type(kind: &ValueKind) -> Result<DataType> {
    Ok(match kind {
        ValueKind::Scalar(ty) => ty.clone(),
        ValueKind::Nominal(ValueLogicalType::Json | ValueLogicalType::Number) => {
            DataType::LargeBinary
        }
        ValueKind::Temporal(t) => t.carrier(),
        other => other.ordinary_byte_execution_layout().ok_or_else(invalid)?,
    })
}
pub(crate) fn typed(
    c: &BoundColumn,
    creation: &mut Creation<'_>,
) -> SchemaResult<(DataType, FunctionValueType)> {
    let kind = &c.mapping.output;
    let ty = column_type(kind)?;
    creation.request(ValueTypeRef::storage_allocation_layout().map_err(|_| invalid())?)?;
    let semantic = ValueTypeRef::try_new(kind.clone(), c.nullable, creation.storage())
        .map_err(|_| invalid())?;
    let layout = ValueLayout::try_new(&ty, creation.storage()).map_err(|_| invalid())?;
    let binding = FunctionValueType::try_from_value(semantic, layout).map_err(|_| invalid())?;
    Ok((ty, binding))
}
pub(crate) struct Binding {
    pub(crate) key: LocalConnectorBindingKey,
    pub(crate) identity: ConnectorTableIdentity,
    pub(crate) query: Option<crate::native::NativeQuery>,
    pub(crate) remote: (String, String),
    pub(crate) columns: Vec<BoundColumn>,
    // Keep even columns hidden by the session's unsupported type policy.
    pub(crate) raw: Arc<[ColumnFacts]>,
    pub(crate) row_count: Arc<str>,
    pub(crate) pushdown: novarocks_connector_types::RelationPushdown,
}
impl Binding {
    fn discover(
        self,
        projection: DiscoveryProjection,
        creation: &mut Creation<'_>,
    ) -> SchemaResult<DiscoveredRelation> {
        let mut columns = Vec::new();
        if let Some(p) = projection.columns {
            columns = creation.reserve(self.columns.len())?;
            for c in self.columns {
                let data_type = p
                    .data_type
                    .then(|| typed(&c, creation))
                    .transpose()?
                    .map(|pair| pair.1);
                let name = DiscoveredColumn::copy_text(&c.original.name.to_lowercase(), creation)?;
                let comment = c
                    .original
                    .comment
                    .as_deref()
                    .filter(|v| p.comment && !v.is_empty())
                    .map(|v| DiscoveredColumn::copy_text(v, creation))
                    .transpose()?;
                columns.push(DiscoveredColumn {
                    extra_info: None,
                    name,
                    data_type,
                    nullable: c.nullable,
                    comment,
                    default_expression: None,
                });
            }
        }
        Ok(DiscoveredRelation {
            connector_column_source: None,
            identity: self.identity,
            kind: DiscoveryRelationKind::Table,
            columns,
            view_definition: None,
            version: None,
            retention: creation.storage(),
        })
    }
    fn metadata(self, creation: &mut Creation<'_>) -> SchemaResult<ConnectorTableMetadata> {
        let mut fields = creation.reserve(self.columns.len())?;
        let mut types = creation.reserve(self.columns.len())?;
        for c in &self.columns {
            creation.work(1)?;
            let (ty, binding) = typed(c, creation)?;
            fields.push(creation.arc(Field::new(
                c.original.output_name(self.query.is_some()),
                ty,
                c.nullable,
            ))?);
            types.push(binding);
        }
        let schema = creation.arc(Schema::new(fields))?;
        let execution = ConnectorReadExecutionSchema::try_new(
            schema.clone(),
            types.into_boxed_slice(),
            creation.storage(),
        )?;
        let bytes = serde_json::to_vec(&self.remote).map_err(|_| invalid())?;
        let header = ConnectorTableMetadataHeader {
            identity: self.identity.clone(),
            planning_facts: ConnectorTablePlanningFacts::empty()
                .with_row_count_column(self.row_count.clone())
                .with_relation_pushdown(self.pushdown),
            definition_facts: ConnectorTableDefinitionFacts::empty(),
            version: None,
            statistics_data_version: None,
            table: ConnectorTableHandle::try_new(self.identity.catalog_name.clone(), bytes.into())?,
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
fn row_count_name(columns: &[BoundColumn]) -> Arc<str> {
    let mut row_count = "$rows".to_string();
    while columns
        .iter()
        .any(|c| c.original.name.eq_ignore_ascii_case(&row_count))
    {
        row_count.push('_');
    }
    row_count.into()
}
impl Catalog {
    async fn binding(
        &self,
        r: &ConnectorTableRequest,
        columns: bool,
        discovery: bool,
    ) -> Result<Binding> {
        if matches!(
            r.resolution,
            ConnectorTableResolution::HistoricalSnapshot(_)
        ) {
            return Err(unsupported());
        }
        let lookup = self.operation(&r.context).await?;
        let remote = lookup.object(&r.table.namespace, &r.table.table).await?;
        let raw = lookup.definition(&remote).await?;
        let columns = if columns {
            lookup.bind(&raw).map_err(|e| {
                if discovery {
                    DiscoveryTableColumnsUnavailable::report(DiscoveryTableColumnsStage::Columns, e)
                } else {
                    e
                }
            })?
        } else {
            Vec::new()
        };
        Ok(Binding {
            pushdown: self
                .config
                .pushdown
                .effective(lookup.session.as_ref())
                .map_err(|_| invalid())?
                .capability(),
            row_count: row_count_name(&columns),
            query: None,
            key: self.key.clone(),
            identity: r.table.clone(),
            remote,
            raw,
            columns,
        })
    }
}
impl ConnectorMetadata for Catalog {
    fn read_planning_initial_dependencies(
        &self,
    ) -> Result<Vec<novarocks_resource_api::SharedDependency>> {
        Ok(vec![novarocks_resource_api::SharedDependency::LocalHost])
    }
    fn system_routines(&self) -> &'static [ConnectorSystemRoutine] {
        use ConnectorSystemRoutine::*;
        &[Query, Execute, FlushMetadataCache]
    }
    fn run_procedure<'a>(
        &'a self,
        procedure: ConnectorProcedure,
        context: &'a ConnectorRequestContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            context.original_operation_control().check_active()?;
            let progress = context.open_publication()?;
            match procedure {
                ConnectorProcedure::FlushMetadataCache => {
                    progress.authorize()?;
                    self.invalidate(context);
                    progress.observe(
                        Some(novarocks_connector_types::LakePublicationDisposition::KnownCommitted),
                        false,
                        true,
                    );
                }
                ConnectorProcedure::Execute(sql) => {
                    use crate::metadata::remote;
                    let endpoint = self
                        .config
                        .endpoint_for(context.login_override(&self.handle))
                        .map_err(|_| invalid())?;
                    let write = if self.config.timeout.is_zero() {
                        endpoint.write().await
                    } else {
                        tokio::time::timeout(self.config.timeout, endpoint.write())
                            .await
                            .map_err(|_| {
                                Error::new(Kind::Unavailable, "MySQL connection timed out")
                            })?
                    }
                    .map_err(remote)?;
                    write
                        .observed_command(&sql, vec![], Some(&progress))
                        .await
                        .map_err(remote)?;
                }
                ConnectorProcedure::FlushTableMetadataCache { .. }
                | ConnectorProcedure::FlushPartitionMetadataCache { .. } => {
                    return Err(Error::new(
                        Kind::InvalidRequest,
                        "MySQL flush_metadata_cache takes no arguments",
                    ));
                }
            }
            Ok(())
        })
    }
    fn prepare_table_query(
        &self,
        r: ConnectorTableRequest,
        sql: String,
    ) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            let lookup = self.operation(&r.context).await?;
            let header = lookup
                .observe(async {
                    let read = lookup.open_read().await?;
                    read.describe(&sql).await.map_err(crate::metadata::remote)
                })
                .await?;
            if header.is_empty() {
                return Err(Error::new(
                    Kind::InvalidRequest,
                    "MySQL query has no result columns",
                ));
            }
            let mut columns = Vec::with_capacity(header.len());
            for (i, c) in header.iter().enumerate() {
                let facts = crate::native::describe(c, i)?;
                columns.push(
                    facts
                        .bind(
                            lookup.options,
                            &self.config.forced,
                            self.config.zero_to_null,
                        )
                        .map_err(|_| invalid())?
                        .ok_or_else(|| {
                            Error::new(Kind::Unsupported, "Unsupported MySQL query output column")
                        })?,
                );
            }
            let binding = Binding {
                key: self.key.clone(),
                identity: r.table,
                remote: ("system".into(), "query".into()),
                raw: Arc::from([]),
                query: Some(crate::native::NativeQuery::new(sql, &header)),
                row_count: row_count_name(&columns),
                columns,
                pushdown: Default::default(),
            };
            Ok(ConnectorTablePreparation::new(
                self.key.catalog_name.clone(),
                binding,
            ))
        })
    }
    fn statement_estimate_profile(&self) -> Result<Option<ConnectorMetadataMaintenanceIoProfile>> {
        ConnectorMetadataMaintenanceIoProfile::from_geometry(
            crate::read_io_geometry()?,
            vec![novarocks_resource_api::SharedDependency::LocalHost],
        )
        .map(Some)
    }
    fn statement_estimate<'a>(
        &'a self,
        table: &'a ConnectorTableMetadata,
        context: &'a ConnectorRequestContext,
    ) -> BoxFuture<'a, Result<Option<novarocks_connector_types::StatementEstimate>>> {
        Box::pin(async move {
            if !self.config.pushdown.statistics {
                return Ok(None);
            }
            let facts = table.source_read_facts().ok_or_else(invalid)?;
            facts.validate_owner(&self.key)?;
            let source = facts.value::<Binding>(self.key.catalog_name.as_str())?;
            if source.columns.first().is_some_and(|c| c.original.is_view) {
                return Ok(None);
            }
            self.operation(context)
                .await?
                .estimates(source)
                .await
                .map(Some)
        })
    }
    fn connector_metadata_cpu_author(
        &self,
    ) -> Option<(LocalConnectorBindingKey, std::any::TypeId)> {
        Some((self.key.clone(), std::any::TypeId::of::<Self>()))
    }
    fn prefetch_table_columns(
        &self,
        r: ConnectorListTablesRequest,
        tables: Vec<String>,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.operation(&r.context)
                .await?
                .prefetch(&r.namespace.namespace, &tables)
                .await
        })
    }
    fn catalog_name(&self) -> &CatalogName {
        &self.key.catalog_name
    }
    fn namespace_exists(&self, _: ConnectorNamespaceRequest) -> Result<bool> {
        Err(unsupported())
    }
    fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool> {
        Err(unsupported())
    }
    fn list_tables(&self, _: ConnectorListTablesRequest) -> Result<Vec<ConnectorTableIdentity>> {
        Err(unsupported())
    }
    fn load_table(
        &self,
        _: ConnectorTableRequest,
        _: &mut Creation<'_>,
    ) -> SchemaResult<ConnectorTableMetadata> {
        Err(unsupported().into())
    }
    fn supports_table_discovery(&self) -> bool {
        true
    }
    fn can_probe_discovery_name(&self, name: &str) -> bool {
        !name.is_empty()
    }
    fn list_namespace_page(
        &self,
        r: ConnectorNamespacePageRequest,
    ) -> BoxFuture<'_, Result<ConnectorNamespaceListPage>> {
        Box::pin(async move {
            if r.page_token.is_some() {
                return Err(Error::new(
                    Kind::InvalidRequest,
                    "Unexpected MySQL namespace page token",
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
            let names = self.operation(&r.context).await?.list(None).await?;
            Ok(names
                .into_iter()
                .map(|name| ConnectorNamespaceIdentity {
                    catalog_name: r.catalog_name.clone(),
                    namespace: name.into(),
                })
                .collect())
        })
    }
    fn namespace_exists_async(&self, r: ConnectorNamespaceRequest) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            self.operation(&r.context)
                .await?
                .schema_exists(&r.namespace.namespace)
                .await
        })
    }
    fn list_tables_async(
        &self,
        r: ConnectorListTablesRequest,
    ) -> BoxFuture<'_, Result<Vec<ConnectorTableIdentity>>> {
        Box::pin(async move {
            let lookup = self.operation(&r.context).await?;
            let schema = lookup.resolve(None, &r.namespace.namespace).await?;
            let names = lookup.list(Some(&schema)).await?;
            Ok(names
                .into_iter()
                .map(|name| ConnectorTableIdentity {
                    catalog_name: r.namespace.catalog_name.clone(),
                    namespace: r.namespace.namespace.clone(),
                    table: name.into(),
                })
                .collect())
        })
    }
    fn table_exists_async(&self, r: ConnectorTableRequest) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            match self.binding(&r, false, false).await {
                Ok(_) => Ok(true),
                Err(e) if e.kind() == Kind::NotFound => Ok(false),
                Err(e) => Err(e),
            }
        })
    }
    fn discover_table_async(
        &self,
        r: ConnectorTableRequest,
        p: DiscoveryProjection,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> BoxFuture<'_, Result<DiscoveredRelation>> {
        Box::pin(async move {
            let binding = self.binding(&r, p.columns.is_some(), true).await?;
            let storage = cpu.discovery_allocation()?;
            let control = r.context.original_operation_control();
            let mut request = |layout| storage.request(layout);
            let mut work = |_| {
                control.check_active().map_err(|e| match e.kind() {
                    Kind::Cancelled => CompileControlError::Cancelled,
                    Kind::DeadlineExceeded => CompileControlError::DeadlineExceeded,
                    _ => unreachable!("operation control returns cancellation or deadline"),
                })
            };
            let mut creation = Creation::new(storage.clone().retention(), &mut request, &mut work);
            binding.discover(p, &mut creation).map_err(schema_error)
        })
    }
    fn prepare_table(&self, r: ConnectorTableRequest) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            let binding = self.binding(&r, true, false).await?;
            Ok(ConnectorTablePreparation::new(
                self.key.catalog_name.clone(),
                binding,
            ))
        })
    }
    fn create_prepared_table(
        &self,
        prepared: ConnectorTablePreparation,
        creation: &mut Creation<'_>,
    ) -> SchemaResult<ConnectorTableMetadata> {
        let binding = prepared.into_facts::<Binding>(&self.key.catalog_name)?;
        if binding.key != self.key {
            return Err(Error::new(
                Kind::InvalidRequest,
                "MySQL preparation belongs to another generation",
            )
            .into());
        }
        binding.metadata(creation)
    }
}

#[cfg(test)]
mod tests;
