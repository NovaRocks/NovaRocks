// SPDX-License-Identifier: Apache-2.0

//! Name listings use HMS summaries. Only a table observation interprets storage columns.
// Design: ADR-0484 (docs/adr/ADR-0484-bind-hive-discovery-to-the-installed-catalog.md)
use crate::{
    columns::{Column, columns, invalid},
    properties::{SESSION_PRECISION, precision},
    role::Catalog,
};
use arrow_schema::{Field, Schema};
use futures::future::BoxFuture;
use novarocks_connector_api::connector::{read_stack::ConnectorReadSchemaCreation as Creation, *};
use novarocks_connector_types::{
    CatalogName, ConnectorError as Error, ConnectorErrorKind as Kind, ConnectorNamespaceIdentity,
    ConnectorReadExecutionSchema, ConnectorTableDefinitionFacts, ConnectorTableHandle,
    ConnectorTableIdentity, ConnectorTablePlanningFacts, ConnectorValue, LocalConnectorBindingKey,
    PureConnectorCompileError as Compile,
};
use novarocks_failure_types::{FailureFact, FailureProjection};
use novarocks_hive_metastore::{ErrorKind, MetastoreError, Table};
use novarocks_resource_api::SharedDependency;
use novarocks_scalar_types::{CanonicalFactWriter, CompileControlError};
use std::sync::Arc;

type Result<T> = std::result::Result<T, Error>;
type SchemaResult<T> = std::result::Result<T, Compile<Error>>;

#[derive(Debug)]
struct ServiceFailure(Kind, MetastoreError);
impl std::fmt::Display for ServiceFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.1.fmt(f)
    }
}
impl std::error::Error for ServiceFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.1)
    }
}
impl FailureProjection for ServiceFailure {
    fn failure_fact(&self) -> FailureFact {
        self.0.failure_fact()
    }
}
fn service(error: MetastoreError) -> Error {
    if let Some(cause) = std::error::Error::source(&error).and_then(|e| e.downcast_ref::<Error>()) {
        return cause.clone();
    }
    let kind = match error.kind {
        ErrorKind::Cancelled => {
            return Error::observed_cancellation("Hive Metastore request cancelled");
        }
        ErrorKind::Deadline => return Error::observed_deadline("Hive Metastore deadline elapsed"),
        ErrorKind::PermissionDenied => Kind::PermissionDenied,
        ErrorKind::InvalidResponse | ErrorKind::InvalidObject => Kind::CorruptData,
        ErrorKind::InvalidRequest => Kind::InvalidRequest,
        ErrorKind::Worker => Kind::Internal,
        _ => Kind::Unavailable,
    };
    Error::from_domain(kind, ServiceFailure(kind, error))
}

fn unsupported() -> Error {
    Error::new(
        Kind::Unsupported,
        "Hive metadata requires asynchronous access",
    )
}

fn ordinary(table: &Table) -> Result<()> {
    let param = |name: &str| {
        table
            .parameters
            .as_ref()
            .and_then(|p| p.get(name))
            .map(String::as_str)
    };
    let parameter_is =
        |key: &str, expected: &str| param(key).is_some_and(|v| v.eq_ignore_ascii_case(expected));
    let refuse = |reason: &str| Error::new(Kind::Unsupported, reason).with_public_failure_detail();
    if table.table_type.as_deref() == Some("VIRTUAL_VIEW") {
        return Err(refuse("Hive views are not ordinary tables"));
    }
    if parameter_is("spark.sql.sources.provider", "delta") {
        return Err(refuse("Cannot query Delta Lake table through Hive"));
    }
    if parameter_is("table_type", "iceberg") {
        return Err(refuse("Cannot query Iceberg table through Hive"));
    }
    if matches!(
        table
            .storage
            .as_ref()
            .and_then(|s| s.input_format.as_deref()),
        Some(
            "org.apache.hudi.hadoop.HoodieParquetInputFormat"
                | "org.apache.hudi.hadoop.realtime.HoodieParquetRealtimeInputFormat"
                | "com.uber.hoodie.hadoop.HoodieInputFormat"
                | "com.uber.hoodie.hadoop.realtime.HoodieRealtimeInputFormat"
        )
    ) {
        return Err(refuse("Cannot query Hudi table through Hive"));
    }
    // A physical name occupying a metadata-table suffix must never acquire
    // permissions for the base name.
    let name = table.name.to_lowercase();
    if ["$partitions", "$properties"].iter().any(|suffix| {
        name.strip_suffix(suffix)
            .is_some_and(|base| !base.is_empty())
    }) {
        return Err(invalid(
            "Unexpected physical table at a Hive system table name",
        ));
    }
    if param("PROTECT_MODE")
        .is_some_and(|s| s.split(',').any(|t| t.eq_ignore_ascii_case("OFFLINE")))
        || param("presto_offline").is_some_and(|s| !s.is_empty())
    {
        return Err(refuse("HIVE_TABLE_OFFLINE: Hive table is offline"));
    }
    if parameter_is("transactional", "true") {
        return Err(refuse("Transactional Hive tables are not supported"));
    }
    match table.table_type.as_deref() {
        Some("EXTERNAL_TABLE" | "MANAGED_TABLE") => Ok(()),
        None => Err(invalid("Missing Hive table type")),
        _ => Err(refuse("Unsupported Hive table type")),
    }
}

struct Binding {
    key: LocalConnectorBindingKey,
    identity: ConnectorTableIdentity,
    columns: Vec<Column>,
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
                creation.work(1)?;
                columns.push(DiscoveredColumn {
                    name: DiscoveredColumn::copy_text(&c.name, creation)?,
                    data_type: p
                        .data_type
                        .then(|| c.typed(creation))
                        .transpose()?
                        .map(|pair| pair.1),
                    nullable: true,
                    comment: c
                        .comment
                        .as_deref()
                        .filter(|_| p.comment)
                        .map(|text| DiscoveredColumn::copy_text(text, creation))
                        .transpose()?,
                    default_expression: None,
                });
            }
        }
        Ok(DiscoveredRelation {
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
            let (ty, binding) = c.typed(creation)?;
            fields.push(creation.arc(Field::new(&c.name, ty, true))?);
            types.push(binding);
        }
        let schema = creation.arc(Schema::new(fields))?;
        let execution = ConnectorReadExecutionSchema::try_new(
            schema.clone(),
            types.into_boxed_slice(),
            creation.storage(),
        )?;
        let mut name = CanonicalFactWriter::new("novarocks.hive.table", 1);
        name.text(&self.identity.namespace);
        name.text(&self.identity.table);
        let table = ConnectorTableHandle::try_new(
            self.identity.catalog_name.clone(),
            name.finish().into(),
        )?;
        let header = ConnectorTableMetadataHeader {
            identity: self.identity,
            planning_facts: ConnectorTablePlanningFacts::empty(),
            definition_facts: ConnectorTableDefinitionFacts::empty(),
            version: None,
            statistics_data_version: None,
            table,
        };
        ConnectorTableMetadata::try_new_typed(header, schema, execution, creation)
    }
}

impl Catalog {
    async fn observe(&self, r: &ConnectorTableRequest) -> Result<Table> {
        if matches!(
            r.resolution,
            ConnectorTableResolution::HistoricalSnapshot(_)
        ) {
            return Err(Error::new(
                Kind::Unsupported,
                "Hive does not support snapshot selection",
            ));
        }
        self.client
            .table(&r.context, &r.table.namespace, &r.table.table)
            .await
            .map_err(service)?
            .ok_or_else(|| Error::new(Kind::NotFound, "Hive table not found"))
    }
    fn bind(&self, r: &ConnectorTableRequest, table: &Table) -> Result<Binding> {
        ordinary(table)?;
        let session = r.context.metadata_session(&self.key, self.runtime)?;
        let selected = match session.as_ref().and_then(|s| s.property(SESSION_PRECISION)) {
            None => self.precision,
            Some(ConnectorValue::Varchar(value)) => precision(value).ok_or_else(|| {
                Error::new(Kind::InvalidRequest, "Invalid Hive timestamp precision")
            })?,
            _ => {
                return Err(Error::new(
                    Kind::InvalidRequest,
                    "Expected Hive timestamp precision as text",
                ));
            }
        };
        Ok(Binding {
            key: self.key.clone(),
            identity: r.table.clone(),
            columns: columns(table, selected)?,
        })
    }
}

impl ConnectorMetadata for Catalog {
    fn read_planning_initial_dependencies(&self) -> Result<Vec<SharedDependency>> {
        Ok(self
            .client
            .origins()
            .cloned()
            .map(SharedDependency::Thrift)
            .collect())
    }
    fn connector_metadata_cpu_author(
        &self,
    ) -> Option<(LocalConnectorBindingKey, std::any::TypeId)> {
        Some((self.key.clone(), std::any::TypeId::of::<Self>()))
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
        !name.is_empty() && name == name.to_lowercase()
    }
    fn list_namespace_page(
        &self,
        r: ConnectorNamespacePageRequest,
    ) -> BoxFuture<'_, Result<ConnectorNamespaceListPage>> {
        Box::pin(async move {
            if r.page_token.is_some() {
                return Err(Error::new(
                    Kind::InvalidRequest,
                    "Unexpected Hive namespace page token",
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
            let names = self.client.databases(&r.context).await.map_err(service)?;
            Ok(names
                .into_iter()
                .map(|name| ConnectorNamespaceIdentity {
                    catalog_name: r.catalog_name.clone(),
                    namespace: name.to_lowercase().into(),
                })
                .collect())
        })
    }
    fn namespace_exists_async(&self, r: ConnectorNamespaceRequest) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            Ok(self
                .client
                .database(&r.context, &r.namespace.namespace)
                .await
                .map_err(service)?
                .is_some())
        })
    }
    fn table_exists_async(&self, r: ConnectorTableRequest) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            match self.observe(&r).await {
                Ok(_) => Ok(true),
                Err(e) if e.kind() == Kind::NotFound => Ok(false),
                Err(e) => Err(e),
            }
        })
    }
    fn list_tables_async(
        &self,
        r: ConnectorListTablesRequest,
    ) -> BoxFuture<'_, Result<Vec<ConnectorTableIdentity>>> {
        Box::pin(async move {
            let tables = self
                .client
                .tables(&r.context, &r.namespace.namespace)
                .await
                .map_err(service)?;
            Ok(tables
                .into_iter()
                .map(|s| ConnectorTableIdentity {
                    catalog_name: r.namespace.catalog_name.clone(),
                    namespace: r.namespace.namespace.clone(),
                    table: s.name.to_lowercase().into(),
                })
                .collect())
        })
    }
    fn list_relations_async(
        &self,
        schemas: Vec<ConnectorNamespaceIdentity>,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
        listing: RelationListing,
        context: ConnectorRequestContext,
    ) -> BoxFuture<'_, Result<Option<Vec<ListedRelation>>>> {
        Box::pin(async move {
            // GetTableMeta has names and kinds, not table definitions. Use the
            // individual authorized table path for column observations.
            if listing != RelationListing::Names {
                return Ok(None);
            }
            let storage = cpu.discovery_allocation()?;
            let mut relations = Vec::new();
            for schema in schemas {
                let tables = self
                    .client
                    .tables(&context, &schema.namespace)
                    .await
                    .map_err(service)?;
                for table in tables {
                    storage
                        .request(std::alloc::Layout::new::<ListedRelation>())
                        .map_err(Error::compile_interruption)?;
                    let kind = match table.table_type.as_str() {
                        "VIRTUAL_VIEW" => ListedRelationKind::View,
                        "MATERIALIZED_VIEW" => ListedRelationKind::MaterializedView,
                        _ => ListedRelationKind::Table,
                    };
                    relations.push(ListedRelation {
                        identity: ConnectorTableIdentity {
                            catalog_name: schema.catalog_name.clone(),
                            namespace: schema.namespace.clone(),
                            table: table.name.to_lowercase().into(),
                        },
                        kind,
                        columns: None,
                        retention: storage.clone().retention(),
                    });
                }
            }
            Ok(Some(relations))
        })
    }
    fn discover_table_async(
        &self,
        r: ConnectorTableRequest,
        p: DiscoveryProjection,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> BoxFuture<'_, Result<DiscoveredRelation>> {
        Box::pin(async move {
            let table = self.observe(&r).await?;
            let binding = self.bind(&r, &table).map_err(|error| match error.kind() {
                Kind::CorruptData | Kind::Unsupported => DiscoveryTableColumnsUnavailable::report(
                    DiscoveryTableColumnsStage::Columns,
                    error,
                ),
                _ => error,
            })?;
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
            binding.discover(p, &mut creation).map_err(|e| match e {
                Compile::Connector(e) => e,
                Compile::Control(e) => Error::compile_interruption(e),
            })
        })
    }
    fn prepare_table(&self, r: ConnectorTableRequest) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            let table = self.observe(&r).await?;
            Ok(ConnectorTablePreparation::new(
                self.key.catalog_name.clone(),
                self.bind(&r, &table)?,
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
                "Hive table belongs to another catalog generation",
            )
            .into());
        }
        binding.metadata(creation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    fn physical(name: &str, parameters: &[(&str, &str)]) -> Table {
        Table {
            name: name.to_owned(),
            database: "sales".into(),
            catalog: None,
            table_type: Some("EXTERNAL_TABLE".into()),
            parameters: Some(
                parameters
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect::<BTreeMap<_, _>>(),
            ),
            owner: None,
            owner_type: None,
            storage: None,
            partition_keys: None,
            original_view: None,
            expanded_view: None,
            temporary: None,
            write_id: None,
            access_type: None,
            required_read_capabilities: None,
        }
    }
    #[test]
    fn a_physical_system_name_never_binds_as_an_ordinary_table() {
        for name in ["orders$partitions", "refunds$properties", "A$B$PROPERTIES"] {
            let e = ordinary(&physical(name, &[("PROTECT_MODE", "OFFLINE")])).unwrap_err();
            assert_eq!(e.kind(), Kind::CorruptData);
            assert!(e.message().contains("HIVE_INVALID_METADATA"));
            let foreign = ordinary(&physical(name, &[("table_type", "Iceberg")])).unwrap_err();
            assert!(foreign.message().contains("Iceberg"));
        }
        for name in ["$partitions", "$properties", "foo$properties1", "orders"] {
            ordinary(&physical(
                name,
                &[
                    ("PROTECT_MODE", "READ_ONLY"),
                    ("object_not_readable", "blocked"),
                ],
            ))
            .unwrap();
        }
    }
    #[test]
    fn definition_failures_and_scan_restrictions_have_distinct_stages() {
        for (k, v, detail) in [
            ("PROTECT_MODE", "read_only,offline", "OFFLINE"),
            ("presto_offline", "hold", "OFFLINE"),
            ("transactional", "TRUE", "Transactional"),
            ("spark.sql.sources.provider", "DELTA", "Delta Lake"),
        ] {
            assert!(
                ordinary(&physical("orders", &[(k, v)]))
                    .unwrap_err()
                    .message()
                    .contains(detail)
            );
        }
        let mut view = physical("v", &[]);
        view.table_type = Some("VIRTUAL_VIEW".into());
        assert!(ordinary(&view).unwrap_err().message().contains("view"));
    }
}
