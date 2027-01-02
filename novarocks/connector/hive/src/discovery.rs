// SPDX-License-Identifier: Apache-2.0

//! Name listings use HMS summaries. Only a table observation interprets storage columns.
// Design: ADR-0484 (docs/adr/ADR-0484-bind-hive-discovery-to-the-installed-catalog.md)
use crate::{
    columns::{Column, columns, invalid},
    hidden::Hidden,
    metadata_table::MetadataTable,
    properties::{SESSION_NAMES, SESSION_PRECISION, precision},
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
use novarocks_hive_metastore::Table;
use novarocks_resource_api::SharedDependency;
use novarocks_scalar_types::{CanonicalFactWriter, CompileControlError};
use std::sync::Arc;

type Result<T> = std::result::Result<T, Error>;
type SchemaResult<T> = std::result::Result<T, Compile<Error>>;

fn unsupported() -> Error {
    Error::new(
        Kind::Unsupported,
        "Hive metadata requires asynchronous access",
    )
}

pub(crate) fn offline(parameters: Option<&novarocks_hive_metastore::Parameters>) -> bool {
    let param = |key: &str| parameters.and_then(|p| p.get(key));
    param("PROTECT_MODE").is_some_and(|s| s.split(',').any(|t| t.eq_ignore_ascii_case("OFFLINE")))
        || param("presto_offline").is_some_and(|s| !s.is_empty())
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
    if [MetadataTable::Partitions, MetadataTable::Properties]
        .into_iter()
        .any(|kind| {
            name.strip_suffix(kind.suffix())
                .is_some_and(|base| !base.is_empty())
        })
    {
        return Err(invalid(
            "Unexpected physical table at a Hive system table name",
        ));
    }
    if offline(table.parameters.as_ref()) {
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

pub(crate) struct Binding {
    pub(crate) statistics: Arc<crate::read::statistics::Bound>,
    pub(crate) metadata_table: Option<MetadataTable>,
    key: LocalConnectorBindingKey,
    pub(crate) identity: ConnectorTableIdentity,
    pub(crate) columns: Vec<Column>,
    pub(crate) by_name: bool,
    pub(crate) original: Table,
    pub(crate) row_count: Arc<str>,
}
impl Binding {
    fn connector_column_source(&self) -> Option<Arc<str>> {
        self.metadata_table
            .map(|_| Arc::from(self.original.name.as_str()))
    }

    pub(crate) fn hidden(&self) -> &'static [Hidden] {
        if self.metadata_table.is_some() {
            return &[];
        }
        Hidden::fields(
            self.original
                .partition_keys
                .as_ref()
                .is_some_and(|keys| !keys.is_empty()),
        )
    }

    fn discover(
        self,
        projection: DiscoveryProjection,
        creation: &mut Creation<'_>,
    ) -> SchemaResult<DiscoveredRelation> {
        let connector_column_source = self.connector_column_source();
        let mut columns = Vec::new();
        if let Some(p) = projection.columns {
            columns = creation.reserve(self.columns.len())?;
            // Unsupported data fields can be absent from the displayed schema.
            // Compare the original HMS ordinal, not the result position.
            let file = self
                .original
                .storage
                .as_ref()
                .and_then(|s| s.columns.as_deref());
            for c in self.columns {
                let partition = self.metadata_table.is_none()
                    && file.is_some_and(|fields| c.ordinal >= fields.len());
                creation.work(1)?;
                columns.push(DiscoveredColumn {
                    extra_info: partition.then_some("partition key"),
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
            connector_column_source,
            identity: self.identity,
            kind: DiscoveryRelationKind::Table,
            columns,
            view_definition: None,
            version: None,
            retention: creation.storage(),
        })
    }
    fn metadata(self, creation: &mut Creation<'_>) -> SchemaResult<ConnectorTableMetadata> {
        use novarocks_connector_types::{
            ConnectorTableColumnPlanningFact as Fact, ConnectorTableColumnRole as Role,
            ConnectorTableColumnVisibility as Visibility, RelationPushdown,
        };
        let total = self.columns.len() + self.hidden().len();
        let mut fields = creation.reserve(total)?;
        let mut types = creation.reserve(total)?;
        let mut facts = creation.reserve(total)?;
        for c in &self.columns {
            creation.work(1)?;
            let (ty, binding) = c.typed(creation)?;
            facts.push(Fact::new(
                fields.len() as u32,
                Visibility::Sql,
                Role::Ordinary,
            ));
            fields.push(creation.arc(Field::new(&c.name, ty, true))?);
            types.push(binding);
        }
        for column in self.hidden() {
            creation.work(1)?;
            let (ty, binding) = column.typed(creation)?;
            facts.push(Fact::new(
                fields.len() as u32,
                Visibility::Hidden,
                Role::FileMetadata,
            ));
            fields.push(creation.arc(Field::new(column.name(), ty, true))?);
            types.push(binding);
        }
        let schema = creation.arc(Schema::new(fields))?;
        let planning_facts = ConnectorTablePlanningFacts::try_new(
            &schema,
            facts,
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )?
        .with_row_count_column(self.row_count.clone())
        .with_connector_column_source(self.connector_column_source())
        .with_relation_pushdown(
            if self.metadata_table == Some(MetadataTable::Properties) {
                RelationPushdown::Disabled
            } else {
                RelationPushdown::PartitionSelection
            },
        );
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
            identity: self.identity.clone(),
            planning_facts,
            definition_facts: ConnectorTableDefinitionFacts::empty(),
            version: None,
            statistics_data_version: None,
            table,
        };
        let original = ConnectorProcessLocalPayload::try_new_with_creation(
            self.key.clone(),
            creation.arc(self)?,
            creation,
        )?;
        Ok(
            ConnectorTableMetadata::try_new_typed(header, schema, execution, creation)?
                .with_source_read_facts(original),
        )
    }
}

impl Catalog {
    async fn observe(&self, r: &ConnectorTableRequest) -> Result<(Table, Option<MetadataTable>)> {
        if matches!(
            r.resolution,
            ConnectorTableResolution::HistoricalSnapshot(_)
        ) {
            return Err(Error::new(
                Kind::Unsupported,
                "Hive does not support snapshot selection",
            ));
        }
        let missing = || Error::new(Kind::NotFound, "Hive table not found");
        if let Some((kind, base)) = MetadataTable::requested(&r.table.table) {
            match self
                .client
                .table(&r.context, &r.table.namespace, base)
                .await?
            {
                Some(table) if kind.provided(&table)? => return Ok((table, Some(kind))),
                None if kind == MetadataTable::Properties => return Err(missing()),
                _ => {}
            }
        }
        // An inapplicable system relation can still collide with a real HMS
        // object. Only an ordinary lookup can distinguish it from absence.
        let table = self
            .client
            .table(&r.context, &r.table.namespace, &r.table.table)
            .await?
            .ok_or_else(missing)?;
        Ok((table, None))
    }
    fn bind(
        &self,
        r: &ConnectorTableRequest,
        (table, metadata_table): (Table, Option<MetadataTable>),
    ) -> Result<Binding> {
        if metadata_table.is_none() {
            ordinary(&table)?;
        }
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
        let columns = match metadata_table {
            Some(kind) => kind.columns(&table)?,
            None => {
                let fields = columns(&table, selected)?;
                let hidden = Hidden::fields(
                    table
                        .partition_keys
                        .as_ref()
                        .is_some_and(|keys| !keys.is_empty()),
                );
                if fields
                    .iter()
                    .any(|field| hidden.iter().any(|h| h.name() == field.name))
                {
                    return Err(invalid("Duplicate Hive column"));
                }
                fields
            }
        };
        let mut name = String::from("$rows");
        while columns.iter().any(|c| c.name == name) {
            name.push('_');
        }
        let by_name = match session.as_ref().and_then(|s| s.property(SESSION_NAMES)) {
            Some(ConnectorValue::Boolean(value)) => *value,
            None => self.by_name,
            _ => {
                return Err(Error::new(
                    Kind::InvalidRequest,
                    "Expected a boolean Parquet names setting",
                ));
            }
        };
        Ok(Binding {
            statistics: Arc::new(crate::read::statistics::Bound::new(&table)),
            metadata_table,
            by_name,
            key: self.key.clone(),
            identity: r.table.clone(),
            columns,
            original: table,
            row_count: name.into(),
        })
    }
}

#[test]
fn redirect_probe_cuts_only_the_last_nonleading_marker() {
    assert_eq!(probe_name("$partitions"), "$partitions");
    assert_eq!(probe_name("a$b$snapshots"), "a$b");
    assert_eq!(probe_name("orders"), "orders");
}

fn probe_name(name: &str) -> &str {
    match name.rsplit_once('$') {
        Some((base, _)) if !base.is_empty() => base,
        _ => name,
    }
}

impl ConnectorMetadata for Catalog {
    fn system_routines(&self) -> &'static [ConnectorSystemRoutine] {
        &[ConnectorSystemRoutine::ScopedFlushMetadataCache]
    }
    fn run_procedure<'a>(
        &'a self,
        procedure: ConnectorProcedure,
        context: &'a ConnectorRequestContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.flush(procedure, context))
    }

    fn redirect_table<'a>(
        &'a self,
        table: &'a ConnectorTableIdentity,
        context: &'a ConnectorRequestContext,
        session: Option<&'a read_stack::ConnectorSession>,
    ) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async move {
            if matches!(table.namespace.as_ref(), "sys" | "information_schema") {
                return Ok(None);
            }
            let target = match session
                .and_then(|s| s.property(crate::properties::SESSION_ICEBERG_CATALOG))
            {
                Some(ConnectorValue::Varchar(name)) => name.as_ref(),
                None => match self.iceberg_catalog.as_deref() {
                    Some(name) => name,
                    None => return Ok(None),
                },
                Some(_) => {
                    return Err(Error::new(
                        Kind::InvalidRequest,
                        "Expected an Iceberg catalog name",
                    ));
                }
            };
            let Some(base) = self
                .client
                .table(context, &table.namespace, probe_name(&table.table))
                .await?
            else {
                return Ok(None);
            };
            if matches!(
                base.table_type.as_deref(),
                Some("VIRTUAL_VIEW" | "MATERIALIZED_VIEW")
            ) {
                return Ok(None);
            }
            let iceberg = base
                .parameters
                .as_ref()
                .and_then(|p| p.get("table_type"))
                .is_some_and(|v| v.eq_ignore_ascii_case("iceberg"));
            Ok(iceberg.then(|| target.to_owned()))
        })
    }

    // SHOW STATS still needs the actual column set when HMS supplies no
    // statistics. Absent estimates remain unknown.
    fn statement_estimate_profile(&self) -> Result<Option<ConnectorMetadataMaintenanceIoProfile>> {
        ConnectorMetadataMaintenanceIoProfile::from_geometry(
            crate::read_io_geometry()?,
            self.read_planning_initial_dependencies()?,
        )
        .map(Some)
    }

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
    fn may_inherit_column_permissions(&self, name: &str) -> bool {
        MetadataTable::requested(name).is_some()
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
            let names = self.client.databases(&r.context).await?;
            Ok(names
                .into_iter()
                .map(|name| ConnectorNamespaceIdentity {
                    catalog_name: r.catalog_name.clone(),
                    namespace: name.to_lowercase().into(),
                })
                .collect())
        })
    }
    fn schema_definition(
        &self,
        request: ConnectorNamespaceRequest,
    ) -> BoxFuture<'_, Result<ConnectorSchemaDefinition>> {
        Box::pin(async move {
            let db = self
                .client
                .database(&request.context, &request.namespace.namespace)
                .await?
                .ok_or_else(|| Error::new(Kind::NotFound, "Hive schema not found"))?;
            // Trino Hive asks its access-control metadata provider for the
            // owner. None of our Hive security modes installs SQL standard ACLs.
            Ok(ConnectorSchemaDefinition {
                location: db.location,
                owner: None,
            })
        })
    }

    fn table_declaration(
        &self,
        table: &ConnectorTableMetadata,
        _context: &ConnectorRequestContext,
    ) -> Result<ConnectorTableDeclaration> {
        let source = table
            .source_read_facts()
            .ok_or_else(|| invalid("Missing Hive table observation"))?;
        source.validate_owner(&self.key)?;
        let binding = source.value::<Binding>(self.key.catalog_name.as_str())?;
        crate::declaration::table(binding)
    }

    fn namespace_exists_async(&self, r: ConnectorNamespaceRequest) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            Ok(self
                .client
                .database(&r.context, &r.namespace.namespace)
                .await?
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
                .await?;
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
                let tables = self.client.tables(&context, &schema.namespace).await?;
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
            let binding = self.bind(&r, table).map_err(|error| match error.kind() {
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
                self.bind(&r, table)?,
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
mod tests;
