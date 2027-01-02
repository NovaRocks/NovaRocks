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

#[cfg(test)]
use novarocks_connector_types::{
    ConnectorColumnDefault, ConnectorTableColumnPlanningFact, ConnectorTableColumnRole,
    ConnectorTableDefinitionColumn, ConnectorTableDefinitionStructField,
    ConnectorTableDefinitionType, ConnectorTableForeignKeyConstraint,
    ConnectorTableUniqueConstraint, MAX_CONNECTOR_TABLE_OBJECT_ID_BYTES,
    MAX_CONNECTOR_TABLE_PLANNING_FACT_PARTITION_SOURCE_COLUMNS,
};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use bytes::Bytes;
use novarocks_connector_types::ConnectorReadReferenceFacts;

use super::{
    CatalogName, ConnectorError, ConnectorReadSelector, ConnectorRequestContext,
    ConnectorTableHandle, StatisticsDataVersion,
};

#[cfg(test)]
use novarocks_connector_types::ConnectorTableColumnVisibility;
use novarocks_connector_types::{
    ConnectorNamespaceIdentity, ConnectorTableDefinitionFacts, ConnectorTableIdentity,
    ConnectorTableObjectId, ConnectorTableObjectSelector, ConnectorTablePlanningFacts,
};

/// Fixed signatures in the system schema of an opted-in catalog.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorSystemRoutine {
    /// query(query varchar) returns a relation.
    Query,
    /// execute(query varchar) returns no rows.
    Execute,
    /// flush_metadata_cache() returns no rows.
    FlushMetadataCache,
    /// flush_metadata_cache with optional named table and partition arguments.
    ScopedFlushMetadataCache,
}

/// Evaluated arguments of an authorized catalog procedure. Both flush
/// signatures can select the whole catalog. Only the scoped signature can
/// select a table or a partition.
pub enum ConnectorProcedure {
    Execute(String),
    FlushMetadataCache,
    FlushTableMetadataCache {
        schema: String,
        table: String,
    },
    FlushPartitionMetadataCache {
        schema: String,
        table: String,
        /// Nonempty and paired by position with the original values.
        columns: Vec<String>,
        values: Vec<String>,
    },
}

/// Non-type facts published with one exact catalog load. Source IDs, defaults,
/// visibility and definition/display facts never supply missing execution types.
#[derive(Clone)]
pub struct ConnectorTableMetadataHeader {
    pub identity: ConnectorTableIdentity,
    pub planning_facts: ConnectorTablePlanningFacts,
    pub definition_facts: ConnectorTableDefinitionFacts,
    pub version: Option<Bytes>,
    pub statistics_data_version: Option<StatisticsDataVersion>,
    pub table: ConnectorTableHandle,
}

/// A named SQL relation derived from the same immutable table observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorDerivedView {
    pub name: Arc<str>,
    pub definition: super::ConnectorViewDefinition,
}

#[derive(Clone)]
pub struct ConnectorTableMetadata {
    pub identity: ConnectorTableIdentity,
    format_schema: SchemaRef,
    execution_schema: novarocks_connector_types::ConnectorReadExecutionSchema,
    pub planning_facts: ConnectorTablePlanningFacts,
    pub definition_facts: ConnectorTableDefinitionFacts,
    pub version: Option<Bytes>,
    pub statistics_data_version: Option<StatisticsDataVersion>,
    pub table: ConnectorTableHandle,
    source_read_facts: Option<super::ConnectorProcessLocalPayload>,
    derived_view: Option<Arc<ConnectorDerivedView>>,
    _source_storage: novarocks_scalar_types::ValueTypeStorageLifetime,
}
impl ConnectorTableMetadata {
    /// A command covering the entire table has no negotiated scan predicate.
    pub fn validate_unfiltered_scan(&self) -> Result<(), ConnectorError> {
        let Some(ordinals) = self.planning_facts.partition_source_column_ordinals() else {
            return Ok(());
        };
        if ordinals.is_empty() {
            return Ok(());
        }
        let names = ordinals
            .iter()
            .map(|index| self.schema().field(*index as usize).name().as_str())
            .collect::<Vec<_>>();
        Err(ConnectorError::partition_filter_required(
            &self.identity.namespace,
            &self.identity.table,
            &names,
        ))
    }

    pub fn with_derived_view(mut self, view: Arc<ConnectorDerivedView>) -> Self {
        self.derived_view = Some(view);
        self
    }

    pub fn derived_view(&self) -> Option<&ConnectorDerivedView> {
        self.derived_view.as_deref()
    }

    /// Immutable Connector facts from this exact observation, retained only in
    /// this process. They may describe frozen metadata and non-secret renewal
    /// provenance, but must not hold FileIO, credentials, a running Future or
    /// a resource owner. Facts grant no access; reads obtain their own access.
    pub fn with_source_read_facts(mut self, facts: super::ConnectorProcessLocalPayload) -> Self {
        self.source_read_facts = Some(facts);
        self
    }
    pub fn source_read_facts(&self) -> Option<&super::ConnectorProcessLocalPayload> {
        self.source_read_facts.as_ref()
    }
    pub fn schema(&self) -> &arrow_schema::Schema {
        &self.format_schema
    }
    pub fn format_schema(&self) -> &arrow_schema::Schema {
        &self.format_schema
    }
    pub fn execution_schema(&self) -> &novarocks_connector_types::ConnectorReadExecutionSchema {
        &self.execution_schema
    }
    pub fn try_new_typed(
        header: ConnectorTableMetadataHeader,
        format_schema: SchemaRef,
        execution_schema: novarocks_connector_types::ConnectorReadExecutionSchema,
        creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<Self, novarocks_connector_types::PureConnectorCompileError<ConnectorError>> {
        Self::try_new_with_read_projection(
            header,
            format_schema,
            execution_schema,
            None,
            creation,
            |_, _, _, _| Ok(false),
        )
    }

    /// Check format and writer storage against the original binding. The
    /// connector proves any format conversion against its declaration. An
    /// original schema also supplies proof of a plain Fixed read projection.
    pub fn try_new_with_read_projection(
        header: ConnectorTableMetadataHeader,
        format_schema: SchemaRef,
        execution_schema: novarocks_connector_types::ConnectorReadExecutionSchema,
        original_schema: Option<&novarocks_connector_types::ConnectorReadExecutionSchema>,
        creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
        mut matches_projection: impl FnMut(
            usize,
            &arrow_schema::DataType,
            &novarocks_scalar_types::FunctionValueType,
            &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            bool,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        >,
    ) -> Result<Self, novarocks_connector_types::PureConnectorCompileError<ConnectorError>> {
        creation.work(1)?;
        let count = format_schema.fields().len();
        if count != execution_schema.bindings().len()
            || original_schema.is_some_and(|schema| schema.bindings().len() != count)
        {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::InvalidRequest,
                "catalog source/execution schema field counts differ",
            )
            .into());
        }
        for (ordinal, source) in format_schema.fields().iter().enumerate() {
            let target = &execution_schema.schema().fields()[ordinal];
            let binding = &execution_schema.bindings()[ordinal];
            creation.work(source.name().len() + target.name().len() + 1)?;
            if source.name() != target.name() || source.is_nullable() != binding.nullable() {
                return Err(ConnectorError::new(
                    super::ConnectorErrorKind::InvalidRequest,
                    "catalog source/execution field name or NULL contract differs",
                )
                .into());
            }
            let read = binding.typed_binding().borrowed();
            let original_binding = if let Some(original) = original_schema {
                let original_field = &original.schema().fields()[ordinal];
                creation.work(original_field.name().len() + source.name().len() + 1)?;
                let storage = original.bindings()[ordinal].typed_binding().borrowed();
                let matches_read =
                    storage.matches_catalog_read_projection_observed(read, || creation.work(1))?;
                if original_field.name() != source.name() || !matches_read {
                    return Err(ConnectorError::new(
                        super::ConnectorErrorKind::InvalidRequest,
                        "catalog execution declaration differs from its checked fixed byte projection",
                    )
                    .into());
                }
                &original.bindings()[ordinal]
            } else {
                binding
            };
            let original = original_binding.typed_binding().borrowed();
            if let Some(input) = header
                .planning_facts
                .column_facts()
                .get(ordinal)
                .and_then(|fact| fact.write_input())
            {
                let input_value = input.execution_type().ok_or_else(|| {
                    ConnectorError::new(
                        super::ConnectorErrorKind::InvalidRequest,
                        "catalog write input lacks its complete declaration",
                    )
                })?;
                let storage_matches = input
                    .storage_type()
                    .unwrap_or(input_value)
                    .typed_binding()
                    .borrowed()
                    .exactly_equals_observed(original, || {
                        creation.work(1).map_err(CatalogLayoutError::Caller)
                    })
                    .map_err(CatalogLayoutError::into_failure)?;
                let read_matches = if original_schema.is_some()
                    && !read.exactly_equals_observed(original, || creation.work(1))?
                {
                    input_value
                        .typed_binding()
                        .borrowed()
                        .same_declaration_across_byte_layouts_observed(read, || creation.work(1))?
                } else {
                    true
                };
                if !storage_matches || !read_matches {
                    return Err(ConnectorError::new(super::ConnectorErrorKind::InvalidRequest,
                        "catalog writer declaration differs from its original storage or checked read binding").into());
                }
            }
            let same = novarocks_scalar_types::value_layout_matches_carrier_observed(
                original_binding.typed_binding().layout(),
                source.data_type(),
                |units| creation.work(units).map_err(CatalogLayoutError::Caller),
            )
            .map_err(CatalogLayoutError::into_failure)?;
            if !same
                && !matches_projection(ordinal, source.data_type(), original_binding, creation)?
            {
                return Err(ConnectorError::new(
                    super::ConnectorErrorKind::InvalidRequest,
                    "catalog source/execution normalized layouts differ",
                )
                .into());
            }
        }
        Ok(Self {
            identity: header.identity,
            format_schema,
            execution_schema,
            planning_facts: header.planning_facts,
            definition_facts: header.definition_facts,
            version: header.version,
            statistics_data_version: header.statistics_data_version,
            table: header.table,
            source_read_facts: None,
            derived_view: None,
            _source_storage: creation.storage(),
        })
    }
}
#[derive(Debug)]
enum CatalogLayoutError {
    Caller(novarocks_connector_types::PureConnectorCompileError<ConnectorError>),
    Source(novarocks_scalar_types::ValueTypeError),
}
impl From<novarocks_scalar_types::ValueTypeError> for CatalogLayoutError {
    fn from(cause: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Source(cause)
    }
}
impl CatalogLayoutError {
    fn into_failure(self) -> novarocks_connector_types::PureConnectorCompileError<ConnectorError> {
        match self {
            Self::Caller(cause) => cause,
            Self::Source(cause) => ConnectorError::new(
                super::ConnectorErrorKind::InvalidRequest,
                format!("invalid catalog source carrier: {cause}"),
            )
            .into(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorTableResolution {
    StrictBaseTable,
    ConnectorReadAlias,
    /// Read-only base-table metadata at one exact snapshot. The selected
    /// snapshot schema must be used before SQL binds columns or expands `*`.
    HistoricalSnapshot(i64),
}

/// An evaluated selector on an already authorized table. Textual names
/// never fall back to decimal snapshot numbers.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum ConnectorHistorySelector {
    SnapshotId(i64),
    TimestampMillis(i64),
    NamedReference(String),
}

/// A catalog's public schema attributes. A grant to show the schema
/// does not identify its owner.
#[derive(Debug)]
pub struct ConnectorSchemaDefinition {
    pub location: Option<String>,
    pub owner: Option<ConnectorSchemaOwner>,
}

#[derive(Debug)]
pub enum ConnectorSchemaOwner {
    User(String),
    Role(String),
}

/// Public attributes of a non-hidden column in the bound read schema.
pub struct ConnectorDisplayColumn {
    pub ordinal: usize,
    pub comment: Option<String>,
    pub properties: Vec<(String, super::DdlPropertyValue)>,
}

/// Use the stored declaration when the catalog has one. A read-only source
/// can instead expose its bound SQL types and per-column display properties.
pub enum ConnectorTableDeclaration {
    DefinitionFacts(Vec<(String, super::DdlPropertyValue)>),
    ReadSchema {
        columns: Vec<ConnectorDisplayColumn>,
        properties: Vec<(String, super::DdlPropertyValue)>,
        comment: Option<String>,
    },
}

#[derive(Clone)]
pub struct ConnectorNamespaceRequest {
    pub namespace: ConnectorNamespaceIdentity,
    pub context: ConnectorRequestContext,
}

/// The original target of CREATE OR REPLACE. An absent name authorizes
/// creation only. An existing version authorizes replacement only.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorReplacementTarget {
    Absent,
    Existing {
        uuid: uuid::Uuid,
        snapshot_id: Option<i64>,
    },
}

#[derive(Clone)]
pub struct ConnectorTableRequest {
    pub table: ConnectorTableIdentity,
    pub resolution: ConnectorTableResolution,
    pub context: ConnectorRequestContext,
}

/// An ANALYZE capability check before collection starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorTableJobKind {
    Statistics,
}

#[derive(Clone)]
pub struct ConnectorTableJobAdmissionRequest {
    pub table: ConnectorTableIdentity,
    pub job: ConnectorTableJobKind,
    pub context: ConnectorRequestContext,
}

/// A current metadata binding paired with the connector's physical table object
/// identity from the same catalog observation.
#[derive(Clone)]
pub struct ConnectorTableObjectBinding {
    pub metadata: ConnectorTableMetadata,
    pub object_id: ConnectorTableObjectId,
}

/// Request to capture the current physical object identity for a logical table.
#[derive(Clone)]
pub struct ConnectorTableObjectCaptureRequest {
    pub table: ConnectorTableIdentity,
    pub resolution: ConnectorTableResolution,
    pub selector: ConnectorTableObjectSelector,
    pub context: ConnectorRequestContext,
}

/// Request to bind a logical table only if it remains the expected physical
/// object. The expected object ID is never optional.
#[derive(Clone)]
pub struct ConnectorTableObjectRebindRequest {
    pub table: ConnectorTableIdentity,
    pub expected_object_id: ConnectorTableObjectId,
    pub resolution: ConnectorTableResolution,
    pub selector: ConnectorTableObjectSelector,
    pub context: ConnectorRequestContext,
}

/// Enumerate one namespace's tables. The connector returns the complete listing
/// and uses `page_size` only as a pagination request.
#[derive(Clone)]
pub struct ConnectorListTablesRequest {
    pub namespace: ConnectorNamespaceIdentity,
    pub page_size: super::ConnectorListingPageSize,
    pub context: ConnectorRequestContext,
}

/// Enumerate one catalog's namespaces. The connector returns the complete listing
/// and uses `page_size` only as a pagination request.
#[derive(Clone)]
pub struct ConnectorListNamespacesRequest {
    pub catalog_name: CatalogName,
    pub page_size: super::ConnectorListingPageSize,
    pub context: ConnectorRequestContext,
}

/// One discovery page. Each request carries its own operation deadline.
#[derive(Clone)]
pub struct ConnectorNamespacePageRequest {
    pub listing: ConnectorListNamespacesRequest,
    pub page_token: Option<Arc<str>>,
}

#[derive(Clone)]
pub struct ConnectorReadReferenceFactsRequest {
    pub table: ConnectorTableIdentity,
    pub context: ConnectorRequestContext,
}

/// The completed physical observation of one table load. This value contains
/// connector facts only: no callback, pending I/O future, or schema observer.
/// It is consumed once by the same connector's synchronous schema author.
/// Allocating this carrier grants no resource capacity.
pub struct ConnectorTablePreparation {
    owner: CatalogName,
    facts: Box<dyn std::any::Any + Send + Sync>,
}

impl ConnectorTablePreparation {
    pub fn new<T: std::any::Any + Send + Sync>(owner: CatalogName, facts: T) -> Self {
        Self {
            owner,
            facts: Box::new(facts),
        }
    }

    /// Connectors must also validate their private exact-generation fence.
    pub fn into_facts<T: std::any::Any + Send + Sync>(
        self,
        owner: &CatalogName,
    ) -> Result<T, ConnectorError> {
        if &self.owner != owner {
            return Err(ConnectorError::new(
                super::ConnectorErrorKind::InvalidRequest,
                "table preparation belongs to another catalog",
            ));
        }
        self.facts.downcast::<T>().map(|facts| *facts).map_err(|_| {
            ConnectorError::new(
                super::ConnectorErrorKind::InvalidRequest,
                "table preparation belongs to another connector author",
            )
        })
    }
}

impl std::fmt::Debug for ConnectorTablePreparation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectorTablePreparation")
            .field("owner", &self.owner)
            .finish_non_exhaustive()
    }
}

pub type ConnectorTablePreparationFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<ConnectorTablePreparation, ConnectorError>>
            + Send
            + 'a,
    >,
>;

pub type ConnectorTableObjectSnapshotFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<(ConnectorTableObjectBinding, Option<i64>), ConnectorError>,
            > + Send
            + 'a,
    >,
>;

/// The logical read whose selected upper revision is being compared.
/// References and time predicates must be resolved on the original observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorMvSourceChoice<'a> {
    Current,
    Branch(&'a str),
    Tag(&'a str),
    Snapshot(i64),
    TimestampMillis(i64),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorMvSourceWindow {
    Equivalent,
    Advanced,
    Unproven,
}

/// Lineage and main-history evidence from one pinned observation. A change
/// seen before a missing edge rules out a replace-only window even when
/// ancestry cannot be established. Switch times are independent of ancestry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorMvSourceEvidence {
    pub relation: ConnectorMvSourceWindow,
    /// Completing this partial observation could supply a required body.
    pub missing_body: bool,
    pub observed_change: bool,
    pub first_switch_ms: Option<i64>,
    pub first_change_ms: Option<i64>,
}

impl ConnectorMvSourceEvidence {
    pub const fn new(relation: ConnectorMvSourceWindow) -> Self {
        Self {
            relation,
            missing_body: false,
            observed_change: matches!(relation, ConnectorMvSourceWindow::Advanced),
            first_switch_ms: None,
            first_change_ms: None,
        }
    }
}

/// The catalog retains the original source for this operation only.
/// Damaged means the adapter verified a base table and its catalog markers.
pub enum ConnectorDropPreparation {
    Missing,
    Ready(Box<super::KeyedDocumentView>),
    Damaged,
}

pub trait ConnectorMetadata: Send + Sync {
    /// Inspect the base object using the originating request. A catalog
    /// suggestion changes only the catalog, never the authored table name.
    /// The coordinator owns traversal, version selection and access checks.
    fn redirect_table<'a>(
        &'a self,
        _table: &'a novarocks_connector_types::ConnectorTableIdentity,
        _context: &'a super::ConnectorRequestContext,
        _session: Option<&'a super::read_stack::ConnectorSession>,
    ) -> futures::future::BoxFuture<'a, Result<Option<String>, ConnectorError>> {
        Box::pin(async { Ok(None) })
    }

    fn system_routines(&self) -> &'static [ConnectorSystemRoutine] {
        &[]
    }
    fn prepare_table_query(
        &self,
        _request: ConnectorTableRequest,
        _sql: String,
    ) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "Table query is not registered",
            ))
        })
    }

    fn run_procedure<'a>(
        &'a self,
        _procedure: ConnectorProcedure,
        _context: &'a ConnectorRequestContext,
    ) -> futures::future::BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "Procedure is not registered",
            ))
        })
    }
    fn prepare_table_drop(
        &self,
        _request: ConnectorTableRequest,
        _operation: novarocks_connector_types::ConnectorMutationOperationId,
        _handle: Option<super::CatalogHandle>,
    ) -> Result<Option<ConnectorDropPreparation>, ConnectorError> {
        Ok(None)
    }

    /// Optional live statistics of the exact admitted observation. Never cached
    /// in the snapshot statistics resolver or used to identify a read version.
    fn statement_estimate_profile(
        &self,
    ) -> Result<Option<super::ConnectorMetadataMaintenanceIoProfile>, ConnectorError> {
        Ok(None)
    }
    fn statement_estimate<'a>(
        &'a self,
        _table: &'a ConnectorTableMetadata,
        _context: &'a ConnectorRequestContext,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Option<novarocks_connector_types::StatementEstimate>, ConnectorError>,
    > {
        Box::pin(async { Ok(None) })
    }

    /// Called after SHOW CREATE authorization on this generation.
    fn schema_definition(
        &self,
        _request: ConnectorNamespaceRequest,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorSchemaDefinition, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector does not expose schema definitions",
            ))
        })
    }

    fn table_declaration(
        &self,
        table: &ConnectorTableMetadata,
        context: &ConnectorRequestContext,
    ) -> Result<ConnectorTableDeclaration, ConnectorError> {
        self.table_definition_properties(table, context)
            .map(ConnectorTableDeclaration::DefinitionFacts)
    }

    /// Project visible DDL properties from the same table observation as its schema.
    /// No second table lookup or access to the raw property map is implied.
    fn table_definition_properties(
        &self,
        _table: &ConnectorTableMetadata,
        _context: &ConnectorRequestContext,
    ) -> Result<Vec<(String, super::DdlPropertyValue)>, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector does not expose table definition properties",
        ))
    }

    /// Display the actual properties of an observed MV storage table.
    /// Keep MV-only property vocabulary out of ordinary table DDL.
    fn mv_storage_definition_properties(
        &self,
        table: &ConnectorTableMetadata,
        context: &ConnectorRequestContext,
    ) -> Result<Vec<(String, super::DdlPropertyValue)>, ConnectorError> {
        self.table_definition_properties(table, context)
    }

    /// Read-only feasibility of retaining an MV storage table's exact
    /// partition and sort declarations with the public result columns.
    fn validate_mv_storage_properties(
        &self,
        _table: &ConnectorTableMetadata,
        _columns: &[super::ConnectorColumnDefinition],
        _output_types: &[novarocks_scalar_types::ValueTypeRef],
        _context: &ConnectorRequestContext,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector does not expose MV storage property feasibility",
        ))
    }

    /// Pure initial read routes from this exact retained metadata generation.
    /// These facts grant no I/O, mutation, or publication authority.
    fn read_planning_initial_dependencies(
        &self,
    ) -> Result<Vec<novarocks_resource_api::SharedDependency>, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata has no original read planning dependency facts",
        ))
    }

    /// Pure selected first-party metadata CPU author, authenticated with the
    /// original planning pin before any closed phase is accepted.
    fn connector_metadata_cpu_author(
        &self,
    ) -> Option<(super::LocalConnectorBindingKey, std::any::TypeId)> {
        None
    }

    /// Capture the binding and current snapshot from ONE original metadata
    /// observation and selected CPU phase. Snapshot is an actual Connector fact,
    /// never a second catalog lookup or an interpretation of the opaque token.
    /// The caller keeps the original CPU owner through actual exit.
    fn capture_table_object_with_snapshot_cpu(
        &self,
        _request: ConnectorTableObjectCaptureRequest,
        _cpu: Arc<dyn super::ConnectorMetadataCpuPort>,
    ) -> ConnectorTableObjectSnapshotFuture<'_> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no governed original snapshot binding author",
            ))
        })
    }

    /// Install the original capture Source in the caller's stable receiver
    /// before the returned Future may poll a catalog or CPU author. The caller
    /// retains this receiver AND that same Future through actual exit; neither
    /// the opaque owner nor this method grants a CPU factory or Root authority.
    fn capture_table_object_with_snapshot_cpu_in<'a>(
        &'a self,
        _request: ConnectorTableObjectCaptureRequest,
        _cpu: &'a Arc<dyn super::ConnectorMetadataCpuPort>,
        _owner: &'a mut Option<super::ConnectorProcessLocalPayload>,
    ) -> ConnectorTableObjectSnapshotFuture<'a> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no original capture receiver author",
            ))
        })
    }

    fn catalog_name(&self) -> &CatalogName;

    /// Await the original connector's real I/O before borrowing any synchronous
    /// schema-creation observer. No implementation may call the legacy joining
    /// load as an async fallback.
    fn prepare_table(&self, request: ConnectorTableRequest) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            let _ = request;
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector does not support asynchronous table preparation",
            ))
        })
    }

    /// Capability for broad catalog discovery. An exact request still calls
    /// the original preparation so its connector returns any typed refusal.
    fn supports_table_discovery(&self) -> bool {
        false
    }

    /// A hint to resolve a relation before checking SHOW COLUMNS. Only
    /// the discovered relation can identify the source of its permissions.
    fn may_inherit_column_permissions(&self, _name: &str) -> bool {
        false
    }

    /// Whether a direct name probe would preserve this exact SQL metadata key.
    /// Other spellings are matched against the original bounded inventory.
    fn can_probe_discovery_name(&self, _name: &str) -> bool {
        false
    }

    /// Return None when the original catalog only provides the individual
    /// namespace discovery methods. An empty inventory is Some(empty).
    fn list_relations_async(
        &self,
        _schemas: Vec<ConnectorNamespaceIdentity>,
        _cpu: Arc<dyn super::ConnectorMetadataCpuPort>,
        _listing: super::RelationListing,
        _context: ConnectorRequestContext,
    ) -> futures::future::BoxFuture<'_, Result<Option<Vec<super::ListedRelation>>, ConnectorError>>
    {
        Box::pin(async { Ok(None) })
    }

    /// Complete an earlier observation after table authorization, without
    /// looking up that name at a different catalog version.
    fn discover_listed_table_async(
        &self,
        _request: ConnectorTableRequest,
        _observed: ConnectorTablePreparation,
        _projection: super::DiscoveryProjection,
        _cpu: Arc<dyn super::ConnectorMetadataCpuPort>,
    ) -> futures::future::BoxFuture<'_, Result<super::DiscoveredRelation, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector does not expose listed columns",
            ))
        })
    }

    /// Stage raw definitions for one authorized listing page. This does not
    /// replace per-table discovery, result allocation or column filtering.
    fn prefetch_table_columns(
        &self,
        _request: ConnectorListTablesRequest,
        _tables: Vec<String>,
    ) -> futures::future::BoxFuture<'_, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }

    /// Project only requested discovery facts from one original catalog load.
    /// Discovery does not author scan, write or statistics capabilities.
    fn discover_table_async(
        &self,
        _request: ConnectorTableRequest,
        _projection: super::DiscoveryProjection,
        _cpu: Arc<dyn super::ConnectorMetadataCpuPort>,
    ) -> futures::future::BoxFuture<'_, Result<super::DiscoveredRelation, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector does not expose table discovery metadata",
            ))
        })
    }

    /// Capture the original base source with the complete snapshot inventory
    /// required to distinguish an absent historical endpoint from an unloaded
    /// one. Ordinary metadata preparation keeps its own selection contract.
    /// The same create_prepared_table author materializes this observation.
    fn prepare_source_table(
        &self,
        request: ConnectorTableRequest,
    ) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            let _ = request;
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector does not support complete source table observation",
            ))
        })
    }

    /// Reference facts and whether the held observation covers all snapshots.
    fn observed_read_references(
        &self,
        _original: &ConnectorTableMetadata,
        _context: &ConnectorRequestContext,
    ) -> Result<(ConnectorReadReferenceFacts, bool), ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector does not expose references from the original observation",
        ))
    }

    /// Project the original statement input through an independently authorized
    /// observation. No credential from the first reader may cross this boundary.
    fn bind_observed_input(
        &self,
        first: &ConnectorTableMetadata,
        authorized: &ConnectorTableMetadata,
        _window: Option<novarocks_connector_types::ConnectorReadChangeWindow>,
        _context: &ConnectorRequestContext,
        _creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        if first.identity == authorized.identity
            && first.version == authorized.version
            && self.exact_semantic_revision(&first.table, ConnectorReadSelector::Current)?
                == self
                    .exact_semantic_revision(&authorized.table, ConnectorReadSelector::Current)?
        {
            return Ok(authorized.clone());
        }
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unavailable,
            "Statement input is not available to this reader",
        )
        .into())
    }

    /// A native selector is resolved before SQL binds the historical columns.
    /// Other connectors keep the existing observed reference metadata path.
    fn supports_native_history(&self) -> bool {
        false
    }

    fn prepare_observed_history<'a>(
        &'a self,
        _original: &'a ConnectorTableMetadata,
        _selector: ConnectorHistorySelector,
        _context: ConnectorRequestContext,
    ) -> futures::future::BoxFuture<'a, Result<(i64, ConnectorTablePreparation), ConnectorError>>
    {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector cannot select a historical table observation",
            ))
        })
    }

    /// Supplement the held metadata revision under the original request.
    /// The returned preparation has complete snapshot coverage. A response
    /// that cannot prove the held revision must not confer new authority.
    fn complete_table_observation<'a>(
        &'a self,
        _original: &'a ConnectorTableMetadata,
        _context: ConnectorRequestContext,
    ) -> ConnectorTablePreparationFuture<'a> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector cannot complete the original table observation",
            ))
        })
    }

    /// Project an already selected historical snapshot without catalog I/O.
    fn create_observed_snapshot(
        &self,
        _original: &ConnectorTableMetadata,
        _snapshot_id: i64,
        _context: &ConnectorRequestContext,
        _creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector cannot derive a snapshot from the original observation",
        )
        .into())
    }

    /// Create the same public schema and opaque handle from already observed
    /// facts. This stage performs no external I/O and retains no observer.
    fn create_prepared_table(
        &self,
        preparation: ConnectorTablePreparation,
        creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        let _ = (preparation, creation);
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector does not support prepared table schema creation",
        )
        .into())
    }

    /// Admit ANALYZE before any external mutation is created.
    fn admit_table_job(
        &self,
        _request: ConnectorTableJobAdmissionRequest,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not support table job admission",
        ))
    }

    /// Derive a process-independent semantic revision from this exact admitted
    /// table handle and selector. Connectors must not perform another catalog
    /// lookup here: the result has to describe the same metadata observation
    /// carried by `table`.
    fn exact_semantic_revision(
        &self,
        _table: &ConnectorTableHandle,
        _selector: ConnectorReadSelector,
    ) -> Result<super::ConnectorExactSemanticRevision, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not expose stable exact semantic revisions",
        ))
    }

    /// Prove a data-preserving replace-only chain from two exact revisions on
    /// the original observed table. This must use retained metadata and may
    /// decline if history is incomplete. Row interpretation is a separate proof.
    fn proves_replace_only_source_window(
        &self,
        _observed: &ConnectorTableMetadata,
        _from: &super::ConnectorExactSemanticRevision,
        _to: &super::ConnectorExactSemanticRevision,
        _context: &ConnectorRequestContext,
    ) -> Result<bool, ConnectorError> {
        Ok(false)
    }

    /// Distinguish a verified data change from an unproven relation between
    /// a materialized input and the current read of the same table.
    fn mv_source_window_relation(
        &self,
        observed: &ConnectorTableMetadata,
        from: &super::ConnectorExactSemanticRevision,
        to: &super::ConnectorExactSemanticRevision,
        context: &ConnectorRequestContext,
    ) -> Result<ConnectorMvSourceWindow, ConnectorError> {
        self.proves_replace_only_source_window(observed, from, to, context)
            .map(|equivalent| {
                if equivalent {
                    ConnectorMvSourceWindow::Equivalent
                } else {
                    ConnectorMvSourceWindow::Unproven
                }
            })
    }

    fn mv_source_window_evidence(
        &self,
        observed: &ConnectorTableMetadata,
        from: &super::ConnectorExactSemanticRevision,
        to: &super::ConnectorExactSemanticRevision,
        context: &ConnectorRequestContext,
    ) -> Result<ConnectorMvSourceEvidence, ConnectorError> {
        self.mv_source_window_relation(observed, from, to, context)
            .map(ConnectorMvSourceEvidence::new)
    }

    /// Compare on the selected lineage. Only a main read can borrow the
    /// main switch log, and a timestamp read restricts that log to its cutoff.
    fn mv_selected_source_window_evidence(
        &self,
        observed: &ConnectorTableMetadata,
        from: &super::ConnectorExactSemanticRevision,
        to: &super::ConnectorExactSemanticRevision,
        choice: ConnectorMvSourceChoice<'_>,
        context: &ConnectorRequestContext,
    ) -> Result<ConnectorMvSourceEvidence, ConnectorError> {
        if choice == ConnectorMvSourceChoice::Current {
            self.mv_source_window_evidence(observed, from, to, context)
        } else {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector does not provide evidence for selected source windows",
            ))
        }
    }

    /// Interpret a connector-issued exact revision against the same frozen
    /// table handle used for scan planning. The connector must reject a stale,
    /// foreign, or unreadable revision before returning a typed selector.
    fn read_selector_from_exact_revision(
        &self,
        _table: &ConnectorTableHandle,
        _revision: &super::ConnectorExactSemanticRevision,
    ) -> Result<ConnectorReadSelector, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not admit exact-revision read selectors",
        ))
    }

    fn list_namespaces(
        &self,
        _request: ConnectorListNamespacesRequest,
    ) -> Result<Vec<ConnectorNamespaceIdentity>, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not support namespace enumeration",
        ))
    }

    fn list_namespace_page(
        &self,
        _request: ConnectorNamespacePageRequest,
    ) -> futures::future::BoxFuture<'_, Result<super::ConnectorNamespaceListPage, ConnectorError>>
    {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support individual namespace pages",
            ))
        })
    }

    fn list_namespaces_async(
        &self,
        _request: ConnectorListNamespacesRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorNamespaceIdentity>, ConnectorError>>
    {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no async namespace listing",
            ))
        })
    }
    fn list_tables_async(
        &self,
        _request: ConnectorListTablesRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorTableIdentity>, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no async table listing",
            ))
        })
    }

    fn namespace_exists(&self, request: ConnectorNamespaceRequest) -> Result<bool, ConnectorError>;

    /// Probe the connector's original namespace observation without joining it.
    fn namespace_exists_async(
        &self,
        _request: ConnectorNamespaceRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, ConnectorError>> + Send + '_>,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support asynchronous namespace existence",
            ))
        })
    }

    fn table_exists(&self, request: ConnectorTableRequest) -> Result<bool, ConnectorError>;

    /// Recover the version of an already admitted current read. This must
    /// use the source's original observation, never a catalog reload.
    fn replacement_source(
        &self,
        _source: &ConnectorTableMetadata,
        _context: &ConnectorRequestContext,
    ) -> Result<ConnectorReplacementTarget, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "Connector does not support reading its own replacement target",
        ))
    }

    fn replacement_target(
        &self,
        _request: ConnectorTableRequest,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorReplacementTarget, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "Connector does not support table replacement",
            ))
        })
    }

    /// Await the connector's original existence probe without a joining bridge.
    fn table_exists_async(
        &self,
        request: ConnectorTableRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, ConnectorError>> + Send + '_>,
    > {
        Box::pin(async move {
            let _ = request;
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support asynchronous table existence",
            ))
        })
    }

    fn list_tables(
        &self,
        request: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError>;

    fn read_reference_facts(
        &self,
        _request: ConnectorReadReferenceFactsRequest,
    ) -> Result<ConnectorReadReferenceFacts, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not support read reference facts",
        ))
    }

    /// Observe the same frozen reference facts before synchronous SQL projection.
    fn read_reference_facts_async(
        &self,
        request: ConnectorReadReferenceFactsRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorReadReferenceFacts, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            let _ = request;
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support asynchronous read reference facts",
            ))
        })
    }

    /// Capture a current metadata binding and its connector-owned physical object
    /// identity. Connectors that cannot prove a cross-version-stable identity
    /// must reject this explicitly instead of synthesizing one from a logical
    /// name or version token.
    fn capture_table_object_binding(
        &self,
        _request: ConnectorTableObjectCaptureRequest,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not support physical table object binding",
        ))
    }

    /// Capture the same physical object after real asynchronous observation.
    /// An implementation must not call its synchronous joining capture here.
    fn capture_table_object_binding_async(
        &self,
        _request: ConnectorTableObjectCaptureRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support asynchronous physical table object binding",
            ))
        })
    }

    /// Rebind a logical table to its current metadata only when it still denotes
    /// the expected physical object. A replacement or missing target must use
    /// `ConnectorTableObjectBindingFailure`, never an untyped message match.
    fn rebind_table_object_binding(
        &self,
        _request: ConnectorTableObjectRebindRequest,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "connector metadata does not support physical table object rebinding",
        ))
    }

    /// Rebind the same physical object after real asynchronous observation.
    /// An implementation must not call its synchronous joining rebind here.
    fn rebind_table_object_binding_async(
        &self,
        _request: ConnectorTableObjectRebindRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata does not support asynchronous physical table object rebinding",
            ))
        })
    }

    /// Reobserve the current physical object using the caller's original CPU source.
    /// Missing/replaced facts remain distinct from an ordinary connector error.
    fn rebind_table_object_with_cpu(
        &self,
        request: ConnectorTableObjectRebindRequest,
        cpu: Arc<dyn super::ConnectorMetadataCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            let expected = request.expected_object_id;
            let (binding, _) = self
                .capture_table_object_with_snapshot_cpu(
                    ConnectorTableObjectCaptureRequest {
                        table: request.table,
                        resolution: request.resolution,
                        selector: request.selector,
                        context: request.context,
                    },
                    cpu,
                )
                .await
                .map_err(|error| {
                    if error.kind() == super::ConnectorErrorKind::NotFound {
                        ConnectorError::table_object_binding(
                            super::ConnectorTableObjectBindingFailure::Missing,
                            "table no longer resolves for its original physical object binding",
                        )
                    } else {
                        error
                    }
                })?;
            if binding.object_id != expected {
                return Err(ConnectorError::table_object_binding(
                    super::ConnectorTableObjectBindingFailure::Replaced,
                    "table no longer matches its original physical object binding",
                ));
            }
            Ok(binding)
        })
    }

    /// Statistics-only schema creation with the same original scoped CPU.
    /// No implementation may fall back to an unqualified synchronous creator.
    fn capture_table_object_binding_for_statistics_async(
        &self,
        _request: ConnectorTableObjectCaptureRequest,
        _cpu: Arc<dyn super::StatisticsCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no scoped Statistics binding creator",
            ))
        })
    }

    /// Statistics-only schema creation with the same original scoped CPU.
    /// No implementation may fall back to an unqualified synchronous creator.
    fn rebind_table_object_binding_for_statistics_async(
        &self,
        _request: ConnectorTableObjectRebindRequest,
        _cpu: Arc<dyn super::StatisticsCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async {
            Err(ConnectorError::new(
                super::ConnectorErrorKind::Unsupported,
                "connector metadata has no scoped Statistics binding creator",
            ))
        })
    }

    fn load_table(
        &self,
        request: ConnectorTableRequest,
        creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    >;
}

#[cfg(test)]
mod tests {
    use novarocks_connector_types::*;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    #[test]
    fn prepared_table_facts_exit_once_on_wrong_owner_or_wrong_author() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Facts(Arc<AtomicUsize>);
        impl Drop for Facts {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let owner = CatalogName::parse("prepared-owner").unwrap();
        let other = CatalogName::parse("other-owner").unwrap();
        let exits = Arc::new(AtomicUsize::new(0));
        let preparation = ConnectorTablePreparation::new(owner.clone(), Facts(Arc::clone(&exits)));
        assert!(preparation.into_facts::<Facts>(&other).is_err());
        assert_eq!(exits.load(Ordering::SeqCst), 1);
        let preparation = ConnectorTablePreparation::new(owner.clone(), Facts(Arc::clone(&exits)));
        assert!(preparation.into_facts::<()>(&owner).is_err());
        assert_eq!(exits.load(Ordering::SeqCst), 2);
        let preparation = ConnectorTablePreparation::new(owner.clone(), Facts(Arc::clone(&exits)));
        let facts = preparation.into_facts::<Facts>(&owner).unwrap();
        assert_eq!(exits.load(Ordering::SeqCst), 2);
        drop(facts);
        assert_eq!(exits.load(Ordering::SeqCst), 3);
    }

    fn typed_catalog_header() -> ConnectorTableMetadataHeader {
        let catalog_name = CatalogName::parse("typed-catalog").unwrap();
        ConnectorTableMetadataHeader {
            identity: ConnectorTableIdentity {
                catalog_name: catalog_name.clone(),
                namespace: "db".into(),
                table: "t".into(),
            },
            planning_facts: ConnectorTablePlanningFacts::empty(),
            definition_facts: ConnectorTableDefinitionFacts::empty(),
            version: None,
            statistics_data_version: None,
            table: ConnectorTableHandle::try_new(catalog_name, Bytes::from_static(b"typed-table"))
                .unwrap(),
        }
    }
    fn typed_catalog_execution(
        storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    ) -> novarocks_connector_types::ConnectorReadExecutionSchema {
        use novarocks_scalar_types::{
            FunctionValueType, ValueLayout, ValueLogicalType, ValueTypeRef,
        };
        let layout = ValueLayout::try_new(&DataType::Binary, storage.clone()).unwrap();
        let semantic = ValueTypeRef::try_from_declared_arrow(
            &DataType::Binary,
            true,
            ValueLogicalType::Physical,
            storage.clone(),
        )
        .unwrap();
        let binding = FunctionValueType::try_from_value(semantic, layout).unwrap();
        novarocks_connector_types::ConnectorReadExecutionSchema::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "payload",
                DataType::Binary,
                true,
            )])),
            vec![binding].into_boxed_slice(),
            storage,
        )
        .unwrap()
    }
    #[test]
    fn catalog_metadata_keeps_full_binding_and_creator_without_attribute_hydration() {
        use novarocks_scalar_types::{
            ValueLogicalType, ValueTypeStorageHold, ValueTypeStorageLifetime,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Hold(Arc<AtomicUsize>);
        impl ValueTypeStorageHold for Hold {}
        impl Drop for Hold {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let exits = Arc::new(AtomicUsize::new(0));
        let storage = ValueTypeStorageLifetime::held(Arc::new(Hold(exits.clone())));
        let execution = typed_catalog_execution(storage.clone());
        let source = Arc::new(Schema::new(vec![
            Field::new("payload", DataType::Binary, true).with_metadata(
                std::collections::HashMap::from([(
                    novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.into(),
                    "object".into(),
                )]),
            ),
        ]));
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = crate::connector::read_stack::ConnectorReadSchemaCreation::new(
            storage.clone(),
            &mut request,
            &mut work,
        );
        let metadata = ConnectorTableMetadata::try_new_typed(
            typed_catalog_header(),
            source,
            execution,
            &mut creation,
        )
        .unwrap();
        assert_eq!(
            metadata
                .execution_schema()
                .binding(0)
                .unwrap()
                .logical_type(),
            ValueLogicalType::Physical
        );
        assert_eq!(
            metadata.schema().field(0).metadata()[novarocks_scalar_types::NR_LOGICAL_TYPE_KEY],
            "object"
        );
        let independent = metadata.execution_schema().binding(0).unwrap().clone();
        drop((metadata, creation, storage));
        assert_eq!(exits.load(Ordering::SeqCst), 0);
        drop(independent);
        assert_eq!(exits.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn catalog_metadata_rejects_actual_name_null_and_layout_drift() {
        use novarocks_scalar_types::ValueTypeStorageLifetime;
        for source in [
            Field::new("other", DataType::Binary, true),
            Field::new("payload", DataType::Binary, false),
            Field::new("payload", DataType::Utf8, true),
        ] {
            let mut request = |_| Ok(());
            let mut work = |_| Ok(());
            let mut creation = crate::connector::read_stack::ConnectorReadSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut request,
                &mut work,
            );
            let result = ConnectorTableMetadata::try_new_typed(
                typed_catalog_header(),
                Arc::new(Schema::new(vec![source])),
                typed_catalog_execution(ValueTypeStorageLifetime::pure()),
                &mut creation,
            );
            assert!(
                matches!(result, Err(novarocks_connector_types::PureConnectorCompileError::Connector(ref cause)) if cause.kind()==super::super::ConnectorErrorKind::InvalidRequest)
            );
        }
    }

    #[test]
    fn catalog_metadata_checks_fixed_byte_projection_against_original_domain_and_width() {
        use novarocks_scalar_types::{
            FunctionValueType, ValueLogicalType, ValueTypeStorageLifetime,
        };
        let storage = ValueTypeStorageLifetime::pure();
        let mut request = |_| Ok(());
        let mut work = |_| Ok(());
        let mut creation = crate::connector::read_stack::ConnectorReadSchemaCreation::new(
            storage.clone(),
            &mut request,
            &mut work,
        );
        let format = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::FixedSizeBinary(16),
            true,
        )]));
        for (width, domain, accepted) in [
            (16, ValueLogicalType::Physical, true),
            (4, ValueLogicalType::Physical, false),
            (16, ValueLogicalType::Uuid, false),
            (16, ValueLogicalType::LargeInt, false),
        ] {
            let carrier = DataType::FixedSizeBinary(width);
            let original = novarocks_connector_types::ConnectorReadExecutionSchema::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "payload",
                    carrier.clone(),
                    true,
                )])),
                vec![FunctionValueType::try_with_logical_type(carrier, true, domain).unwrap()]
                    .into_boxed_slice(),
                storage.clone(),
            )
            .unwrap();
            let result = ConnectorTableMetadata::try_new_with_read_projection(
                typed_catalog_header(),
                format.clone(),
                typed_catalog_execution(storage.clone()),
                Some(&original),
                &mut creation,
                |_, _, _, _| Ok(false),
            );
            if accepted {
                let metadata = result.unwrap();
                assert_eq!(
                    metadata.format_schema().field(0).data_type(),
                    &DataType::FixedSizeBinary(16)
                );
                assert_eq!(
                    metadata.execution_schema().binding(0).unwrap().data_type(),
                    &DataType::Binary
                );
            } else {
                assert!(
                    result.is_err(),
                    "accepted an invalid source domain or width"
                );
            }
        }
    }
    #[test]
    fn catalog_metadata_keeps_nested_fixed_read_view_and_offsets_writer() {
        use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};

        let fixed = DataType::FixedSizeBinary(4);
        let struct_type = |payload, text, nullable| {
            DataType::Struct(
                vec![
                    Field::new("fixed", payload, nullable),
                    Field::new("label", text, true),
                ]
                .into(),
            )
        };
        let format = Arc::new(Schema::new(vec![Field::new(
            "payload",
            struct_type(fixed.clone(), DataType::Utf8, false),
            true,
        )]));
        let storage = ValueTypeStorageLifetime::pure();
        let execution = |data_type: DataType| {
            novarocks_connector_types::ConnectorReadExecutionSchema::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "payload",
                    data_type.clone(),
                    true,
                )])),
                vec![FunctionValueType::new(data_type, true)].into_boxed_slice(),
                storage.clone(),
            )
            .unwrap()
        };
        let original = execution(format.field(0).data_type().clone());
        let write_type = struct_type(DataType::Binary, DataType::Utf8View, false);
        let write = super::super::ConnectorWriteFieldRequest::try_new_typed(
            Field::new("payload", write_type.clone(), true),
            FunctionValueType::new(write_type, true),
        )
        .unwrap()
        .with_storage_type(original.binding(0).unwrap().clone())
        .unwrap();
        let planning_facts = ConnectorTablePlanningFacts::try_new(
            &format,
            vec![ordinary_fact(0).with_write_input(Some(write.clone()))],
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .unwrap();

        for (nullable, accepted) in [(false, true), (true, false)] {
            let mut header = typed_catalog_header();
            header.planning_facts = planning_facts.clone();
            let mut request = |_| Ok(());
            let mut work = |_| Ok(());
            let mut creation = crate::connector::read_stack::ConnectorReadSchemaCreation::new(
                storage.clone(),
                &mut request,
                &mut work,
            );
            let read = execution(struct_type(
                DataType::BinaryView,
                DataType::Utf8View,
                nullable,
            ));
            let result = ConnectorTableMetadata::try_new_with_read_projection(
                header,
                format.clone(),
                read.clone(),
                Some(&original),
                &mut creation,
                |_, _, _, _| Ok(false),
            );
            if accepted {
                let actual = result.unwrap();
                assert_eq!(actual.execution_schema(), &read);
                assert_eq!(actual.format_schema(), format.as_ref());
                assert_eq!(
                    actual.planning_facts.column_facts()[0].write_input(),
                    Some(&write)
                );
            } else {
                assert!(result.is_err(), "accepted changed nested requiredness");
            }
        }
    }

    #[test]
    fn catalog_metadata_preserves_each_original_control_cause_before_source_work() {
        use novarocks_scalar_types::{CompileControlError, ValueTypeStorageLifetime};
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let mut request = |_| panic!("validation creates no new holder");
            let mut work = |_| Err(cause.clone());
            let mut creation = crate::connector::read_stack::ConnectorReadSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut request,
                &mut work,
            );
            let result = ConnectorTableMetadata::try_new_typed(
                typed_catalog_header(),
                Arc::new(Schema::new(vec![Field::new(
                    "payload",
                    DataType::Binary,
                    true,
                )])),
                typed_catalog_execution(ValueTypeStorageLifetime::pure()),
                &mut creation,
            );
            assert!(
                matches!(result, Err(novarocks_connector_types::PureConnectorCompileError::Control(actual)) if actual==cause)
            );
        }
    }

    struct MetadataWithoutObjectBinding {
        catalog_name: CatalogName,
    }

    impl ConnectorMetadata for MetadataWithoutObjectBinding {
        fn catalog_name(&self) -> &CatalogName {
            &self.catalog_name
        }

        fn namespace_exists(
            &self,
            _request: ConnectorNamespaceRequest,
        ) -> Result<bool, ConnectorError> {
            Ok(false)
        }

        fn table_exists(&self, _request: ConnectorTableRequest) -> Result<bool, ConnectorError> {
            Ok(false)
        }

        fn list_tables(
            &self,
            _request: ConnectorListTablesRequest,
        ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
            Ok(Vec::new())
        }

        fn load_table(
            &self,
            _request: ConnectorTableRequest,
            _creation: &mut crate::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            Err(ConnectorError::new(
                super::super::ConnectorErrorKind::Unsupported,
                "test metadata does not load tables",
            )
            .into())
        }
    }

    #[test]
    fn table_job_admission_is_unsupported_unless_the_connector_implements_it() {
        let catalog_name = CatalogName::parse("job-admission").expect("instance");
        let metadata = MetadataWithoutObjectBinding {
            catalog_name: catalog_name.clone(),
        };
        assert_eq!(
            metadata
                .read_planning_initial_dependencies()
                .unwrap_err()
                .kind(),
            super::super::ConnectorErrorKind::Unsupported
        );
        {
            let job = ConnectorTableJobKind::Statistics;
            let error = metadata
                .admit_table_job(ConnectorTableJobAdmissionRequest {
                    table: ConnectorTableIdentity {
                        catalog_name: catalog_name.clone(),
                        namespace: Arc::from("db"),
                        table: Arc::from("table"),
                    },
                    job,
                    context: context(),
                })
                .expect_err("default admission must fail closed");
            assert_eq!(error.kind(), super::super::ConnectorErrorKind::Unsupported);
        }
    }

    fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("valid connector request context")
    }

    #[test]
    fn stat2b_table_object_id_is_bounded_comparable_and_redacted() {
        let id = ConnectorTableObjectId::try_new(Bytes::from_static(b"physical-table"))
            .expect("non-empty bounded object ID");
        let same = ConnectorTableObjectId::try_new(Bytes::from_static(b"physical-table"))
            .expect("same object ID");
        assert_eq!(id, same);
        let debug = format!("{id:?}");
        assert!(debug.contains("len"));
        assert!(!debug.contains("physical-table"));

        let empty = ConnectorTableObjectId::try_new(Bytes::new()).expect_err("empty ID rejected");
        assert_eq!(
            empty.kind(),
            super::super::ConnectorErrorKind::InvalidRequest
        );
        let oversized = ConnectorTableObjectId::try_new(Bytes::from(vec![7; 257]))
            .expect_err("object ID above durable limit rejected");
        assert_eq!(
            oversized.kind(),
            super::super::ConnectorErrorKind::ResourceExhausted
        );
    }

    #[test]
    fn stat2b_table_object_id_serde_preserves_raw_bytes_and_rejects_invalid_values() {
        let object_id = ConnectorTableObjectId::try_new(Bytes::from_static(&[0, 0xff, b'a']))
            .expect("bounded object ID");
        let encoded = serde_json::to_string(&object_id).expect("serialize object ID");
        let decoded: ConnectorTableObjectId =
            serde_json::from_str(&encoded).expect("deserialize object ID");
        assert_eq!(decoded, object_id);
        assert_eq!(decoded.as_bytes().as_ref(), &[0, 0xff, b'a']);

        let empty = serde_json::from_str::<ConnectorTableObjectId>("[]")
            .expect_err("empty object ID must fail closed");
        assert!(empty.to_string().contains("must not be empty"));

        let oversized = serde_json::to_string(&vec![7_u8; MAX_CONNECTOR_TABLE_OBJECT_ID_BYTES + 1])
            .expect("serialize oversized bytes");
        assert!(
            serde_json::from_str::<ConnectorTableObjectId>(&oversized).is_err(),
            "oversized object ID must fail closed"
        );
    }

    #[test]
    fn stat2b_optional_object_binding_methods_fail_explicitly() {
        let metadata = MetadataWithoutObjectBinding {
            catalog_name: CatalogName::parse("iceberg").expect("valid catalog name"),
        };
        let table = referenced_table();
        let capture =
            match metadata.capture_table_object_binding(ConnectorTableObjectCaptureRequest {
                table: table.clone(),
                resolution: ConnectorTableResolution::StrictBaseTable,
                selector: ConnectorTableObjectSelector::Current,
                context: context(),
            }) {
                Ok(_) => panic!("default capture must remain explicitly unsupported"),
                Err(error) => error,
            };
        assert_eq!(
            capture.kind(),
            super::super::ConnectorErrorKind::Unsupported
        );

        let rebind = match metadata.rebind_table_object_binding(ConnectorTableObjectRebindRequest {
            table,
            expected_object_id: ConnectorTableObjectId::try_new(Bytes::from_static(b"id"))
                .expect("bounded object ID"),
            resolution: ConnectorTableResolution::StrictBaseTable,
            selector: ConnectorTableObjectSelector::Current,
            context: context(),
        }) {
            Ok(_) => panic!("default rebind must remain explicitly unsupported"),
            Err(error) => error,
        };
        assert_eq!(rebind.kind(), super::super::ConnectorErrorKind::Unsupported);
    }

    fn planning_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("sketch", DataType::Binary, true),
            Field::new("_row_id", DataType::Int64, false),
        ]))
    }

    fn referenced_table() -> ConnectorTableIdentity {
        ConnectorTableIdentity {
            catalog_name: CatalogName::parse("iceberg").expect("valid catalog name"),
            namespace: Arc::from("analytics"),
            table: Arc::from("customers"),
        }
    }

    fn ordinary_fact(field_ordinal: u32) -> ConnectorTableColumnPlanningFact {
        ConnectorTableColumnPlanningFact::new(
            field_ordinal,
            ConnectorTableColumnVisibility::Sql,
            ConnectorTableColumnRole::Ordinary,
        )
    }

    /// Build facts covering `planning_schema` with one write default on the
    /// first column.
    fn facts_with_write_default(
        write_default: ConnectorColumnDefault,
    ) -> Result<ConnectorTablePlanningFacts, ConnectorError> {
        ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ordinary_fact(0).with_write_default(Some(write_default)),
                ordinary_fact(1),
                ordinary_fact(2),
            ],
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
    }

    #[test]
    fn spi5g_write_default_round_trips_every_variant() {
        let variants = vec![
            ConnectorColumnDefault::Boolean(true),
            ConnectorColumnDefault::Int32(-7),
            ConnectorColumnDefault::Int64(1 << 40),
            ConnectorColumnDefault::Float32 {
                bits: f32::NAN.to_bits(),
            },
            ConnectorColumnDefault::Float64 {
                bits: f64::NEG_INFINITY.to_bits(),
            },
            ConnectorColumnDefault::Decimal {
                unscaled: -12_345,
                precision: 10,
                scale: 3,
            },
            ConnectorColumnDefault::String(Arc::from("hello")),
            ConnectorColumnDefault::Binary(Bytes::from_static(b"\x00\xff")),
            ConnectorColumnDefault::Date {
                days_since_epoch: -1,
            },
            ConnectorColumnDefault::TimeMicros {
                micros_since_midnight: 1,
            },
            ConnectorColumnDefault::TimestampMicros {
                micros_since_epoch: 2,
            },
            ConnectorColumnDefault::TimestamptzMicros {
                micros_since_epoch: 3,
            },
            ConnectorColumnDefault::TimestampNanos {
                nanos_since_epoch: 4,
            },
            ConnectorColumnDefault::TimestamptzNanos {
                nanos_since_epoch: 5,
            },
            ConnectorColumnDefault::Uuid([7u8; 16]),
            ConnectorColumnDefault::Fixed {
                size: 3,
                bytes: Bytes::from_static(b"abc"),
            },
            ConnectorColumnDefault::Struct(vec![(
                Arc::from("inner"),
                ConnectorColumnDefault::Int32(1),
            )]),
            ConnectorColumnDefault::Array(vec![ConnectorColumnDefault::Int32(1)]),
            ConnectorColumnDefault::Map(vec![(
                ConnectorColumnDefault::String(Arc::from("k")),
                ConnectorColumnDefault::Int32(1),
            )]),
        ];

        for variant in variants {
            let facts = facts_with_write_default(variant.clone())
                .unwrap_or_else(|error| panic!("variant {variant:?} rejected: {error}"));
            assert_eq!(facts.column_facts()[0].write_default(), Some(&variant));
            assert_eq!(facts.column_facts()[1].write_default(), None);
        }
    }

    #[test]
    fn spi5g_write_default_rejects_top_level_null() {
        let error = facts_with_write_default(ConnectorColumnDefault::Null)
            .expect_err("top-level NULL default is rejected");
        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5g_write_default_rejects_fixed_size_mismatch() {
        let error = facts_with_write_default(ConnectorColumnDefault::Fixed {
            size: 4,
            bytes: Bytes::from_static(b"abc"),
        })
        .expect_err("FIXED size must match its byte length");
        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5g_write_default_rejects_invalid_decimal() {
        let error = facts_with_write_default(ConnectorColumnDefault::Decimal {
            unscaled: 1,
            precision: 2,
            scale: 5,
        })
        .expect_err("decimal scale cannot exceed its precision");
        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5g_write_default_rejects_null_and_duplicate_map_keys() {
        let null_key = facts_with_write_default(ConnectorColumnDefault::Map(vec![(
            ConnectorColumnDefault::Null,
            ConnectorColumnDefault::Int32(1),
        )]))
        .expect_err("map key cannot be NULL");
        assert_eq!(
            null_key.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let duplicate_key = facts_with_write_default(ConnectorColumnDefault::Map(vec![
            (
                ConnectorColumnDefault::Int32(1),
                ConnectorColumnDefault::Int32(1),
            ),
            (
                ConnectorColumnDefault::Int32(1),
                ConnectorColumnDefault::Int32(2),
            ),
        ]))
        .expect_err("duplicate map keys are rejected");
        assert_eq!(
            duplicate_key.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn spi5g_write_default_rejects_excessive_depth() {
        let mut nested = ConnectorColumnDefault::Int32(1);
        for _ in 0..novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH {
            nested = ConnectorColumnDefault::Array(vec![nested]);
        }
        let error =
            facts_with_write_default(nested).expect_err("value depth beyond the limit is rejected");
        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn wide_write_default_preserves_order() {
        let wide =
            ConnectorColumnDefault::Array((0..=16384).map(ConnectorColumnDefault::Int32).collect());
        let facts = facts_with_write_default(wide.clone()).unwrap();
        assert_eq!(facts.column_facts()[0].write_default(), Some(&wide));
    }

    #[test]
    fn spi5g_empty_facts_carry_no_write_default() {
        let facts = ConnectorTablePlanningFacts::empty();
        assert!(facts.column_facts().is_empty());
    }

    #[test]
    fn spi5ef_table_planning_facts_canonicalize_constraints() {
        let facts = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ConnectorTableColumnPlanningFact::new(
                    0,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    1,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    2,
                    ConnectorTableColumnVisibility::Hidden,
                    ConnectorTableColumnRole::RowLineageSystem,
                ),
            ],
            vec![
                ConnectorTableUniqueConstraint::new(vec![1, 0]),
                ConnectorTableUniqueConstraint::new(vec![2]),
            ],
            vec![ConnectorTableForeignKeyConstraint::new(
                vec![1, 0],
                referenced_table(),
                vec![Arc::from("CUSTOMER_SKETCH"), Arc::from("CUSTOMER_ID")],
            )],
            Vec::new(),
        )
        .expect("valid facts");

        assert_eq!(facts.unique_constraints()[0].column_ordinals(), &[0, 1]);
        let foreign_key = &facts.foreign_key_constraints()[0];
        assert_eq!(foreign_key.local_column_ordinals(), &[0, 1]);
        assert_eq!(
            foreign_key.referenced_column_names(),
            &[
                Arc::<str>::from("customer_id"),
                Arc::<str>::from("customer_sketch")
            ]
        );
    }

    #[test]
    fn spi5ef_table_planning_facts_reject_misaligned_or_duplicate_ordinals() {
        let error = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ConnectorTableColumnPlanningFact::new(
                    0,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    0,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    2,
                    ConnectorTableColumnVisibility::Hidden,
                    ConnectorTableColumnRole::RowLineageSystem,
                ),
            ],
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .expect_err("duplicate ordinal must be rejected");

        assert_eq!(error.kind(), super::super::ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5h_partition_source_columns_are_canonicalized() {
        let facts = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![2, 0],
        )
        .expect("partition source ordinals must be accepted");

        assert_eq!(facts.partition_source_column_ordinals(), Some(&[0, 2][..]));
    }

    #[test]
    fn snapshot_source_preserves_column_facts_without_claiming_current_partition_membership() {
        let current = facts_with_write_default(ConnectorColumnDefault::Int64(7)).unwrap();
        let snapshot = ConnectorTablePlanningFacts::try_new_snapshot_source(
            &planning_schema(),
            current.column_facts().to_vec(),
            current.unique_constraints().to_vec(),
            current.foreign_key_constraints().to_vec(),
        )
        .unwrap();
        assert_eq!(snapshot.column_facts(), current.column_facts());
        assert_eq!(snapshot.unique_constraints(), current.unique_constraints());
        assert_eq!(
            snapshot.foreign_key_constraints(),
            current.foreign_key_constraints()
        );
        assert_eq!(
            snapshot.column_facts()[0].write_default(),
            Some(&ConnectorColumnDefault::Int64(7))
        );
        assert_eq!(current.partition_source_column_ordinals(), Some(&[][..]));
        assert_eq!(snapshot.partition_source_column_ordinals(), None);
    }

    #[test]
    fn snapshot_source_validates_and_preserves_defaults() {
        let facts = |value| {
            ConnectorTablePlanningFacts::try_new_snapshot_source(
                &planning_schema(),
                vec![
                    ordinary_fact(0).with_write_default(Some(value)),
                    ordinary_fact(1),
                    ordinary_fact(2),
                ],
                Vec::new(),
                Vec::new(),
            )
        };
        assert_eq!(
            facts(ConnectorColumnDefault::Null).unwrap_err().kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
        let value = ConnectorColumnDefault::String(Arc::from("x".repeat(4096)));
        assert_eq!(
            facts(value.clone()).unwrap().column_facts()[0].write_default(),
            Some(&value)
        );
    }

    #[test]
    fn spi5h_partition_source_columns_reject_duplicate_and_unknown_ordinals() {
        let duplicate = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![1, 1],
        )
        .expect_err("duplicate partition source ordinal must be rejected");
        assert_eq!(
            duplicate.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let unknown = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![3],
        )
        .expect_err("out-of-range partition source ordinal must be rejected");
        assert_eq!(
            unknown.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let over_limit = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            (0..=MAX_CONNECTOR_TABLE_PLANNING_FACT_PARTITION_SOURCE_COLUMNS as u32).collect(),
        )
        .expect_err("partition source ordinal count must be bounded");
        assert_eq!(
            over_limit.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
    }

    fn test_write_input() -> super::super::ConnectorWriteFieldRequest {
        let source = planning_schema();
        let field = source
            .field(1)
            .clone()
            .with_data_type(DataType::LargeBinary);
        let value = novarocks_scalar_types::FunctionValueType::new(
            DataType::LargeBinary,
            field.is_nullable(),
        );
        super::super::ConnectorWriteFieldRequest::try_new_typed(field, value).unwrap()
    }

    #[test]
    fn spi5h_complete_write_input_round_trips() {
        let facts = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ordinary_fact(0),
                ordinary_fact(1).with_write_input(Some(test_write_input())),
                ordinary_fact(2),
            ],
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .expect("write-target type override must be accepted");

        assert_eq!(facts.column_facts()[0].write_input(), None);
        assert_eq!(
            facts.column_facts()[1].write_input(),
            Some(&test_write_input())
        );
    }

    #[test]
    fn spi5ef_table_planning_facts_reject_unknown_constraint_columns() {
        let unknown_column = ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            Vec::new(),
            vec![ConnectorTableUniqueConstraint::new(vec![3])],
            Vec::new(),
            Vec::new(),
        )
        .expect_err("unique constraint must reference a schema field");
        assert_eq!(
            unknown_column.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn spi5ef_table_planning_facts_default_to_empty() {
        assert!(
            ConnectorTablePlanningFacts::empty()
                .column_facts()
                .is_empty()
        );
        assert!(
            ConnectorTablePlanningFacts::default()
                .foreign_key_constraints()
                .is_empty()
        );
    }

    fn definition_planning_facts() -> ConnectorTablePlanningFacts {
        ConnectorTablePlanningFacts::try_new(
            &planning_schema(),
            vec![
                ConnectorTableColumnPlanningFact::new(
                    0,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    1,
                    ConnectorTableColumnVisibility::Sql,
                    ConnectorTableColumnRole::Ordinary,
                ),
                ConnectorTableColumnPlanningFact::new(
                    2,
                    ConnectorTableColumnVisibility::Hidden,
                    ConnectorTableColumnRole::RowLineageSystem,
                ),
            ],
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .expect("planning facts")
    }

    #[test]
    fn spi5ef_table_definition_facts_align_to_sql_visible_ordinals() {
        let facts = ConnectorTableDefinitionFacts::try_new(
            &planning_schema(),
            &definition_planning_facts(),
            vec![
                ConnectorTableDefinitionColumn::new(
                    0,
                    ConnectorTableDefinitionType::BigInt,
                    false,
                    Some(Arc::from("identifier")),
                ),
                ConnectorTableDefinitionColumn::new(
                    1,
                    ConnectorTableDefinitionType::Struct(vec![
                        ConnectorTableDefinitionStructField::new(
                            "payload",
                            ConnectorTableDefinitionType::Array(Box::new(
                                ConnectorTableDefinitionType::Binary {
                                    fixed_length: Some(16),
                                },
                            )),
                        ),
                    ]),
                    true,
                    None,
                ),
            ],
            Some(Arc::from("table comment")),
        )
        .expect("valid definition facts");

        assert_eq!(facts.columns()[0].field_ordinal(), 0);
        assert_eq!(facts.columns()[0].comment(), Some("identifier"));
        assert_eq!(facts.table_comment(), Some("table comment"));
        assert!(!facts.is_empty());
    }

    #[test]
    fn spi5ef_table_definition_facts_reject_misaligned_or_invalid_types() {
        let misaligned = ConnectorTableDefinitionFacts::try_new(
            &planning_schema(),
            &definition_planning_facts(),
            vec![
                ConnectorTableDefinitionColumn::new(
                    0,
                    ConnectorTableDefinitionType::Int,
                    false,
                    None,
                ),
                ConnectorTableDefinitionColumn::new(
                    2,
                    ConnectorTableDefinitionType::Binary { fixed_length: None },
                    false,
                    None,
                ),
            ],
            None,
        )
        .expect_err("hidden or misaligned ordinal must fail");
        assert_eq!(
            misaligned.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let invalid_decimal = ConnectorTableDefinitionFacts::try_new(
            &Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)])),
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::Decimal {
                    precision: 4,
                    scale: 5,
                },
                true,
                None,
            )],
            None,
        )
        .expect_err("invalid decimal must fail");
        assert_eq!(
            invalid_decimal.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn spi5ef_table_definition_facts_enforce_depth_and_preserve_comments() {
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
        let mut nested = ConnectorTableDefinitionType::String;
        for _ in 0..novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH {
            nested = ConnectorTableDefinitionType::Array(Box::new(nested));
        }
        let depth = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(0, nested, true, None)],
            None,
        )
        .expect_err("excessive type depth must fail");
        assert_eq!(depth.kind(), super::super::ConnectorErrorKind::CorruptData);

        let text: Arc<str> = "metadata".repeat(9 << 20).into();
        let facts = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::String,
                true,
                Some(text.clone()),
            )],
            Some("table".into()),
        )
        .unwrap();
        assert_eq!(facts.columns()[0].comment(), Some(text.as_ref()));
        assert_eq!(facts.table_comment(), Some("table"));
    }

    #[test]
    fn spi5ef_table_definition_facts_reject_missing_nullable_and_struct_contracts() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("first", DataType::Utf8, false),
            Field::new("second", DataType::Utf8, true),
        ]));
        let missing = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::String,
                false,
                None,
            )],
            None,
        )
        .expect_err("missing ordinal must fail");
        assert_eq!(
            missing.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let nullable = ConnectorTableDefinitionFacts::try_new(
            &Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Utf8,
                false,
            )])),
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::String,
                true,
                None,
            )],
            None,
        )
        .expect_err("nullability mismatch must fail");
        assert_eq!(
            nullable.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );

        let duplicate_struct = ConnectorTableDefinitionFacts::try_new(
            &Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)])),
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::Struct(vec![
                    ConnectorTableDefinitionStructField::new(
                        "Child",
                        ConnectorTableDefinitionType::String,
                    ),
                    ConnectorTableDefinitionStructField::new(
                        "child",
                        ConnectorTableDefinitionType::Int,
                    ),
                ]),
                true,
                None,
            )],
            None,
        )
        .expect_err("case-insensitive duplicate struct fields must fail");
        assert_eq!(
            duplicate_struct.kind(),
            super::super::ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn spi5ef_table_definition_facts_enforce_fixed_and_node_limits() {
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
        let fixed = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::Binary {
                    fixed_length: Some(0),
                },
                true,
                None,
            )],
            None,
        )
        .expect_err("zero fixed-binary length must fail");
        assert_eq!(fixed.kind(), super::super::ConnectorErrorKind::CorruptData);

        let fields = (0..=16384)
            .map(|ordinal| {
                ConnectorTableDefinitionStructField::new(
                    format!("field_{ordinal}"),
                    ConnectorTableDefinitionType::String,
                )
            })
            .collect();
        let wide = ConnectorTableDefinitionFacts::try_new(
            &schema,
            &ConnectorTablePlanningFacts::empty(),
            vec![ConnectorTableDefinitionColumn::new(
                0,
                ConnectorTableDefinitionType::Struct(fields),
                true,
                None,
            )],
            None,
        )
        .expect("valid wide definition");
        assert_eq!(wide.columns().len(), 1);
    }
}
