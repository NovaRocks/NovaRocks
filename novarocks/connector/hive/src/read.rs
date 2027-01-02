// SPDX-License-Identifier: Apache-2.0

//! Freeze the original observation and keep partition selection on the coordinator.
pub(crate) mod codec;
mod metadata;
mod nested;
pub(crate) mod pages;
mod partition;
mod predicate;
mod scalar;
mod splits;
pub(crate) mod statistics;
pub(crate) use splits::DirectoryCache;
pub(crate) mod temporal;
#[cfg(test)]
mod tests;
use crate::cache::Metastore;
use crate::{
    columns::{HiveType, Scalar, invalid as bad_metadata},
    discovery::Binding,
    hidden::Hidden,
    metadata_table::MetadataTable,
    role::Catalog,
};
use arrow_schema::{DataType, Field, Schema};
use futures::future::BoxFuture;
use novarocks_connector_api::connector::{
    ConnectorAttemptContext, ConnectorMetadataMaintenanceIoGeometry, ConnectorPlanningContext,
    ConnectorRequestContext,
    read_stack::{adapter::*, *},
};
use novarocks_connector_types::{
    ConnectorError as Error, ConnectorErrorKind as Kind, ConnectorPinnedFileSet,
    ConnectorReadArtifactCoverage, ConnectorReadBinding, ConnectorReadChangeWindow,
    ConnectorReadDistribution, ConnectorReadExecutionSchema, ConnectorReadInputVersion,
    ConnectorReadProperties, ConnectorReadRelationVersion, ConnectorReadStaticFacts,
    ConnectorSourceSchemaFacts, ConnectorSourceSchemaShape, Constraint, PureConnectorCompileError,
};
use novarocks_hive_metastore::Storage;
use novarocks_storage_deployment::RoleStorage;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, sync::Arc};

type Id = [u8; 16];
fn invalid() -> Error {
    Error::new(Kind::InvalidRequest, "Invalid Hive read binding")
}
fn unsupported() -> Error {
    Error::new(
        Kind::Unsupported,
        "Hive requires a current table observation",
    )
}

pub(crate) struct Runtime {
    pub(crate) binding: ConnectorReadBinding,
    pub(crate) catalog: Option<Arc<Catalog>>,
    pub(crate) listing: Option<Arc<Listing>>,
    pub(crate) request: Option<ConnectorRequestContext>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Key(Id, Option<usize>);
impl ColumnHandle for Key {}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
enum PhysicalType {
    File(HiveType),
    Partition(partition::KeyType),
    Property,
    Hidden(Hidden),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FieldRead {
    /// Ordinals relative to this root. An empty set requests the complete value.
    paths: Vec<Vec<usize>>,
    name: String,
    ordinal: usize,
    ty: PhysicalType,
}

/// Never retain the planner's evaluator or its request resources.
#[derive(Clone)]
struct PathFilter {
    summary: novarocks_connector_types::TupleDomain<String>,
    predicate: Option<Arc<novarocks_connector_types::SplitPredicate>>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Table {
    id: Id,
    #[serde(skip)]
    statistics: Option<Arc<statistics::Bound>>,
    metadata_kind: Option<MetadataTable>,
    #[serde(skip)]
    metadata: Option<Arc<metadata::Prepared>>,
    #[serde(skip)]
    path_filter: Option<PathFilter>,
    file_domains: predicate::FileDomains,
    directory: Option<Directory>,
    recursive: bool,
    by_name: bool,
    // Planning observations stay on the coordinator. Workers receive only
    // the selected location and the values of their own requested keys.
    #[serde(skip)]
    source: Option<SchemaTableName>,
    #[serde(skip)]
    partitions: Option<Arc<partition::Prepared>>,
    #[serde(skip)]
    splittable: bool,
    #[serde(skip)]
    blocked: bool,
    columns: Vec<FieldRead>,
    row_count: String,
}
impl std::fmt::Debug for Table {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HiveRead")
            .field("id", &self.id)
            .field("width", &self.columns.len())
            .finish()
    }
}

fn unavailable(reason: &'static str) -> Error {
    Error::new(Kind::Unsupported, reason).with_public_failure_detail()
}
fn check_layout(sd: &Storage) -> Result<(), Error> {
    if sd.bucket_count.is_some_and(|n| n > 0)
        || sd.bucket_columns.as_ref().is_some_and(|v| !v.is_empty())
        || sd.stored_as_subdirectories == Some(true)
    {
        return Err(unavailable(
            "Bucketed and skewed Hive layouts are not supported",
        ));
    }
    Ok(())
}
#[derive(Clone, Serialize, Deserialize)]
enum Directory {
    Data(String),
    Symlink(String),
}
impl Directory {
    fn location(&self) -> &str {
        match self {
            Self::Data(path) | Self::Symlink(path) => path,
        }
    }
}

fn parquet_directory(sd: &Storage) -> Result<Directory, Error> {
    const PARQUET: &str = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe";
    let directory = sd
        .location
        .as_ref()
        .filter(|p| !p.is_empty())
        .ok_or_else(|| bad_metadata("Missing Hive table location"))?;
    let serde = sd.serde.as_ref().and_then(|s| s.library.as_deref());
    match (sd.input_format.as_deref(), serde) {
        (Some("org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat"), Some(PARQUET)) => {
            Ok(Directory::Symlink(directory.clone()))
        }
        (
            Some(
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
                | "parquet.hive.DeprecatedParquetInputFormat"
                | "parquet.hive.MapredParquetInputFormat",
            ),
            Some(PARQUET | "parquet.hive.serde.ParquetHiveSerDe"),
        ) => Ok(Directory::Data(directory.clone())),
        _ => Err(unavailable("Expected a Hive Parquet storage format")),
    }
}
impl Table {
    async fn prepare(
        source: &Binding,
        catalog: &Catalog,
        request: Option<&ConnectorRequestContext>,
        filter: Option<&novarocks_connector_types::PartitionFilter>,
    ) -> Result<Self, Error> {
        let original = &source.original;
        let source_name = SchemaTableName::try_new(&original.database, &original.name)?;
        if let Some(kind) = source.metadata_table {
            let (columns, prepared) =
                metadata::prepare(kind, source, catalog, request.ok_or_else(invalid)?, filter)
                    .await?;
            return Ok(Self {
                id: uuid::Uuid::now_v7().into_bytes(),
                source: Some(source_name),
                statistics: None,
                metadata_kind: Some(kind),
                metadata: Some(Arc::new(prepared)),
                file_domains: Default::default(),
                path_filter: None,
                directory: None,
                partitions: None,
                recursive: false,
                by_name: source.by_name,
                blocked: false,
                splittable: false,
                columns,
                row_count: source.row_count.to_string(),
            });
        }
        let sd = original
            .storage
            .as_ref()
            .ok_or_else(|| bad_metadata("Missing Hive table storage descriptor"))?;
        check_layout(sd)?;
        let width = sd
            .columns
            .as_ref()
            .ok_or_else(|| bad_metadata("Missing Hive storage columns"))?
            .len();
        let mut columns = source
            .columns
            .iter()
            .filter(|c| c.ordinal < width)
            .map(|c| FieldRead {
                paths: Vec::new(),
                name: c.name.clone(),
                ordinal: c.ordinal,
                ty: PhysicalType::File(c.ty.clone()),
            })
            .collect::<Vec<_>>();
        let keys = original.partition_keys.as_deref().unwrap_or_default();
        let projection =
            partition::projection_settings(original, sd, catalog.partitions.projection)?;
        let (directory, partitions) = if keys.is_empty() {
            (Some(parquet_directory(sd)?), None)
        } else {
            let plan = partition::Plan::bind(original, width, keys)?;
            columns.extend_from_slice(&plan.keys);
            let selection = plan
                .prepare(
                    &catalog.client,
                    request.ok_or_else(invalid)?,
                    catalog.partitions,
                    projection,
                    filter.ok_or_else(invalid)?,
                )
                .await?;
            (None, Some(Arc::new(selection)))
        };
        columns.extend(
            source
                .hidden()
                .iter()
                .enumerate()
                .map(|(index, &hidden)| FieldRead {
                    paths: Vec::new(),
                    name: hidden.name().to_owned(),
                    ordinal: width + keys.len() + index,
                    ty: PhysicalType::Hidden(hidden),
                }),
        );
        Ok(Table {
            id: uuid::Uuid::now_v7().into_bytes(),
            source: Some(source_name),
            statistics: Some(source.statistics.clone()),
            metadata_kind: None,
            metadata: None,
            file_domains: Default::default(),
            path_filter: filter.map(|filter| PathFilter {
                summary: filter.summary.clone(),
                predicate: filter.split_predicate.clone(),
            }),
            directory,
            recursive: catalog.recursive,
            by_name: source.by_name,
            splittable: keys.is_empty() && splits::can_split(original.parameters.as_ref(), sd)?,

            partitions,
            blocked: partition::blocked(original.parameters.as_ref()),
            columns,
            row_count: source.row_count.to_string(),
        })
    }
    fn project(&self, keys: &[Assignment<Key>], prune: bool) -> Result<Self, Error> {
        let mut out = self.clone();
        out.columns.clear();
        out.file_domains = Default::default();
        if keys.len() == 1 && keys[0].column() == &Key(self.id, None) {
            return Ok(out);
        }
        if keys.is_empty() {
            return Err(invalid());
        }
        let by_ordinal = self
            .columns
            .iter()
            .map(|c| (c.ordinal, c))
            .collect::<std::collections::BTreeMap<_, _>>();
        for k in keys {
            let Key(id, Some(ordinal)) = k.column() else {
                return Err(invalid());
            };
            if id != &self.id {
                return Err(invalid());
            }
            let mut column = (*by_ordinal.get(ordinal).ok_or_else(invalid)?).clone();
            column.paths = if prune {
                k.row_paths().to_vec()
            } else {
                Vec::new()
            };
            out.columns.push(column);
        }
        if let Some(filter) = &self.path_filter {
            out.file_domains = predicate::FileDomains::project(&out.columns, &filter.summary);
        }
        Ok(out)
    }
    fn keys(&self) -> Vec<Key> {
        if self.columns.is_empty() {
            vec![Key(self.id, None)]
        } else {
            self.columns
                .iter()
                .map(|c| Key(self.id, Some(c.ordinal)))
                .collect()
        }
    }
    fn facts(&self) -> Result<ConnectorReadStaticFacts<Key>, Error> {
        let digest = Sha256::digest(serde_json::to_vec(self).map_err(|_| invalid())?).into();
        ConnectorReadStaticFacts::try_new(
            ConnectorReadInputVersion::try_new(self.id.to_vec())?,
            digest,
            ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, vec![])?,
            ConnectorReadArtifactCoverage::NoArtifactInputs,
            Vec::new(),
        )
    }
    fn schema(
        &self,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorReadPublicSchema, PureConnectorCompileError<Error>> {
        let mut fields = creation.reserve(self.columns.len().max(1))?;
        let mut types = creation.reserve(self.columns.len().max(1))?;
        if self.columns.is_empty() {
            fields.push(creation.arc(Field::new(&self.row_count, DataType::Int32, false))?);
            types.push(novarocks_scalar_types::FunctionValueType::new(
                DataType::Int32,
                false,
            ));
        }

        for c in &self.columns {
            creation.work(1)?;
            let (ty, binding) = match &c.ty {
                PhysicalType::File(ty) => ty.typed(creation)?,
                PhysicalType::Property => HiveType::Scalar(Scalar::String).typed(creation)?,
                PhysicalType::Hidden(hidden) => hidden.typed(creation)?,
                PhysicalType::Partition(ty) => HiveType::Scalar(*ty).typed(creation)?,
            };
            fields.push(creation.arc(Field::new(&c.name, ty, true))?);
            types.push(binding);
        }
        let schema = creation.arc(Schema::new(fields))?;
        let execution = ConnectorReadExecutionSchema::try_new(
            schema.clone(),
            types.into_boxed_slice(),
            creation.storage(),
        )?;
        let shape = ConnectorSourceSchemaShape::try_new(schema, creation.storage())?;
        let source = ConnectorSourceSchemaFacts::try_new(
            shape,
            Default::default(),
            Box::default(),
            creation.storage(),
        )?;
        let storage = creation.storage();
        let (request, work) = creation.observers();
        ConnectorReadPublicSchema::try_new_typed_observed(
            &execution,
            &source,
            storage,
            |layout| request(layout).map_err(PureConnectorCompileError::Control),
            |units| work(units).map_err(PureConnectorCompileError::Control),
        )
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileSplit {
    #[serde(with = "splits::weight")]
    weight: SplitWeight,
    modified_ms: i64,
    partition: Option<partition::Selected>,
    id: Id,
    path: String,
    size: u64,
    start: u64,
    length: u64,
}
impl std::fmt::Debug for FileSplit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HiveSplit")
            .field("start", &self.start)
            .field("length", &self.length)
            .finish()
    }
}
impl ConnectorSplit for FileSplit {
    fn split_weight(&self) -> SplitWeight {
        self.weight
    }
    fn retained_size_in_bytes(&self) -> u64 {
        (size_of::<Self>()
            + self.path.len()
            + self
                .partition
                .as_ref()
                .map_or(0, partition::Selected::heap_bytes)) as u64
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum Split {
    File(Box<FileSplit>),
    Metadata(metadata::Batch),
}

impl std::fmt::Debug for Split {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File(file) => file.fmt(f),
            Self::Metadata(_) => f.write_str("HiveMetadataSplit"),
        }
    }
}

impl ConnectorSplit for Split {
    fn split_weight(&self) -> SplitWeight {
        match self {
            Self::File(f) => f.split_weight(),
            Self::Metadata(_) => SplitWeight::STANDARD,
        }
    }

    fn retained_size_in_bytes(&self) -> u64 {
        size_of::<Self>() as u64
            + match self {
                Self::File(f) => f.retained_size_in_bytes(),
                Self::Metadata(b) => b.heap_bytes() as u64,
            }
    }
}

impl TypedConnectorReadRuntime for Runtime {
    type Table = Table;
    type Transaction = ();
    type Column = Key;
    type Execution = pages::ParquetExecution;
    fn freeze_read_execution(
        &self,
        session: &ConnectorSession,
        _: &Table,
    ) -> Result<Option<Self::Execution>, Error> {
        let catalog = self.catalog.as_ref().ok_or_else(invalid)?;
        catalog.parquet.freeze(session).map(Some)
    }
    type Split = Split;
    fn binding(&self) -> &ConnectorReadBinding {
        &self.binding
    }
    fn transaction(&self) {}
}
impl TypedConnectorReadMetadata for Runtime {
    type PreparedSourceRead = UnsupportedPreparedSourceRead;
    type PreparedRelation = Table;
    fn prepare_relation<'a>(
        &'a self,
        _session: &'a ConnectorSession,
        r: &'a ConnectorReadRelationPreparationRequest,
    ) -> BoxFuture<'a, Result<Option<Table>, Error>> {
        Box::pin(async move {
            use ConnectorReadRelationPreparationKind as K;
            let catalog = self.catalog.as_ref().ok_or_else(invalid)?;

            if !matches!(
                r.kind(),
                K::Table {
                    version: ConnectorReadRelationVersion::Current,
                    reference: None
                }
            ) {
                return Err(unsupported());
            }
            let original = r.original_table().ok_or_else(invalid)?;
            original.source.validate_owner(&catalog.key)?;
            let source = original
                .source
                .value::<Binding>(catalog.key.catalog_name.as_str())?;
            if original.table.owner() != &catalog.key.catalog_name
                || source.identity.namespace.as_ref() != r.name().schema_name()
                || source.identity.table.as_ref() != r.name().table_name()
            {
                return Err(invalid());
            }
            Ok(Some(
                Table::prepare(source, catalog, self.request.as_ref(), r.partition_filter())
                    .await?,
            ))
        })
    }
    fn create_prepared_relation(
        &self,
        t: Table,
    ) -> Result<Option<TypedConnectorReadOpenedRelation<Table>>, Error> {
        Ok(Some(TypedConnectorReadOpenedRelation::new(t, None)))
    }
    fn get_table_handle(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
        _: ConnectorReadRelationVersion,
        _: Option<&str>,
    ) -> Result<Option<Table>, Error> {
        Err(unsupported())
    }
    fn get_pinned_file_set_handle(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
        _: &ConnectorPinnedFileSet,
    ) -> Result<Option<Table>, Error> {
        Err(unsupported())
    }
    fn selection_statistics<'a>(
        &'a self,
        session: &'a ConnectorSession,
        table: &'a Table,
        columns: &'a [&'a Key],
        request: &'a ConnectorRequestContext,
    ) -> BoxFuture<'a, Result<novarocks_connector_types::SelectionStatistics, Error>> {
        Box::pin(async move {
            statistics::resolve(
                self.catalog.as_deref().ok_or_else(invalid)?,
                session,
                table,
                columns,
                request,
            )
            .await
        })
    }

    fn discrete_predicates(
        &self,
        table: &Table,
        columns: &[&Key],
        request: &ConnectorRequestContext,
    ) -> Result<Option<novarocks_connector_types::relation::DiscretePredicates>, Error> {
        let Some(prepared) = &table.partitions else {
            return Ok(None);
        };
        let stop = novarocks_fs::FileCancellation::from_connector_request(request);
        prepared.discrete(table.id, columns, &stop)
    }

    fn validate_partition_filter(&self, table: &Table, columns: &[&Key]) -> Result<(), Error> {
        if let Some(prepared) = &table.partitions {
            prepared.validate(table.id, columns)?;
        }
        Ok(())
    }
    fn get_column_bindings(
        &self,
        _: &ConnectorSession,
        t: &Table,
    ) -> Result<Vec<TypedConnectorReadColumnBinding<Key>>, Error> {
        let mut cols: Vec<_> = t
            .columns
            .iter()
            .map(|c| {
                TypedConnectorReadColumnBinding::new(
                    &c.name,
                    Key(t.id, Some(c.ordinal)),
                    matches!(c.ty, PhysicalType::Hidden(_)),
                )
            })
            .collect();
        cols.push(TypedConnectorReadColumnBinding::new(
            &t.row_count,
            Key(t.id, None),
            true,
        ));
        Ok(cols)
    }
    fn final_static_facts(
        &self,
        _: &ConnectorSession,
        t: &Table,
    ) -> Result<ConnectorReadStaticFacts<Key>, Error> {
        t.facts()
    }
    fn read_public_schema(
        &self,
        _: &ConnectorSession,
        t: &Table,
        keys: &[&Key],
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorReadPublicSchema, PureConnectorCompileError<Error>> {
        if t.keys().iter().ne(keys.iter().copied()) {
            return Err(invalid().into());
        }
        t.schema(creation)
    }
    fn apply_filter(
        &self,
        _: &ConnectorSession,
        table: &Table,
        filter: &Constraint<Key>,
    ) -> TypedConnectorReadFilterResult<Table, Key> {
        if filter.expression().is_constant_true()
            && table
                .partitions
                .as_ref()
                .is_some_and(|p| p.enforced(table.id, filter))
        {
            return Ok(Some(TypedConnectorReadFilterApplication::new(
                table.clone(),
                Constraint::of_summary(novarocks_connector_types::TupleDomain::all()),
                None,
            )));
        }
        Ok(None)
    }
    fn apply_limit(
        &self,
        _: &ConnectorSession,
        _: &Table,
        _: u64,
    ) -> Result<Option<TypedConnectorReadLimitApplication<Table>>, Error> {
        Ok(None)
    }
    fn apply_projection(
        &self,
        session: &ConnectorSession,
        t: &Table,
        keys: &[Assignment<Key>],
    ) -> Result<Option<Table>, Error> {
        let prune = match session.property(crate::properties::SESSION_ROW_PROJECTION) {
            Some(novarocks_connector_types::ConnectorValue::Boolean(v)) => *v,
            None => self.catalog.as_ref().ok_or_else(invalid)?.row_projection,
            _ => return Err(invalid()),
        };
        Ok(Some(t.project(keys, prune)?))
    }
    fn get_system_table_plan(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
    ) -> Result<Option<TypedConnectorReadSystemTablePlan<Table>>, Error> {
        Ok(None)
    }
    fn get_change_window_plan(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
        _: ConnectorReadChangeWindow,
    ) -> Result<Option<Table>, Error> {
        Err(unsupported())
    }
}

pub(crate) struct Listing {
    pub(crate) file_cache: Arc<DirectoryCache>,
    pub(crate) loaders: crate::properties::LoaderSettings,
    pub(crate) slots: tokio::sync::Semaphore,
    pub(crate) settings: crate::properties::FileSettings,
    pub(crate) client: Arc<Metastore>,
    pub(crate) storage: Arc<RoleStorage>,
    pub(crate) runtime: tokio::runtime::Handle,
}

#[derive(Clone)]
pub(crate) struct Planning(
    pub(crate) Arc<ReadRuntimeAdapter<Runtime>>,
    pub(crate) Arc<Listing>,
    pub(crate) Arc<Catalog>,
);
impl ConnectorReadAttemptAccessSealer for Planning {
    fn seal(
        &self,
        frozen: &ConnectorReadTableHandle,
        mint: ConnectorReadAttemptAccessMint,
    ) -> Result<ConnectorReadAttemptAccessSource, Error> {
        self.0.table(frozen)?;
        Ok(mint.seal(Arc::new(self.clone())))
    }
}
impl ConnectorReadAttemptAccessReacquirer for Planning {
    fn for_attempt<'a>(
        &'a self,
        attempt: &'a ConnectorAttemptContext,
    ) -> BoxFuture<'a, Result<ConnectorReadAttemptRuntime, Error>> {
        Box::pin(async move {
            let runtime = Runtime {
                binding: self.0.binding().clone(),
                catalog: None,
                listing: Some(self.1.clone()),
                request: Some(attempt.request().clone()),
            };
            Ok(ConnectorReadAttemptRuntime::new(Arc::new(
                ReadRuntimeAdapter::new(Arc::new(runtime)),
            )))
        })
    }
}
impl ConnectorReadRequestControlFactory for Planning {
    fn for_planning(
        &self,
        context: &ConnectorPlanningContext,
    ) -> Result<ConnectorReadRequestControl, Error> {
        let planning = Arc::new(ReadRuntimeAdapter::new(Arc::new(Runtime {
            binding: self.0.binding().clone(),
            catalog: Some(self.2.clone()),
            listing: None,
            request: Some(context.request().clone()),
        })));
        Ok(
            ConnectorReadRequestControl::connector_reacquire_attempt_access(
                planning.clone(),
                planning,
                Arc::new(self.clone()),
            ),
        )
    }
    // Candidate names use planning admission. Details and files are opened
    // separately by the attempt, with its own operation control.
    fn visit_planning_dependencies(
        &self,
        visit: &mut dyn FnMut(&novarocks_resource_api::SharedDependency) -> Result<(), Error>,
    ) -> Result<(), Error> {
        for endpoint in self.2.client.origins() {
            visit(&novarocks_resource_api::SharedDependency::Thrift(
                endpoint.clone(),
            ))?;
        }
        Ok(())
    }
    fn planning_io_geometry(&self) -> Result<ConnectorMetadataMaintenanceIoGeometry, Error> {
        read_io_geometry()
    }
}
pub fn read_io_geometry() -> Result<ConnectorMetadataMaintenanceIoGeometry, Error> {
    let bytes = std::num::NonZeroU64::new(size_of::<Table>() as u64).ok_or_else(invalid)?;
    Ok(ConnectorMetadataMaintenanceIoGeometry::new(
        std::num::NonZeroUsize::MIN,
        bytes,
        bytes,
    ))
}
