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

//! The connector-private Iceberg catalog owner.
//!
//! Design: ADR-0118 (docs/adr/ADR-0118-iceberg-provider-private-catalog-owner.md)
//!
//! [`NovaRocksCatalog`] is the only place Iceberg catalog semantics are
//! decided. Everything above it — metadata, DDL, CTAS, write, maintenance,
//! cleanup — asks this trait and never inspects a catalog kind, an optional
//! concrete client, or a capability slot.
//!
//! # Why the methods take owned requests
//!
//! The neutral SPI is synchronous, so every catalog call is polled through
//! `IcebergCatalogRuntime::block_on`, which spawns a bridge thread and
//! therefore requires `Future + Send + 'static`. Call sites satisfy that by
//! moving an `Arc<dyn NovaRocksCatalog>` and an owned request into an
//! `async move` block:
//!
//! ```ignore
//! let catalog = Arc::clone(context.novarocks_catalog());
//! runtime.block_on(async move { catalog.load_table(request).await })
//! ```
//!
//! The block owns everything it touches, so it is `'static` even though the
//! trait methods borrow `&self`. Requests must not borrow for the same reason.
//!
//! # What is deliberately absent
//!
//! There is no `rename_table` or `rename_view`: the neutral
//! `ConnectorCatalogMutationOperation` has no rename operation, so such methods
//! would be surface no caller reaches and no test can exercise. The trait
//! covers the operations the connector actually performs, and grows only when a
//! real caller appears.
//!
//! There is no `register_table`: every supported write protocol already
//! publishes its own metadata pointer. The retained `anchor_written_metadata`
//! call performs pure admission and returns NoOp; it cannot create namespaces
//! or register another pointer after a write has committed.

pub(crate) mod admission;
#[cfg(test)]
pub(crate) mod admission_test_support;
pub(crate) mod catalog_request;
pub(crate) mod error;
pub(crate) mod factory;
pub(crate) mod glue;
pub(crate) mod names;
mod pointer;
pub(crate) use glue::drop::{DropSource, PreparedTableDrop};
pub(crate) mod hive;

pub(crate) mod create_location;
pub(crate) mod listing_admission;
pub(crate) mod metadata_read;
#[cfg(test)]
mod metadata_read_tests;
pub(crate) mod object_deletion;
pub(crate) mod publication;
pub(crate) mod publication_send;
pub(crate) mod rest;
pub(crate) mod staged_metadata_path;
pub(crate) mod view_request;

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use novarocks_connector_api::connector::{ConnectorListingPageSize, ConnectorMutationFailure};
use novarocks_connector_types::ConnectorError;

use self::error::{CatalogOutcome, CatalogUnsupported};

/// Snapshot metadata requested from a catalog. Other catalogs may return all
/// snapshots; REST requests omit the parameter for the default full load.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum SnapshotLoading {
    #[default]
    All,
    Refs,
}

/// Carries provenance until the caller knows whether this is a column
/// listing. Only the owner of the target operation can mark its failure.
#[derive(Debug)]
pub(crate) enum TableLoadError {
    Target(ConnectorError),
    Other(ConnectorError),
}

impl From<ConnectorError> for TableLoadError {
    fn from(error: ConnectorError) -> Self {
        Self::Other(error)
    }
}

impl From<TableLoadError> for ConnectorError {
    fn from(error: TableLoadError) -> Self {
        match error {
            TableLoadError::Target(original) | TableLoadError::Other(original) => original,
        }
    }
}

/// One listing observation, independent of SDK records. The original
/// pointer is used only after table visibility has been established.
pub(crate) struct CatalogListedRelation {
    pub table: CatalogTableName,
    pub kind: novarocks_connector_api::connector::ListedRelationKind,
    pub columns: Option<CatalogListedColumns>,
}

pub(crate) struct CatalogListedColumns {
    pub pointer: Option<String>,
    pub cached: Option<Vec<CatalogListedColumn>>,
}

pub(crate) struct CatalogListedColumn {
    pub name: String,
    pub type_id: String,
    pub not_null: bool,
    pub comment: Option<String>,
}

impl CatalogListedColumns {
    pub(crate) async fn resolve(
        self,
        binding: crate::access_binding::IcebergReadBinding,
    ) -> Result<(String, ListedColumnSource), TableLoadError> {
        let pointer = self.pointer.ok_or_else(|| {
            TableLoadError::Target(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::CorruptData,
                "Iceberg entry has no metadata pointer",
            ))
        })?;
        let source = if let Some(cached) = self.cached {
            ListedColumnSource::Projection(cached)
        } else {
            ListedColumnSource::Metadata(Arc::new(pointer::read_metadata(&pointer, binding).await?))
        };
        Ok((pointer, source))
    }
}

pub(crate) enum ListedColumnSource {
    Projection(Vec<CatalogListedColumn>),
    Metadata(crate::iceberg::spec::TableMetadataRef),
}

impl ListedColumnSource {
    pub(crate) fn columns(
        &self,
        projection: novarocks_connector_api::connector::DiscoveryColumnProjection,
        creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        Vec<novarocks_connector_api::connector::DiscoveredColumn>,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        match self {
            Self::Metadata(metadata) => {
                crate::table_definition::discover_columns(metadata, projection, creation)
            }
            Self::Projection(cached) => {
                glue::projection::discover_columns(cached, projection, creation)
            }
        }
    }
}

/// A namespace this catalog can be asked about.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct CatalogNamespaceName {
    pub(crate) namespace: Arc<str>,
    exact_discovery: bool,
}

impl CatalogNamespaceName {
    pub(crate) fn new(namespace: impl Into<Arc<str>>) -> Self {
        Self {
            namespace: namespace.into(),
            exact_discovery: false,
        }
    }

    pub(crate) fn discovery(namespace: impl Into<Arc<str>>) -> Self {
        Self {
            namespace: namespace.into(),
            exact_discovery: true,
        }
    }
}

impl std::fmt::Display for CatalogNamespaceName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.namespace)
    }
}

/// A table or view this catalog can be asked about.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct CatalogTableName {
    pub(crate) namespace: Arc<str>,
    pub(crate) name: Arc<str>,
    exact_discovery: bool,
}

/// One connector-owned catalog page. The continuation remains opaque outside
/// the REST implementation and is never synthesized from table names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CatalogTablePage {
    pub(crate) tables: Vec<CatalogTableName>,
    pub(crate) next_page_token: Option<Arc<str>>,
}

impl CatalogTableName {
    pub(crate) fn new(namespace: impl Into<Arc<str>>, name: impl Into<Arc<str>>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            exact_discovery: false,
        }
    }

    pub(crate) fn discovery(namespace: impl Into<Arc<str>>, name: impl Into<Arc<str>>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            exact_discovery: true,
        }
    }

    pub(crate) fn from_identifier(ident: &crate::iceberg::TableIdent) -> Self {
        Self::new(ident.namespace.as_ref().join("."), ident.name.clone())
    }

    pub(crate) fn canonical(&self) -> Arc<str> {
        Arc::from(format!("{}.{}", self.namespace, self.name))
    }
}

impl std::fmt::Display for CatalogTableName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.namespace, self.name)
    }
}

/// Only authoritative metadata facts cross a commit reload. REST response
/// credentials never replace the original operation's storage authority.
#[derive(Debug)]
pub(crate) struct CatalogCommitBase {
    pub glue: Option<Arc<crate::catalog::glue::GlueBaseline>>,
    pub metadata: crate::iceberg::spec::TableMetadata,
    pub metadata_location: String,
}

impl CatalogCommitBase {
    pub(crate) fn from_table(table: crate::iceberg::table::Table) -> crate::iceberg::Result<Self> {
        let metadata_location = table
            .metadata_location()
            .ok_or_else(|| {
                crate::iceberg::Error::new(
                    crate::iceberg::ErrorKind::DataInvalid,
                    "Commit reload returned no metadata location",
                )
            })?
            .to_owned();
        Ok(Self {
            metadata: table.metadata().clone(),
            metadata_location,
            glue: None,
        })
    }
}

/// What a table creation is ultimately for.
///
/// REST can create an empty table and can run CTAS when it has an
/// enumerable staging root. Admission decides each operation independently.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CatalogCreateIntent {
    /// `CREATE TABLE` with no rows. The catalog owns the whole frontier.
    EmptyTable,
    /// `CREATE TABLE AS SELECT`. A source runs and a writer sends between
    /// admission and publication, so the catalog must prove the whole path
    /// before the first side effect.
    CreateTableAsSelect,
}

/// A drop that committed, with the exact identity captured before the drop.
///
/// The identity is captured ahead of the catalog request precisely because it
/// is unreadable afterwards, and post-commit cleanup may only ever act on
/// exact identity. See ADR-0118 on the catalog/filesystem split.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CatalogDropTableReceipt {
    pub(crate) table_uuid: Option<Arc<str>>,
    pub(crate) table_location: Option<Arc<str>>,
    pub(crate) metadata_location: Option<Arc<str>>,
    /// The table's own last-updated timestamp, in lake time, read before the
    /// drop. Age evidence for later collection; this owner never compares it.
    pub(crate) last_updated_ms: i64,
}

pub(crate) struct StagedCreateMaterial {
    pub table: crate::loaded_table::IcebergLoadedTableMaterialization,
    pub initialization_updates: Vec<crate::iceberg::TableUpdate>,
    pub delegation: Option<crate::rest_protocol::deferred::RestDelegation>,
}

/// What the final publication of a staged create must show to be attributed
/// to this operation (spec 5.7 items 4-6).
#[derive(Clone)]
pub(crate) struct StagedPublicationExpectation {
    /// The UUID the stage froze.
    pub(crate) staged_table_uuid: uuid::Uuid,
    /// The snapshot this publication adds to `main`, if it writes data.
    pub(crate) snapshot_id: Option<i64>,
    /// Expected table root for an explicitly relocated empty managed create.
    pub(crate) final_table_location: Option<Arc<str>>,
    pub(crate) final_metadata_path: Option<staged_metadata_path::StagedMetadataPath>,
    /// Properties NovaRocks itself names: the operation marker and any
    /// document properties.
    pub(crate) properties: Vec<(String, String)>,
}

/// The single semantic owner of Iceberg catalog behavior.
///
/// Implementations are chosen once per control generation by
/// [`factory::NovaRocksCatalogFactory`] and are never downcast, kind-checked,
/// or unwrapped by callers.
///
/// # Read methods
///
/// Reads have no publication frontier. They must keep `NotFound`,
/// `Unsupported`, and `Unavailable` distinguishable: an implementation that
/// cannot answer returns `Unsupported` and never fabricates `false` or an empty
/// collection. That fiction is what this owner exists to remove.
///
/// # Mutation methods
///
/// Direct mutations own exactly one external frontier with no caller-owned gap
/// in front of it, so they answer with [`CatalogOutcome`] directly. Operations
/// that do have such a gap — a source to run, a writer to send, staged
/// objects to publish — go through a transaction constructor instead, so that
/// admission completes before the first side effect.
#[async_trait]
pub(crate) trait NovaRocksCatalog: Debug + Send + Sync + 'static {
    fn native_glue(&self) -> Option<&glue::GlueCatalog> {
        None
    }
    fn prepared_drop(&self) -> Option<&dyn PreparedTableDrop> {
        None
    }

    /// Human-readable implementation name, for diagnostics and log lines only.
    ///
    /// This must never be consulted to decide whether an operation is
    /// supported. Ask the operation.
    // Identity for assertions; nothing in production needs to ask.
    #[allow(dead_code)]
    fn implementation_name(&self) -> &'static str;

    #[cfg(not(test))]
    fn bind_publication_generation(
        &self,
        generation: novarocks_connector_types::LocalConnectorBindingEpoch,
    ) -> Result<(), ConnectorError>;
    #[cfg(test)]
    fn bind_publication_generation(
        &self,
        _generation: novarocks_connector_types::LocalConnectorBindingEpoch,
    ) -> Result<(), ConnectorError> {
        Ok(())
    }

    /// A read-only positive attribution proves publication, but cannot claim
    /// that a lost owner's independent local finalization actually ran.
    #[cfg(not(test))]
    fn positive_attribution_finalization(
        &self,
    ) -> novarocks_connector_api::connector::ExternalMutationFinalization;
    #[cfg(test)]
    fn positive_attribution_finalization(
        &self,
    ) -> novarocks_connector_api::connector::ExternalMutationFinalization {
        novarocks_connector_api::connector::ExternalMutationFinalization::Complete
    }

    #[cfg(not(test))]
    fn evidence_policy(&self) -> publication::CatalogEvidencePolicy;
    #[cfg(test)]
    fn evidence_policy(&self) -> publication::CatalogEvidencePolicy {
        publication::CatalogEvidencePolicy::default()
    }

    #[cfg(not(test))]
    async fn prepare_frozen_publication(
        &self,
        request: crate::commit::model::FrozenRequest,
        operation: admission::CatalogOperation,
        staged_expectation: Option<StagedPublicationExpectation>,
        descriptor: crate::commit::publication_descriptor::PublicationDescriptor,
        generation: novarocks_connector_types::LocalConnectorBindingEpoch,
        preparation: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> publication_send::PreparationResult<publication_send::PreparedPublication>;

    async fn resolve_create_table_location(
        &self,
        _table: &CatalogTableName,
        explicit: Option<String>,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Option<String>, ConnectorError> {
        Ok(explicit)
    }

    async fn check_create_table_location(
        &self,
        _location: &str,
        _binding: &crate::access_binding::IcebergReadBinding,
    ) -> Result<(), ConnectorError> {
        Ok(())
    }

    fn creates_with_snapshot(&self) -> bool {
        false
    }

    async fn ordinary_create_table_location(
        &self,
        table: &CatalogTableName,
        explicit: Option<String>,
        binding: &crate::access_binding::IcebergReadBinding,
    ) -> Result<Option<String>, ConnectorError> {
        let namespace = CatalogNamespaceName::new(Arc::clone(&table.namespace));
        if !self
            .namespace_exists_for_read(namespace, binding.clone())
            .await?
        {
            return Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::NotFound,
                "Iceberg table namespace does not exist",
            ));
        }
        Ok(explicit)
    }

    fn freeze_catalog_request(
        &self,
        request: catalog_request::CatalogPublicationRequest,
        operation_id: [u8; 16],
    ) -> crate::iceberg::Result<catalog_request::FrozenCatalogPublication> {
        request.freeze(operation_id)
    }

    /// Freeze one ordinary create using the admitted owner's exact mechanism.
    /// This synchronous boundary builds immutable facts only.
    #[cfg(not(test))]
    fn freeze_create_publication(
        &self,
        request: catalog_request::CatalogCreatePublicationRequest,
    ) -> publication_send::PreparationResult<catalog_request::FrozenCatalogPublication>;
    #[cfg(test)]
    fn freeze_create_publication(
        &self,
        _request: catalog_request::CatalogCreatePublicationRequest,
    ) -> publication_send::PreparationResult<catalog_request::FrozenCatalogPublication> {
        Err(publication_send::PreparationFailure(
            novarocks_connector_api::connector::ConnectorMutationFailure::new(
                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unsupported,
                "Catalog has no local create freezer",
            ),
        ))
    }

    /// Artifactless requests use the same journal executor as frozen commits.
    /// Catalogs without this mechanism refuse before external side effects.
    async fn prepare_catalog_publication(
        &self,
        _request: catalog_request::FrozenCatalogPublication,
        _descriptor: crate::commit::publication_descriptor::PublicationDescriptor,
        _generation: novarocks_connector_types::LocalConnectorBindingEpoch,
        _preparation: novarocks_connector_api::connector::ConnectorRequestContext,
        _document: catalog_request::CatalogResponseDocument,
        _read_binding: crate::access_binding::IcebergReadBinding,
    ) -> publication_send::PreparationResult<publication_send::PreparedPublication> {
        Err(publication_send::PreparationFailure(
            ConnectorMutationFailure::new(
                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unsupported,
                "Catalog has no prepared artifactless publication mechanism",
            ),
        ))
    }

    /// Post-proof materialization has no authority to decide publication.
    fn materialize_staged_create_response(
        &self,
        _table: CatalogTableName,
        _document: Vec<u8>,
    ) -> Result<StagedCreateMaterial, ConnectorError> {
        Err(ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "Catalog has no staged-create response materialization",
        ))
    }
    #[cfg(test)]
    async fn prepare_frozen_publication(
        &self,
        _request: crate::commit::model::FrozenRequest,
        _operation: admission::CatalogOperation,
        _staged_expectation: Option<StagedPublicationExpectation>,
        _descriptor: crate::commit::publication_descriptor::PublicationDescriptor,
        _generation: novarocks_connector_types::LocalConnectorBindingEpoch,
        _preparation: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> publication_send::PreparationResult<publication_send::PreparedPublication> {
        Err(publication_send::PreparationFailure(
            novarocks_connector_api::connector::ConnectorMutationFailure::new(
                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unsupported,
                "Test catalog has not installed a prepared publication mechanism",
            ),
        ))
    }

    /// Explicit test admission capability; production has no policy bypass.
    #[cfg(test)]
    async fn prepare_frozen_for_admission_test(
        &self,
        request: crate::commit::model::FrozenRequest,
        operation: admission::CatalogOperation,
        staged_expectation: Option<StagedPublicationExpectation>,
        descriptor: crate::commit::publication_descriptor::PublicationDescriptor,
        generation: novarocks_connector_types::LocalConnectorBindingEpoch,
        preparation: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> publication_send::PreparationResult<publication_send::PreparedPublication> {
        self.prepare_frozen_publication(
            request,
            operation,
            staged_expectation,
            descriptor,
            generation,
            preparation,
        )
        .await
    }

    /// The connector-private REST client that may refresh an already-admitted
    /// vended credential scope. Only the REST implementation owns such a
    /// capability; callers never downcast or construct a second catalog.
    fn vended_credential_refresh_catalog(
        &self,
    ) -> Option<Arc<crate::rest_protocol::endpoints::RestEndpoints>> {
        None
    }

    /// The one admission domain shared by this catalog generation's listings,
    /// including maintenance object listings.
    fn listing_admission(&self) -> Arc<listing_admission::ListingAdmission>;

    // ---- A. Reads -------------------------------------------------------
    //
    // Enumerations return complete facts. Page size is a request granularity;
    // continuing oversized pages and invalid continuation progress are corrupt.

    async fn list_namespaces(
        &self,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError>;

    async fn list_namespaces_for_read(
        &self,
        _binding: crate::access_binding::IcebergReadBinding,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        self.list_namespaces(bound).await
    }

    async fn namespace_exists(
        &self,
        namespace: CatalogNamespaceName,
    ) -> Result<bool, ConnectorError>;

    async fn schema_definition(
        &self,
        _request: &novarocks_connector_api::connector::ConnectorNamespaceRequest,
    ) -> Result<novarocks_connector_api::connector::ConnectorSchemaDefinition, ConnectorError> {
        Err(ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "Iceberg catalog does not expose schema definitions",
        ))
    }

    async fn namespace_exists_for_read(
        &self,
        namespace: CatalogNamespaceName,
        _binding: crate::access_binding::IcebergReadBinding,
    ) -> Result<bool, ConnectorError> {
        self.namespace_exists(namespace).await
    }

    async fn list_tables(
        &self,
        namespace: CatalogNamespaceName,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError>;

    /// Native directories may expose tables and views through one unfiltered listing.
    async fn native_namespace_occupancy(
        &self,
        _namespace: &str,
        _bound: ConnectorListingPageSize,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<novarocks_connector_types::ConnectorNamespaceOccupancy, ConnectorError> {
        Err(ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "Iceberg catalog cannot inspect physical namespace occupancy",
        ))
    }

    async fn list_tables_for_read(
        &self,
        namespace: CatalogNamespaceName,
        _binding: crate::access_binding::IcebergReadBinding,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        self.list_tables(namespace, bound).await
    }

    async fn list_relations_for_read(
        &self,
        _schemas: Vec<Arc<str>>,
        _purpose: novarocks_connector_api::connector::RelationListing,
        _context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Option<Vec<CatalogListedRelation>>, ConnectorError> {
        Ok(None)
    }

    async fn list_tables_page(
        &self,
        _namespace: CatalogNamespaceName,
        _page_token: Option<Arc<str>>,
        _page_size: usize,
    ) -> Result<CatalogTablePage, ConnectorError> {
        Err(ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "this Iceberg catalog has no table pagination capability",
        ))
    }

    async fn table_exists(&self, table: CatalogTableName) -> Result<bool, ConnectorError>;

    async fn table_exists_for_read(
        &self,
        table: CatalogTableName,
        _binding: crate::access_binding::IcebergReadBinding,
    ) -> Result<bool, ConnectorError> {
        self.table_exists(table).await
    }

    async fn load_table(
        &self,
        table: CatalogTableName,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, ConnectorError>;

    /// Load metadata with an explicit snapshot scope. Non-REST catalogs keep
    /// their existing complete metadata behavior.
    async fn load_table_with_snapshots(
        &self,
        table: CatalogTableName,
        _snapshots: SnapshotLoading,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, ConnectorError> {
        self.load_table(table).await
    }

    /// Retain the read's authorized metadata I/O while selecting its snapshot
    /// scope. REST overrides this; HMS returns all facts.
    async fn load_table_for_read_with_snapshots(
        &self,
        table: CatalogTableName,
        binding: crate::access_binding::IcebergReadBinding,
        _snapshots: SnapshotLoading,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, ConnectorError> {
        self.load_table_for_read(table, binding).await
    }

    /// Preserve the distinction between an upstream table failure and
    /// the surrounding admission, authorization and credential operations.
    async fn observe_table_for_read(
        &self,
        table: CatalogTableName,
        binding: crate::access_binding::IcebergReadBinding,
        snapshots: SnapshotLoading,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, TableLoadError> {
        self.load_table_for_read_with_snapshots(table, binding, snapshots)
            .await
            .map_err(Into::into)
    }

    /// Load one table for an admitted read without retaining that read's
    /// control in the catalog generation.
    async fn load_table_for_read(
        &self,
        table: CatalogTableName,
        _binding: crate::access_binding::IcebergReadBinding,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, ConnectorError> {
        self.load_table(table).await
    }

    /// Read all snapshots for maintenance. The caller retains its original
    /// storage authority.
    async fn load_complete_metadata_for_read(
        &self,
        table: CatalogTableName,
        binding: crate::access_binding::IcebergReadBinding,
    ) -> Result<CatalogCommitBase, ConnectorError> {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        use novarocks_connector_types::ConnectorErrorKind;
        let context = binding.request_context().cloned().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Complete metadata load requires the original admitted request context",
            )
        })?;
        context.check_active()?;
        let loaded = self.load_table_for_read(table, binding).await?;
        context.check_active()?;
        let mut base = metadata_read::complete_metadata(
            loaded.metadata().clone(),
            loaded.metadata_location(),
        )?;
        base.glue = loaded.glue;
        Ok(base)
    }

    /// Reload commit metadata using the operation's authorized object-store
    /// I/O. Catalog HTTP calls remain catalog-owned; filesystem pointer and
    /// metadata reads must use the supplied governor, never a cached FileIO.
    async fn load_commit_base(
        &self,
        _table: CatalogTableName,
        _file_io: crate::iceberg::io::FileIO,
    ) -> crate::iceberg::Result<CatalogCommitBase> {
        Err(crate::iceberg::Error::new(
            crate::iceberg::ErrorKind::FeatureUnsupported,
            "Catalog has no admitted commit-base loading mechanism",
        ))
    }

    /// Reload an operation baseline with the requested snapshot scope.
    async fn load_commit_base_with_snapshots(
        &self,
        table: CatalogTableName,
        file_io: crate::iceberg::io::FileIO,
        _snapshots: SnapshotLoading,
    ) -> crate::iceberg::Result<CatalogCommitBase> {
        self.load_commit_base(table, file_io).await
    }

    /// Filesystem catalogs need the original request binding for bounded
    /// directory discovery in addition to the operation's metadata FileIO.
    async fn load_commit_base_for_request(
        &self,
        table: CatalogTableName,
        file_io: crate::iceberg::io::FileIO,
        snapshots: SnapshotLoading,
        _binding: crate::access_binding::IcebergReadBinding,
    ) -> crate::iceberg::Result<CatalogCommitBase> {
        self.load_commit_base_with_snapshots(table, file_io, snapshots)
            .await
    }

    /// Whether the view exists.
    ///
    /// An implementation whose catalog format cannot hold views returns
    /// `Unsupported`, not `Ok(false)`. Callers that need "is this name a view?"
    /// as a hint may map `Unsupported` to "not a view" themselves; callers that
    /// need an authoritative enumeration must surface the refusal.
    async fn view_exists(&self, view: CatalogTableName) -> Result<bool, ConnectorError>;

    fn rest_view_endpoints(&self) -> Option<&crate::rest_protocol::endpoints::RestEndpoints> {
        None
    }

    #[cfg(not(test))]
    async fn view_exists_for_request(
        &self,
        view: CatalogTableName,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<bool, ConnectorError>;
    #[cfg(test)]
    async fn view_exists_for_request(
        &self,
        view: CatalogTableName,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<bool, ConnectorError> {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        context.check_active()?;
        let result = self.view_exists(view).await?;
        context.check_active()?;
        Ok(result)
    }
    #[cfg(not(test))]
    async fn load_view_document_for_request(
        &self,
        view: CatalogTableName,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError>;
    #[cfg(test)]
    async fn load_view_document_for_request(
        &self,
        view: CatalogTableName,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError> {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        context.check_active()?;
        let result = self.load_view_document(view).await?;
        context.check_active()?;
        Ok(result)
    }

    /// Enumerate views. See [`NovaRocksCatalog::view_exists`] on why this is
    /// not allowed to answer with an empty vector when it cannot answer.
    async fn list_views_for_request(
        &self,
        namespace: CatalogNamespaceName,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        context.check_active()?;
        self.list_views(namespace, bound).await
    }

    /// The original closed metadata author forms this governed view listing.
    /// The synchronous listing remains the separate existing DDL consumer.
    async fn list_views_with_metadata_cpu(
        &self,
        _source: Arc<crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal>,
        _cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> Result<Vec<novarocks_connector_types::ConnectorViewIdentity>, ConnectorError> {
        Err(views_unsupported("list_views"))
    }

    async fn list_tables_page_for_request(
        &self,
        namespace: CatalogNamespaceName,
        page_token: Option<Arc<str>>,
        page_size: usize,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<CatalogTablePage, ConnectorError> {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        context.check_active()?;
        self.list_tables_page(namespace, page_token, page_size)
            .await
    }

    async fn list_views(
        &self,
        namespace: CatalogNamespaceName,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError>;

    async fn load_view_document(
        &self,
        view: CatalogTableName,
    ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError>;

    // ---- B. Direct mutations -------------------------------------------

    /// Admit an already committed write without another external mutation.
    /// Supported write protocols publish their own pointer. Unsupported
    /// catalogs still refuse; this boundary grants no registration authority.
    async fn anchor_written_metadata(
        &self,
        table: CatalogTableName,
        metadata_location: Arc<str>,
    ) -> CatalogOutcome<CatalogTableName>;

    /// One local operation rule, shared by admission and the mutation owner.
    fn admit_operation(
        &self,
        operation: &admission::CatalogOperation,
        target: &admission::CatalogAdmissionTarget,
    ) -> Result<(), CatalogUnsupported>;

    // Design: ADR-0169 (docs/adr/ADR-0169-read-only-hms-and-single-writer-admission.md)
    fn admit(
        &self,
        request: &admission::CatalogAdmissionRequest,
    ) -> Result<admission::CatalogAdmission, CatalogUnsupported> {
        request.operation.validate_target(&request.target)?;
        self.admit_operation(&request.operation, &request.target)?;
        Ok(admission::CatalogAdmission::Admitted)
    }
}

/// The answer of a catalog that cannot hold views. It is given by the owner
/// itself: no listing admission, no SDK call.
pub(super) fn views_unsupported(operation: &'static str) -> ConnectorError {
    ConnectorError::from_domain(
        novarocks_connector_types::ConnectorErrorKind::Unsupported,
        novarocks_connector_api::connector::DiscoveryViewDomainUnavailable(operation),
    )
}

pub(crate) mod transaction;
