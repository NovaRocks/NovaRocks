// SPDX-License-Identifier: Apache-2.0
use super::admission::{CatalogAdmissionTarget, CatalogOperation};
use super::error::{CatalogOutcome, CatalogUnsupported};
use super::{CatalogNamespaceName, CatalogTableName, NovaRocksCatalog};
use async_trait::async_trait;
use novarocks_connector_api::connector::ConnectorListingPageSize;
use novarocks_connector_types::ConnectorError;
use std::sync::Arc;

pub(crate) mod candidate;
mod client;
pub(crate) mod handoff;
mod listing;
pub(crate) mod projection;
mod publication;
pub(crate) mod read;
mod registration;
pub(crate) mod rename;
#[cfg(test)]
mod tests;
pub(crate) mod update;
use crate::access_binding::IcebergReadBinding;
use novarocks_connector_api::connector::ConnectorRequestContext;
pub(crate) mod create;
pub(crate) mod drop;
pub(crate) use client::GlueClient;

/// The projection belongs to the same GetTable response as the Iceberg pointer.
#[derive(Clone, Debug)]
pub(crate) struct GlueBaseline {
    pub version: Option<String>,
    pub owner: Option<String>,
    pub location: Option<String>,
}

pub(crate) struct GlueCatalog {
    client: Arc<GlueClient>,
    publication_generation: super::publication::PublicationGeneration,
    listing: Arc<super::listing_admission::ListingAdmission>,
    evidence_policy: super::publication::CatalogEvidencePolicy,
}
impl std::fmt::Debug for GlueCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlueCatalog").finish_non_exhaustive()
    }
}
impl GlueCatalog {
    pub(super) fn new(
        client: Arc<GlueClient>,
        evidence_policy: super::publication::CatalogEvidencePolicy,
    ) -> Self {
        Self {
            client,
            publication_generation: Default::default(),
            listing: Default::default(),
            evidence_policy,
        }
    }
}
#[async_trait]
impl NovaRocksCatalog for GlueCatalog {
    fn native_glue(&self) -> Option<&GlueCatalog> {
        Some(self)
    }
    async fn resolve_create_table_location(
        &self,
        table: &CatalogTableName,
        explicit: Option<String>,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Option<String>, ConnectorError> {
        self.resolve_location(table, explicit, context).await
    }
    async fn check_create_table_location(
        &self,
        location: &str,
        binding: &crate::access_binding::IcebergReadBinding,
    ) -> Result<(), ConnectorError> {
        super::create_location::check_empty(location, binding).await
    }
    async fn ordinary_create_table_location(
        &self,
        table: &CatalogTableName,
        explicit: Option<String>,
        binding: &crate::access_binding::IcebergReadBinding,
    ) -> Result<Option<String>, ConnectorError> {
        self.ordinary_location(table, explicit, binding).await
    }
    fn freeze_catalog_request(
        &self,
        request: super::catalog_request::CatalogPublicationRequest,
        operation_id: [u8; 16],
    ) -> crate::iceberg::Result<super::catalog_request::FrozenCatalogPublication> {
        request.freeze_glue(operation_id, self.client.settings.catalog_id.as_deref())
    }

    fn freeze_create_publication(
        &self,
        request: super::catalog_request::CatalogCreatePublicationRequest,
    ) -> super::publication_send::PreparationResult<super::catalog_request::FrozenCatalogPublication>
    {
        Ok(self.freeze_catalog_request(
            super::catalog_request::CatalogPublicationRequest::CreateTable {
                namespace: request.namespace,
                creation: request.creation,
                no_op_if_exists: request.no_op_if_exists,
            },
            request.operation_id,
        )?)
    }

    async fn prepare_catalog_publication(
        &self,
        request: super::catalog_request::FrozenCatalogPublication,
        descriptor: crate::commit::publication_descriptor::PublicationDescriptor,
        generation: novarocks_connector_types::LocalConnectorBindingEpoch,
        preparation: ConnectorRequestContext,
        _document: super::catalog_request::CatalogResponseDocument,
        binding: IcebergReadBinding,
    ) -> super::publication_send::PreparationResult<super::publication_send::PreparedPublication>
    {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        preparation.check_active()?;
        self.publication_generation.require(generation)?;
        request.validate_descriptor(&descriptor)?;
        self.admit_operation(&request.operation, &request.target)
            .map_err(super::admission::connector_unsupported)?;
        self.prepare_native(request, preparation, binding).await
    }

    fn bind_publication_generation(
        &self,
        generation: novarocks_connector_types::LocalConnectorBindingEpoch,
    ) -> Result<(), ConnectorError> {
        self.publication_generation.bind(generation)
    }

    async fn prepare_frozen_publication(
        &self,
        request: crate::commit::model::FrozenRequest,
        operation: crate::catalog::admission::CatalogOperation,
        staged_expectation: Option<crate::catalog::StagedPublicationExpectation>,
        descriptor: crate::commit::publication_descriptor::PublicationDescriptor,
        generation: novarocks_connector_types::LocalConnectorBindingEpoch,
        preparation: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> crate::catalog::publication_send::PreparationResult<
        crate::catalog::publication_send::PreparedPublication,
    > {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        preparation.check_active()?;
        self.publication_generation.require(generation)?;
        descriptor.validate_frozen(&request)?;
        self.admit_operation(
            &operation,
            &CatalogTableName::from_identifier(request.identifier()).into(),
        )
        .map_err(super::admission::connector_unsupported)?;
        if staged_expectation.is_some() {
            return Err(read::invalid("Glue cannot publish a REST staged table").into());
        }
        if !request.has_updates() {
            return Ok(super::publication_send::PreparedPublication::NoOp);
        }
        let crate::commit::publication_descriptor::AttributionPlan::Glue(facts) =
            descriptor.attribution
        else {
            return Err(read::invalid("Missing Glue publication facts").into());
        };
        update::prepare(self.client.clone(), preparation, request, facts).await
    }

    fn positive_attribution_finalization(
        &self,
    ) -> novarocks_connector_api::connector::ExternalMutationFinalization {
        novarocks_connector_api::connector::ExternalMutationFinalization::Complete
    }

    fn evidence_policy(&self) -> crate::catalog::publication::CatalogEvidencePolicy {
        self.evidence_policy
    }

    fn listing_admission(&self) -> Arc<crate::catalog::listing_admission::ListingAdmission> {
        Arc::clone(&self.listing)
    }

    fn prepared_drop(&self) -> Option<&dyn super::PreparedTableDrop> {
        Some(self)
    }
    fn implementation_name(&self) -> &'static str {
        "glue"
    }

    fn admit_operation(
        &self,
        operation: &CatalogOperation,
        target: &CatalogAdmissionTarget,
    ) -> Result<(), CatalogUnsupported> {
        operation.validate_target(target)?;
        if matches!(
            operation,
            CatalogOperation::CreateNamespace
                | CatalogOperation::DropNamespace
                | CatalogOperation::RegisterTable
                | CatalogOperation::UnregisterTable
                | CatalogOperation::RenameTable
                | CatalogOperation::DropTable
                | CatalogOperation::CreateTable(
                    super::CatalogCreateIntent::EmptyTable
                        | super::CatalogCreateIntent::CreateTableAsSelect
                )
                | CatalogOperation::Append
                | CatalogOperation::AnchorWrittenMetadata
                | CatalogOperation::Delete
                | CatalogOperation::RowDelta
                | CatalogOperation::RowMutation
                | CatalogOperation::Truncate
                | CatalogOperation::RewriteDataFiles
                | CatalogOperation::RewriteManifests
                | CatalogOperation::ExpireSnapshots
                | CatalogOperation::RemoveOrphanFiles
                | CatalogOperation::Statistics
                | CatalogOperation::AlterSchema
                | CatalogOperation::AlterProperties
        ) {
            return Ok(());
        }
        Err(CatalogUnsupported::new(format!(
            "Glue does not support {}",
            operation.name()
        )))
    }

    async fn list_namespaces(
        &self,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        self.client.databases(bound).await
    }

    async fn list_namespaces_for_read(
        &self,
        binding: IcebergReadBinding,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        let ctx = read::context(&binding)?;
        self.listing
            .run(ctx, self.selected(ctx, self.list_namespaces(bound)))
            .await
    }

    async fn namespace_exists(
        &self,
        namespace: CatalogNamespaceName,
    ) -> Result<bool, ConnectorError> {
        read::exists(self.client.get_database(&namespace.namespace).await)
    }

    async fn schema_definition(
        &self,
        request: &novarocks_connector_api::connector::ConnectorNamespaceRequest,
    ) -> Result<novarocks_connector_api::connector::ConnectorSchemaDefinition, ConnectorError> {
        let context = &request.context;
        let db = self
            .listing
            .run(
                context,
                self.selected(
                    context,
                    self.client.get_database(&request.namespace.namespace),
                ),
            )
            .await?;
        Ok(
            novarocks_connector_api::connector::ConnectorSchemaDefinition {
                location: db.location_uri().map(str::to_owned),
                owner: None,
            },
        )
    }

    async fn namespace_exists_for_read(
        &self,
        namespace: CatalogNamespaceName,
        binding: IcebergReadBinding,
    ) -> Result<bool, ConnectorError> {
        self.selected(read::context(&binding)?, self.namespace_exists(namespace))
            .await
    }

    async fn table_exists(&self, table: CatalogTableName) -> Result<bool, ConnectorError> {
        read::exists(self.client.get_table(&table.namespace, &table.name).await)
    }

    async fn table_exists_for_read(
        &self,
        table: CatalogTableName,
        binding: IcebergReadBinding,
    ) -> Result<bool, ConnectorError> {
        self.selected(read::context(&binding)?, self.table_exists(table))
            .await
    }

    async fn list_tables(
        &self,
        namespace: CatalogNamespaceName,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        self.client
            .table_names(&namespace.namespace, bound, false)
            .await
    }

    async fn native_namespace_occupancy(
        &self,
        namespace: &str,
        bound: ConnectorListingPageSize,
        context: &ConnectorRequestContext,
    ) -> Result<novarocks_connector_types::ConnectorNamespaceOccupancy, ConnectorError> {
        use novarocks_connector_api::connector::is_private_mv_table_name;
        use novarocks_connector_types::ConnectorNamespaceOccupancy;
        let names = self
            .listing
            .run(
                context,
                self.selected(context, self.client.table_names(namespace, bound, false)),
            )
            .await?;
        Ok(match names.first() {
            None => ConnectorNamespaceOccupancy::Empty,
            Some(name) if is_private_mv_table_name(name) => {
                ConnectorNamespaceOccupancy::PrivateMvStorage
            }
            Some(_) => ConnectorNamespaceOccupancy::PublicRelation,
        })
    }

    async fn list_tables_for_read(
        &self,
        namespace: CatalogNamespaceName,
        binding: IcebergReadBinding,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        let ctx = read::context(&binding)?;
        self.listing
            .run(
                ctx,
                self.selected(
                    ctx,
                    self.client.table_names(&namespace.namespace, bound, true),
                ),
            )
            .await
    }

    async fn load_table(
        &self,
        table: CatalogTableName,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, ConnectorError> {
        self.client
            .observe(table, self.client.binding.clone())
            .await
            .map_err(Into::into)
    }

    async fn load_table_for_read(
        &self,
        table: CatalogTableName,
        binding: IcebergReadBinding,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, ConnectorError> {
        self.observe_table_for_read(table, binding, super::SnapshotLoading::All)
            .await
            .map_err(Into::into)
    }

    async fn observe_table_for_read(
        &self,
        table: CatalogTableName,
        binding: IcebergReadBinding,
        _snapshots: super::SnapshotLoading,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, super::TableLoadError> {
        self.selected(
            read::context(&binding)?,
            self.client.observe(table, binding.clone()),
        )
        .await
    }

    async fn load_commit_base_for_request(
        &self,
        table: CatalogTableName,
        _file_io: crate::iceberg::io::FileIO,
        snapshots: super::SnapshotLoading,
        binding: IcebergReadBinding,
    ) -> crate::iceberg::Result<super::CatalogCommitBase> {
        let failure = |e: ConnectorError| {
            crate::iceberg::Error::new(
                crate::iceberg::ErrorKind::Unexpected,
                "Could not load the Glue commit base",
            )
            .with_source(e)
        };
        let loaded = self
            .observe_table_for_read(table, binding, snapshots)
            .await
            .map_err(|e| failure(e.into()))?;
        let glue = loaded.glue.clone();
        let table = loaded.into_parts().0.into_static_table().map_err(failure)?;
        let mut base = super::CatalogCommitBase::from_table(table)?;
        base.glue = glue;
        Ok(base)
    }

    async fn view_exists(&self, view: CatalogTableName) -> Result<bool, ConnectorError> {
        match self.client.get_table(&view.namespace, &view.name).await {
            Ok(table) => Ok(read::is_view(&table)),
            Err(e) if e.kind() == novarocks_connector_types::ConnectorErrorKind::NotFound => {
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    async fn view_exists_for_request(
        &self,
        view: CatalogTableName,
        context: ConnectorRequestContext,
    ) -> Result<bool, ConnectorError> {
        self.selected(&context, self.view_exists(view)).await
    }

    async fn load_view_document_for_request(
        &self,
        view: CatalogTableName,
        _context: ConnectorRequestContext,
    ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError> {
        self.load_view_document(view).await
    }

    async fn load_view_document(
        &self,
        _view: CatalogTableName,
    ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError> {
        Err(super::views_unsupported("load_view"))
    }

    async fn list_views(
        &self,
        _namespace: CatalogNamespaceName,
        _bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        Err(super::views_unsupported("list_views"))
    }

    async fn list_relations_for_read(
        &self,
        schemas: Vec<Arc<str>>,
        purpose: novarocks_connector_api::connector::RelationListing,
        context: ConnectorRequestContext,
    ) -> Result<Option<Vec<super::CatalogListedRelation>>, ConnectorError> {
        let columns = purpose == novarocks_connector_api::connector::RelationListing::Columns;
        self.listing
            .run(
                &context,
                self.selected(&context, self.client.discover(schemas, columns)),
            )
            .await
            .map(Some)
    }

    async fn anchor_written_metadata(
        &self,
        table: CatalogTableName,
        _metadata_location: Arc<str>,
    ) -> CatalogOutcome<CatalogTableName> {
        if let Err(reason) = self.admit_operation(
            &CatalogOperation::AnchorWrittenMetadata,
            &table.clone().into(),
        ) {
            return CatalogOutcome::Unsupported(reason);
        }
        // The conditional UpdateTable already made the pointer visible.
        CatalogOutcome::committed(
            table,
            novarocks_connector_api::connector::ExternalMutationEffect::NoOp,
        )
    }
}
