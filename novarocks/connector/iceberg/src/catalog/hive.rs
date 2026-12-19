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

//! The Hive Metastore catalog implementation.
//!
//! Design: ADR-0118 (docs/adr/ADR-0118-iceberg-provider-private-catalog-owner.md)

use std::sync::Arc;

use async_trait::async_trait;
use novarocks_connector_api::connector::ConnectorListingPageSize;
use novarocks_connector_types::ConnectorError;

use super::admission::{CatalogAdmissionTarget, CatalogOperation};
use super::delegate::CatalogDelegate;
use super::error::{CatalogOutcome, CatalogUnsupported};
use super::{CatalogNamespaceName, CatalogTableName, NovaRocksCatalog};

/// A Hive Metastore Iceberg catalog.
///
/// HMS is a permanently read-only compatibility entry. Every mutation and
/// transaction constructor uses the same local refusal rule before catalog or
/// filesystem effects. Reads use the unmodified upstream HMS catalog and accept
/// its behavior: a missing table is reported as unavailable, listings return
/// every name in the metastore database, and metadata reads use the catalog's
/// own FileIO rather than the request's.
// Design: ADR-0216 (docs/adr/ADR-0216-hms-uses-upstream-catalog-with-read-fallbacks.md)
#[derive(Debug)]
pub(super) struct NovaRocksHiveCatalog {
    delegate: CatalogDelegate,
    selected: novarocks_resource_api::ThriftServiceOrigin,
}

impl NovaRocksHiveCatalog {
    pub(super) fn with_evidence_policy(
        mut self,
        policy: super::publication::CatalogEvidencePolicy,
    ) -> Self {
        self.delegate.evidence_policy = policy;
        self
    }

    fn read_only(operation: CatalogOperation) -> CatalogUnsupported {
        CatalogUnsupported::new(format!(
            "Hive Metastore catalog is a read-only compatibility entry: {} is not supported; use an Iceberg REST catalog to write",
            operation.name()
        ))
    }

    fn refuse_operation(
        &self,
        operation: CatalogOperation,
        target: impl Into<CatalogAdmissionTarget>,
    ) -> CatalogUnsupported {
        self.admit_operation(&operation, &target.into())
            .expect_err("HMS mutation must be refused before side effects")
    }

    /// Wrap a client the generation already built.
    pub(super) fn adopt(
        client: Arc<crate::iceberg_catalog_hms::HmsCatalog>,
        selected: novarocks_resource_api::ThriftServiceOrigin,
    ) -> Self {
        Self {
            delegate: CatalogDelegate::new(client),
            selected,
        }
    }
}

#[async_trait]
impl NovaRocksCatalog for NovaRocksHiveCatalog {
    fn freeze_create_publication(
        &self,
        _request: super::catalog_request::CatalogCreatePublicationRequest,
    ) -> super::publication_send::PreparationResult<super::catalog_request::FrozenCatalogPublication>
    {
        Err(super::publication_send::PreparationFailure(
            novarocks_connector_api::connector::ConnectorMutationFailure::new(
                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unsupported,
                "Hive Iceberg catalog is a read-only compatibility entry",
            ),
        ))
    }

    fn bind_publication_generation(
        &self,
        generation: novarocks_connector_types::LocalConnectorBindingEpoch,
    ) -> Result<(), ConnectorError> {
        self.delegate.publication_generation.bind(generation)
    }

    async fn prepare_frozen_publication(
        &self,
        _request: crate::commit::model::FrozenRequest,
        _operation: super::admission::CatalogOperation,
        _staged_expectation: Option<super::StagedPublicationExpectation>,
        _descriptor: crate::commit::publication_descriptor::PublicationDescriptor,
        _generation: novarocks_connector_types::LocalConnectorBindingEpoch,
        _preparation: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> super::publication_send::PreparationResult<super::publication_send::PreparedPublication>
    {
        Err(super::publication_send::PreparationFailure(
            novarocks_connector_api::connector::ConnectorMutationFailure::new(
                novarocks_connector_api::connector::ConnectorMutationFailureKind::Unsupported,
                "Hive Metastore catalog is a read-only compatibility entry",
            ),
        ))
    }

    fn positive_attribution_finalization(
        &self,
    ) -> novarocks_connector_api::connector::ExternalMutationFinalization {
        novarocks_connector_api::connector::ExternalMutationFinalization::Complete
    }

    fn evidence_policy(&self) -> super::publication::CatalogEvidencePolicy {
        self.delegate.evidence_policy
    }

    fn listing_admission(&self) -> Arc<super::listing_admission::ListingAdmission> {
        Arc::clone(&self.delegate.listing)
    }

    fn implementation_name(&self) -> &'static str {
        "hive"
    }

    fn admit_operation(
        &self,
        operation: &CatalogOperation,
        target: &CatalogAdmissionTarget,
    ) -> Result<(), CatalogUnsupported> {
        operation.validate_target(target)?;
        Err(Self::read_only(*operation))
    }

    async fn list_namespaces(
        &self,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        self.delegate.list_namespaces(bound).await
    }

    async fn list_namespaces_for_read(
        &self,
        binding: crate::access_binding::IcebergReadBinding,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        let context = binding.request_context().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                "external catalog listing requires an admitted request context",
            )
        })?;
        let _phase = context
            .admit_selected_io(novarocks_resource_api::SharedDependency::Thrift(
                self.selected.clone(),
            ))
            .await?;

        {
            self.delegate
                .listing
                .run(context, self.list_namespaces(bound))
                .await
        }
    }

    async fn list_tables_for_read(
        &self,
        namespace: CatalogNamespaceName,
        binding: crate::access_binding::IcebergReadBinding,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        let context = binding.request_context().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                "external catalog listing requires an admitted request context",
            )
        })?;
        let _phase = context
            .admit_selected_io(novarocks_resource_api::SharedDependency::Thrift(
                self.selected.clone(),
            ))
            .await?;

        {
            self.delegate
                .listing
                .run(context, self.list_tables(namespace, bound))
                .await
        }
    }

    async fn list_views_for_request(
        &self,
        _namespace: CatalogNamespaceName,
        _context: novarocks_connector_api::connector::ConnectorRequestContext,
        _bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        // Not admitted as a listing: there is nothing to list.
        Err(super::views_unsupported("list_views"))
    }

    async fn namespace_exists(
        &self,
        namespace: CatalogNamespaceName,
    ) -> Result<bool, ConnectorError> {
        self.delegate.namespace_exists(&namespace).await
    }

    async fn list_tables(
        &self,
        namespace: CatalogNamespaceName,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        self.delegate.list_tables(&namespace, bound).await
    }

    async fn table_exists(&self, table: CatalogTableName) -> Result<bool, ConnectorError> {
        self.delegate.table_exists(&table).await
    }

    async fn namespace_exists_for_read(
        &self,
        namespace: CatalogNamespaceName,
        binding: crate::access_binding::IcebergReadBinding,
    ) -> Result<bool, ConnectorError> {
        let context = binding.request_context().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                "HMS read requires its original request context",
            )
        })?;
        let _phase = context
            .admit_selected_io(novarocks_resource_api::SharedDependency::Thrift(
                self.selected.clone(),
            ))
            .await?;
        self.delegate.namespace_exists(&namespace).await
    }
    async fn table_exists_for_read(
        &self,
        table: CatalogTableName,
        binding: crate::access_binding::IcebergReadBinding,
    ) -> Result<bool, ConnectorError> {
        let context = binding.request_context().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                "HMS read requires its original request context",
            )
        })?;
        let _phase = context
            .admit_selected_io(novarocks_resource_api::SharedDependency::Thrift(
                self.selected.clone(),
            ))
            .await?;
        self.delegate.table_exists(&table).await
    }
    async fn load_table_for_read(
        &self,
        table: CatalogTableName,
        binding: crate::access_binding::IcebergReadBinding,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, ConnectorError> {
        self.observe_table_for_read(table, binding, super::SnapshotLoading::All)
            .await
            .map_err(Into::into)
    }

    async fn observe_table_for_read(
        &self,
        table: CatalogTableName,
        binding: crate::access_binding::IcebergReadBinding,
        _snapshots: super::SnapshotLoading,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, super::TableLoadError> {
        let context = binding.request_context().cloned().ok_or_else(|| {
            ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                "HMS read requires its original request context",
            )
        })?;
        let _phase = context
            .admit_selected_io(novarocks_resource_api::SharedDependency::Thrift(
                self.selected.clone(),
            ))
            .await?;
        // The Thrift call stays admitted for this request. The upstream catalog
        // reads metadata through its own catalog-level FileIO, so these reads
        // are outside the request's storage admission and accounting; this is
        // an accepted fallback of the read-only HMS entry (ADR-0216).
        self.delegate.load_table(&table).await.map(|table| {
            crate::loaded_table::IcebergLoadedTable::new(
                table,
                crate::loaded_table::IcebergAccessDelegation::static_binding(),
            )
        })
    }
    async fn load_table(
        &self,
        table: CatalogTableName,
    ) -> Result<crate::loaded_table::IcebergLoadedTable, ConnectorError> {
        self.delegate
            .load_table(&table)
            .await
            .map_err(ConnectorError::from)
            .map(|table| {
                crate::loaded_table::IcebergLoadedTable::new(
                    table,
                    crate::loaded_table::IcebergAccessDelegation::static_binding(),
                )
            })
    }

    async fn view_exists_for_request(
        &self,
        view: CatalogTableName,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<bool, ConnectorError> {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        context.check_active()?;
        self.view_exists(view).await
    }

    async fn load_view_document_for_request(
        &self,
        view: CatalogTableName,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError> {
        use novarocks_connector_api::connector::ConnectorOperationControl;
        context.check_active()?;
        self.load_view_document(view).await
    }

    async fn view_exists(&self, _view: CatalogTableName) -> Result<bool, ConnectorError> {
        Err(super::views_unsupported("view_exists"))
    }

    async fn list_views(
        &self,
        _namespace: CatalogNamespaceName,
        _bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        Err(super::views_unsupported("list_views"))
    }

    async fn load_view_document(
        &self,
        _view: CatalogTableName,
    ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError> {
        Err(super::views_unsupported("load_view"))
    }

    async fn anchor_written_metadata(
        &self,
        _table: CatalogTableName,
        _metadata_location: Arc<str>,
    ) -> CatalogOutcome<CatalogTableName> {
        CatalogOutcome::Unsupported(
            self.refuse_operation(CatalogOperation::AnchorWrittenMetadata, _table),
        )
    }
}
