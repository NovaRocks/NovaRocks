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

use novarocks_connector_types::{
    ConnectorClassifiedViewPage, ConnectorCurrentView, ConnectorMvInventoryTablePage,
    ConnectorMvStorageReferenceSearch, ConnectorNamespaceOccupancy, ConnectorObjectKind,
    ConnectorStorageTableIdentifier, ConnectorViewCapabilities, ConnectorViewListPage,
    ConnectorViewMetadataValue,
};
use std::sync::Arc;

use super::{
    CatalogConnectorBinding, ConnectorError, ConnectorErrorKind, ConnectorNamespaceIdentity,
    ConnectorRequestContext, ConnectorViewDefinition, ConnectorViewIdentity,
    LocalConnectorBindingEpoch,
};

#[derive(Clone)]
pub struct ConnectorViewRequest {
    pub view: ConnectorViewIdentity,
    pub context: ConnectorRequestContext,
}

/// Enumerate one namespace's views. The connector returns the complete listing
/// and uses `page_size` only as a pagination request.
#[derive(Clone)]
pub struct ConnectorListViewsRequest {
    pub namespace: ConnectorNamespaceIdentity,
    pub page_size: super::ConnectorListingPageSize,
    pub context: ConnectorRequestContext,
}

/// The original template and the version written by a confirmed column comment.
#[derive(Clone, Debug)]
pub struct ConnectorMvViewVersionChange {
    pub view_uuid: [u8; 16],
    pub storage_table: ConnectorStorageTableIdentifier,
    pub template_version_id: i32,
    pub committed_version_id: i32,
    pub view_operation_id: super::ConnectorMutationOperationId,
    confirmation: Arc<super::ConnectorProcessLocalPayload>,
}

impl ConnectorMvViewVersionChange {
    pub fn new(
        view_uuid: [u8; 16],
        storage_table: ConnectorStorageTableIdentifier,
        template_version_id: i32,
        committed_version_id: i32,
        view_operation_id: super::ConnectorMutationOperationId,
        confirmation: super::ConnectorProcessLocalPayload,
    ) -> Self {
        Self {
            view_uuid,
            storage_table,
            template_version_id,
            committed_version_id,
            view_operation_id,
            confirmation: Arc::new(confirmation),
        }
    }

    pub fn confirmation(&self) -> &super::ConnectorProcessLocalPayload {
        &self.confirmation
    }
}

impl PartialEq for ConnectorMvViewVersionChange {
    fn eq(&self, other: &Self) -> bool {
        self.view_uuid == other.view_uuid
            && self.storage_table == other.storage_table
            && self.template_version_id == other.template_version_id
            && self.committed_version_id == other.committed_version_id
            && self.view_operation_id == other.view_operation_id
            && Arc::ptr_eq(&self.confirmation, &other.confirmation)
    }
}

impl Eq for ConnectorMvViewVersionChange {}

/// Discovery can tolerate a moving page boundary. A destructive operation
/// needs one complete response and must reject any continuation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorListingMode {
    /// None starts pagination. Some replays the connector's opaque token.
    Page(Option<Arc<str>>),
    /// Request the whole list without pagination parameters.
    Complete,
}

#[derive(Clone)]
pub struct ConnectorMvInventoryTablePageRequest {
    pub listing: super::ConnectorListTablesRequest,
    pub mode: ConnectorListingMode,
}

#[derive(Clone)]
pub struct ConnectorMvStorageReferenceRequest {
    pub storage: super::ConnectorTableIdentity,
    pub context: ConnectorRequestContext,
}

#[derive(Clone)]
pub struct ConnectorViewPageRequest {
    pub listing: ConnectorListViewsRequest,
    pub mode: ConnectorListingMode,
}

/// One completed view observation, fenced to its original control generation.
/// No future, schema observer, callback, or capacity author crosses this value.
pub struct ConnectorViewPreparation {
    owner: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    facts: Box<dyn std::any::Any + Send + Sync>,
}
impl ConnectorViewPreparation {
    pub fn new<T: std::any::Any + Send + Sync>(
        owner: &CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        facts: T,
    ) -> Self {
        Self {
            owner: owner.clone(),
            incarnation,
            facts: Box::new(facts),
        }
    }
    pub fn into_facts<T: std::any::Any + Send + Sync>(
        self,
        owner: &CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
    ) -> Result<T, ConnectorError> {
        if &self.owner != owner || self.incarnation != incarnation {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "view preparation belongs to another connector control generation",
            ));
        }
        self.facts.downcast::<T>().map(|facts| *facts).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "view preparation belongs to another connector author",
            )
        })
    }
}
impl std::fmt::Debug for ConnectorViewPreparation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectorViewPreparation")
            .field("owner", &self.owner)
            .field("incarnation", &self.incarnation)
            .finish_non_exhaustive()
    }
}
pub type ConnectorViewPreparationFuture<'a> =
    futures::future::BoxFuture<'a, Result<ConnectorViewPreparation, ConnectorError>>;

pub trait ConnectorViewMetadata: Send + Sync {
    fn descriptor(&self) -> &CatalogConnectorBinding;

    fn incarnation(&self) -> LocalConnectorBindingEpoch;

    fn view_capabilities(
        &self,
        _context: ConnectorRequestContext,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorViewCapabilities, ConnectorError>> {
        Box::pin(async { Err(unsupported_view_observation()) })
    }

    fn preview_materialized_view_definition(
        &self,
        _definition: &ConnectorViewDefinition,
        _storage_table: &ConnectorStorageTableIdentifier,
        _context: &ConnectorRequestContext,
    ) -> Result<Arc<[super::ConnectorViewColumn]>, ConnectorError> {
        Err(unsupported_view_observation())
    }

    fn preflight_materialized_view_replace(
        &self,
        _operation: super::ConnectorMaterializedViewMutation,
        _context: ConnectorRequestContext,
    ) -> futures::future::BoxFuture<'_, Result<Arc<[super::ConnectorViewColumn]>, ConnectorError>>
    {
        Box::pin(async { Err(unsupported_view_observation()) })
    }

    fn current_view(
        &self,
        _request: ConnectorViewRequest,
    ) -> futures::future::BoxFuture<'_, Result<Option<ConnectorCurrentView>, ConnectorError>> {
        Box::pin(async { Err(unsupported_view_observation()) })
    }

    fn list_view_page(
        &self,
        _request: ConnectorViewPageRequest,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorViewListPage, ConnectorError>> {
        Box::pin(async { Err(unsupported_view_observation()) })
    }

    fn classify_view_page(
        &self,
        _request: ConnectorViewPageRequest,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorClassifiedViewPage, ConnectorError>> {
        Box::pin(async { Err(unsupported_view_observation()) })
    }

    /// Unfiltered original table names for explicit MV storage inventory.
    /// This page never substitutes for ordinary listing or grants deletion.
    fn list_mv_inventory_table_page(
        &self,
        _request: ConnectorMvInventoryTablePageRequest,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorMvInventoryTablePage, ConnectorError>> {
        Box::pin(async { Err(unsupported_view_observation()) })
    }

    /// Fresh identity of one table in the raw MV inventory.
    fn observe_mv_inventory_table_id(
        &self,
        _request: super::ConnectorTableRequest,
    ) -> futures::future::BoxFuture<'_, Result<super::ConnectorTableObjectId, ConnectorError>> {
        Box::pin(async { Err(unsupported_view_observation()) })
    }

    /// The connector visits the actual complete namespace and view domains of
    /// the original catalog binding. Connector, pagination, authorization, or
    /// identification failure cannot yield CompleteNoReference.
    fn find_mv_storage_reference(
        &self,
        _request: ConnectorMvStorageReferenceRequest,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorMvStorageReferenceSearch, ConnectorError>>
    {
        Box::pin(async { Err(unsupported_view_observation()) })
    }

    fn view_exists(&self, request: ConnectorViewRequest) -> Result<bool, ConnectorError>;

    /// Identify a view by name independently of its SQL dialect and definition.
    /// None means the view is absent. An unclassifiable view returns an error.
    fn classify_view(
        &self,
        request: ConnectorViewRequest,
    ) -> Result<Option<ConnectorObjectKind>, ConnectorError>;

    /// Identify the original object for an ownership change without interpreting its SQL.
    fn identify_view(
        &self,
        _request: ConnectorViewRequest,
    ) -> Result<Option<(ConnectorObjectKind, [u8; 16])>, ConnectorError> {
        Err(unsupported_view_observation())
    }

    /// Enumerate and classify all views in the namespace before returning any.
    fn list_classified_views(
        &self,
        request: ConnectorListViewsRequest,
    ) -> Result<Vec<(ConnectorViewIdentity, ConnectorObjectKind)>, ConnectorError>;

    fn load_view(
        &self,
        request: ConnectorViewRequest,
        creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorViewMetadataValue,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    >;

    /// Await only the original connector I/O. Synchronous creation observers
    /// are borrowed after this completes, never across an await or sync fallback.
    fn prepare_view(&self, request: ConnectorViewRequest) -> ConnectorViewPreparationFuture<'_> {
        Box::pin(async move {
            let _ = request;
            Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "connector view metadata does not support asynchronous preparation",
            ))
        })
    }

    fn create_prepared_view(
        &self,
        preparation: ConnectorViewPreparation,
        creation: &mut super::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorViewMetadataValue,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        let _ = (preparation, creation);
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "connector view metadata does not support prepared schema creation",
        )
        .into())
    }

    /// Project only requested discovery facts from one original view version.
    fn discover_view_async(
        &self,
        _request: ConnectorViewRequest,
        _projection: super::DiscoveryProjection,
        _cpu: Arc<dyn super::ConnectorMetadataCpuPort>,
    ) -> futures::future::BoxFuture<'_, Result<super::DiscoveredRelation, ConnectorError>> {
        Box::pin(async {
            Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "connector does not expose view discovery metadata",
            ))
        })
    }

    fn list_views(
        &self,
        request: ConnectorListViewsRequest,
    ) -> Result<Vec<ConnectorViewIdentity>, ConnectorError>;

    /// Probe physical occupancy, including private storage, without exposing names.
    fn namespace_occupancy_async(
        &self,
        _request: ConnectorListViewsRequest,
        _cpu: Arc<dyn super::ConnectorMetadataCpuPort>,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorNamespaceOccupancy, ConnectorError>> {
        Box::pin(async { Err(unsupported_view_observation()) })
    }

    /// Enumerate with the same request facts without a synchronous bridge.
    /// Connectors must explicitly support this path; there is no sync fallback.
    fn list_views_async(
        &self,
        request: ConnectorListViewsRequest,
        cpu: Arc<dyn super::ConnectorMetadataCpuPort>,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorViewIdentity>, ConnectorError>> {
        Box::pin(async move {
            let _ = (request, cpu);
            Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "connector view metadata does not support asynchronous listing",
            ))
        })
    }
}

fn unsupported_view_observation() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "connector does not expose catalog view observation",
    )
}

pub(crate) fn validate_view_metadata_owner(
    descriptor: &CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    capability: &dyn ConnectorViewMetadata,
) -> Result<(), ConnectorError> {
    if capability.descriptor() != descriptor || capability.incarnation() != incarnation {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "connector view metadata capability owner does not match its control binding generation",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::connector::{CatalogName, ConnectorName, ConnectorViewDialect};

    struct ViewCapability {
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        list_calls: std::sync::atomic::AtomicUsize,
    }

    impl ConnectorViewMetadata for ViewCapability {
        fn classify_view(
            &self,
            _: ConnectorViewRequest,
        ) -> Result<Option<ConnectorObjectKind>, ConnectorError> {
            Ok(None)
        }

        fn list_classified_views(
            &self,
            request: ConnectorListViewsRequest,
        ) -> Result<Vec<(ConnectorViewIdentity, ConnectorObjectKind)>, ConnectorError> {
            self.list_views(request).map(|views| {
                views
                    .into_iter()
                    .map(|view| (view, ConnectorObjectKind::View))
                    .collect()
            })
        }

        fn descriptor(&self) -> &CatalogConnectorBinding {
            &self.descriptor
        }

        fn incarnation(&self) -> LocalConnectorBindingEpoch {
            self.incarnation
        }

        fn view_exists(&self, _: ConnectorViewRequest) -> Result<bool, ConnectorError> {
            Ok(false)
        }

        fn load_view(
            &self,
            _: ConnectorViewRequest,
            _: &mut crate::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorViewMetadataValue,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            Err(ConnectorError::new(ConnectorErrorKind::NotFound, "missing view").into())
        }

        fn list_views(
            &self,
            _: ConnectorListViewsRequest,
        ) -> Result<Vec<ConnectorViewIdentity>, ConnectorError> {
            self.list_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Vec::new())
        }
    }

    pub(super) fn descriptor() -> CatalogConnectorBinding {
        CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").expect("connector name"),
            catalog_name: CatalogName::parse("catalog").expect("catalog name"),
        }
    }

    pub(super) fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("valid connector request context")
    }

    pub(super) fn identity() -> ConnectorViewIdentity {
        ConnectorViewIdentity {
            catalog_name: CatalogName::parse("catalog").expect("catalog name"),
            namespace: Arc::from("db"),
            view: Arc::from("v"),
        }
    }

    pub(super) fn definition() -> ConnectorViewDefinition {
        ConnectorViewDefinition {
            dialect: ConnectorViewDialect::Trino,
            raw_sql: Arc::from("SELECT 1 AS c"),
            default_catalog: Some(Arc::from("catalog")),
            default_namespace: Arc::from("db"),
            columns: vec![crate::connector::ConnectorViewColumn {
                name: "c".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow_schema::DataType::Int64,
                    true,
                ),
            }]
            .into(),
        }
    }

    #[test]
    fn spi5b_view_metadata_canonicalizes_properties() {
        let value = ConnectorViewMetadataValue::try_new(
            novarocks_connector_types::ViewExecutionMode::Invoker,
            identity(),
            definition(),
            "same-observed-version".into(),
            None,
            Some(Arc::from("comment")),
            vec![
                (Arc::from("z"), Arc::from("2")),
                (Arc::from("a"), Arc::from("1")),
            ],
        )
        .expect("valid view metadata");

        assert_eq!(value.properties[0].0.as_ref(), "a");
        assert_eq!(value.properties[1].0.as_ref(), "z");
    }

    #[test]
    fn spi5b_view_metadata_rejects_duplicate_properties() {
        let error = ConnectorViewMetadataValue::try_new(
            novarocks_connector_types::ViewExecutionMode::Invoker,
            identity(),
            definition(),
            "same-observed-version".into(),
            None,
            None,
            vec![
                (Arc::from("a"), Arc::from("1")),
                (Arc::from("a"), Arc::from("2")),
            ],
        )
        .expect_err("duplicate properties are corrupt connector data");

        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5b_view_metadata_keeps_an_omitted_standard_default_catalog() {
        let mut definition = definition();
        definition.default_catalog = None;
        let value = ConnectorViewMetadataValue::try_new(
            novarocks_connector_types::ViewExecutionMode::Invoker,
            identity(),
            definition,
            "same-observed-version".into(),
            None,
            None,
            Vec::new(),
        )
        .expect("standard view metadata may omit its default catalog");

        assert_eq!(value.definition.default_catalog, None);
    }

    #[test]
    fn spi5b_view_metadata_rejects_a_different_generation_owner() {
        let descriptor = descriptor();
        let expected_incarnation =
            novarocks_connector_types::testkit::local_connector_binding_epoch();
        let capability = ViewCapability {
            descriptor: descriptor.clone(),
            incarnation: novarocks_connector_types::testkit::local_connector_binding_epoch(),
            list_calls: std::sync::atomic::AtomicUsize::new(0),
        };

        let error = validate_view_metadata_owner(&descriptor, expected_incarnation, &capability)
            .expect_err("view capability must belong to the exact control generation");

        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }

    struct NoListingCpu;
    impl crate::connector::ConnectorMetadataCpuPort for NoListingCpu {
        fn submit_metadata_in(
            &self,
            _: &mut Option<crate::connector::ConnectorMetadataCpuInput>,
        ) -> Result<(), ConnectorError> {
            panic!("the unsupported default cannot submit a CPU phase")
        }
        fn poll_finished(
            &self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), ConnectorError>> {
            panic!("no submitted phase")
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

    #[tokio::test]
    async fn asynchronous_view_listing_requires_explicit_connector_support() {
        let capability = ViewCapability {
            descriptor: descriptor(),
            incarnation: novarocks_connector_types::testkit::local_connector_binding_epoch(),
            list_calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let request = ConnectorListViewsRequest {
            namespace: ConnectorNamespaceIdentity {
                catalog_name: capability.descriptor.catalog_name.clone(),
                namespace: Arc::from("db"),
            },
            page_size: crate::connector::ConnectorListingPageSize::DEFAULT,
            context: context(),
        };
        let error = capability
            .list_views_async(request, Arc::new(NoListingCpu))
            .await
            .expect_err("a synchronous capability is not an async listing implementation");
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert_eq!(
            capability
                .list_calls
                .load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the default must not call a synchronous connector or fabricate an empty listing"
        );
    }
}

#[cfg(test)]
mod declaration_tests {
    use super::*;
    use arrow_schema::{DataType, Field};
    use novarocks_scalar_types::FunctionValueType;

    fn metadata(
        definition: ConnectorViewDefinition,
        version: &str,
    ) -> Result<ConnectorViewMetadataValue, ConnectorError> {
        ConnectorViewMetadataValue::try_new(
            novarocks_connector_types::ViewExecutionMode::Invoker,
            super::tests::identity(),
            definition,
            version.into(),
            None,
            None,
            Vec::new(),
        )
    }

    #[test]
    fn public_name_and_complete_type_have_one_declaration_author() {
        let value = metadata(super::tests::definition(), "version-1").unwrap();
        assert_eq!(value.version.as_ref(), "version-1");
        assert_eq!(value.definition.columns[0].name.as_ref(), "c");
        assert_eq!(
            value.definition.columns[0].value_type,
            FunctionValueType::new(DataType::Int64, true)
        );
    }

    #[test]
    fn malformed_version_or_declared_header_is_corrupt_without_a_schema_guess() {
        assert_eq!(
            metadata(super::tests::definition(), "").unwrap_err().kind(),
            ConnectorErrorKind::CorruptData
        );
        let mut definition = super::tests::definition();
        definition.columns = Vec::new().into();
        assert_eq!(
            metadata(definition, "v").unwrap_err().kind(),
            ConnectorErrorKind::CorruptData
        );
        let mut definition = super::tests::definition();
        let mut column = definition.columns[0].clone();
        column.name = "".into();
        definition.columns = vec![column].into();
        assert_eq!(
            metadata(definition, "v").unwrap_err().kind(),
            ConnectorErrorKind::CorruptData
        );
        let mut definition = super::tests::definition();
        let mut second = definition.columns[0].clone();
        second.name = "C".into();
        definition.columns = vec![definition.columns[0].clone(), second].into();
        assert_eq!(
            metadata(definition, "v").unwrap_err().kind(),
            ConnectorErrorKind::CorruptData
        );
    }

    #[test]
    fn view_metadata_preserves_large_definitions_and_nested_types() {
        let mut definition = super::tests::definition();
        let value_type = FunctionValueType::new(
            DataType::Struct(
                vec![Arc::new(Field::new(
                    "nested_field".repeat(64),
                    DataType::Int32,
                    true,
                ))]
                .into(),
            ),
            true,
        );
        definition.columns = vec![super::super::ConnectorViewColumn {
            name: "c".into(),
            value_type,
        }]
        .into();
        definition.raw_sql = format!("SELECT 1 /*{}*/", "a".repeat(66 << 20)).into();
        let original = definition.clone();
        let result = metadata(definition, "v").unwrap();
        assert_eq!(result.definition.raw_sql, original.raw_sql);
        assert_eq!(
            result.definition.columns[0].value_type,
            original.columns[0].value_type
        );
        assert_eq!(result.version.as_ref(), "v");
    }

    #[test]
    fn prepared_facts_cannot_cross_a_control_generation_or_connector_author() {
        let owner = super::tests::descriptor();
        let epoch = novarocks_connector_types::testkit::local_connector_binding_epoch();
        assert_eq!(
            ConnectorViewPreparation::new(&owner, epoch, 42_u64)
                .into_facts::<u64>(&owner, epoch)
                .unwrap(),
            42
        );
        assert_eq!(
            ConnectorViewPreparation::new(&owner, epoch, 42_u64)
                .into_facts::<u64>(
                    &owner,
                    novarocks_connector_types::testkit::local_connector_binding_epoch()
                )
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest
        );
        assert_eq!(
            ConnectorViewPreparation::new(&owner, epoch, 42_u64)
                .into_facts::<String>(&owner, epoch)
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest
        );
    }
}
