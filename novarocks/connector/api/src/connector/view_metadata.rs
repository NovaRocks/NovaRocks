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

use std::sync::Arc;

use super::{
    ConnectorError, ConnectorErrorKind, ConnectorInstanceDescriptor, ConnectorNamespaceIdentity,
    ConnectorRequestContext, ConnectorViewDefinition, ConnectorViewIdentity, ProviderBindingEpoch,
};

#[derive(Clone)]
pub struct ConnectorViewRequest {
    pub view: ConnectorViewIdentity,
    pub context: ConnectorRequestContext,
}

/// Enumerate one namespace's views. The provider returns the complete listing
/// and uses `page_size` only as a pagination request.
#[derive(Clone)]
pub struct ConnectorListViewsRequest {
    pub namespace: ConnectorNamespaceIdentity,
    pub page_size: super::ConnectorListingPageSize,
    pub context: ConnectorRequestContext,
}

/// First registered relation in the namespace's physical table and view lists.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorNamespaceOccupancy {
    Empty,
    PublicRelation,
    PrivateMvStorage,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorStorageTableIdentifier {
    pub namespace: Arc<[Arc<str>]>,
    pub name: Arc<str>,
    pub catalog: Option<Arc<str>>,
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

/// Effective endpoints of the bound catalog session and the local declaration
/// that its server persists a storage-table identifier on view versions.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectorViewCapabilities {
    pub list: bool,
    pub load: bool,
    pub create: bool,
    pub commit: bool,
    pub drop: bool,
    pub rename: bool,
    pub storage_table: bool,
}

/// A load can identify a view even if its SQL definition cannot be consumed
/// locally. In particular, a foreign dialect never prevents metadata DDL.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorCurrentView {
    pub identity: ConnectorViewIdentity,
    pub version: ConnectorIcebergViewVersion,
    pub version_timestamp_ms: Option<i64>,
    pub kind: ConnectorObjectKind,
    pub storage_catalog_present: bool,
    pub metadata: Result<ConnectorViewMetadataValue, ConnectorError>,
}

#[derive(Clone)]
pub struct ConnectorMvInventoryTablePageRequest {
    pub listing: super::ConnectorListTablesRequest,
    pub page_token: Option<Arc<str>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorMvInventoryTablePage {
    pub tables: Vec<super::ConnectorTableIdentity>,
    pub next_page_token: Option<Arc<str>>,
}

#[derive(Clone)]
pub struct ConnectorMvStorageReferenceRequest {
    pub storage: super::ConnectorTableIdentity,
    pub context: ConnectorRequestContext,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorMvStorageReferenceSearch {
    Referenced {
        /// Exact provider components, including namespaces SQL cannot address.
        namespace: Arc<[Arc<str>]>,
        view: Arc<str>,
        version: ConnectorIcebergViewVersion,
    },
    CompleteNoReference,
}

#[derive(Clone)]
pub struct ConnectorViewPageRequest {
    pub listing: ConnectorListViewsRequest,
    pub page_token: Option<Arc<str>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorViewListPage {
    pub views: Vec<ConnectorViewIdentity>,
    /// Absence is the original terminal page. A failed page has no token.
    pub next_page_token: Option<Arc<str>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorClassifiedViewEntry {
    pub view: ConnectorViewIdentity,
    pub kind: Result<ConnectorObjectKind, ConnectorError>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorClassifiedViewPage {
    pub views: Vec<ConnectorClassifiedViewEntry>,
    pub next_page_token: Option<Arc<str>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorObjectKind {
    Table,
    View,
    MaterializedView {
        storage_table: ConnectorStorageTableIdentifier,
    },
}

/// The original Iceberg view object and numeric version. Its declaration
/// version token is retained separately because Iceberg can reuse a version ID.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorIcebergViewVersion {
    pub uuid: [u8; 16],
    pub version_id: i32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
// Design: ADR-0218 (docs/adr/ADR-0218-sql-output-declarations-and-stored-view-analysis.md)
pub struct ConnectorViewMetadataValue {
    pub identity: ConnectorViewIdentity,
    pub definition: ConnectorViewDefinition,
    /// Immutable provider identity for the same observed definition/schema.
    pub version: Arc<str>,
    pub iceberg_version: Option<ConnectorIcebergViewVersion>,
    pub comment: Option<Arc<str>>,
    pub properties: Vec<(Arc<str>, Arc<str>)>,
}

impl ConnectorViewMetadataValue {
    pub fn try_new(
        identity: ConnectorViewIdentity,
        definition: ConnectorViewDefinition,
        version: Arc<str>,
        iceberg_version: Option<ConnectorIcebergViewVersion>,
        comment: Option<Arc<str>>,
        mut properties: Vec<(Arc<str>, Arc<str>)>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        definition
            .validate_output_declaration()
            .map_err(|message| ConnectorError::new(ConnectorErrorKind::CorruptData, message))?;
        if version.is_empty()
            || definition.raw_sql.is_empty()
            || definition.default_namespace.is_empty()
            || definition
                .default_catalog
                .as_ref()
                .is_some_and(|catalog| catalog.is_empty())
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "connector view metadata contains an empty definition source or context",
            ));
        }
        properties.sort_by(|left, right| left.0.cmp(&right.0));
        if properties
            .windows(2)
            .any(|pair| pair[0].0.as_ref() == pair[1].0.as_ref())
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "connector view metadata contains duplicate property keys",
            ));
        }
        let bytes = [
            identity.namespace.len(),
            identity.view.len(),
            version.len(),
            iceberg_version.as_ref().map_or(0, std::mem::size_of_val),
            definition.raw_sql.len(),
            definition
                .default_catalog
                .as_ref()
                .map_or(0, |value| value.len()),
            definition.default_namespace.len(),
            definition
                .columns
                .len()
                .saturating_mul(std::mem::size_of::<super::ConnectorViewColumn>()),
            definition.columns.iter().fold(0usize, |bytes, column| {
                bytes.saturating_add(column.name.len())
            }),
            comment.as_ref().map_or(0, |value| value.len()),
            properties.iter().fold(0usize, |bytes, (key, value)| {
                bytes.saturating_add(key.len()).saturating_add(value.len())
            }),
        ]
        .into_iter()
        .fold(0usize, usize::saturating_add);
        let bytes = definition.columns.iter().try_fold(bytes, |bytes, column| {
            novarocks_scalar_types::owned_resources::type_representation::function_value_type_retained_bytes(
                &column.value_type,
            ).and_then(|value| bytes.checked_add(value))
        }).ok_or_else(|| ConnectorError::new(ConnectorErrorKind::ResourceExhausted,
            "connector view type representation byte count overflow"))?;
        if bytes > context.max_total_payload_bytes() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "connector view metadata exceeds request total payload budget",
            ));
        }
        Ok(Self {
            identity,
            definition,
            version,
            iceberg_version,
            comment,
            properties,
        })
    }
}

/// One completed view observation, fenced to its original control generation.
/// No future, schema observer, callback, or capacity author crosses this value.
pub struct ConnectorViewPreparation {
    owner: ConnectorInstanceDescriptor,
    incarnation: ProviderBindingEpoch,
    facts: Box<dyn std::any::Any + Send + Sync>,
}
impl ConnectorViewPreparation {
    pub fn new<T: std::any::Any + Send + Sync>(
        owner: &ConnectorInstanceDescriptor,
        incarnation: ProviderBindingEpoch,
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
        owner: &ConnectorInstanceDescriptor,
        incarnation: ProviderBindingEpoch,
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
                "view preparation belongs to another provider author",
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
    fn descriptor(&self) -> &ConnectorInstanceDescriptor;

    fn incarnation(&self) -> ProviderBindingEpoch;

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

    /// The provider visits the actual complete namespace and view domains of
    /// the original catalog binding. Provider, pagination, authorization, or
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
        novarocks_connector_types::PureProviderCompileError<ConnectorError>,
    >;

    /// Await only the original provider I/O. Synchronous creation observers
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
        novarocks_connector_types::PureProviderCompileError<ConnectorError>,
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
        _cpu: Arc<dyn super::ProviderMetadataCpuPort>,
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
        _cpu: Arc<dyn super::ProviderMetadataCpuPort>,
    ) -> futures::future::BoxFuture<'_, Result<ConnectorNamespaceOccupancy, ConnectorError>> {
        Box::pin(async { Err(unsupported_view_observation()) })
    }

    /// Enumerate with the same request facts without a synchronous bridge.
    /// Providers must explicitly support this path; there is no sync fallback.
    fn list_views_async(
        &self,
        request: ConnectorListViewsRequest,
        cpu: Arc<dyn super::ProviderMetadataCpuPort>,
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
    descriptor: &ConnectorInstanceDescriptor,
    incarnation: ProviderBindingEpoch,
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
    use crate::connector::{ConnectorInstanceId, ConnectorProviderId, ConnectorViewDialect};

    struct ViewCapability {
        descriptor: ConnectorInstanceDescriptor,
        incarnation: ProviderBindingEpoch,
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

        fn descriptor(&self) -> &ConnectorInstanceDescriptor {
            &self.descriptor
        }

        fn incarnation(&self) -> ProviderBindingEpoch {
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
            novarocks_connector_types::PureProviderCompileError<ConnectorError>,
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

    pub(super) fn descriptor() -> ConnectorInstanceDescriptor {
        ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("iceberg").expect("provider ID"),
            instance_id: ConnectorInstanceId::parse("catalog").expect("instance ID"),
        }
    }

    pub(super) fn context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            crate::connector::ConnectorStopOwner::new().view(),
            1024,
            1024,
        )
        .expect("valid connector request context")
    }

    pub(super) fn identity() -> ConnectorViewIdentity {
        ConnectorViewIdentity {
            instance_id: ConnectorInstanceId::parse("catalog").expect("instance ID"),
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
            identity(),
            definition(),
            "same-observed-version".into(),
            None,
            Some(Arc::from("comment")),
            vec![
                (Arc::from("z"), Arc::from("2")),
                (Arc::from("a"), Arc::from("1")),
            ],
            &context(),
        )
        .expect("valid view metadata");

        assert_eq!(value.properties[0].0.as_ref(), "a");
        assert_eq!(value.properties[1].0.as_ref(), "z");
    }

    #[test]
    fn spi5b_view_metadata_rejects_duplicate_properties() {
        let error = ConnectorViewMetadataValue::try_new(
            identity(),
            definition(),
            "same-observed-version".into(),
            None,
            None,
            vec![
                (Arc::from("a"), Arc::from("1")),
                (Arc::from("a"), Arc::from("2")),
            ],
            &context(),
        )
        .expect_err("duplicate properties are corrupt provider data");

        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
    }

    #[test]
    fn spi5b_view_metadata_keeps_an_omitted_standard_default_catalog() {
        let mut definition = definition();
        definition.default_catalog = None;
        let value = ConnectorViewMetadataValue::try_new(
            identity(),
            definition,
            "same-observed-version".into(),
            None,
            None,
            Vec::new(),
            &context(),
        )
        .expect("standard view metadata may omit its default catalog");

        assert_eq!(value.definition.default_catalog, None);
    }

    #[test]
    fn spi5b_view_metadata_rejects_a_different_generation_owner() {
        let descriptor = descriptor();
        let expected_incarnation = novarocks_connector_types::testkit::provider_binding_epoch();
        let capability = ViewCapability {
            descriptor: descriptor.clone(),
            incarnation: novarocks_connector_types::testkit::provider_binding_epoch(),
            list_calls: std::sync::atomic::AtomicUsize::new(0),
        };

        let error = validate_view_metadata_owner(&descriptor, expected_incarnation, &capability)
            .expect_err("view capability must belong to the exact control generation");

        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }

    struct NoListingCpu;
    impl crate::connector::ProviderMetadataCpuPort for NoListingCpu {
        fn submit_metadata_in(
            &self,
            _: &mut Option<crate::connector::ProviderMetadataCpuInput>,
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
    async fn asynchronous_view_listing_requires_explicit_provider_support() {
        let capability = ViewCapability {
            descriptor: descriptor(),
            incarnation: novarocks_connector_types::testkit::provider_binding_epoch(),
            list_calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let request = ConnectorListViewsRequest {
            namespace: ConnectorNamespaceIdentity {
                instance_id: capability.descriptor.instance_id.clone(),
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
            "the default must not call a synchronous provider or fabricate an empty listing"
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
            super::tests::identity(),
            definition,
            version.into(),
            None,
            None,
            Vec::new(),
            &super::tests::context(),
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
    fn original_payload_budget_includes_complete_nested_type_backing() {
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
        assert_eq!(
            metadata(definition, "v").unwrap_err().kind(),
            ConnectorErrorKind::ResourceExhausted
        );
    }

    #[test]
    fn prepared_facts_cannot_cross_a_control_generation_or_provider_author() {
        let owner = super::tests::descriptor();
        let epoch = novarocks_connector_types::testkit::provider_binding_epoch();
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
                    novarocks_connector_types::testkit::provider_binding_epoch()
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
