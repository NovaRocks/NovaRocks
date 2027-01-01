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

//! Registered Paimon roles with explicitly suspended capabilities.
use crate::CONNECTOR_NAME;
use futures::future::BoxFuture;
use novarocks_config_declaration::{
    CatalogDeclarationSet, CatalogPropertyDeclaration, Component, DefaultPolicy, Policy, Recovery,
    ValueSyntax,
};
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogProperties, ConnectorError,
    ConnectorErrorKind, ConnectorExactSemanticRevision, ConnectorName, ConnectorNamespaceIdentity,
    ConnectorReadReferenceFacts, ConnectorReadSelector, ConnectorScanHandle, ConnectorTableHandle,
    ConnectorTableIdentity, LocalConnectorBinding, LocalConnectorBindingEpoch,
};
use std::sync::Arc;
pub const PAIMON_CATALOG_TYPE_KEY: &str = "paimon.catalog.type";
pub const PAIMON_WAREHOUSE_KEY: &str = "warehouse";
const PAIMON_FILESYSTEM_BINDING: &str = "filesystem";

const COMPONENT: Component = Component {
    name: env!("CARGO_PKG_NAME"),
    issue: None,
};
const SUSPENSION_RECOVERY: Recovery = Recovery(
    "Resume Paimon reads after verifying authorized paimon-rust I/O and distributed reads (ADR-0483)",
);

const fn storage_property(
    key: &'static str,
    description: &'static str,
    sensitive: bool,
    syntax: ValueSyntax,
) -> CatalogPropertyDeclaration {
    CatalogPropertyDeclaration {
        key,
        catalog_kinds: &[PAIMON_FILESYSTEM_BINDING],
        policy: Policy::Supported(syntax),
        default: match syntax {
            ValueSyntax::Boolean => DefaultPolicy::Fixed("false"),
            _ => DefaultPolicy::Unavailable,
        },
        sensitive,
        owner: COMPONENT,
        recovery: None,
        description,
    }
}

pub const DECLARATIONS: CatalogDeclarationSet = CatalogDeclarationSet {
    connector: CONNECTOR_NAME,
    owner: COMPONENT,
    properties: &[
        storage_property(
            "fs.s3.enabled",
            "Enable role-local S3 reads",
            false,
            ValueSyntax::Boolean,
        ),
        storage_property(
            "s3.endpoint",
            "Object store endpoint",
            false,
            ValueSyntax::NonEmptyText,
        ),
        storage_property(
            "s3.region",
            "S3 signing region",
            false,
            ValueSyntax::NonEmptyText,
        ),
        storage_property(
            "s3.path-style-access",
            "Use path-style addressing",
            false,
            ValueSyntax::Boolean,
        ),
        storage_property(
            "s3.aws-access-key",
            "Local S3 key",
            true,
            ValueSyntax::NonEmptyText,
        ),
        storage_property(
            "s3.aws-secret-key",
            "Local S3 secret",
            true,
            ValueSyntax::NonEmptyText,
        ),
        storage_property(
            "fs.cache.enabled",
            "Use the installed alluxio page store",
            false,
            ValueSyntax::Boolean,
        ),
        CatalogPropertyDeclaration {
            key: PAIMON_CATALOG_TYPE_KEY,
            catalog_kinds: &[PAIMON_FILESYSTEM_BINDING],
            policy: Policy::Supported(ValueSyntax::Enum(&[PAIMON_FILESYSTEM_BINDING])),
            default: DefaultPolicy::Required,
            sensitive: false,
            owner: COMPONENT,
            recovery: Some(SUSPENSION_RECOVERY),
            description: "File-system catalog projection while execution is suspended",
        },
        CatalogPropertyDeclaration {
            key: PAIMON_WAREHOUSE_KEY,
            catalog_kinds: &[PAIMON_FILESYSTEM_BINDING],
            policy: Policy::Supported(ValueSyntax::NonEmptyText),
            default: DefaultPolicy::Required,
            sensitive: false,
            owner: COMPONENT,
            recovery: Some(SUSPENSION_RECOVERY),
            description: "Warehouse declaration retained for catalog projection",
        },
    ],
};

/// Shared refusal for catalog operations and BE execution binding.
// Design: ADR-0483 (docs/adr/ADR-0483-bound-paimon-reader-dependency-patches.md)
pub fn suspended() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "Paimon connector is suspended pending verification of authorized paimon-rust I/O and distributed reads",
    )
}
use crate::catalog::Catalog as PaimonGenericControl;
impl ConnectorMetadata for PaimonGenericControl {
    fn catalog_name(&self) -> &CatalogName {
        &self.key.catalog_name
    }
    fn list_namespaces(
        &self,
        _request: ConnectorListNamespacesRequest,
    ) -> Result<Vec<ConnectorNamespaceIdentity>, ConnectorError> {
        Err(suspended())
    }
    fn list_namespaces_async(
        &self,
        _request: ConnectorListNamespacesRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorNamespaceIdentity>, ConnectorError>>
    {
        Box::pin(async { Err(suspended()) })
    }
    fn namespace_exists(
        &self,
        _request: ConnectorNamespaceRequest,
    ) -> Result<bool, ConnectorError> {
        Err(suspended())
    }
    fn namespace_exists_async(
        &self,
        _request: ConnectorNamespaceRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, ConnectorError>> + Send + '_>,
    > {
        Box::pin(async { Err(suspended()) })
    }
    fn table_exists(&self, _request: ConnectorTableRequest) -> Result<bool, ConnectorError> {
        Err(suspended())
    }
    fn table_exists_async(
        &self,
        _request: ConnectorTableRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, ConnectorError>> + Send + '_>,
    > {
        Box::pin(async { Err(suspended()) })
    }
    fn list_tables(
        &self,
        _request: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
        Err(suspended())
    }
    fn list_tables_async(
        &self,
        _request: ConnectorListTablesRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorTableIdentity>, ConnectorError>> {
        Box::pin(async { Err(suspended()) })
    }
    fn discover_table_async(
        &self,
        _request: ConnectorTableRequest,
        _projection: novarocks_connector_api::connector::DiscoveryProjection,
        _cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> BoxFuture<'_, Result<novarocks_connector_api::connector::DiscoveredRelation, ConnectorError>>
    {
        Box::pin(async { Err(suspended()) })
    }

    fn prepare_table(
        &self,
        _request: ConnectorTableRequest,
    ) -> novarocks_connector_api::connector::ConnectorTablePreparationFuture<'_> {
        Box::pin(async { Err(suspended()) })
    }
    fn create_prepared_table(
        &self,
        _preparation: novarocks_connector_api::connector::ConnectorTablePreparation,
        _creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        Err(suspended().into())
    }
    fn load_table(
        &self,
        _request: ConnectorTableRequest,
        _creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        Err(suspended().into())
    }

    fn read_reference_facts(
        &self,
        _request: ConnectorReadReferenceFactsRequest,
    ) -> Result<ConnectorReadReferenceFacts, ConnectorError> {
        Err(suspended())
    }
    fn read_reference_facts_async(
        &self,
        _request: ConnectorReadReferenceFactsRequest,
    ) -> BoxFuture<'_, Result<ConnectorReadReferenceFacts, ConnectorError>> {
        Box::pin(async { Err(suspended()) })
    }
    fn capture_table_object_binding(
        &self,
        _request: ConnectorTableObjectCaptureRequest,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        Err(suspended())
    }
    fn capture_table_object_binding_async(
        &self,
        _request: ConnectorTableObjectCaptureRequest,
    ) -> BoxFuture<'_, Result<ConnectorTableObjectBinding, ConnectorError>> {
        Box::pin(async { Err(suspended()) })
    }
    fn exact_semantic_revision(
        &self,
        _table: &ConnectorTableHandle,
        _selector: ConnectorReadSelector,
    ) -> Result<ConnectorExactSemanticRevision, ConnectorError> {
        Err(suspended())
    }
}

impl ConnectorScanPlanning for PaimonGenericControl {
    fn catalog_name(&self) -> &CatalogName {
        &self.key.catalog_name
    }
    fn begin_scan(
        &self,
        _table: &ConnectorTableHandle,
        _request: ConnectorBeginScanRequest,
    ) -> Result<ConnectorScan, ConnectorError> {
        Err(suspended())
    }
    fn plan_splits(
        &self,
        _scan: &ConnectorScanHandle,
        _request: ConnectorSplitPlanningRequest,
    ) -> Result<ConnectorSplitPlanningResult, ConnectorError> {
        Err(suspended())
    }
}

impl ConnectorExecutionDistribution for PaimonGenericControl {
    fn declaration(
        &self,
        _context: &ConnectorRequestContext,
    ) -> Result<LocalConnectorBinding, ConnectorError> {
        Err(suspended())
    }
}

#[derive(Clone, Default)]
pub struct PaimonControlRoleBindingFactory {
    static_catalogs: Option<Arc<std::collections::BTreeMap<CatalogHandle, PausedPaimonDeployment>>>,
}

impl PaimonControlRoleBindingFactory {
    pub fn with_static_catalogs(
        catalogs: std::collections::BTreeMap<CatalogHandle, PausedPaimonDeployment>,
    ) -> Self {
        Self {
            static_catalogs: Some(Arc::new(catalogs)),
        }
    }
}
impl ConnectorControlRoleBindingFactory for PaimonControlRoleBindingFactory {
    fn connector_name(&self) -> ConnectorName {
        connector_name()
    }
    fn normalize_and_validate(
        &self,
        properties: CatalogProperties,
    ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError> {
        validate_role_properties(&properties, self.static_catalogs.as_deref())?;
        NormalizedCatalogProperties::try_new(properties).map_err(invalid_definition)
    }
    fn open_catalog(
        &self,
        _identity: CatalogScopeIdentity,
    ) -> Arc<dyn ConnectorCatalogControlFactory> {
        Arc::new(self.clone())
    }
}
impl ConnectorCatalogControlFactory for PaimonControlRoleBindingFactory {
    fn materialize(
        &self,
        properties: NormalizedCatalogProperties,
        context: MaterializationContext,
    ) -> BoxFuture<'static, Result<ConnectorControlRoleBinding, ConnectorMaterializationError>>
    {
        let catalogs = self.static_catalogs.clone();
        Box::pin(async move {
            context.check_active()?;
            let catalog_properties = properties.as_catalog_properties().clone();
            validate_role_properties(&catalog_properties, catalogs.as_deref())?;
            let descriptor = descriptor(catalog_properties.handle());
            let incarnation = LocalConnectorBindingEpoch::from_bytes(uuid::Uuid::now_v7().into_bytes());
            let generic = Arc::new(PaimonGenericControl {
                key: novarocks_connector_types::LocalConnectorBindingKey {
                    catalog_name: descriptor.catalog_name.clone(),
                    incarnation,
                },
                installation: catalogs.as_ref()
                    .and_then(|map| map.get(catalog_properties.handle()))
                    .and_then(PausedPaimonDeployment::installation).cloned(),
            });
            let control = ConnectorControlBinding::try_new(
                descriptor,
                incarnation,
                novarocks_connector_types::ConnectorControlRuntimeId::from_bytes(
                    uuid::Uuid::now_v7().into_bytes(),
                ),
                generic.clone(),
                generic.clone(),
                generic,
                None,
            )
            .and_then(|binding| binding.with_catalog_properties(catalog_properties))
            .map_err(ConnectorMaterializationError::from)?;
            context.check_active()?;
            ConnectorControlRoleBinding::try_new(
                std::sync::Arc::new(novarocks_access_control_rules::AllowAll),
                properties,
                Arc::new(control),
                None,
                None,
            )
            .map_err(ConnectorMaterializationError::from)
        })
    }
}
#[derive(Clone, Default)]
pub struct PaimonExecutionRoleBindingFactory {
    static_catalogs: Option<Arc<std::collections::BTreeMap<CatalogHandle, PausedPaimonDeployment>>>,
}

impl PaimonExecutionRoleBindingFactory {
    pub fn with_static_catalogs(
        catalogs: std::collections::BTreeMap<CatalogHandle, PausedPaimonDeployment>,
    ) -> Self {
        Self {
            static_catalogs: Some(Arc::new(catalogs)),
        }
    }
}
impl ConnectorExecutionRoleBindingFactory for PaimonExecutionRoleBindingFactory {
    fn connector_name(&self) -> ConnectorName {
        connector_name()
    }
    fn bind(
        &self,
        properties: &NormalizedCatalogProperties,
    ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError> {
        let Some(catalogs) = self.static_catalogs.as_deref() else {
            return Err(suspended().into());
        };
        validate_role_properties(properties.as_catalog_properties(), Some(catalogs))?;
        ConnectorExecutionRoleBinding::try_new(properties.clone(), None, None)
            .map_err(ConnectorMaterializationError::from)
    }
}

fn validate_role_properties(
    properties: &CatalogProperties,
    catalogs: Option<&std::collections::BTreeMap<CatalogHandle, PausedPaimonDeployment>>,
) -> Result<(), ConnectorMaterializationError> {
    if let Some(catalogs) = catalogs {
        if properties.connector_name().as_str() != CONNECTOR_NAME
            || !properties.execution_properties().is_empty()
            || !properties.credential_bindings().is_empty()
            || !catalogs.contains_key(properties.handle())
        {
            return Err(invalid_definition(
                "Paimon static catalog does not match the exact local definition",
            ));
        }
    } else {
        validate_properties(properties)?;
    }
    Ok(())
}
fn validate_properties(
    properties: &CatalogProperties,
) -> Result<&str, ConnectorMaterializationError> {
    if properties.connector_name().as_str() != CONNECTOR_NAME {
        return Err(invalid_definition(
            "Paimon role factory received another connector identity",
        ));
    }
    let mut catalog_type = None;
    let mut warehouse = None;
    for property in properties.execution_properties() {
        match property.key() {
            PAIMON_CATALOG_TYPE_KEY => catalog_type = Some(property.value()),
            PAIMON_WAREHOUSE_KEY => warehouse = Some(property.value()),
            key if key.starts_with("paimon.") => {
                return Err(invalid_definition(format!(
                    "unsupported Paimon catalog property: {}",
                    property.key()
                )));
            }
            _ => {}
        }
    }
    validate_filesystem_declaration(catalog_type, warehouse)
}

#[derive(Clone)]
pub struct PausedPaimonDeployment {
    warehouse: String,
    storage: Option<Arc<crate::access::Storage>>,
    installed: Option<Arc<crate::access::Installation>>,
}

impl PausedPaimonDeployment {
    pub fn with_storage(mut self, storage: crate::access::Storage) -> Self {
        self.warehouse = storage.warehouse().to_owned();
        self.storage = Some(Arc::new(storage));
        self
    }

    pub fn install(
        &mut self,
        handle: &CatalogHandle,
        filesystem: &novarocks_fs::FsAccessResources,
        ranges: Option<Arc<novarocks_fs::FileRangeService>>,
    ) -> Result<(), ConnectorError> {
        self.installed = self
            .storage
            .as_ref()
            .map(|config| {
                crate::access::Installation::new(handle, config.clone(), filesystem.clone(), ranges)
                    .map(Arc::new)
            })
            .transpose()?;
        Ok(())
    }

    pub fn installation(&self) -> Option<&Arc<crate::access::Installation>> {
        self.installed.as_ref()
    }

    pub fn warehouse(&self) -> &str {
        &self.warehouse
    }
}

/// Keep the filesystem declaration for the paused catalog's projection.
/// Validation never enters a storage or directory operation.
pub fn prepare_paused_paimon_deployment(
    catalog_type: Option<&str>,
    warehouse: Option<&str>,
) -> Result<PausedPaimonDeployment, ConnectorMaterializationError> {
    validate_filesystem_declaration(
        catalog_type,
        warehouse.filter(|text| !text.trim().is_empty()),
    )
    .map(|warehouse| PausedPaimonDeployment {
        warehouse: warehouse.to_owned(),
        storage: None,
        installed: None,
    })
}

fn validate_filesystem_declaration<'a>(
    catalog_type: Option<&str>,
    warehouse: Option<&'a str>,
) -> Result<&'a str, ConnectorMaterializationError> {
    if catalog_type != Some(PAIMON_FILESYSTEM_BINDING) {
        return Err(invalid_definition(
            "Paimon paimon.catalog.type must be filesystem",
        ));
    }
    warehouse.ok_or_else(|| invalid_definition("Paimon warehouse property is required"))
}

fn descriptor(handle: &CatalogHandle) -> CatalogConnectorBinding {
    CatalogConnectorBinding {
        connector_name: connector_name(),
        catalog_name: handle.catalog_name().clone(),
    }
}

fn connector_name() -> ConnectorName {
    ConnectorName::parse(CONNECTOR_NAME).expect("static Paimon connector identity")
}

fn invalid_definition(detail: impl AsRef<str>) -> ConnectorMaterializationError {
    ConnectorMaterializationError::new(
        ConnectorMaterializationErrorClass::InvalidDefinition,
        ConnectorMaterializationRetryDisposition::UntilDefinitionChanges,
        detail,
    )
}

#[cfg(test)]
mod suspension_tests {
    use super::*;
    use novarocks_connector_types::{
        CatalogProperty, CatalogVersion, ConnectorScanSelection, ConnectorTableObjectSelector,
    };
    use std::num::NonZeroUsize;
    use std::time::{Duration, Instant};

    fn properties(version: u8) -> CatalogProperties {
        CatalogProperties::new(
            CatalogHandle::new(
                CatalogName::parse("paimon.suspended").expect("catalog"),
                CatalogVersion::from_bytes([version; 32]),
            ),
            connector_name(),
            1,
            vec![
                CatalogProperty::new(PAIMON_CATALOG_TYPE_KEY, PAIMON_FILESYSTEM_BINDING)
                    .expect("catalog type"),
                CatalogProperty::new(PAIMON_WAREHOUSE_KEY, "file:///suspended-warehouse")
                    .expect("warehouse"),
            ],
            Vec::new(),
        )
        .expect("catalog properties")
    }

    fn request_context() -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("request context")
    }

    fn table_request(context: &ConnectorRequestContext) -> ConnectorTableRequest {
        ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name: properties(1).handle().catalog_name().clone(),
                namespace: Arc::from("db"),
                table: Arc::from("events"),
            },
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: context.clone(),
        }
    }

    async fn materialize(version: u8) -> ConnectorControlRoleBinding {
        let factory = PaimonControlRoleBindingFactory::default();
        let properties = factory
            .normalize_and_validate(properties(version))
            .expect("valid suspended catalog definition");
        let owner = factory.open_catalog(CatalogScopeIdentity::new(
            connector_name(),
            properties
                .as_catalog_properties()
                .handle()
                .catalog_name()
                .clone(),
            Default::default(),
        ));
        owner
            .materialize(
                properties,
                MaterializationContext::new(Instant::now() + Duration::from_secs(5)),
            )
            .await
            .expect("suspension does not make the catalog unavailable")
    }

    fn assert_suspended(error: ConnectorError) {
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert_eq!(error.message(), suspended().message());
        assert!(error.message().contains("suspended"));
        assert!(error.message().contains("paimon-rust"));
        assert!(error.message().contains("authorized"));
        assert!(error.message().contains("distributed reads"));
        assert!(error.message().len() <= 512);
    }

    fn assert_refused<T>(result: Result<T, ConnectorError>) {
        match result {
            Err(error) => assert_suspended(error),
            Ok(_) => panic!("a suspended capability must not succeed"),
        }
    }

    fn assert_schema_refused<T>(
        result: Result<T, novarocks_connector_types::PureConnectorCompileError<ConnectorError>>,
    ) {
        match result {
            Err(novarocks_connector_types::PureConnectorCompileError::Connector(error)) => {
                assert_suspended(error);
            }
            _ => panic!("schema access must preserve the typed suspension refusal"),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn suspended_catalog_materializes_independent_generations_without_read_or_write() {
        let first = materialize(1).await;
        let second = materialize(2).await;
        assert!(!Arc::ptr_eq(
            first.access_control(),
            second.access_control()
        ));
        for (binding, version) in [(&first, 1), (&second, 2)] {
            assert_eq!(
                binding.properties().as_catalog_properties(),
                &properties(version)
            );
            assert_eq!(
                binding.control().catalog_properties().unwrap(),
                &properties(version)
            );
            assert!(binding.read().is_none());
            assert!(binding.write().is_none());
            assert!(binding.control().write().is_none());
            assert_eq!(
                binding.control().metadata().catalog_name(),
                properties(version).handle().catalog_name()
            );
            assert_eq!(
                binding.control().planning().catalog_name(),
                properties(version).handle().catalog_name()
            );
        }
        assert_ne!(
            first.control().control_runtime_id(),
            second.control().control_runtime_id()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn every_catalog_and_schema_entry_refuses_with_the_same_restoration_condition() {
        let binding = materialize(1).await;
        let metadata = binding.control().metadata();
        let context = request_context();
        let table = table_request(&context);
        let namespace = ConnectorNamespaceIdentity {
            catalog_name: table.table.catalog_name.clone(),
            namespace: table.table.namespace.clone(),
        };
        let namespaces = ConnectorListNamespacesRequest {
            catalog_name: table.table.catalog_name.clone(),
            page_size: ConnectorListingPageSize::DEFAULT,
            context: context.clone(),
        };
        let namespace_request = ConnectorNamespaceRequest {
            namespace: namespace.clone(),
            context: context.clone(),
        };
        let tables = ConnectorListTablesRequest {
            namespace,
            page_size: ConnectorListingPageSize::DEFAULT,
            context: context.clone(),
        };
        let references = ConnectorReadReferenceFactsRequest {
            table: table.table.clone(),
            context: context.clone(),
        };
        let capture = ConnectorTableObjectCaptureRequest {
            table: table.table.clone(),
            resolution: table.resolution,
            selector: ConnectorTableObjectSelector::Current,
            context,
        };
        assert_refused(metadata.list_namespaces(namespaces.clone()));
        assert_refused(metadata.list_namespaces_async(namespaces).await);
        assert_refused(metadata.namespace_exists(namespace_request.clone()));
        assert_refused(metadata.namespace_exists_async(namespace_request).await);
        assert_refused(metadata.table_exists(table.clone()));
        assert_refused(metadata.table_exists_async(table.clone()).await);
        assert_refused(metadata.list_tables(tables.clone()));
        assert_refused(metadata.list_tables_async(tables).await);
        assert_refused(metadata.prepare_table(table.clone()).await);
        assert_refused(metadata.read_reference_facts(references.clone()));
        assert_refused(metadata.read_reference_facts_async(references).await);
        assert_refused(metadata.capture_table_object_binding(capture.clone()));
        assert_refused(metadata.capture_table_object_binding_async(capture).await);
        let table_handle =
            ConnectorTableHandle::try_new(table.table.catalog_name.clone(), bytes::Bytes::new())
                .expect("table handle");
        for selector in [
            ConnectorReadSelector::Current,
            ConnectorReadSelector::SnapshotId(1),
            ConnectorReadSelector::TimestampMicros(1),
        ] {
            assert_refused(metadata.exact_semantic_revision(&table_handle, selector));
        }

        // Refusal precedes any schema allocation or connector preparation.
        let mut request = |_| panic!("suspended schema access must not request capacity");
        let mut work = |_| panic!("suspended schema access must not start work");
        let mut creation =
            novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut request,
                &mut work,
            );
        assert_schema_refused(metadata.load_table(table.clone(), &mut creation));
        assert_schema_refused(metadata.create_prepared_table(
            ConnectorTablePreparation::new(table.table.catalog_name, ()),
            &mut creation,
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn scan_and_distribution_refuse_before_consuming_a_table_payload() {
        let binding = materialize(1).await;
        let context = request_context();
        let selected_catalog_name = properties(1).handle().catalog_name().clone();
        let table =
            ConnectorTableHandle::try_new(selected_catalog_name.clone(), bytes::Bytes::new())
                .expect("table handle");
        let scan = ConnectorScanHandle::try_new(selected_catalog_name, bytes::Bytes::new())
            .expect("scan handle");
        assert_refused(binding.control().planning().begin_scan(
            &table,
            ConnectorBeginScanRequest {
                projection: Vec::new(),
                static_predicates: Vec::new(),
                selection: ConnectorScanSelection::Snapshot(ConnectorReadSelector::Current),
                purpose: ConnectorReadPurpose::Query,
                limit: None,
                batch: ConnectorBatchBudget {
                    max_rows: NonZeroUsize::new(1).unwrap(),
                    max_bytes: NonZeroUsize::new(1).unwrap(),
                },
                context: context.clone(),
            },
        ));
        assert_refused(binding.control().planning().plan_splits(
            &scan,
            ConnectorSplitPlanningRequest {
                target_parallelism: NonZeroUsize::new(1).unwrap(),
                max_split_bytes: None,
                context: context.clone(),
            },
        ));
        assert_refused(
            binding
                .control()
                .execution_distribution()
                .declaration(&context),
        );
    }

    #[test]
    fn execution_binding_retains_the_unsupported_cause_without_transient_retry() {
        let properties = PaimonControlRoleBindingFactory::default()
            .normalize_and_validate(properties(1))
            .expect("normalized properties");
        let error = match PaimonExecutionRoleBindingFactory::default().bind(&properties) {
            Err(error) => error,
            Ok(_) => panic!("suspended execution must not bind"),
        };
        assert_eq!(
            error.class(),
            ConnectorMaterializationErrorClass::InvalidDefinition
        );
        assert_eq!(
            error.disposition(),
            ConnectorMaterializationRetryDisposition::UntilDefinitionChanges
        );
        assert_eq!(error.detail(), suspended().message());
        let cause = std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<ConnectorError>())
            .expect("materialization retains the original connector error");
        assert_suspended(cause.clone());
    }

    #[test]
    fn the_static_paused_catalog_accepts_only_its_exact_public_identity() {
        let legacy = properties(1);
        let handle = legacy.handle().clone();
        let local = prepare_paused_paimon_deployment(Some("filesystem"), Some("file:///warehouse"))
            .unwrap();
        let catalogs = std::collections::BTreeMap::from([(handle.clone(), local)]);
        let fe = PaimonControlRoleBindingFactory::with_static_catalogs(catalogs.clone());
        let be = PaimonExecutionRoleBindingFactory::with_static_catalogs(catalogs);
        assert!(fe.normalize_and_validate(legacy).is_err());
        let public =
            CatalogProperties::new(handle, connector_name(), 1, Vec::new(), Vec::new()).unwrap();
        let normalized = fe.normalize_and_validate(public.clone()).unwrap();
        let executable = be.bind(&normalized).unwrap();
        assert!(executable.read().is_none());
        assert!(executable.write().is_none());
        let wrong = CatalogProperties::new(
            properties(2).handle().clone(),
            connector_name(),
            1,
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        assert!(fe.normalize_and_validate(wrong).is_err());
    }
}
