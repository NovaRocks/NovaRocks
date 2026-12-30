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

//! Connector-side construction for an unpublished Iceberg control generation.
//!
//! Server composition owns the resources passed here.  The eventual SPI
//! factory uses this value to construct every capability before Coordinator
//! publishes the returned binding; neither a Core catalog registry nor a
//! process-global credential/runtime lookup participates in this step.

use crate::CONNECTOR_NAME;
use crate::catalog_config::IcebergCacheConfig;
use crate::catalog_config::parse_catalog_configuration_with_object_store_endpoint_binding;
use crate::catalog_control::IcebergCatalogControlState;
use crate::catalog_control::cleanup_maintenance::IcebergCleanupMaintenanceAdapter;
use crate::catalog_control::data_mutation::IcebergDataMutationAdapter;
use crate::catalog_control::metadata_maintenance::IcebergMetadataMaintenanceAdapter;
use crate::catalog_control::staged_create::IcebergStagedCreateAdapter;
use crate::catalog_runtime::RestAccessDelegationMode;
use crate::commit::IcebergWriteControl;
use crate::distributed_rewrite::IcebergDistributedRewriteControl;
use crate::local_connector_binding::IcebergInstanceDistribution;
use crate::metadata::IcebergMetadata;
use crate::metadata_context::IcebergMetadataContext;
use crate::resources::IcebergMetadataResources;
use crate::typed_boundary::{IcebergTypedBoundary, IcebergTypedRequestControlFactory};
use novarocks_cluster_types::ClusterRole;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadMetadata, ConnectorReadRegistrationPin, ConnectorReadRequestControlFactory,
    ConnectorSplitManager,
};
use novarocks_connector_api::connector::{
    ConnectorControlBinding, ConnectorControlCreation, ConnectorControlFactory,
    ConnectorControlFactoryRequest, ConnectorOperationControl, ConnectorReadWireEncoder,
    MaterializationContext,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogCredentialMode, CatalogCredentialPurpose, CatalogHandle,
    ConnectorError, ConnectorErrorKind, ConnectorName, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};
use std::sync::Arc;

/// Fallible composition-root installation of one completed coordinator read
/// unit.
///
/// The concrete boundary must share the control generation's own catalog
/// runtime, so it can only be minted here.  The Server composition root turns
/// these SPI services and matching connector codec into its role-local bundle,
/// returning the strong lease the Iceberg generation retains.  A failure is
/// propagated: a control binding is never returned without its required read
/// registration.
pub type IcebergReadControlInstaller = Arc<
    dyn Fn(
            CatalogHandle,
            Arc<dyn ConnectorReadMetadata>,
            Arc<dyn ConnectorSplitManager>,
            Arc<dyn ConnectorReadWireEncoder>,
            Arc<dyn ConnectorReadRequestControlFactory>,
        ) -> Result<Arc<dyn ConnectorReadRegistrationPin>, ConnectorError>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub struct IcebergConnectorFactory {
    control_resources: IcebergMetadataResources,
    connector_name: ConnectorName,
    read_control_installer: Option<IcebergReadControlInstaller>,
    role_deployment: Option<Arc<crate::role_binding::IcebergControlCatalogDeployment>>,
}

impl IcebergConnectorFactory {
    pub fn new(control_resources: IcebergMetadataResources) -> Self {
        Self {
            control_resources,
            connector_name: ConnectorName::parse(CONNECTOR_NAME)
                .expect("static Iceberg connector name is valid"),
            read_control_installer: None,
            role_deployment: None,
        }
    }

    pub(crate) fn with_role_deployment(
        mut self,
        deployment: Option<Arc<crate::role_binding::IcebergControlCatalogDeployment>>,
    ) -> Self {
        self.role_deployment = deployment;
        self
    }

    /// Register the composition root's fallible coordinator read-unit sink.
    pub fn with_read_control_installer(mut self, installer: IcebergReadControlInstaller) -> Self {
        self.read_control_installer = Some(installer);
        self
    }

    pub fn connector_name(&self) -> &ConnectorName {
        &self.connector_name
    }

    /// Build connector-private state before publishing a binding. Dropping
    /// the returned value releases the catalog client and all generation-local reservations.
    pub fn prepare_unpublished(
        &self,
        request: &ConnectorControlFactoryRequest,
    ) -> Result<IcebergUnpublishedControl, ConnectorError> {
        self.prepare_unpublished_with_control(request, None)
    }

    fn prepare_unpublished_with_control(
        &self,
        request: &ConnectorControlFactoryRequest,
        control: Option<&MaterializationContext>,
    ) -> Result<IcebergUnpublishedControl, ConnectorError> {
        if let Some(control) = control {
            ConnectorOperationControl::check_active(control)?;
        }
        if request.connector_name() != &self.connector_name {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg control factory received a request for another connector",
            ));
        }
        let catalog_properties = request.catalog_properties().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg control factory requires typed catalog properties before construction",
            )
        })?;
        if catalog_properties.connector_name().as_str() != "iceberg" {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg control factory received catalog properties for another connector",
            ));
        }
        let cache = match &self.role_deployment {
            Some(deployment) => deployment.cache,
            None => IcebergCacheConfig::from_execution_properties(catalog_properties)
                .map_err(invalid)?,
        };
        let policy = cache
            .select(
                ClusterRole::Coordinator,
                self.control_resources.planning_binding().disk_available(),
            )
            .map_err(invalid)?;

        if let Some(deployment) = &self.role_deployment {
            let planning_binding = self
                .control_resources
                .planning_binding()
                .bind_role_deployment(catalog_properties, deployment.storage.as_ref())?
                .with_cache_policy(policy, catalog_properties.handle());
            let resources = self
                .control_resources
                .clone()
                .with_planning_binding(planning_binding);
            let state = IcebergCatalogControlState::new(deployment.configuration.clone());
            let runtime = match &deployment.rest_access {
                Some(access) => IcebergMetadataContext::try_new_with_deployment_rest_access(
                    state,
                    resources,
                    access
                        .clone()
                        .with_catalog_name(request.catalog_name().as_str()),
                    control.cloned(),
                ),
                None => IcebergMetadataContext::try_new_with_rest_access_delegation_and_control(
                    state,
                    resources,
                    RestAccessDelegationMode::Static,
                    control.cloned(),
                ),
            };
            return self.finish_unpublished(runtime, control);
        }
        let properties = catalog_properties
            .execution_properties()
            .iter()
            .map(|property| (property.key().to_string(), property.value().to_string()))
            .collect::<Vec<_>>();
        // CatalogProperties already checks syntax, duplicates and common secret
        // markers. These additional spellings apply only to non-deployment input.
        for (key, _) in &properties {
            if ["access-key", "private-key", "private_key"]
                .iter()
                .any(|marker| key.contains(marker))
            {
                return Err(invalid(format!("credential-like catalog property: {key}")));
            }
        }
        let rest_access_delegation = rest_access_delegation_mode(catalog_properties, &properties)?;
        // Bind the FE metadata principal independently from the execution-data
        // declaration inspected above. A vended data binding chooses the
        // attempt acquisition strategy; all FE FileIO uses this deployment-bound
        // generation-owned metadata binding. The same bind carries the
        // definition's CatalogControl reference, so the generation resolves
        // its coordinator control identity from this binding and from no
        // other source (L16).
        let planning_binding = self
            .control_resources
            .planning_binding()
            .bind_catalog(catalog_properties)?
            .with_cache_policy(policy, catalog_properties.handle());
        let control_resources = self
            .control_resources
            .clone()
            .with_planning_binding(planning_binding.clone());
        let object_store_config =
            matches!(rest_access_delegation, RestAccessDelegationMode::Static)
                .then(|| {
                    properties
                        .iter()
                        .find(|(key, _)| key == "iceberg.catalog.warehouse" || key == "warehouse")
                        .map(|(_, location)| {
                            planning_binding.object_store_binding_for_location(location)
                        })
                        .transpose()
                        .map_err(invalid)
                        .map(|binding| binding.flatten())
                })
                .transpose()?
                .flatten();
        let configuration = parse_catalog_configuration_with_object_store_endpoint_binding(
            request.catalog_name().as_str(),
            &properties,
            object_store_config
                .as_ref()
                .map(|binding| binding.endpoint_config()),
        )
        .map_err(invalid)?
        .without_object_store_config();
        let runtime = IcebergMetadataContext::try_new_with_rest_access_delegation_and_control(
            IcebergCatalogControlState::new(configuration),
            control_resources,
            rest_access_delegation,
            control.cloned(),
        );
        self.finish_unpublished(runtime, control)
    }

    fn finish_unpublished(
        &self,
        runtime: Result<IcebergMetadataContext, String>,
        control: Option<&MaterializationContext>,
    ) -> Result<IcebergUnpublishedControl, ConnectorError> {
        if let Some(control) = control {
            ConnectorOperationControl::check_active(control)?;
        }
        Ok(IcebergUnpublishedControl {
            runtime: Arc::new(runtime.map_err(unavailable)?),
        })
    }
}

impl IcebergConnectorFactory {
    /// Create one control generation and keep a handle on the catalog runtime
    /// it minted.
    ///
    /// `create_control` is the SPI shape and can only return the creation, but
    /// Iceberg's own role-binding factory needs the *same* generation's runtime
    /// to build its coordinator write session. Preparing a second unpublished
    /// control would mint a second catalog client and a second generation, so
    /// the runtime is handed out here instead. It stays crate-private: no role
    /// host, registry, or installer ever sees it.
    pub(crate) fn create_control_with_runtime(
        &self,
        request: ConnectorControlFactoryRequest,
    ) -> Result<(ConnectorControlCreation, Arc<IcebergMetadataContext>), ConnectorError> {
        self.create_control_with_runtime_and_control(request, None)
    }

    pub(crate) fn create_control_with_runtime_and_control(
        &self,
        request: ConnectorControlFactoryRequest,
        control: Option<&MaterializationContext>,
    ) -> Result<(ConnectorControlCreation, Arc<IcebergMetadataContext>), ConnectorError> {
        let unpublished = self.prepare_unpublished_with_control(&request, control)?;
        let descriptor = CatalogConnectorBinding {
            connector_name: self.connector_name.clone(),
            catalog_name: request.catalog_name().clone(),
        };
        let incarnation = LocalConnectorBindingEpoch::from_bytes(uuid::Uuid::now_v7().into_bytes());
        let connector = Arc::new(IcebergMetadata::new(
            descriptor.clone(),
            incarnation,
            Arc::clone(&unpublished.runtime),
        ));
        let key = LocalConnectorBindingKey {
            catalog_name: descriptor.catalog_name.clone(),
            incarnation,
        };
        let metadata_maintenance = Arc::new(IcebergMetadataMaintenanceAdapter::new(
            key.clone(),
            Arc::clone(&unpublished.runtime),
        )?);
        let write_control = Arc::new(IcebergWriteControl::new(
            descriptor.clone(),
            incarnation,
            Arc::clone(&unpublished.runtime),
        ));
        let data_mutation = Arc::new(IcebergDataMutationAdapter::try_new(Arc::clone(&connector))?);
        let distributed_rewrite = Arc::new(IcebergDistributedRewriteControl::new(
            descriptor.clone(),
            incarnation,
            Arc::clone(&unpublished.runtime),
            Arc::clone(&connector),
        )?);
        let cleanup_maintenance = Arc::new(IcebergCleanupMaintenanceAdapter::new(
            key.clone(),
            Arc::clone(&unpublished.runtime),
        )?);
        // Slot presence answers "does this connector implement this operation
        // family", which is a property of the Iceberg connector, not of the
        // catalog this generation happens to be pointed at. Gating on
        // `rest_catalog().is_some()` conflated the two and made an absent slot
        // stand in for an unsupported request.
        //
        // The adapters therefore attach for every generation, and whether a
        // specific request is supported is decided by the catalog owner at
        // admission, before the first side effect.
        let staged_create = Some(Arc::new(IcebergStagedCreateAdapter::try_new(Arc::clone(
            &connector,
        ))?));
        let control_runtime_id = novarocks_connector_types::ConnectorControlRuntimeId::from_bytes(
            uuid::Uuid::now_v7().into_bytes(),
        );
        let mut binding = ConnectorControlBinding::try_new_with_all_maintenance_capabilities_cleanup_and_staged_create(
                descriptor.clone(),
                incarnation,
                control_runtime_id,
                connector.clone(),
                connector.clone(),
                Arc::new(IcebergInstanceDistribution::new(descriptor.clone(), incarnation)),
                Some(connector.clone()),
                Some(data_mutation),
                Some(metadata_maintenance),
                Some(distributed_rewrite),
                Some(cleanup_maintenance),
                staged_create.map(|capability| capability as Arc<dyn novarocks_connector_api::connector::ConnectorStagedCreate>),
                Some(write_control),
                Some(connector.clone()),
            )?
            .try_with_view_metadata(Some(connector.clone()))?
            .with_session_defaults(
                unpublished.runtime().control_state().configuration().session_defaults(),
            );
        // Desired state, not this FE-local control generation, owns the
        // immutable catalog version. Defer typed-read registration until that
        // owner stamps the binding with its exact CatalogHandle.
        if let Some(installer) = self.read_control_installer.as_ref() {
            let installer = Arc::clone(installer);
            let runtime = Arc::clone(unpublished.runtime());
            let descriptor = descriptor.clone();
            let connector = Arc::clone(&connector);
            binding = binding.with_catalog_handle_installer(Arc::new(move |catalog_handle| {
                let boundary = Arc::new(IcebergTypedBoundary::new(
                    novarocks_connector_types::ConnectorReadBinding::new(
                        catalog_handle.clone(),
                        descriptor.connector_name.clone(),
                    ),
                    incarnation,
                    crate::typed_read::table_handle::HiveTransactionHandle::new(
                        true,
                        catalog_handle.version().as_bytes()[..16]
                            .try_into()
                            .expect("a CatalogVersion always has 32 bytes"),
                    ),
                    Arc::clone(&runtime),
                ));
                let adapter = Arc::new(Arc::clone(&boundary).read_runtime_adapter());
                let encoder: Arc<dyn ConnectorReadWireEncoder> =
                    Arc::new(crate::typed_read::IcebergConnectorReadWireAdapter::new(
                        adapter.as_ref().clone(),
                    ));
                let request_control_factory: Arc<dyn ConnectorReadRequestControlFactory> = Arc::new(
                    IcebergTypedRequestControlFactory::new(Arc::clone(&boundary)),
                );
                let lease = installer(
                    catalog_handle.clone(),
                    Arc::clone(&adapter) as Arc<dyn ConnectorReadMetadata>,
                    adapter as Arc<dyn ConnectorSplitManager>,
                    encoder,
                    request_control_factory,
                )?;
                connector.install_read_registration_lease(lease)
            }));
        }
        let runtime = Arc::clone(unpublished.runtime());
        let creation = ConnectorControlCreation::try_new(&request, binding)?;
        Ok((creation, runtime))
    }
}

impl ConnectorControlFactory for IcebergConnectorFactory {
    fn connector_name(&self) -> &ConnectorName {
        self.connector_name()
    }

    fn create_control(
        &self,
        request: ConnectorControlFactoryRequest,
    ) -> Result<ConnectorControlCreation, ConnectorError> {
        self.create_control_with_runtime(request)
            .map(|(creation, _runtime)| creation)
    }
}

#[derive(Debug)]
pub struct IcebergUnpublishedControl {
    runtime: Arc<IcebergMetadataContext>,
}

impl IcebergUnpublishedControl {
    pub(crate) fn runtime(&self) -> &Arc<IcebergMetadataContext> {
        &self.runtime
    }
}

fn rest_access_delegation_mode(
    properties: &novarocks_connector_types::CatalogProperties,
    execution_properties: &[(String, String)],
) -> Result<RestAccessDelegationMode, ConnectorError> {
    let object_store_binding = properties
        .credential_bindings()
        .iter()
        .find(|binding| binding.purpose() == CatalogCredentialPurpose::ObjectStoreData);
    let vended = matches!(
        object_store_binding.map(|binding| binding.mode()),
        Some(CatalogCredentialMode::Vended)
    );
    if !vended {
        return Ok(RestAccessDelegationMode::Static);
    }
    let rest = execution_properties.iter().any(|(key, value)| {
        (key == "iceberg.catalog.type" && value.eq_ignore_ascii_case("rest"))
            || (key == "type" && value.eq_ignore_ascii_case("rest"))
    });
    if !rest {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Iceberg vended object-store credentials are supported only for REST catalogs",
        ));
    }
    Ok(RestAccessDelegationMode::Vended)
}

fn invalid(error: String) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, error)
}

fn unavailable(error: String) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unavailable, error)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, Weak};

    use novarocks_connector_api::connector::read_stack::ConnectorReadRegistrationPin;
    use novarocks_connector_types::{
        CatalogCredentialBinding, CatalogCredentialMode, CatalogCredentialPurpose, CatalogHandle,
        CatalogName, CatalogProperties, CatalogProperty, CatalogVersion, ConnectorName,
        CredentialConsumerRole, StaticCredentialReference,
    };
    use novarocks_fs::{FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner};

    use super::*;

    fn object_store_config() -> novarocks_fs::ObjectStoreConfig {
        novarocks_fs::ObjectStoreConfig {
            endpoint: "http://minio:9000".to_string(),
            access_key_id: novarocks_fs::SecretValue::new("server-access"),
            access_key_secret: novarocks_fs::SecretValue::new("server-secret"),
            session_token: None,
            enable_path_style_access: Some(true),
            region: None,
            retry_max_times: None,
            retry_min_delay_ms: None,
            retry_max_delay_ms: None,
            timeout_ms: None,
            io_timeout_ms: None,
        }
    }

    fn catalog_properties(
        catalog_name: CatalogName,
        properties: &[(String, String)],
        credential_bindings: Vec<CatalogCredentialBinding>,
    ) -> CatalogProperties {
        CatalogProperties::new(
            CatalogHandle::new(catalog_name, CatalogVersion::from_bytes([0; 32])),
            ConnectorName::parse("iceberg").expect("static connector name"),
            1,
            properties
                .iter()
                .map(|(key, value)| {
                    CatalogProperty::new(key, value).expect("non-secret catalog property")
                })
                .collect(),
            credential_bindings,
        )
        .expect("valid desired-state catalog properties")
    }

    fn factory_request_with_catalog_properties(
        factory: &IcebergConnectorFactory,
        catalog_name: CatalogName,
        request_properties: Vec<(String, String)>,
        catalog_properties: CatalogProperties,
    ) -> ConnectorControlFactoryRequest {
        ConnectorControlFactoryRequest::try_new(
            factory.connector_name().clone(),
            catalog_name,
            request_properties,
        )
        .and_then(|request| request.with_catalog_properties(catalog_properties))
        .expect("factory request with typed catalog properties")
    }

    fn factory_request(
        factory: &IcebergConnectorFactory,
        catalog_name: &str,
        properties: Vec<(String, String)>,
    ) -> ConnectorControlFactoryRequest {
        let catalog_name = CatalogName::parse(catalog_name).expect("catalog name");
        let catalog_properties = catalog_properties(catalog_name.clone(), &properties, Vec::new());
        factory_request_with_catalog_properties(
            factory,
            catalog_name,
            properties,
            catalog_properties,
        )
    }

    fn rest_factory_request(
        factory: &IcebergConnectorFactory,
        uri: String,
        extra: Vec<(String, String)>,
    ) -> ConnectorControlFactoryRequest {
        let mut properties = vec![
            ("iceberg.catalog.type".to_string(), "rest".to_string()),
            ("uri".to_string(), uri),
            (
                "iceberg.catalog.warehouse".to_string(),
                "file:///tmp/novarocks-rest-factory-warehouse".to_string(),
            ),
        ];
        properties.extend(extra);
        factory_request(factory, "ice", properties)
    }

    struct TestReadRegistrationPin;

    impl ConnectorReadRegistrationPin for TestReadRegistrationPin {}

    #[test]
    fn factory_request_rejects_duplicate_properties_before_connector_construction() {
        let error = ConnectorControlFactoryRequest::try_new(
            ConnectorName::parse(CONNECTOR_NAME).expect("connector name"),
            CatalogName::parse("ice").expect("catalog name"),
            vec![
                (
                    "iceberg.catalog.warehouse".to_string(),
                    "/tmp/first".to_string(),
                ),
                (
                    "iceberg.catalog.warehouse".to_string(),
                    "/tmp/second".to_string(),
                ),
            ],
        )
        .expect_err("duplicate properties must fail before connector construction");

        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(
            error
                .to_string()
                .contains("duplicate connector catalog property")
        );
    }

    #[test]
    fn factory_rejects_invalid_catalog_properties_before_runtime_construction() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ));
        for key in ["s3.access-key", "private-key", "private_key"] {
            let request = rest_factory_request(
                &factory,
                "http://127.0.0.1:8181".into(),
                vec![(key.into(), "request-only".into())],
            );
            let error = factory
                .prepare_unpublished(&request)
                .expect_err("credential-like key");
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
            assert!(error.to_string().contains(key));
        }
        for kind in [Some("unknown"), Some("hadoop"), None] {
            let mut properties = vec![(
                "iceberg.catalog.warehouse".into(),
                "file:///tmp/warehouse".into(),
            )];
            if let Some(kind) = kind {
                properties.push(("iceberg.catalog.type".into(), kind.into()));
            }
            let request = factory_request(&factory, "ice", properties);
            let error = factory
                .prepare_unpublished(&request)
                .expect_err("invalid catalog properties must not create a runtime");
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest, "{kind:?}");
            assert!(
                error.to_string().contains("iceberg.catalog.type"),
                "{kind:?}: {error}"
            );
        }
    }

    #[test]
    fn unpublished_generation_uses_only_typed_catalog_properties() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ));
        let mut typed_properties = warehouse.catalog_properties().to_vec();
        typed_properties.push(("type".into(), "iceberg".into()));
        let request_properties = vec![
            ("uri".into(), "http://invalid.example".into()),
            ("iceberg.catalog.warehouse".into(), "file:///wrong".into()),
            ("aws.s3.access_key".into(), "request-only".into()),
            ("aws.s3.secret_key".into(), "request-only".into()),
        ];
        let catalog_name = CatalogName::parse("ice").expect("catalog name");
        let request = factory_request_with_catalog_properties(
            &factory,
            catalog_name.clone(),
            request_properties,
            catalog_properties(catalog_name, &typed_properties, Vec::new()),
        );
        let unpublished = factory.prepare_unpublished(&request).expect("runtime");
        let config = unpublished.runtime().control_state().configuration();
        assert_eq!(config.rest_uri.as_deref(), Some(warehouse.uri().as_str()));
        assert_eq!(config.warehouse_uri, warehouse.warehouse());
        assert!(
            config
                .properties
                .iter()
                .all(|(key, _)| !matches!(key.as_str(), "aws.s3.access_key" | "aws.s3.secret_key"))
        );
    }

    #[test]
    fn rejects_request_credentials_when_the_role_has_no_matching_binding() {
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ));
        let typed_properties = vec![
            ("iceberg.catalog.type".into(), "rest".into()),
            ("uri".into(), warehouse.uri()),
            (
                "iceberg.catalog.warehouse".to_string(),
                "s3://warehouse/iceberg".to_string(),
            ),
            (
                "aws.s3.endpoint".to_string(),
                "http://minio:9000".to_string(),
            ),
        ];
        let mut request_properties = typed_properties.clone();
        request_properties.extend([
            ("aws.s3.access_key".into(), "request-only".into()),
            ("aws.s3.secret_key".into(), "request-only".into()),
        ]);
        let catalog_name = CatalogName::parse("ice").expect("catalog name");
        let request = factory_request_with_catalog_properties(
            &factory,
            catalog_name.clone(),
            request_properties,
            catalog_properties(catalog_name, &typed_properties, Vec::new()),
        );

        let error = factory
            .prepare_unpublished(&request)
            .expect_err("request-only credentials must not create a generation");
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(
            error
                .to_string()
                .contains("exact object-store credential binding")
        );
    }

    #[test]
    fn rebuilding_control_reuses_server_credentials_from_typed_binding() {
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let config = object_store_config();
        let binding = crate::access_binding::IcebergReadBinding::new(
            Some(config.clone()),
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ));
        let typed_properties = vec![
            ("iceberg.catalog.type".into(), "rest".into()),
            ("uri".into(), warehouse.uri()),
            (
                "iceberg.catalog.warehouse".to_string(),
                "s3://warehouse/iceberg".to_string(),
            ),
            ("aws.s3.endpoint".to_string(), config.endpoint.clone()),
            (
                "aws.s3.enable_path_style_access".to_string(),
                "true".to_string(),
            ),
        ];
        let catalog_name = CatalogName::parse("ice").expect("catalog name");
        let catalog_properties = catalog_properties(
            catalog_name.clone(),
            &typed_properties,
            vec![
                CatalogCredentialBinding::try_new(
                    CatalogCredentialPurpose::ObjectStoreData,
                    CredentialConsumerRole::Worker,
                    CatalogCredentialMode::Static(
                        StaticCredentialReference::try_new("iceberg-test-object-store", "test")
                            .expect("test credential reference"),
                    ),
                )
                .expect("valid test credential binding"),
            ],
        );
        let request = factory_request_with_catalog_properties(
            &factory,
            catalog_name,
            typed_properties,
            catalog_properties,
        );
        for _ in 0..2 {
            let control = factory
                .prepare_unpublished(&request)
                .expect("create with role credentials");
            let config = control.runtime().control_state().configuration();
            assert_eq!(config.warehouse_uri, "s3://warehouse/iceberg");
            assert_eq!(config.rest_uri.as_deref(), Some(warehouse.uri().as_str()));
        }
    }

    #[test]
    fn created_binding_installs_exact_generation_control_capabilities() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ));
        let request = factory_request(&factory, "ice", warehouse.catalog_properties().to_vec());

        let creation = factory.create_control(request).expect("control creation");
        let maintenance = creation
            .binding()
            .metadata_maintenance()
            .expect("metadata maintenance");

        assert_eq!(maintenance.descriptor(), creation.binding().descriptor());
        assert_eq!(
            maintenance.binding_key().incarnation,
            creation.binding().incarnation()
        );
        let write = creation.binding().write().expect("write control");
        assert_eq!(
            write.binding_key().catalog_name,
            creation.binding().descriptor().catalog_name
        );
        assert_eq!(
            write.binding_key().incarnation,
            creation.binding().incarnation()
        );
        let mutation = creation.binding().mutation().expect("catalog mutation");
        assert_eq!(mutation.descriptor(), creation.binding().descriptor());
        assert_eq!(mutation.incarnation(), creation.binding().incarnation());
        let data_mutation = creation.binding().data_mutation().expect("data mutation");
        assert_eq!(data_mutation.descriptor(), creation.binding().descriptor());
        assert_eq!(
            data_mutation.binding_key().incarnation,
            creation.binding().incarnation()
        );
        let distributed_rewrite = creation
            .binding()
            .distributed_rewrite()
            .expect("distributed rewrite");
        assert_eq!(
            distributed_rewrite.descriptor(),
            creation.binding().descriptor()
        );
        assert_eq!(
            distributed_rewrite.binding_key().incarnation,
            creation.binding().incarnation()
        );
        let cleanup = creation
            .binding()
            .cleanup_maintenance()
            .expect("cleanup maintenance");
        assert_eq!(cleanup.descriptor(), creation.binding().descriptor());
        assert_eq!(
            cleanup.binding_key().incarnation,
            creation.binding().incarnation()
        );
        // The slot is part of this generation's exact control group.
        assert!(
            creation.binding().staged_create().is_some(),
            "every Iceberg generation installs the staged-create adapter"
        );
        let views = creation.binding().view_metadata().expect("view metadata");
        assert_eq!(views.descriptor(), creation.binding().descriptor());
        assert_eq!(views.incarnation(), creation.binding().incarnation());
        let statistics = creation.binding().statistics().expect("statistics");
        assert_eq!(statistics.descriptor(), creation.binding().descriptor());
        assert_eq!(statistics.incarnation(), creation.binding().incarnation());
        assert!(statistics.collection().is_some());
    }

    #[test]
    fn read_registration_is_fallible_and_is_owned_by_the_completed_catalog_handle() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let observed_key = Arc::new(Mutex::new(None));
        let observed_lease: Arc<Mutex<Option<Weak<dyn ConnectorReadRegistrationPin>>>> =
            Arc::new(Mutex::new(None));
        let key_sink = Arc::clone(&observed_key);
        let lease_sink = Arc::clone(&observed_lease);
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ))
        .with_read_control_installer(Arc::new(
            move |handle, metadata, splits, codec, request_factory| {
                // The installer receives one complete matching unit, never an
                // exposed connector boundary or a separately selected codec.
                assert_eq!(codec.owner(), handle.catalog_name().as_str());
                let _ = (metadata, splits, request_factory);
                *key_sink.lock().expect("key lock") = Some(handle);
                let lease: Arc<dyn ConnectorReadRegistrationPin> =
                    Arc::new(TestReadRegistrationPin);
                *lease_sink.lock().expect("lease lock") = Some(Arc::downgrade(&lease));
                Ok(lease)
            },
        ));
        let request = factory_request(&factory, "ice", warehouse.catalog_properties().to_vec());

        let creation = factory.create_control(request).expect("control creation");
        assert!(observed_key.lock().expect("key lock").is_none());
        let binding = creation.into_binding();
        let expected_handle = CatalogHandle::new(
            binding.descriptor().catalog_name.clone(),
            CatalogVersion::from_bytes([7; 32]),
        );
        let binding = binding
            .with_catalog_properties(
                CatalogProperties::new(
                    expected_handle.clone(),
                    ConnectorName::parse("iceberg").expect("static connector name"),
                    1,
                    Vec::new(),
                    Vec::new(),
                )
                .expect("valid desired-state catalog properties"),
            )
            .expect("desired state stamps the catalog handle");
        assert_eq!(
            observed_key.lock().expect("key lock").as_ref(),
            Some(&expected_handle)
        );
        let lease = observed_lease
            .lock()
            .expect("lease lock")
            .clone()
            .expect("installer recorded lease");
        assert!(lease.upgrade().is_some());

        // The callback's local strong reference is gone.  The only remaining
        // strong edge is the private generation owner carried by metadata and
        // planning capabilities in the returned binding.
        drop(binding);
        assert!(lease.upgrade().is_none());
    }

    #[test]
    fn read_registration_error_prevents_catalog_handle_stamping() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ))
        .with_read_control_installer(Arc::new(|_, _, _, _, _| {
            Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "read-control registration rejected",
            ))
        }));
        let request = factory_request(&factory, "ice", warehouse.catalog_properties().to_vec());

        let creation = factory.create_control(request).expect("control creation");
        let binding = creation.into_binding();
        let error = match binding.with_catalog_properties(
            CatalogProperties::new(
                CatalogHandle::new(
                    CatalogName::parse("ice").expect("catalog name"),
                    CatalogVersion::from_bytes([8; 32]),
                ),
                ConnectorName::parse("iceberg").expect("static connector name"),
                1,
                Vec::new(),
                Vec::new(),
            )
            .expect("valid desired-state catalog properties"),
        ) {
            Ok(_) => panic!("registration failure must prevent catalog-handle stamping"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ConnectorErrorKind::Internal);
        assert!(error.message().contains("registration rejected"));
    }

    #[test]
    fn rest_factory_exposes_standard_staged_create() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ));
        let creation = factory
            .create_control(rest_factory_request(
                &factory,
                "http://127.0.0.1:1".to_string(),
                Vec::new(),
            ))
            .expect("standard REST control");
        assert!(
            creation.binding().staged_create().is_some(),
            "standard REST staged create must not depend on a private capability"
        );
    }

    /// A coordinator resolver holding exactly one catalog-control identity.
    struct ControlIdentityResolver;

    impl crate::access_binding::IcebergCredentialResolver for ControlIdentityResolver {
        fn resolve_object_store_static(
            &self,
            _reference: &StaticCredentialReference,
        ) -> Result<novarocks_fs::ObjectStoreSecretMaterial, ConnectorError> {
            Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "this test resolver vends no object-store material",
            ))
        }

        fn resolve_catalog_control(
            &self,
            reference: &StaticCredentialReference,
        ) -> Result<crate::access_binding::IcebergRestAuthMaterial, ConnectorError> {
            assert_eq!(reference.name(), "coordinator");
            Ok(crate::access_binding::IcebergRestAuthMaterial::Oauth2 {
                client_id: "coordinator-client".to_string(),
                client_secret: novarocks_fs::SecretValue::new("coordinator-secret"),
            })
        }
    }

    #[test]
    fn rest_generation_binding_carries_the_declared_control_identity() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let resources = novarocks_fs::FsAccessResources::new(
            Arc::new(
                novarocks_fs::ObjectStoreProviderPool::new(
                    novarocks_fs::ObjectStoreProviderPoolOptions::default(),
                )
                .expect("provider pool"),
            ),
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let template = crate::access_binding::IcebergReadBinding::with_metadata_credential_resolver(
            resources,
            Arc::new(ControlIdentityResolver),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            template,
            runtime.handle().clone(),
        ));
        let properties = vec![
            ("iceberg.catalog.type".to_string(), "rest".to_string()),
            ("uri".to_string(), "http://127.0.0.1:1".to_string()),
            ("header.x-tenant".to_string(), "blue".to_string()),
        ];
        let catalog_name = CatalogName::parse("ice").expect("catalog name");
        let control = CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::CatalogControl,
            CredentialConsumerRole::Coordinator,
            CatalogCredentialMode::Static(
                StaticCredentialReference::try_new("coordinator", "v1").expect("reference"),
            ),
        )
        .expect("control binding");
        let request = factory_request_with_catalog_properties(
            &factory,
            catalog_name.clone(),
            properties.clone(),
            catalog_properties(catalog_name, &properties, vec![control]),
        );

        let unpublished = factory
            .prepare_unpublished(&request)
            .expect("REST generation");
        match unpublished
            .runtime()
            .resources()
            .planning_binding()
            .resolve_catalog_control_identity()
            .expect("declared identity resolves")
        {
            Some(crate::access_binding::IcebergRestAuthMaterial::Oauth2 { client_id, .. }) => {
                assert_eq!(client_id, "coordinator-client");
            }
            other => panic!("unexpected control identity: {other:?}"),
        }
    }

    #[test]
    fn rest_factory_refuses_authentication_properties_before_runtime_construction() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ));
        for (key, value) in [
            ("header.authorization", "Bearer canary-value"),
            ("header.cookie", "session=canary-value"),
            ("header.content-type", "text/plain"),
            ("rest.auth.type", "oauth2"),
        ] {
            let request = rest_factory_request(
                &factory,
                "http://127.0.0.1:1".to_string(),
                vec![(key.to_string(), value.to_string())],
            );
            let error = factory
                .prepare_unpublished(&request)
                .expect_err("authentication properties must not build a generation");
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest, "{key}");
            let message = error.to_string();
            assert!(
                message.contains("CatalogControl or DataCredentialVending"),
                "{key}: {message}"
            );
            assert!(!message.contains("canary-value"), "{key}: {message}");
        }
    }

    #[test]
    fn rest_factory_without_unanchored_cleanup_still_attaches_for_non_ctas_work() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ));
        let request = factory_request(
            &factory,
            "ice",
            vec![
                ("iceberg.catalog.type".to_string(), "rest".to_string()),
                ("uri".to_string(), "http://127.0.0.1:1".to_string()),
            ],
        );

        let creation = factory
            .create_control(request)
            .expect("REST control without an explicit warehouse");
        assert!(creation.binding().staged_create().is_some());
    }

    #[test]
    fn hive_generation_installs_the_staged_create_adapter_and_refuses_at_admission() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let warehouse = tempfile::tempdir().expect("warehouse");
        let binding = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            binding,
            runtime.handle().clone(),
        ));
        let request = factory_request(
            &factory,
            "hive",
            vec![
                ("iceberg.catalog.type".to_string(), "hive".to_string()),
                (
                    "hive.metastore.uris".to_string(),
                    "thrift://127.0.0.1:9083".to_string(),
                ),
                (
                    "iceberg.catalog.warehouse".to_string(),
                    warehouse.path().display().to_string(),
                ),
            ],
        );

        let creation = factory.create_control(request).expect("Hive control");
        // Slot presence answers "does this connector implement staged creation",
        // which is a property of the connector. Whether *this* catalog can run
        // a CTAS is a separate question, and it is answered by the catalog
        // owner before the statement's source executes.
        assert!(
            creation.binding().staged_create().is_some(),
            "every Iceberg generation installs the staged-create adapter"
        );
    }
    #[test]
    fn generations_keep_independent_catalog_clients() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let access = crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        let factory = IcebergConnectorFactory::new(IcebergMetadataResources::new(
            access,
            runtime.handle().clone(),
        ));
        let properties = warehouse.catalog_properties().to_vec();
        let (first_creation, first) = factory
            .create_control_with_runtime(factory_request(&factory, "ice", properties.clone()))
            .unwrap();
        let (second_creation, second) = factory
            .create_control_with_runtime(factory_request(&factory, "ice", properties))
            .unwrap();
        assert!(!Arc::ptr_eq(
            first.novarocks_catalog(),
            second.novarocks_catalog()
        ));
        assert_ne!(
            first_creation.binding().control_runtime_id(),
            second_creation.binding().control_runtime_id()
        );
    }
}
