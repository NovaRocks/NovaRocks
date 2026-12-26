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

//! Development catalog removal owns one local generation and one original publication.

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use novarocks_catalog::{
    CatalogAdmission, CatalogApplicationPort, CatalogApplicationService, CatalogCreateCommand,
    CatalogDesiredStateSource, CatalogDesiredStateSourceInput, CatalogDropCommand,
    CatalogRuntimePublisherSink, ConnectorControlHost,
};
use novarocks_connector_api::connector::{
    ConnectorBeginScanRequest, ConnectorControlBinding, ConnectorControlResolver,
    ConnectorExecutionDistribution, ConnectorListTablesRequest, ConnectorMetadata,
    ConnectorNamespaceRequest, ConnectorScan, ConnectorScanPlanning, ConnectorSplitPlanningRequest,
    ConnectorTableMetadata, ConnectorTableRequest,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorError, ConnectorErrorKind, ConnectorName,
    ConnectorScanHandle, ConnectorTableHandle, LocalConnectorBinding, LocalConnectorBindingEpoch,
};

// ---------------------------------------------------------------------------
// Minimal connector control fixture
// ---------------------------------------------------------------------------

fn unsupported() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "test-only control capability",
    )
}

struct TestControl {
    catalog_name: CatalogName,
    incarnation: LocalConnectorBindingEpoch,
}

impl ConnectorMetadata for TestControl {
    fn catalog_name(&self) -> &CatalogName {
        &self.catalog_name
    }

    fn namespace_exists(
        &self,
        _request: ConnectorNamespaceRequest,
    ) -> Result<bool, ConnectorError> {
        Err(unsupported())
    }

    fn table_exists(&self, _request: ConnectorTableRequest) -> Result<bool, ConnectorError> {
        Err(unsupported())
    }

    fn list_tables(
        &self,
        _request: ConnectorListTablesRequest,
    ) -> Result<Vec<novarocks_connector_types::ConnectorTableIdentity>, ConnectorError> {
        Err(unsupported())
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
        Err(unsupported().into())
    }
}

impl ConnectorScanPlanning for TestControl {
    fn catalog_name(&self) -> &CatalogName {
        &self.catalog_name
    }

    fn begin_scan(
        &self,
        _table: &ConnectorTableHandle,
        _request: ConnectorBeginScanRequest,
    ) -> Result<ConnectorScan, ConnectorError> {
        Err(unsupported())
    }

    fn plan_splits(
        &self,
        _scan: &ConnectorScanHandle,
        _request: ConnectorSplitPlanningRequest,
    ) -> Result<novarocks_connector_api::connector::ConnectorSplitPlanningResult, ConnectorError>
    {
        Err(unsupported())
    }
}

impl ConnectorExecutionDistribution for TestControl {
    fn declaration(
        &self,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<LocalConnectorBinding, ConnectorError> {
        LocalConnectorBinding::try_new(
            novarocks_connector_types::ConnectorName::parse("iceberg")
                .expect("valid static connector identity"),
            self.catalog_name.as_str(),
            self.incarnation.to_bytes(),
            "default",
        )
        .map_err(|error| ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string()))
    }
}

/// Mints a distinct control generation per materialization, like a real
/// connector role factory would: reusing an incarnation trips the retired-generation guard.
#[derive(Clone)]
struct ReadyFactory {
    incarnations: Arc<AtomicU8>,
}

impl ReadyFactory {
    fn new() -> Self {
        Self {
            incarnations: Arc::new(AtomicU8::new(0)),
        }
    }
}

impl novarocks_connector_api::connector::ConnectorControlRoleBindingFactory for ReadyFactory {
    fn connector_name(&self) -> ConnectorName {
        ConnectorName::parse("iceberg").expect("static connector name")
    }

    fn normalize_and_validate(
        &self,
        properties: novarocks_connector_types::CatalogProperties,
    ) -> Result<
        novarocks_connector_api::connector::NormalizedCatalogProperties,
        novarocks_connector_api::connector::ConnectorMaterializationError,
    > {
        novarocks_connector_api::connector::NormalizedCatalogProperties::try_new(properties).map_err(|detail| novarocks_connector_api::connector::ConnectorMaterializationError::new(
            novarocks_connector_api::connector::ConnectorMaterializationErrorClass::InvalidDefinition,
            novarocks_connector_api::connector::ConnectorMaterializationRetryDisposition::UntilDefinitionChanges,
            detail,
        ))
    }

    fn open_catalog(
        &self,
        identity: novarocks_connector_api::connector::CatalogScopeIdentity,
    ) -> Arc<dyn novarocks_connector_api::connector::ConnectorCatalogControlFactory> {
        Arc::new(ReadyCatalogFactory {
            factory: self.clone(),
            identity,
        })
    }
}

struct ReadyCatalogFactory {
    factory: ReadyFactory,
    identity: novarocks_connector_api::connector::CatalogScopeIdentity,
}

impl novarocks_connector_api::connector::ConnectorCatalogControlFactory for ReadyCatalogFactory {
    fn materialize(
        &self,
        properties: novarocks_connector_api::connector::NormalizedCatalogProperties,
        _context: novarocks_connector_api::connector::MaterializationContext,
    ) -> futures::future::BoxFuture<
        'static,
        Result<
            novarocks_connector_api::connector::ConnectorControlRoleBinding,
            novarocks_connector_api::connector::ConnectorMaterializationError,
        >,
    > {
        use futures::FutureExt;

        assert_eq!(
            properties.as_catalog_properties().connector_name(),
            self.identity.connector_name(),
        );
        assert_eq!(
            properties.handle().catalog_name(),
            self.identity.catalog_name(),
        );

        let incarnation = self.factory.incarnations.fetch_add(1, Ordering::Relaxed) + 1;
        async move {
            let connector = Arc::new(TestControl {
                catalog_name: properties.handle().catalog_name().clone(),
                incarnation: LocalConnectorBindingEpoch::from_bytes([incarnation; 16]),
            });
            let binding = ConnectorControlBinding::try_new(
                CatalogConnectorBinding {
                    connector_name: ConnectorName::parse("iceberg").expect("connector name"),
                    catalog_name: connector.catalog_name.clone(),
                },
                connector.incarnation,
                novarocks_connector_types::testkit::connector_control_runtime_id(),
                connector.clone(),
                connector.clone(),
                connector,
                None,
            )
            .expect("control binding")
            .with_catalog_properties(properties.as_catalog_properties().clone())
            .map_err(novarocks_connector_api::connector::ConnectorMaterializationError::from)?;
            novarocks_connector_api::connector::ConnectorControlRoleBinding::try_new(
                std::sync::Arc::new(novarocks_access_control_rules::AllowAll),
                properties,
                Arc::new(binding),
                None,
                None,
            )
            .map_err(novarocks_connector_api::connector::ConnectorMaterializationError::from)
        }
        .boxed()
    }
}

fn catalog(name: &str) -> CatalogName {
    CatalogName::parse(name).expect("catalog name")
}

fn create_command(name: &str) -> CatalogCreateCommand {
    CatalogCreateCommand {
        catalog_name: catalog(name),
        display_name: name.to_string(),
        connector_name: "iceberg".to_string(),
        properties: vec![
            ("iceberg.catalog.type".into(), "rest".into()),
            ("uri".into(), "http://127.0.0.1:1".into()),
            (
                "iceberg.catalog.warehouse".into(),
                "file:///tmp/novarocks-test-warehouse".into(),
            ),
        ],
        if_not_exists: false,
    }
}

fn drop_command(name: &str) -> CatalogDropCommand {
    CatalogDropCommand {
        catalog_name: catalog(name),
        if_exists: false,
    }
}

#[derive(Default)]
struct RuntimePublisher {
    retired: Mutex<Vec<novarocks_connector_types::ConnectorControlRuntimeId>>,
}

impl CatalogRuntimePublisherSink for RuntimePublisher {}

struct DevelopmentCatalogs {
    control: Arc<ConnectorControlHost>,
    publisher: Arc<RuntimePublisher>,
    application: CatalogApplicationService,
}

impl DevelopmentCatalogs {
    fn new() -> Self {
        let publisher = Arc::new(RuntimePublisher::default());
        let observer = publisher.clone();
        let control = Arc::new(
            ConnectorControlHost::with_role_factories(vec![Arc::new(ReadyFactory::new())])
                .expect("control host")
                .with_retirement_observer(move |id| observer.retired.lock().unwrap().push(id)),
        );
        let source = CatalogDesiredStateSource::from_input(
            CatalogDesiredStateSourceInput::DevMemory,
            novarocks_cluster_types::testkit::coordinator_process_id(),
        )
        .expect("development catalog source");
        let application = CatalogApplicationService::new(
            source,
            control.clone(),
            publisher.clone(),
            tokio::runtime::Handle::current(),
        );
        Self {
            control,
            publisher,
            application,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_drop_commits_once_and_if_exists_does_not_repeat_retirement() {
    let fixture = DevelopmentCatalogs::new();
    let name = "catalog.analytics";
    let catalog_name = catalog(name);
    fixture
        .application
        .create_catalog_in_memory(
            create_command(name),
            novarocks_catalog::test_support::memory_mutation(true).0,
        )
        .await
        .expect("CREATE CATALOG");
    let original = fixture
        .control
        .observe_current_control_runtime(&catalog_name)
        .unwrap();

    let (mutation, commits) = novarocks_catalog::test_support::memory_mutation(true);
    fixture
        .application
        .drop_catalog_in_memory(drop_command(name), mutation)
        .await
        .expect("DROP CATALOG");
    assert_eq!(commits.committed.load(Ordering::SeqCst), 1);
    assert!(matches!(
        fixture.application.admit_catalog(&catalog_name),
        CatalogAdmission::Absent
    ));

    let (missing, missing_commits) = novarocks_catalog::test_support::memory_mutation(true);
    fixture
        .application
        .drop_catalog_in_memory(
            CatalogDropCommand {
                catalog_name: catalog_name.clone(),
                if_exists: true,
            },
            missing,
        )
        .await
        .expect("DROP CATALOG IF EXISTS on the removed catalog");
    assert_eq!(missing_commits.opened.load(Ordering::SeqCst), 0);
    assert_eq!(missing_commits.committed.load(Ordering::SeqCst), 0);
    assert_eq!(*fixture.publisher.retired.lock().unwrap(), [original]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreferenced_catalog_drops_and_retires_its_projection() {
    let fixture = DevelopmentCatalogs::new();
    let catalog_name = catalog("catalog.analytics");
    let other_instance = catalog("catalog.raw");
    fixture
        .application
        .create_catalog_in_memory(
            create_command(catalog_name.as_str()),
            novarocks_catalog::test_support::memory_mutation(true).0,
        )
        .await
        .expect("CREATE CATALOG");
    let original = fixture
        .control
        .observe_current_control_runtime(&catalog_name)
        .unwrap();
    fixture
        .application
        .create_catalog_in_memory(
            create_command(other_instance.as_str()),
            novarocks_catalog::test_support::memory_mutation(true).0,
        )
        .await
        .expect("CREATE CATALOG");

    let other = fixture
        .application
        .admit_catalog(&other_instance)
        .require_ready(&other_instance)
        .unwrap();
    let (mutation, commits) = novarocks_catalog::test_support::memory_mutation(true);
    fixture
        .application
        .drop_catalog_in_memory(drop_command(catalog_name.as_str()), mutation)
        .await
        .expect("DROP CATALOG");
    assert_eq!(commits.committed.load(Ordering::SeqCst), 1);
    assert!(matches!(
        fixture.application.admit_catalog(&catalog_name),
        CatalogAdmission::Absent
    ));
    assert!(
        fixture
            .control
            .observe_current_binding(&catalog_name)
            .is_err()
    );
    assert!(matches!(
        fixture.application.admit_catalog(&other_instance),
        CatalogAdmission::Ready(current) if current == other
    ));
    assert_eq!(*fixture.publisher.retired.lock().unwrap(), [original]);
}
