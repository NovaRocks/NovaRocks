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

use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use super::{CatalogAdmissionObserver, CatalogRuntimeProjection};
use novarocks_catalog::{
    CatalogAdmission, CatalogApplicationPort, CatalogApplicationService,
    CatalogConfigurationAdmission, CatalogCreateCommand, CatalogDesiredStateSource,
    CatalogDesiredStateSourceInput, CatalogDropCommand, ConnectorControlHost,
    test_support::{MemoryPublication, memory_mutation},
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
    prepare: fn(ConnectorControlBinding) -> ConnectorControlBinding,
    pause: Option<Arc<tokio::sync::Notify>>,
}

impl ReadyFactory {
    fn new() -> Self {
        Self {
            incarnations: Arc::new(AtomicU8::new(0)),
            prepare: std::convert::identity,
            pause: None,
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
        let prepare = self.factory.prepare;
        let pause = self.factory.pause.clone();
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
            let binding = prepare(binding);
            if let Some(pause) = pause {
                pause.notified().await;
            }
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

pub(super) fn create_command(name: &str) -> CatalogCreateCommand {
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

pub(super) fn drop_command(name: &str) -> CatalogDropCommand {
    CatalogDropCommand {
        catalog_name: catalog(name),
        if_exists: false,
    }
}

pub(super) struct DevelopmentCatalogs {
    pub(super) control: Arc<ConnectorControlHost>,
    pub(super) retired: Arc<Mutex<Vec<novarocks_connector_types::ConnectorControlRuntimeId>>>,
    pub(super) application: Arc<CatalogApplicationService>,
    projection: Arc<CatalogRuntimeProjection>,
}

impl DevelopmentCatalogs {
    fn new() -> Self {
        Self::with_factory(ReadyFactory::new())
    }

    pub(super) fn with_binding(
        prepare: fn(ConnectorControlBinding) -> ConnectorControlBinding,
    ) -> Self {
        Self::with_factory(ReadyFactory {
            prepare,
            ..ReadyFactory::new()
        })
    }

    fn with_factory(factory: ReadyFactory) -> Self {
        let projection = CatalogRuntimeProjection::new();
        let retired = Arc::new(Mutex::new(Vec::new()));
        let observer = retired.clone();
        let control = Arc::new(
            ConnectorControlHost::with_role_factories(vec![Arc::new(factory)])
                .expect("control host")
                .with_retirement_observer(move |id| observer.lock().unwrap().push(id))
                .with_system_policies(vec![Arc::new(
                    novarocks_access_control_rules::DefaultSystemAccessControl,
                )])
                .unwrap(),
        );
        let source = CatalogDesiredStateSource::from_input(
            CatalogDesiredStateSourceInput::DevMemory,
            novarocks_cluster_types::testkit::coordinator_process_id(),
        )
        .expect("development catalog source");
        let application = CatalogApplicationService::new(
            source,
            control.clone(),
            projection.publisher(),
            tokio::runtime::Handle::current(),
        );
        Self {
            control,
            retired,
            projection,
            application: Arc::new(application),
        }
    }
}

struct FirstReader {
    application: Arc<CatalogApplicationService>,
    control: Arc<ConnectorControlHost>,
    publication: Arc<MemoryPublication>,
    notifications: Arc<AtomicUsize>,
}

impl CatalogAdmissionObserver for FirstReader {
    fn catalog_admitted(&self, name: &CatalogName) {
        use futures::FutureExt;

        assert_eq!(self.notifications.fetch_add(1, Ordering::SeqCst), 0);
        assert_eq!(self.publication.committed.load(Ordering::SeqCst), 1);
        assert_eq!(
            self.application.current_catalog_names().unwrap(),
            std::collections::BTreeSet::from([name.clone()])
        );
        let desired = self.application.desired_catalogs().unwrap();
        let runtime = self
            .application
            .admit_catalog(name)
            .require_ready(name)
            .unwrap();
        let config = self
            .application
            .admit_catalog_configuration(name)
            .require_ready(name)
            .unwrap();
        let pin = self.control.acquire_current(name).unwrap();
        assert_eq!(config.runtime, runtime);
        assert_eq!(config.control_runtime_id, pin.control_runtime_id());
        assert_eq!(
            config.binding_key,
            self.control.observe_current_binding(name).unwrap()
        );
        assert_eq!(config.binding_key.incarnation, pin.binding().incarnation());
        assert_eq!(desired.len(), 1);
        assert_eq!(
            desired.get(pin.binding().catalog_handle().unwrap()),
            Some(&runtime.connector_name)
        );
        let mut expected = create_command(name.as_str()).properties;
        expected.sort();
        assert_eq!(
            config.configuration.non_secret_properties(),
            expected.as_slice()
        );

        // A nested no-op must be able to take the DDL lock on this very poll.
        let (mutation, events) = memory_mutation(true);
        let mut command = create_command(name.as_str());
        command.if_not_exists = true;
        self.application
            .create_catalog_in_memory(command, mutation)
            .now_or_never()
            .expect("admission was sent under the DDL lock")
            .unwrap();
        assert_eq!(events.opened.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn materializing_catalog_is_invisible_until_the_first_post_commit_reader() {
    use novarocks_access_control::{AccessError, AccessSubject, CatalogAction};
    let pause = Arc::new(tokio::sync::Notify::new());
    let factory = ReadyFactory {
        pause: Some(pause.clone()),
        ..ReadyFactory::new()
    };
    let attempts = factory.incarnations.clone();
    let fixture = DevelopmentCatalogs::with_factory(factory);
    let app = &fixture.application;
    let name = catalog("lake");
    let access = fixture.control.access_control();
    let subject = AccessSubject::new("reader", vec![]).unwrap();
    let check = || access.check_catalog(&subject, "lake", &CatalogAction::ShowSchemas);
    let (mutation, publication) = memory_mutation(true);
    let notifications = Arc::new(AtomicUsize::new(0));
    let reader: Arc<dyn CatalogAdmissionObserver> = Arc::new(FirstReader {
        application: app.clone(),
        control: fixture.control.clone(),
        publication: publication.clone(),
        notifications: notifications.clone(),
    });
    fixture.projection.bind_admission_observer(&reader).unwrap();
    let mut create = app.create_catalog_in_memory(create_command("lake"), mutation);
    assert!(futures::poll!(&mut create).is_pending());
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
    assert_eq!(publication.opened.load(Ordering::SeqCst), 0);
    assert!(app.current_catalog_names().unwrap().is_empty());
    assert!(app.desired_catalogs().unwrap().is_empty());
    assert_eq!(app.admit_catalog(&name), CatalogAdmission::Absent);
    assert_eq!(
        app.admit_catalog_configuration(&name),
        CatalogConfigurationAdmission::Absent
    );
    assert!(fixture.control.acquire_current(&name).is_err());
    assert!(matches!(
        check().await,
        Err(AccessError::SourceUnavailable(_))
    ));
    assert_eq!(notifications.load(Ordering::SeqCst), 0);
    pause.notify_one();
    create.await.unwrap();
    check().await.unwrap();
    assert_eq!(notifications.load(Ordering::SeqCst), 1);
    assert_eq!(publication.authorized.load(Ordering::SeqCst), 1);
    assert!(
        app.create_catalog_in_memory(create_command("lake"), memory_mutation(true).0)
            .await
            .is_err()
    );
    app.drop_catalog_in_memory(drop_command("lake"), memory_mutation(true).0)
        .await
        .unwrap();
    assert!(matches!(
        check().await,
        Err(AccessError::SourceUnavailable(_))
    ));
    assert_eq!(app.admit_catalog(&name), CatalogAdmission::Absent);
    assert!(app.current_catalog_names().unwrap().is_empty());
    assert!(app.desired_catalogs().unwrap().is_empty());
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
    assert_eq!(notifications.load(Ordering::SeqCst), 1);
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
    assert_eq!(*fixture.retired.lock().unwrap(), [original]);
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
    assert_eq!(*fixture.retired.lock().unwrap(), [original]);
}
