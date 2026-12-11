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

//! Development catalog removal owns one local generation and one mutation receipt.

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use novarocks_catalog::{
    CatalogAdmission, CatalogApplicationError, CatalogApplicationPort, CatalogApplicationService,
    CatalogCreateCommand, CatalogDesiredStateSource, CatalogDesiredStateSourceInput,
    CatalogDropCommand, CatalogMutationReceipt, CatalogRuntimeObservation,
    CatalogRuntimePublisherSink, ConnectorControlHost,
};
use novarocks_connector_api::connector::{
    ConnectorBeginScanRequest, ConnectorControlBinding, ConnectorControlResolver,
    ConnectorExecutionDistribution, ConnectorListTablesRequest, ConnectorMetadata,
    ConnectorNamespaceRequest, ConnectorScan, ConnectorScanPlanning, ConnectorSplitPlanningRequest,
    ConnectorTableMetadata, ConnectorTableRequest,
};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorInstanceDescriptor, ConnectorInstanceId,
    ConnectorProviderBinding, ConnectorProviderId, ConnectorScanHandle, ConnectorTableHandle,
    ProviderBindingEpoch,
};
use novarocks_mv::dependency::{
    MvDependencyObjectRef, MvDependencyObjectType, MvDependencyStorageEngine,
};
use novarocks_mv::state_store_repository::key::{dependency_by_upstream_key, target_lookup_key};
use novarocks_state_store::{CommitOutcome, Key, Precondition, StateStore};
use novarocks_state_store_testkit::testing::InMemoryStateStore;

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
    instance_id: ConnectorInstanceId,
    incarnation: ProviderBindingEpoch,
}

impl ConnectorMetadata for TestControl {
    fn instance_id(&self) -> &ConnectorInstanceId {
        &self.instance_id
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
        novarocks_connector_types::PureProviderCompileError<ConnectorError>,
    > {
        Err(unsupported().into())
    }
}

impl ConnectorScanPlanning for TestControl {
    fn instance_id(&self) -> &ConnectorInstanceId {
        &self.instance_id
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
    ) -> Result<ConnectorProviderBinding, ConnectorError> {
        ConnectorProviderBinding::try_new(
            novarocks_connector_types::ConnectorProviderId::parse("iceberg")
                .expect("valid static provider identity"),
            self.instance_id.as_str(),
            self.incarnation.to_bytes(),
            "default",
        )
        .map_err(|error| ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string()))
    }
}

/// Mints a distinct control generation per materialization, like a real
/// provider role factory would: reusing an incarnation trips the retired-generation guard.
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
    fn provider_id(&self) -> ConnectorProviderId {
        ConnectorProviderId::parse("iceberg").expect("static provider ID")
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
    ) -> Arc<dyn novarocks_connector_api::connector::ProviderCatalogControlFactory> {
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

impl novarocks_connector_api::connector::ProviderCatalogControlFactory for ReadyCatalogFactory {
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
            properties.as_catalog_properties().provider_id(),
            self.identity.provider_id(),
        );
        assert_eq!(
            properties.handle().catalog_name(),
            self.identity.instance_id(),
        );

        let incarnation = self.factory.incarnations.fetch_add(1, Ordering::Relaxed) + 1;
        async move {
            let provider = Arc::new(TestControl {
                instance_id: properties.handle().catalog_name().clone(),
                incarnation: ProviderBindingEpoch::from_bytes([incarnation; 16]),
            });
            let binding = ConnectorControlBinding::try_new(
                ConnectorInstanceDescriptor {
                    provider_id: ConnectorProviderId::parse("iceberg").expect("provider ID"),
                    instance_id: provider.instance_id.clone(),
                },
                provider.incarnation,
                novarocks_connector_types::testkit::connector_control_runtime_id(),
                provider.clone(),
                provider.clone(),
                provider,
                None,
            )
            .expect("control binding")
            .with_catalog_properties(properties.as_catalog_properties().clone())
            .map_err(novarocks_connector_api::connector::ConnectorMaterializationError::from)?;
            novarocks_connector_api::connector::ConnectorControlRoleBinding::try_new(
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

fn catalog(name: &str) -> ConnectorInstanceId {
    ConnectorInstanceId::parse(name).expect("instance ID")
}

fn create_command(name: &str) -> CatalogCreateCommand {
    CatalogCreateCommand {
        instance_id: catalog(name),
        display_name: name.to_string(),
        connector_name: Some("iceberg".to_string()),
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
        instance_id: catalog(name),
        if_exists: false,
    }
}

#[derive(Default)]
struct RuntimePublisher {
    retired: Mutex<Vec<(ConnectorInstanceId, u64)>>,
}

impl CatalogRuntimePublisherSink for RuntimePublisher {
    fn publish_catalog_runtime(
        &self,
        _: CatalogRuntimeObservation,
    ) -> Result<(), CatalogApplicationError> {
        Ok(())
    }

    fn unpublish_catalog_runtime(
        &self,
        instance_id: &ConnectorInstanceId,
        generation: u64,
    ) -> Result<(), CatalogApplicationError> {
        self.retired
            .lock()
            .unwrap()
            .push((instance_id.clone(), generation));
        Ok(())
    }
}

struct DevelopmentCatalogs {
    control: Arc<ConnectorControlHost>,
    publisher: Arc<RuntimePublisher>,
    application: CatalogApplicationService,
}

impl DevelopmentCatalogs {
    fn new() -> Self {
        let control = Arc::new(
            ConnectorControlHost::with_role_factories(vec![Arc::new(ReadyFactory::new())])
                .expect("control host"),
        );
        let source = CatalogDesiredStateSource::from_input(
            CatalogDesiredStateSourceInput::DevMemory,
            novarocks_cluster_types::testkit::coordinator_process_id(),
        )
        .expect("development catalog source");
        let publisher = Arc::new(RuntimePublisher::default());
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

fn mv_reference_keys(name: &str) -> [Key; 2] {
    let upstream = MvDependencyObjectRef {
        catalog: Some(name.to_string()),
        database_or_namespace: "sales".to_string(),
        name: "orders".to_string(),
        object_type: MvDependencyObjectType::Table,
        storage_engine: MvDependencyStorageEngine::Iceberg,
    };
    [
        target_lookup_key(name, "sales", "orders_mv").expect("MV target lookup key"),
        dependency_by_upstream_key(&upstream, 1, 0).expect("MV upstream dependency key"),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_drop_with_mv_references_commits_once_and_preserves_the_references() {
    let fixture = DevelopmentCatalogs::new();
    let name = "catalog.analytics";
    let instance_id = catalog(name);
    let original = fixture
        .application
        .create_catalog(create_command(name))
        .expect("CREATE CATALOG");
    let store = InMemoryStateStore::new("catalog-drop-with-mv-references");
    let keys = mv_reference_keys(name);
    let marker = Bytes::from_static(b"MV reference");
    let (attempt, _) = store.attempts().reserve().expect("reserve a seed attempt");
    let mut seed = store
        .begin_write(attempt, "seed MV reference indexes")
        .await
        .expect("begin a seed transaction");
    for key in &keys {
        seed.put(
            key.clone(),
            marker.clone().try_into().expect("StateStore value"),
            Precondition::Absent,
        )
        .await
        .expect("seed an MV reference");
    }
    assert!(matches!(seed.commit().await, CommitOutcome::Committed(_)));

    let receipt = CatalogMutationReceipt::default();
    fixture
        .application
        .drop_catalog_in_memory(drop_command(name), &receipt)
        .await
        .expect("DROP CATALOG with target and upstream references");
    assert!(receipt.has_committed_effect());
    assert!(receipt.durable_commit_receipt().is_none());
    assert!(receipt.commit_observation().is_none());
    assert!(matches!(
        fixture.application.admit_catalog(&instance_id),
        CatalogAdmission::Absent
    ));

    let missing_receipt = CatalogMutationReceipt::default();
    fixture
        .application
        .drop_catalog_in_memory(
            CatalogDropCommand {
                instance_id: instance_id.clone(),
                if_exists: true,
            },
            &missing_receipt,
        )
        .await
        .expect("DROP CATALOG IF EXISTS on the removed catalog");
    assert!(!missing_receipt.has_committed_effect());
    assert_eq!(
        *fixture.publisher.retired.lock().unwrap(),
        [(instance_id, original.generation)]
    );

    let mut read = store.begin_read().await.expect("read MV references");
    for key in &keys {
        let record = read
            .get(key)
            .await
            .expect("read a seeded key")
            .expect("DROP CATALOG retains MV state");
        assert_eq!(record.value.as_bytes(), marker.as_ref());
    }
    read.abort().await.expect("close the observation");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreferenced_catalog_drops_and_retires_its_projection() {
    let fixture = DevelopmentCatalogs::new();
    let instance_id = catalog("catalog.analytics");
    let other_instance = catalog("catalog.raw");
    let original = fixture
        .application
        .create_catalog(create_command(instance_id.as_str()))
        .expect("CREATE CATALOG");
    let other = fixture
        .application
        .create_catalog(create_command(other_instance.as_str()))
        .expect("CREATE CATALOG");

    let receipt = CatalogMutationReceipt::default();
    fixture
        .application
        .drop_catalog_in_memory(drop_command(instance_id.as_str()), &receipt)
        .await
        .expect("DROP CATALOG");
    assert!(receipt.has_committed_effect());
    assert!(matches!(
        fixture.application.admit_catalog(&instance_id),
        CatalogAdmission::Absent
    ));
    assert!(
        fixture
            .control
            .observe_current_binding(&instance_id)
            .is_err()
    );
    assert!(matches!(
        fixture.application.admit_catalog(&other_instance),
        CatalogAdmission::Ready(current) if current == other
    ));
    assert_eq!(
        *fixture.publisher.retired.lock().unwrap(),
        [(instance_id, original.generation)]
    );
}
