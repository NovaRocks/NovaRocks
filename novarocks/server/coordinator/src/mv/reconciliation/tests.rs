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

//! Observe the coordinator's internal timer selection and role-local metrics.

mod metrics;
mod schedule;

use super::{
    round::Sources,
    schedule::{AdmissionWake, Schedule},
};
use crate::metrics::{
    CoordinatorMetricsRegistry,
    mv_reconciliation::{Metrics, Outcome},
};
use novarocks_catalog::{
    CatalogAdmission, CatalogApplicationError, CatalogApplicationPort,
    CatalogConfigurationAdmission, CatalogConfigurationObservation, CatalogCreateCommand,
    CatalogDropCommand, CatalogLogicalConfig, CatalogRuntimeObservation, ConnectorControlHost,
};
use novarocks_connector_api::connector::{
    CatalogScopeIdentity, ConnectorControlResolver, ConnectorControlRoleBindingFactory,
    MaterializationContext,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName as Catalog, CatalogProperties, CatalogProperty, CatalogVersion,
    ConnectorControlRuntimeId as Runtime, ConnectorName, ConnectorTableObjectId,
    ConnectorViewIdentity, LocalConnectorBindingKey,
};
use novarocks_iceberg::{
    access_binding::IcebergReadBinding,
    novarocks_fs,
    resources::IcebergMetadataResources,
    testkit::{
        http::{Reply, Script},
        rest_catalog::RestTestCatalog,
    },
};
use novarocks_mv::rewrite_index::Candidate;
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Default)]
struct Application(Mutex<BTreeMap<Catalog, CatalogConfigurationObservation>>);

impl CatalogApplicationPort for Application {
    fn create_catalog(
        &self,
        _: CatalogCreateCommand,
    ) -> Result<CatalogRuntimeObservation, CatalogApplicationError> {
        unreachable!()
    }
    fn drop_catalog(&self, _: CatalogDropCommand) -> Result<(), CatalogApplicationError> {
        unreachable!()
    }
    fn admit_catalog(&self, _: &Catalog) -> CatalogAdmission {
        unreachable!()
    }
    fn admit_catalog_configuration(&self, name: &Catalog) -> CatalogConfigurationAdmission {
        self.0.lock().unwrap().get(name).cloned().map_or(
            CatalogConfigurationAdmission::Absent,
            CatalogConfigurationAdmission::Ready,
        )
    }
}

struct Fixture {
    application: Arc<Application>,
    controls: Arc<ConnectorControlHost>,
    sources: Sources,
    metrics: Arc<Metrics>,
    schedule: Schedule,
    desired: Arc<Mutex<BTreeMap<CatalogHandle, ConnectorName>>>,
}

impl Fixture {
    fn new() -> Self {
        let application = Arc::new(Application::default());
        let controls = Arc::new(ConnectorControlHost::new());
        let desired = Arc::new(Mutex::new(BTreeMap::new()));
        let list = desired.clone();
        let sources = Sources {
            #[cfg(novarocks_dev_controls)]
            controls_test: None,
            application: application.clone(),
            controls: controls.clone(),
            index: Default::default(),
            wake: Arc::new(AdmissionWake::default()),
            desired: Arc::new(move || Ok(list.lock().unwrap().clone())),
        };
        Self {
            application,
            controls,
            sources,
            desired,
            metrics: CoordinatorMetricsRegistry::new()
                .unwrap()
                .install_mv_reconciliation(|| 0)
                .unwrap(),
            schedule: Schedule::new(Duration::from_secs(3600)),
        }
    }

    async fn install(&self, catalog: &RestTestCatalog, name: &str) -> (Catalog, Runtime) {
        let runtime = tokio::runtime::Handle::current();
        let resources = IcebergMetadataResources::new(
            IcebergReadBinding::new(
                None,
                novarocks_fs::FsAccessResolver::new(),
                Arc::new(novarocks_fs::TokioFileIoRuntime::new(runtime.clone())),
                novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
                Arc::new(novarocks_fs::TokioFileIoSpawner::new(runtime.clone())),
            ),
            runtime,
        );
        let connector = ConnectorName::parse("iceberg").unwrap();
        let instance = Catalog::parse(name).unwrap();
        let handle = CatalogHandle::new(instance.clone(), CatalogVersion::from_bytes([57; 32]));
        let properties = catalog.catalog_properties().to_vec();
        let input = CatalogProperties::new(
            handle.clone(),
            connector.clone(),
            1,
            properties
                .iter()
                .map(|(k, v)| CatalogProperty::new(k, v).unwrap())
                .collect(),
            vec![],
        )
        .unwrap();
        let factory = novarocks_iceberg::IcebergControlRoleBindingFactory::new(
            resources,
            std::num::NonZeroUsize::new(1).unwrap(),
        );
        let source_entry_id = uuid::Uuid::now_v7();
        let catalog = factory.open_catalog(CatalogScopeIdentity::new(
            connector.clone(),
            instance.clone(),
            source_entry_id,
        ));
        let binding = catalog
            .materialize(
                factory.normalize_and_validate(input).unwrap(),
                MaterializationContext::new(Instant::now() + Duration::from_secs(10)),
            )
            .await
            .unwrap();
        novarocks_catalog::test_support::register_role_binding(&self.controls, binding).unwrap();
        let pin = self.controls.acquire_current(&instance).unwrap();
        let id = pin.control_runtime_id();
        self.application.0.lock().unwrap().insert(
            instance.clone(),
            CatalogConfigurationObservation {
                runtime: CatalogRuntimeObservation {
                    source_entry_id,
                    catalog_name: instance.clone(),
                    connector_name: connector.clone(),
                    generation: 1,
                },
                control_runtime_id: id,
                configuration: Arc::new(
                    CatalogLogicalConfig::try_new(
                        instance.clone(),
                        connector.clone(),
                        name,
                        properties,
                        vec![],
                        1,
                    )
                    .unwrap(),
                ),
                session_defaults: Arc::default(),
                binding_key: LocalConnectorBindingKey {
                    catalog_name: instance.clone(),
                    incarnation: pin.binding().incarnation(),
                },
            },
        );
        self.desired.lock().unwrap().insert(handle, connector);
        (instance, id)
    }

    fn put(&self, name: &Catalog, id: Runtime, ns: &str, v: &str) {
        let candidate = Candidate {
            public_name: ConnectorViewIdentity {
                catalog_name: name.clone(),
                namespace: ns.into(),
                view: v.into(),
            },
            view_uuid: [1; 16],
            storage_object_id: ConnectorTableObjectId::try_new(bytes::Bytes::from_static(
                b"storage",
            ))
            .unwrap(),
            sources: vec![],
        };
        self.sources.index.write(Some(id), id, candidate).unwrap();
    }

    async fn next(&mut self) -> Outcome {
        let batch = self.schedule.next(&self.sources.wake).await.unwrap();
        let (outcome, updates) = self
            .sources
            .reconcile(&batch, &self.schedule, &self.metrics)
            .await
            .unwrap();
        self.schedule.finish(batch.trigger, updates).unwrap();
        outcome
    }
}

fn scripted() -> Script {
    Script::new().on("GET", "/v1/config", Reply::config(&[], &[], None))
}

fn empty() -> Reply {
    Reply::json(200, &json!({"namespaces":[]}))
}
const NS: &str = "/v1/namespaces";

mod round;
mod scan;
mod shutdown;
