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

//! Test-only fixtures for consumers of Catalog application contracts.

use std::sync::Arc;

use novarocks_connector_api::connector::{
    ConnectorBeginScanRequest, ConnectorControlBinding, ConnectorControlWriteBinding,
    ConnectorExecutionDistribution, ConnectorListTablesRequest, ConnectorMetadata,
    ConnectorNamespaceRequest, ConnectorScan, ConnectorScanPlanning, ConnectorSplitPlanningRequest,
    ConnectorTableMetadata, ConnectorTableRequest,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorControlRuntimeId, ConnectorError,
    ConnectorErrorKind, ConnectorName, ConnectorScanHandle, ConnectorTableHandle,
    LocalConnectorBinding, LocalConnectorBindingEpoch,
};

use crate::ConnectorWriteStackPin;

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
        Err(novarocks_connector_types::PureConnectorCompileError::Connector(unsupported()))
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

#[cfg(any(test, feature = "test-support"))]
mod control;
#[cfg(any(test, feature = "test-support"))]
pub use control::{TestConnectorControlRegistry, connector_request_context, test_request_context};

/// Builds a minimal control binding for a test-only connector factory.
pub fn test_control_binding(incarnation: u8) -> ConnectorControlBinding {
    test_control_binding_for(
        CatalogName::parse("catalog.analytics").expect("static catalog name"),
        incarnation,
    )
}

/// Builds a minimal control binding for an arbitrary test catalog identity.
pub fn test_control_binding_for(
    catalog_name: CatalogName,
    incarnation: u8,
) -> ConnectorControlBinding {
    let connector = Arc::new(TestControl {
        catalog_name,
        incarnation: LocalConnectorBindingEpoch::from_bytes([incarnation; 16]),
    });
    ConnectorControlBinding::try_new(
        CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").expect("static connector name"),
            catalog_name: connector.catalog_name.clone(),
        },
        connector.incarnation,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        connector.clone(),
        connector.clone(),
        connector,
        None,
    )
    .expect("test control binding")
}

/// Creates a lease only for a consumer's local test double. Production code
/// can acquire this capability solely from `ConnectorControlHost`.
pub fn write_stack_lease(
    control_runtime_id: ConnectorControlRuntimeId,
    group: ConnectorControlWriteBinding,
    release: impl FnOnce() + Send + Sync + 'static,
) -> ConnectorWriteStackPin {
    ConnectorWriteStackPin::new(control_runtime_id, group, release)
}

fn unsupported() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "test-only control capability",
    )
}

#[derive(Default)]
pub struct MemoryPublication {
    pub opened: std::sync::atomic::AtomicUsize,
    pub authorized: std::sync::atomic::AtomicUsize,
    pub committed: std::sync::atomic::AtomicUsize,
}

/// Supply the same authority interface used by an original statement.
pub fn memory_mutation(allowed: bool) -> (crate::DevelopmentMutation, Arc<MemoryPublication>) {
    use novarocks_connector_api::connector::{
        ConnectorPublicationAuthority, ConnectorPublicationOperation, ConnectorRequestContext,
    };
    use novarocks_connector_types::LakePublicationDisposition;
    use novarocks_resource_api::stop::StopSource;
    use std::sync::atomic::Ordering;

    #[derive(Clone)]
    struct Gate {
        allowed: bool,
        events: Arc<MemoryPublication>,
    }
    impl ConnectorPublicationAuthority for Gate {
        fn operation(&self) -> Option<Arc<dyn ConnectorPublicationOperation>> {
            self.events.opened.fetch_add(1, Ordering::SeqCst);
            Some(Arc::new(self.clone()))
        }
    }
    impl ConnectorPublicationOperation for Gate {
        fn authorize(&self) -> bool {
            self.events.authorized.fetch_add(1, Ordering::SeqCst);
            self.allowed
        }
        fn observe(
            &self,
            effect: Option<LakePublicationDisposition>,
            deleted: bool,
            finished: bool,
        ) {
            assert!(self.allowed && finished && !deleted);
            assert_eq!(effect, Some(LakePublicationDisposition::KnownCommitted));
            self.events.committed.fetch_add(1, Ordering::SeqCst);
        }
    }

    let events = Arc::new(MemoryPublication::default());
    let context = ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(10),
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_statement_publication(Some(Arc::new(Gate {
        allowed,
        events: events.clone(),
    })));
    (
        crate::DevelopmentMutation {
            request: context,
            deadline: None,
            cancelled: Box::pin(std::future::pending()),
        },
        events,
    )
}

fn published_catalog(binding: &ConnectorControlBinding) -> crate::control_host::PublishedCatalog {
    static NEXT_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let descriptor = binding.descriptor();
    let configuration = crate::CatalogLogicalConfig::try_new(
        descriptor.catalog_name.clone(),
        descriptor.connector_name.clone(),
        descriptor.catalog_name.as_str(),
        vec![],
        vec![],
        1,
    )
    .expect("valid test catalog configuration");
    crate::control_host::PublishedCatalog {
        observation: crate::CatalogRuntimeObservation {
            source_entry_id: uuid::Uuid::now_v7(),
            catalog_name: descriptor.catalog_name.clone(),
            connector_name: descriptor.connector_name.clone(),
            generation: NEXT_GENERATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        },
        configuration: Arc::new(configuration),
    }
}

pub fn register_binding(
    host: &crate::ConnectorControlHost,
    binding: ConnectorControlBinding,
) -> Result<(), ConnectorError> {
    let published = published_catalog(&binding);
    host.register_test_binding(binding, published)
}

pub fn register_role_binding(
    host: &crate::ConnectorControlHost,
    binding: novarocks_connector_api::connector::ConnectorControlRoleBinding,
) -> Result<(), ConnectorError> {
    let published = published_catalog(binding.control());
    host.register_role_binding(binding, published)
}

pub fn retire_current(
    host: &crate::ConnectorControlHost,
    name: &CatalogName,
) -> Result<(), ConnectorError> {
    host.retire_current(name).map(drop)
}

use std::sync::atomic::{AtomicUsize, Ordering};
pub(crate) struct ObservedCatalogAdmission {
    pub(crate) answers: Vec<crate::CatalogAdmission>,
    pub(crate) calls: AtomicUsize,
}
pub fn catalog_admissions(
    answers: Vec<crate::CatalogAdmission>,
) -> impl crate::CatalogApplicationPort {
    ObservedCatalogAdmission {
        answers,
        calls: AtomicUsize::new(0),
    }
}
impl crate::CatalogApplicationPort for ObservedCatalogAdmission {
    fn admit_catalog(&self, _: &novarocks_connector_types::CatalogName) -> crate::CatalogAdmission {
        let index = self.calls.fetch_add(1, Ordering::Relaxed);
        self.answers
            .get(index)
            .cloned()
            .expect("one original admission per observation phase")
    }
}
