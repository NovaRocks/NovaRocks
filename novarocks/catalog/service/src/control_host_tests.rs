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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use super::ConnectorControlHost;
use crate::test_support::{register_binding, retire_current};
use bytes::Bytes;
use novarocks_connector_api::connector::ConnectorDataMutationPlan;
use novarocks_connector_api::connector::{
    ConnectorBeginScanRequest, ConnectorCatalogMutation, ConnectorCatalogMutationReceipt,
    ConnectorCatalogMutationReconcileRequest, ConnectorCatalogMutationRequest,
    ConnectorCatalogMutationResolver, ConnectorCleanupMaintenance, ConnectorControlBinding,
    ConnectorControlResolver, ConnectorDataMutation, ConnectorDataMutationExecuteRequest,
    ConnectorDataMutationPlanningRequest, ConnectorDataMutationReconcileRequest,
    ConnectorDistributedRewrite, ConnectorDistributedRewritePlan,
    ConnectorDistributedRewritePlanningRequest, ConnectorDistributedRewriteReceipt,
    ConnectorExecutionDistribution, ConnectorListTablesRequest, ConnectorMetadata,
    ConnectorMetadataMaintenance, ConnectorMetadataMaintenanceExecuteRequest,
    ConnectorMetadataMaintenancePlan, ConnectorMetadataMaintenancePlanningRequest,
    ConnectorNamespaceRequest, ConnectorScan, ConnectorScanPlanning, ConnectorSplitPlanningRequest,
    ConnectorStatistics, ConnectorStatisticsResolver, ConnectorTableMetadata,
    ConnectorTableRequest, ConnectorWriteControl, ConnectorWriteReceipt, ExternalMutationOutcome,
    StatisticsReadRequest, StatisticsReader,
};
use novarocks_connector_types::ConnectorDataMutationReceipt;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogProperties, CatalogProperty,
    CatalogVersion, ConnectorControlRuntimeId, ConnectorError, ConnectorErrorKind, ConnectorName,
    ConnectorScanHandle, ConnectorTableHandle, LocalConnectorBinding, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};
use novarocks_connector_types::{
    StatisticsDataVersion, StatisticsEvidence, StatisticsEvidenceRevision, StatisticsRowCoverage,
};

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

fn binding(incarnation: u8) -> ConnectorControlBinding {
    let connector = Arc::new(TestControl {
        catalog_name: CatalogName::parse("catalog.analytics").expect("catalog name"),
        incarnation: LocalConnectorBindingEpoch::from_bytes([incarnation; 16]),
    });
    ConnectorControlBinding::try_new(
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
}

fn catalog_properties(selected_catalog_name: CatalogName) -> CatalogProperties {
    CatalogProperties::new(
        CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([3; 32])),
        ConnectorName::parse("iceberg").expect("static connector name"),
        1,
        vec![CatalogProperty::new("warehouse", "s3://rewrite-session").expect("valid warehouse")],
        Vec::new(),
    )
    .expect("valid catalog properties")
}

struct TestMutation {
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
}

impl ConnectorCatalogMutation for TestMutation {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }

    fn execute(
        &self,
        _request: ConnectorCatalogMutationRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError> {
        Err(unsupported())
    }

    fn reconcile(
        &self,
        _request: ConnectorCatalogMutationReconcileRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError> {
        Err(unsupported())
    }
}

fn binding_with_mutation(incarnation: u8) -> ConnectorControlBinding {
    let binding = binding(incarnation);
    let descriptor = binding.descriptor().clone();
    let incarnation = binding.incarnation();
    let connector = Arc::new(TestControl {
        catalog_name: descriptor.catalog_name.clone(),
        incarnation,
    });
    ConnectorControlBinding::try_new(
        descriptor.clone(),
        incarnation,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        connector.clone(),
        connector.clone(),
        connector,
        Some(Arc::new(TestMutation {
            descriptor,
            incarnation,
        })),
    )
    .expect("control binding with mutation")
}

struct TestDataMutation {
    descriptor: CatalogConnectorBinding,
    key: LocalConnectorBindingKey,
}

impl ConnectorDataMutation for TestDataMutation {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }

    fn plan_mutation(
        &self,
        _request: ConnectorDataMutationPlanningRequest,
    ) -> Result<ConnectorDataMutationPlan, ConnectorError> {
        Err(unsupported())
    }

    fn execute(
        &self,
        _request: ConnectorDataMutationExecuteRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError> {
        Err(unsupported())
    }

    fn reconcile(
        &self,
        _request: ConnectorDataMutationReconcileRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError> {
        Err(unsupported())
    }
}

fn binding_with_data_mutation(incarnation_byte: u8) -> ConnectorControlBinding {
    let binding = binding(incarnation_byte);
    let descriptor = binding.descriptor().clone();
    let incarnation = binding.incarnation();
    let key = LocalConnectorBindingKey {
        catalog_name: descriptor.catalog_name.clone(),
        incarnation,
    };
    let connector = Arc::new(TestControl {
        catalog_name: descriptor.catalog_name.clone(),
        incarnation,
    });
    ConnectorControlBinding::try_new_with_data_mutation(
        descriptor.clone(),
        incarnation,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        connector.clone(),
        connector.clone(),
        connector,
        None,
        Some(Arc::new(TestDataMutation { descriptor, key })),
    )
    .expect("control binding with data mutation")
}

struct TestCleanupMaintenance {
    descriptor: CatalogConnectorBinding,
    key: LocalConnectorBindingKey,
}

impl ConnectorCleanupMaintenance for TestCleanupMaintenance {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }
}

fn binding_with_cleanup_maintenance(incarnation_byte: u8) -> ConnectorControlBinding {
    let binding = binding(incarnation_byte);
    let descriptor = binding.descriptor().clone();
    let incarnation = binding.incarnation();
    let key = LocalConnectorBindingKey {
        catalog_name: descriptor.catalog_name.clone(),
        incarnation,
    };
    let connector = Arc::new(TestControl {
        catalog_name: descriptor.catalog_name.clone(),
        incarnation,
    });
    ConnectorControlBinding::try_new_with_all_maintenance_capabilities_cleanup_and_staged_create(
        descriptor.clone(),
        incarnation,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        connector.clone(),
        connector.clone(),
        connector,
        None,
        None,
        None,
        None,
        Some(Arc::new(TestCleanupMaintenance { descriptor, key })),
        None,
        None,
        None,
    )
    .expect("control binding with cleanup maintenance")
}

struct TestMetadataMaintenance {
    descriptor: CatalogConnectorBinding,
    key: LocalConnectorBindingKey,
}

impl ConnectorMetadataMaintenance for TestMetadataMaintenance {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }

    fn plan_maintenance(
        &self,
        _request: ConnectorMetadataMaintenancePlanningRequest,
    ) -> novarocks_connector_api::connector::ConnectorMetadataMaintenanceFuture<
        '_,
        ConnectorMetadataMaintenancePlan,
    > {
        Box::pin(async { Err(unsupported()) })
    }

    fn begin_execute(
        &self,
        _request: ConnectorMetadataMaintenanceExecuteRequest,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceExecution,
        ConnectorError,
    > {
        Err(unsupported())
    }
}

fn binding_with_metadata_maintenance(incarnation_byte: u8) -> ConnectorControlBinding {
    let binding = binding(incarnation_byte);
    let descriptor = binding.descriptor().clone();
    let incarnation = binding.incarnation();
    let key = LocalConnectorBindingKey {
        catalog_name: descriptor.catalog_name.clone(),
        incarnation,
    };
    let connector = Arc::new(TestControl {
        catalog_name: descriptor.catalog_name.clone(),
        incarnation,
    });
    ConnectorControlBinding::try_new_with_all_capabilities_and_metadata_maintenance(
        descriptor.clone(),
        incarnation,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        connector.clone(),
        connector.clone(),
        connector,
        None,
        None,
        Some(Arc::new(TestMetadataMaintenance { descriptor, key })),
        None,
        None,
    )
    .expect("control binding with metadata maintenance")
}

struct TestDistributedRewrite {
    descriptor: CatalogConnectorBinding,
    key: LocalConnectorBindingKey,
}

impl ConnectorDistributedRewrite for TestDistributedRewrite {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }

    fn plan_rewrite(
        &self,
        _request: ConnectorDistributedRewritePlanningRequest,
        _creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorDistributedRewritePlan,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        Err(novarocks_connector_types::PureConnectorCompileError::Connector(unsupported()))
    }

    fn finalize_rewrite(
        &self,
        _plan: &ConnectorDistributedRewritePlan,
        _receipt: &ConnectorWriteReceipt,
    ) -> Result<ConnectorDistributedRewriteReceipt, ConnectorError> {
        Err(unsupported())
    }
}

struct TestWrite {
    key: LocalConnectorBindingKey,
}

impl ConnectorWriteControl for TestWrite {
    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }
}

fn binding_with_distributed_rewrite(
    incarnation_byte: u8,
    include_write: bool,
) -> ConnectorControlBinding {
    let binding = binding(incarnation_byte);
    let descriptor = binding.descriptor().clone();
    let incarnation = binding.incarnation();
    let key = LocalConnectorBindingKey {
        catalog_name: descriptor.catalog_name.clone(),
        incarnation,
    };
    let connector = Arc::new(TestControl {
        catalog_name: descriptor.catalog_name.clone(),
        incarnation,
    });
    let rewrite: Arc<dyn ConnectorDistributedRewrite> = Arc::new(TestDistributedRewrite {
        descriptor: descriptor.clone(),
        key: key.clone(),
    });
    let write = include_write
        .then(|| Arc::new(TestWrite { key: key.clone() }) as Arc<dyn ConnectorWriteControl>);
    ConnectorControlBinding::try_new_with_all_maintenance_capabilities(
        descriptor,
        incarnation,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        connector.clone(),
        connector.clone(),
        connector,
        None,
        None,
        None,
        Some(rewrite),
        write,
        None,
    )
    .expect("control binding with distributed rewrite")
    .with_catalog_properties(catalog_properties(key.catalog_name))
    .expect("control binding has catalog execution properties")
}

struct TestStatistics {
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
}

impl StatisticsReader for TestStatistics {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }

    fn read_statistics(
        &self,
        _request: StatisticsReadRequest,
    ) -> Result<StatisticsEvidence, ConnectorError> {
        StatisticsEvidence::try_new(
            StatisticsDataVersion::new(Bytes::from_static(b"data-v1")),
            StatisticsEvidenceRevision::new(Bytes::from_static(b"evidence-v1")),
            StatisticsRowCoverage::AllVisibleRows,
            Default::default(),
        )
    }
}

impl ConnectorStatistics for TestStatistics {}

fn binding_with_statistics(incarnation: u8) -> ConnectorControlBinding {
    let binding = binding(incarnation);
    let descriptor = binding.descriptor().clone();
    let incarnation = binding.incarnation();
    let connector = Arc::new(TestControl {
        catalog_name: descriptor.catalog_name.clone(),
        incarnation,
    });
    ConnectorControlBinding::try_new_with_statistics(
        descriptor.clone(),
        incarnation,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        connector.clone(),
        connector.clone(),
        connector,
        None,
        Some(Arc::new(TestStatistics {
            descriptor,
            incarnation,
        })),
    )
    .expect("control binding with statistics")
}

fn register_runtime(
    host: &ConnectorControlHost,
    binding: ConnectorControlBinding,
) -> ConnectorControlRuntimeId {
    let id = binding.control_runtime_id();
    register_binding(host, binding).expect("register control generation");
    id
}

fn assert_retired(host: &ConnectorControlHost, id: ConnectorControlRuntimeId) {
    assert!(matches!(
        host.exact_generation(id),
        Err(error) if error.kind() == ConnectorErrorKind::NotFound
    ));
}

#[test]
fn rejected_registration_preserves_the_complete_current_catalog() {
    let host = ConnectorControlHost::new();
    let first = binding(7);
    let name = first.descriptor().catalog_name.clone();
    let properties = catalog_properties(name.clone());
    let handle = properties.handle().clone();
    let id = register_runtime(&host, first.with_catalog_properties(properties).unwrap());
    let original = host.current_catalog(&name).unwrap().unwrap();
    assert_eq!(original.control_runtime_id, id);
    assert_eq!(
        original.binding_key,
        host.observe_current_binding(&name).unwrap()
    );
    let error = register_binding(&host, binding(8)).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(host.current_catalog(&name).unwrap(), Some(original));
    assert_eq!(
        host.current_catalog_names().unwrap(),
        BTreeSet::from([name])
    );
    assert_eq!(
        host.current_catalog_handles().unwrap(),
        BTreeMap::from([(handle, ConnectorName::parse("iceberg").unwrap())])
    );
}

#[test]
fn retirement_waits_for_the_handed_off_pin_and_every_existing_reader() {
    let host = ConnectorControlHost::new();
    let lifecycle = Arc::clone(&host.lifecycle);
    let retired = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&retired);
    let host = host.with_retirement_observer(move |id| {
        assert!(
            lifecycle.try_lock().is_ok(),
            "retirement must run outside the lifecycle lock"
        );
        observed.lock().unwrap().push(id);
    });
    let first = binding(7);
    let name = first.descriptor().catalog_name.clone();
    let properties = catalog_properties(name.clone());
    let handle = properties.handle().clone();
    let first_id = register_runtime(&host, first.with_catalog_properties(properties).unwrap());
    let reader = host.acquire_current(&name).unwrap();
    let removed = host.retire_current(&name).unwrap();
    assert!(host.current_catalog(&name).unwrap().is_none());
    assert!(host.current_catalog_names().unwrap().is_empty());
    assert!(host.current_catalog_handles().unwrap().is_empty());
    assert!(
        matches!(host.acquire_current(&name), Err(error) if error.kind() == ConnectorErrorKind::NotFound)
    );
    assert!(host.reachable_catalog_handles().unwrap().contains(&handle));
    drop(removed);
    assert!(retired.lock().unwrap().is_empty());
    assert_eq!(reader.control_runtime_id(), first_id);
    assert_eq!(reader.binding().incarnation().to_bytes(), [7; 16]);
    let second_id = register_runtime(&host, binding(8));
    assert!(host.exact_generation(first_id).is_ok());
    drop(reader);
    assert_retired(&host, first_id);
    assert!(!host.reachable_catalog_handles().unwrap().contains(&handle));
    assert_eq!(*retired.lock().unwrap(), [first_id]);

    let removed = host.retire_current(&name).unwrap();
    assert!(host.exact_generation(second_id).is_ok());
    assert_eq!(*retired.lock().unwrap(), [first_id]);
    drop(removed);
    assert_retired(&host, second_id);
    assert_eq!(*retired.lock().unwrap(), [first_id, second_id]);
}

#[test]
fn mutation_lease_fences_retirement_and_missing_capability_is_unsupported() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let missing_runtime_id = register_runtime(&host, binding(7));
    let error = match host.acquire_current_mutation(&catalog_name) {
        Ok(_) => panic!("missing capability must fail"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    retire_current(&host, &catalog_name).expect("retire no-mutation generation");
    assert_retired(&host, missing_runtime_id);
    let control_runtime_id = register_runtime(&host, binding_with_mutation(8));
    let planning = host.acquire_current(&catalog_name).expect("planning pin");
    let mutation = host
        .acquire_current_mutation(&catalog_name)
        .expect("mutation lease");
    retire_current(&host, &catalog_name).expect("retire generation");
    assert!(host.exact_generation(control_runtime_id).is_ok());
    drop(planning);
    assert!(host.exact_generation(control_runtime_id).is_ok());
    drop(mutation);
    assert_retired(&host, control_runtime_id);
}

#[test]
fn exact_mutation_lease_never_uses_a_replacement_runtime() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let old_binding = binding_with_mutation(7);
    let old_control_runtime_id = old_binding.control_runtime_id();
    register_binding(&host, old_binding).expect("register old mutation generation");
    let planning = host.acquire_current(&catalog_name).expect("planning pin");
    retire_current(&host, &catalog_name).expect("retire old generation");

    let replacement_binding = binding_with_mutation(8);
    let replacement_control_runtime_id = replacement_binding.control_runtime_id();
    register_binding(&host, replacement_binding).expect("register replacement generation");
    let replacement = host
        .acquire_current_mutation(&catalog_name)
        .expect("replacement mutation lease");
    assert_eq!(
        replacement.control_runtime_id(),
        replacement_control_runtime_id
    );

    let exact_old = host
        .acquire_exact_mutation(old_control_runtime_id)
        .expect("exact retiring mutation lease");
    assert_eq!(exact_old.control_runtime_id(), old_control_runtime_id);

    let error = match host.acquire_exact_mutation(ConnectorControlRuntimeId::from_bytes([9; 16])) {
        Ok(_) => panic!("unknown control runtime must not use the replacement"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);

    drop(planning);
    assert!(host.exact_generation(old_control_runtime_id).is_ok());
    drop(exact_old);

    let error = match host.acquire_exact_mutation(old_control_runtime_id) {
        Ok(_) => panic!("retired control runtime must not be recreated"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);
    drop(replacement);
}

#[test]
fn data_mutation_lease_requires_the_capability_and_fences_retirement() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let missing_runtime_id = register_runtime(&host, binding(7));
    let error = match host.acquire_current_data_mutation(&catalog_name) {
        Ok(_) => panic!("missing capability must fail"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    retire_current(&host, &catalog_name).expect("retire no-data-mutation generation");
    assert_retired(&host, missing_runtime_id);

    let control_runtime_id = register_runtime(&host, binding_with_data_mutation(8));
    let lease = host
        .acquire_current_data_mutation(&catalog_name)
        .expect("data-mutation lease");
    assert_eq!(lease.control_runtime_id(), control_runtime_id);
    assert_eq!(lease.metadata().catalog_name(), &catalog_name);
    retire_current(&host, &catalog_name).expect("retire data-mutation generation");
    assert!(host.exact_generation(control_runtime_id).is_ok());
    drop(lease);
    assert_retired(&host, control_runtime_id);
}

#[test]
fn exact_data_mutation_lease_never_uses_a_replacement_runtime() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let old_binding = binding_with_data_mutation(7);
    let old_control_runtime_id = old_binding.control_runtime_id();
    register_binding(&host, old_binding).expect("register old generation");
    let planning = host.acquire_current(&catalog_name).expect("planning pin");
    retire_current(&host, &catalog_name).expect("retire old generation");

    let error = match host.acquire_current_data_mutation(&catalog_name) {
        Ok(_) => panic!("retiring generation must not accept current acquisition"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);

    let replacement_binding = binding_with_data_mutation(8);
    let replacement_control_runtime_id = replacement_binding.control_runtime_id();
    register_binding(&host, replacement_binding).expect("register replacement generation");
    let replacement = host
        .acquire_current_data_mutation(&catalog_name)
        .expect("replacement data-mutation lease");
    assert_eq!(
        replacement.control_runtime_id(),
        replacement_control_runtime_id
    );

    let exact_old = host
        .acquire_exact_data_mutation(old_control_runtime_id)
        .expect("exact retiring generation lease");
    assert_eq!(exact_old.control_runtime_id(), old_control_runtime_id);

    let unknown_runtime_id = ConnectorControlRuntimeId::from_bytes([9; 16]);
    let error = match host.acquire_exact_data_mutation(unknown_runtime_id) {
        Ok(_) => panic!("unknown control runtime must not use the replacement"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);

    drop(planning);
    assert!(host.exact_generation(old_control_runtime_id).is_ok());
    drop(exact_old);

    let error = match host.acquire_exact_data_mutation(old_control_runtime_id) {
        Ok(_) => panic!("retired generation must not be recreated"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);
    drop(replacement);
}

#[test]
fn metadata_maintenance_lease_requires_the_capability_and_fences_retirement() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let missing_runtime_id = register_runtime(&host, binding(7));
    let error = match host.acquire_current_metadata_maintenance(&catalog_name) {
        Ok(_) => panic!("missing capability must fail"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    retire_current(&host, &catalog_name).expect("retire no-metadata-maintenance generation");
    assert_retired(&host, missing_runtime_id);

    let control_runtime_id = register_runtime(&host, binding_with_metadata_maintenance(8));
    let lease = host
        .acquire_current_metadata_maintenance(&catalog_name)
        .expect("metadata-maintenance lease");
    assert_eq!(lease.control_runtime_id(), control_runtime_id);
    assert_eq!(lease.metadata().catalog_name(), &catalog_name);
    retire_current(&host, &catalog_name).expect("retire metadata-maintenance generation");
    assert!(host.exact_generation(control_runtime_id).is_ok());
    drop(lease);
    assert_retired(&host, control_runtime_id);
}

#[test]
fn exact_metadata_maintenance_lease_never_uses_a_replacement_runtime() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let old_binding = binding_with_metadata_maintenance(7);
    let old_control_runtime_id = old_binding.control_runtime_id();
    register_binding(&host, old_binding).expect("register old generation");
    let planning = host.acquire_current(&catalog_name).expect("planning pin");
    retire_current(&host, &catalog_name).expect("retire old generation");

    let error = match host.acquire_current_metadata_maintenance(&catalog_name) {
        Ok(_) => panic!("retiring generation must not accept current acquisition"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);

    let replacement_binding = binding_with_metadata_maintenance(8);
    let replacement_control_runtime_id = replacement_binding.control_runtime_id();
    register_binding(&host, replacement_binding).expect("register replacement generation");
    let replacement = host
        .acquire_current_metadata_maintenance(&catalog_name)
        .expect("replacement metadata-maintenance lease");
    assert_eq!(
        replacement.control_runtime_id(),
        replacement_control_runtime_id
    );

    let exact_old = host
        .acquire_exact_metadata_maintenance(old_control_runtime_id)
        .expect("exact retiring generation lease");
    assert_eq!(exact_old.control_runtime_id(), old_control_runtime_id);

    let error = match host
        .acquire_exact_metadata_maintenance(ConnectorControlRuntimeId::from_bytes([9; 16]))
    {
        Ok(_) => panic!("unknown control runtime must not use the replacement"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);

    drop(planning);
    assert!(host.exact_generation(old_control_runtime_id).is_ok());
    drop(exact_old);

    let error = match host.acquire_exact_metadata_maintenance(old_control_runtime_id) {
        Ok(_) => panic!("retired generation must not be recreated"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);
    drop(replacement);
}

#[test]
fn cleanup_maintenance_lease_requires_the_capability_and_fences_retirement() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let missing_runtime_id = register_runtime(&host, binding(7));
    let error = match host.acquire_current_cleanup_maintenance(&catalog_name) {
        Ok(_) => panic!("missing capability must fail"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    retire_current(&host, &catalog_name).expect("retire no-cleanup-maintenance generation");
    assert_retired(&host, missing_runtime_id);

    let control_runtime_id = register_runtime(&host, binding_with_cleanup_maintenance(8));
    let lease = host
        .acquire_current_cleanup_maintenance(&catalog_name)
        .expect("cleanup-maintenance lease");
    assert_eq!(lease.control_runtime_id(), control_runtime_id);
    assert_eq!(lease.metadata().catalog_name(), &catalog_name);
    retire_current(&host, &catalog_name).expect("retire cleanup-maintenance generation");
    assert!(host.exact_generation(control_runtime_id).is_ok());
    drop(lease);
    assert_retired(&host, control_runtime_id);
}

#[test]
fn exact_cleanup_maintenance_lease_never_uses_a_replacement_runtime() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let old_binding = binding_with_cleanup_maintenance(7);
    let old_control_runtime_id = old_binding.control_runtime_id();
    register_binding(&host, old_binding).expect("register old generation");
    let planning = host.acquire_current(&catalog_name).expect("planning pin");
    retire_current(&host, &catalog_name).expect("retire old generation");

    let error = match host.acquire_current_cleanup_maintenance(&catalog_name) {
        Ok(_) => panic!("retiring generation must not accept current acquisition"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);

    let replacement_binding = binding_with_cleanup_maintenance(8);
    let replacement_control_runtime_id = replacement_binding.control_runtime_id();
    register_binding(&host, replacement_binding).expect("register replacement generation");
    let replacement = host
        .acquire_current_cleanup_maintenance(&catalog_name)
        .expect("replacement cleanup-maintenance lease");
    assert_eq!(
        replacement.control_runtime_id(),
        replacement_control_runtime_id
    );

    let exact_old = host
        .acquire_exact_cleanup_maintenance(old_control_runtime_id)
        .expect("exact retiring generation lease");
    assert_eq!(exact_old.control_runtime_id(), old_control_runtime_id);

    let error = match host
        .acquire_exact_cleanup_maintenance(ConnectorControlRuntimeId::from_bytes([9; 16]))
    {
        Ok(_) => panic!("unknown control runtime must not use the replacement"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);

    drop(planning);
    assert!(host.exact_generation(old_control_runtime_id).is_ok());
    drop(exact_old);

    let error = match host.acquire_exact_cleanup_maintenance(old_control_runtime_id) {
        Ok(_) => panic!("retired generation must not be recreated"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);
    drop(replacement);
}

#[test]
fn write_lease_keeps_the_key_and_runtime_of_the_published_binding() {
    let host = ConnectorControlHost::new();
    let first = binding_with_distributed_rewrite(7, true);
    let name = first.descriptor().catalog_name.clone();
    let first_id = register_runtime(&host, first);
    let current = host.current_catalog(&name).unwrap().unwrap();
    let writer = host.acquire_write(&name).unwrap();
    assert_eq!(writer.control_runtime_id(), first_id);
    assert!(writer.matches_local_connector_binding_key(&current.binding_key));

    retire_current(&host, &name).unwrap();
    let second_id = register_runtime(&host, binding_with_distributed_rewrite(8, true));
    let replacement = host.current_catalog(&name).unwrap().unwrap();
    assert_eq!(replacement.control_runtime_id, second_id);
    assert!(!writer.matches_local_connector_binding_key(&replacement.binding_key));
    assert!(host.exact_generation(first_id).is_ok());
    drop(writer);
    assert_retired(&host, first_id);
    assert!(host.exact_generation(second_id).is_ok());
}

#[test]
fn distributed_rewrite_lease_requires_both_capabilities_and_fences_retirement() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let missing_runtime_id = register_runtime(&host, binding(7));
    let error = match host.acquire_current_distributed_rewrite(&catalog_name) {
        Ok(_) => panic!("missing rewrite capability must fail"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    retire_current(&host, &catalog_name).expect("retire no-rewrite generation");
    assert_retired(&host, missing_runtime_id);

    let partial_runtime_id = register_runtime(&host, binding_with_distributed_rewrite(8, false));
    let error = match host.acquire_current_distributed_rewrite(&catalog_name) {
        Ok(_) => panic!("missing write capability must fail"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    retire_current(&host, &catalog_name).expect("retire rewrite-only generation");
    assert_retired(&host, partial_runtime_id);

    let control_runtime_id = register_runtime(&host, binding_with_distributed_rewrite(9, true));
    let lease = host
        .acquire_current_distributed_rewrite(&catalog_name)
        .expect("distributed rewrite lease");
    assert_eq!(lease.control_runtime_id(), control_runtime_id);
    assert_eq!(lease.metadata().catalog_name(), &catalog_name);
    let writer = lease.derive_write_lease().expect("derived write lease");

    retire_current(&host, &catalog_name).expect("retire distributed rewrite generation");
    assert!(host.exact_generation(control_runtime_id).is_ok());
    drop(lease);
    assert!(host.exact_generation(control_runtime_id).is_ok());
    drop(writer);
    assert_retired(&host, control_runtime_id);
}

#[test]
fn exact_distributed_rewrite_lease_never_uses_a_replacement_incarnation() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let old = binding_with_distributed_rewrite(7, true);
    let old_control_runtime_id = old.control_runtime_id();
    register_binding(&host, old).expect("register old generation");
    let planning = host.acquire_current(&catalog_name).expect("planning pin");
    retire_current(&host, &catalog_name).expect("retire old generation");

    let error = match host.acquire_current_distributed_rewrite(&catalog_name) {
        Ok(_) => panic!("retiring generation must not accept current acquisition"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);

    let replacement_binding = binding_with_distributed_rewrite(8, true);
    let replacement_control_runtime_id = replacement_binding.control_runtime_id();
    register_binding(&host, replacement_binding).expect("register replacement generation");
    let replacement = host
        .acquire_current_distributed_rewrite(&catalog_name)
        .expect("replacement distributed rewrite lease");
    assert_eq!(
        replacement.control_runtime_id(),
        replacement_control_runtime_id
    );

    let exact_old = host
        .acquire_exact_distributed_rewrite(old_control_runtime_id)
        .expect("exact retiring generation lease");
    assert_eq!(exact_old.control_runtime_id(), old_control_runtime_id);

    let error = match host
        .acquire_exact_distributed_rewrite(ConnectorControlRuntimeId::from_bytes([9; 16]))
    {
        Ok(_) => panic!("unknown control runtime must not use the replacement"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);

    drop(planning);
    assert!(host.exact_generation(old_control_runtime_id).is_ok());
    drop(exact_old);

    let error = match host.acquire_exact_distributed_rewrite(old_control_runtime_id) {
        Ok(_) => panic!("retired generation must not be recreated"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::NotFound);
    drop(replacement);
}

#[test]
fn statistics_lease_fences_retirement_and_missing_capability_is_unsupported() {
    let host = ConnectorControlHost::new();
    let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
    let missing_runtime_id = register_runtime(&host, binding(7));
    let error = match host.acquire_current_statistics(&catalog_name) {
        Ok(_) => panic!("missing capability must fail"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    retire_current(&host, &catalog_name).expect("retire no-statistics generation");
    assert_retired(&host, missing_runtime_id);

    let control_runtime_id = register_runtime(&host, binding_with_statistics(8));
    let lease = host
        .acquire_current_statistics(&catalog_name)
        .expect("statistics lease");
    assert!(!lease.supports_collection());
    retire_current(&host, &catalog_name).expect("retire statistics generation");
    assert!(host.exact_generation(control_runtime_id).is_ok());
    drop(lease);
    assert_retired(&host, control_runtime_id);
}

fn unsupported() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "test-only control capability",
    )
}
