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

use novarocks_connector_api::connector::ConnectorDataMutationPlan;
use novarocks_connector_api::connector::{
    ConnectorBeginScanRequest, ConnectorControlBinding, ConnectorDataMutation,
    ConnectorDataMutationExecuteRequest, ConnectorDataMutationPlanningRequest,
    ConnectorDataMutationReconcileRequest, ConnectorExecutionDistribution,
    ConnectorListTablesRequest, ConnectorListViewsRequest, ConnectorMetadata,
    ConnectorNamespaceRequest, ConnectorScan, ConnectorScanPlanning, ConnectorSplitPlanningRequest,
    ConnectorSplitPlanningResult, ConnectorStatistics, ConnectorTableMetadata,
    ConnectorTableRequest, ConnectorViewMetadata, ConnectorViewRequest, ExternalMutationOutcome,
    StatisticsReadRequest,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorDataMutationReceipt, ConnectorError,
    ConnectorErrorKind, ConnectorName, ConnectorObjectKind, ConnectorScanHandle,
    ConnectorTableHandle, ConnectorTableIdentity, ConnectorViewIdentity,
    ConnectorViewMetadataValue, LocalConnectorBinding, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey, StatisticsEvidence,
};

struct OwnerPlanning {
    catalog_name: CatalogName,
}

impl ConnectorScanPlanning for OwnerPlanning {
    fn catalog_name(&self) -> &CatalogName {
        &self.catalog_name
    }

    fn begin_scan(
        &self,
        _: &ConnectorTableHandle,
        _: ConnectorBeginScanRequest,
    ) -> Result<ConnectorScan, ConnectorError> {
        unreachable!("control binding construction must not begin a scan")
    }

    fn plan_splits(
        &self,
        _: &ConnectorScanHandle,
        _: ConnectorSplitPlanningRequest,
    ) -> Result<ConnectorSplitPlanningResult, ConnectorError> {
        unreachable!("control binding construction must not plan splits")
    }
}

struct OwnerDistribution {
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
}

impl ConnectorExecutionDistribution for OwnerDistribution {
    fn declaration(
        &self,
        _: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<LocalConnectorBinding, ConnectorError> {
        LocalConnectorBinding::try_new(
            novarocks_connector_types::ConnectorName::parse("iceberg")
                .expect("valid static connector identity"),
            self.descriptor.catalog_name.as_str(),
            self.incarnation.to_bytes(),
            "owner-fixture",
        )
        .map_err(|error| ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string()))
    }
}

struct OwnerMetadata {
    catalog_name: CatalogName,
}

impl OwnerMetadata {
    fn new(catalog_name: &str) -> Self {
        Self {
            catalog_name: CatalogName::parse(catalog_name).expect("catalog name"),
        }
    }
}

impl ConnectorMetadata for OwnerMetadata {
    fn catalog_name(&self) -> &CatalogName {
        &self.catalog_name
    }

    fn namespace_exists(
        &self,
        _request: ConnectorNamespaceRequest,
    ) -> Result<bool, ConnectorError> {
        unreachable!("instance construction must not resolve metadata")
    }

    fn table_exists(&self, _request: ConnectorTableRequest) -> Result<bool, ConnectorError> {
        unreachable!("instance construction must not resolve metadata")
    }

    fn list_tables(
        &self,
        _request: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
        unreachable!("instance construction must not resolve metadata")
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
        unreachable!("instance construction must not resolve metadata")
    }
}

fn descriptor(catalog_name: &str) -> CatalogConnectorBinding {
    CatalogConnectorBinding {
        connector_name: ConnectorName::parse("file").expect("connector name"),
        catalog_name: CatalogName::parse(catalog_name).expect("catalog name"),
    }
}

#[test]
fn control_binding_rejects_metadata_owned_by_another_instance() {
    let descriptor = descriptor("file");
    assert_eq!(
        ConnectorControlBinding::try_new(
            descriptor.clone(),
            LocalConnectorBindingEpoch::from_bytes([1; 16]),
            novarocks_connector_types::testkit::connector_control_runtime_id(),
            Arc::new(OwnerMetadata::new("foreign")),
            Arc::new(OwnerPlanning {
                catalog_name: descriptor.catalog_name.clone(),
            }),
            Arc::new(OwnerDistribution {
                descriptor,
                incarnation: LocalConnectorBindingEpoch::from_bytes([1; 16]),
            }),
            None,
        )
        .err()
        .expect("a host must not attach foreign metadata")
        .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

struct OwnerStatistics {
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
}

impl novarocks_connector_api::connector::StatisticsReader for OwnerStatistics {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }

    fn read_statistics(
        &self,
        _: StatisticsReadRequest,
    ) -> Result<StatisticsEvidence, ConnectorError> {
        unreachable!("control binding construction must not read statistics")
    }
}

impl ConnectorStatistics for OwnerStatistics {}

#[test]
fn control_binding_rejects_statistics_owned_by_another_generation() {
    let descriptor = descriptor("file");
    let incarnation = LocalConnectorBindingEpoch::from_bytes([1; 16]);
    let foreign = Arc::new(OwnerStatistics {
        descriptor: descriptor.clone(),
        incarnation: LocalConnectorBindingEpoch::from_bytes([2; 16]),
    });
    assert_eq!(
        ConnectorControlBinding::try_new_with_statistics(
            descriptor.clone(),
            incarnation,
            novarocks_connector_types::testkit::connector_control_runtime_id(),
            Arc::new(OwnerMetadata::new("file")),
            Arc::new(OwnerPlanning {
                catalog_name: descriptor.catalog_name.clone(),
            }),
            Arc::new(OwnerDistribution {
                descriptor,
                incarnation,
            }),
            None,
            Some(foreign),
        )
        .err()
        .expect("a host must not attach foreign statistics")
        .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

struct OwnerViewMetadata {
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
}

impl ConnectorViewMetadata for OwnerViewMetadata {
    fn classify_view(
        &self,
        _: ConnectorViewRequest,
    ) -> Result<Option<ConnectorObjectKind>, ConnectorError> {
        unreachable!("control binding construction must not classify views")
    }

    fn list_classified_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<(ConnectorViewIdentity, ConnectorObjectKind)>, ConnectorError> {
        unreachable!("control binding construction must not list classified views")
    }

    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }

    fn view_exists(&self, _: ConnectorViewRequest) -> Result<bool, ConnectorError> {
        unreachable!("control binding construction must not resolve views")
    }

    fn load_view(
        &self,
        _: ConnectorViewRequest,
        _: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorViewMetadataValue,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        unreachable!("control binding construction must not resolve views")
    }

    fn list_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<ConnectorViewIdentity>, ConnectorError> {
        unreachable!("control binding construction must not resolve views")
    }
}

#[test]
fn spi5b_control_binding_rejects_view_capability_owned_by_another_generation() {
    let descriptor = descriptor("file");
    let incarnation = LocalConnectorBindingEpoch::from_bytes([1; 16]);
    let binding = ConnectorControlBinding::try_new(
        descriptor.clone(),
        incarnation,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        Arc::new(OwnerMetadata::new("file")),
        Arc::new(OwnerPlanning {
            catalog_name: descriptor.catalog_name.clone(),
        }),
        Arc::new(OwnerDistribution {
            descriptor: descriptor.clone(),
            incarnation,
        }),
        None,
    )
    .expect("base binding");
    let foreign = Arc::new(OwnerViewMetadata {
        descriptor,
        incarnation: LocalConnectorBindingEpoch::from_bytes([2; 16]),
    });

    let error = match binding.try_with_view_metadata(Some(foreign)) {
        Ok(_) => panic!("a host must not attach a foreign view capability"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
}

struct OwnerDataMutation {
    descriptor: CatalogConnectorBinding,
    key: LocalConnectorBindingKey,
}

impl ConnectorDataMutation for OwnerDataMutation {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }

    fn plan_mutation(
        &self,
        _: ConnectorDataMutationPlanningRequest,
    ) -> Result<ConnectorDataMutationPlan, ConnectorError> {
        unreachable!("binding construction must not plan a mutation")
    }

    fn execute(
        &self,
        _: ConnectorDataMutationExecuteRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError> {
        unreachable!("binding construction must not execute a mutation")
    }

    fn reconcile(
        &self,
        _: ConnectorDataMutationReconcileRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorDataMutationReceipt>, ConnectorError> {
        unreachable!("binding construction must not reconcile a mutation")
    }
}

#[test]
fn control_binding_rejects_data_mutation_owned_by_another_generation() {
    let descriptor = descriptor("file");
    let incarnation = LocalConnectorBindingEpoch::from_bytes([1; 16]);
    let foreign = Arc::new(OwnerDataMutation {
        descriptor: descriptor.clone(),
        key: LocalConnectorBindingKey {
            catalog_name: descriptor.catalog_name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([2; 16]),
        },
    });
    assert_eq!(
        ConnectorControlBinding::try_new_with_data_mutation(
            descriptor.clone(),
            incarnation,
            novarocks_connector_types::testkit::connector_control_runtime_id(),
            Arc::new(OwnerMetadata::new("file")),
            Arc::new(OwnerPlanning {
                catalog_name: descriptor.catalog_name.clone(),
            }),
            Arc::new(OwnerDistribution {
                descriptor,
                incarnation,
            }),
            None,
            Some(foreign),
        )
        .err()
        .expect("a host must not attach foreign data mutation")
        .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}
