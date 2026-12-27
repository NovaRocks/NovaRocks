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

use novarocks_connector_api::connector::{
    ConnectorBeginScanRequest, ConnectorControlBinding, ConnectorExecutionDistribution,
    ConnectorListTablesRequest, ConnectorMetadata, ConnectorNamespaceRequest, ConnectorScan,
    ConnectorScanPlanning, ConnectorSplitPlanningRequest, ConnectorTableMetadata,
    ConnectorTableRequest,
};
use std::sync::Arc;

use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorError, ConnectorErrorKind, ConnectorName,
    ConnectorScanHandle, ConnectorTableHandle, LocalConnectorBinding, LocalConnectorBindingEpoch,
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

fn unsupported() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "test-only control capability",
    )
}
