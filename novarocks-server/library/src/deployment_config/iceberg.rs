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

use novarocks_connector_iceberg::catalog_config::{
    IcebergCatalogConfiguration, IcebergDeploymentText, prepare_rest_deployment_configuration,
};
use novarocks_types::ClusterRole;

use super::prepare::{FileInput, Preparation, PreparedFile};
use super::report::{DiagnosticKind, FilePurpose, RuntimeState};
use super::value::OwnerValue;

impl Preparation<'_> {
    pub(super) fn project_catalog(
        &mut self,
        file: &FileInput<'_>,
        prepared: &PreparedFile,
    ) -> Option<IcebergCatalogConfiguration> {
        if file.purpose != FilePurpose::Catalog || self.role != ClusterRole::Fe {
            return None;
        }
        let key = "iceberg.rest-catalog.uri";
        let uri = prepared.properties.get(key)?;
        let OwnerValue::Text(text) = uri.owner_value() else {
            return None;
        };
        let warehouse = prepared
            .properties
            .get("iceberg.rest-catalog.warehouse")
            .and_then(|property| {
                let OwnerValue::Text(value) = property.owner_value() else {
                    return None;
                };
                Some(IcebergDeploymentText {
                    value,
                    sensitive: property.is_sensitive(),
                })
            });
        let result = prepare_rest_deployment_configuration(
            IcebergDeploymentText {
                value: text,
                sensitive: uri.is_sensitive(),
            },
            warehouse,
        );
        match result {
            Ok(catalog) => Some(catalog),
            Err(_) => {
                self.reject(
                    uri.source.clone(),
                    DiagnosticKind::ProviderConfiguration,
                    Some("Iceberg REST endpoint validation"),
                );
                if let Some(row) = self
                    .report
                    .properties
                    .iter_mut()
                    .find(|row| row.source == uri.source)
                {
                    row.runtime = RuntimeState::Rejected;
                }
                None
            }
        }
    }
}
