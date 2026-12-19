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

//! Connector-owned binding facts for one installed Iceberg catalog runtime.
//!
//! The binding is intentionally secret-free: it names a startup-composed
//! access binding, while credentials, catalog clients, and runtime objects
//! remain process local to the execution installer.

use std::time::Instant;

use novarocks_connector_api::connector::{ConnectorExecutionDistribution, ConnectorRequestContext};
use novarocks_connector_types::{
    CatalogConnectorBinding, ConnectorError, ConnectorErrorKind, LocalConnectorBinding,
    LocalConnectorBindingEpoch,
};

const DEFAULT_ACCESS_BINDING: &str = "default";

/// Iceberg-only facts parsed from an SPI-validated connector binding.
///
/// This is deliberately resource-free. Installation performs this preparation
/// before it reaches any BE-local credential, object-store, or runtime state.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg(test)]
pub(crate) struct PreparedIcebergExecutionBinding {
    access_binding: String,
}

#[cfg(test)]
impl PreparedIcebergExecutionBinding {
    #[cfg(test)]
    pub(crate) fn access_binding(&self) -> &str {
        &self.access_binding
    }
}

/// Connector-binding producer for one exact Iceberg instance generation.
#[derive(Clone)]
pub struct IcebergInstanceDistribution {
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
}

impl IcebergInstanceDistribution {
    pub fn new(
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
    ) -> Self {
        Self {
            descriptor,
            incarnation,
        }
    }
}

impl ConnectorExecutionDistribution for IcebergInstanceDistribution {
    fn declaration(
        &self,
        context: &ConnectorRequestContext,
    ) -> Result<LocalConnectorBinding, ConnectorError> {
        if context.is_cancelled() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Cancelled,
                "connector request was cancelled",
            ));
        }
        if Instant::now() >= context.deadline() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::DeadlineExceeded,
                "connector request deadline elapsed",
            ));
        }
        LocalConnectorBinding::try_new(
            novarocks_connector_types::ConnectorName::parse("iceberg")
                .expect("valid static connector identity"),
            self.descriptor.catalog_name.as_str(),
            self.incarnation.to_bytes(),
            DEFAULT_ACCESS_BINDING,
        )
        .map_err(|error| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                format!("build Iceberg connector binding: {error}"),
            )
        })
    }
}

/// Extracts Iceberg's typed connector-binding facts without touching local resources.
#[cfg(test)]
pub(crate) fn prepare_iceberg_execution_binding(
    binding: &LocalConnectorBinding,
) -> Result<PreparedIcebergExecutionBinding, ConnectorError> {
    (binding.connector_name().as_str() == "iceberg")
        .then(|| PreparedIcebergExecutionBinding {
            access_binding: binding.local_binding().to_string(),
        })
        .ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg installer received a binding for another connector",
            )
        })
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use novarocks_connector_types::{
        CatalogName, ConnectorName, MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
    };

    use super::*;

    #[test]
    fn binding_carries_the_default_access_binding_in_the_domain_variant() {
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").expect("valid connector name"),
            catalog_name: CatalogName::parse("catalog").expect("valid catalog name"),
        };
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
            MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("valid request context");
        let binding = IcebergInstanceDistribution::new(
            descriptor,
            LocalConnectorBindingEpoch::from_bytes([7; 16]),
        )
        .declaration(&context)
        .expect("connector binding");

        assert_eq!(binding.connector_name().as_str(), "iceberg");
        assert_eq!(
            prepare_iceberg_execution_binding(&binding)
                .expect("typed connector binding")
                .access_binding(),
            "default"
        );
    }

    #[test]
    fn prepare_rejects_another_connector_without_local_resources() {
        let binding = LocalConnectorBinding::try_new(
            novarocks_connector_types::ConnectorName::parse("starrocks")
                .expect("valid static connector identity"),
            "catalog",
            [7; 16],
            "local",
        )
        .expect("valid StarRocks connector binding");

        let error = prepare_iceberg_execution_binding(&binding)
            .expect_err("another connector must not prepare as Iceberg");
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }
}
