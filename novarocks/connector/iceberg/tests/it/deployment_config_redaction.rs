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

use std::error::Error;

use novarocks_connector_iceberg::catalog_config::{
    IcebergDeploymentText, IcebergRestDeploymentError, prepare_rest_deployment_configuration,
};

#[test]
fn deployment_sensitivity_survives_the_real_configuration_and_its_clone() {
    let result = prepare_rest_deployment_configuration(
        IcebergDeploymentText {
            value: "https://private-rest.invalid/path",
            sensitive: true,
        },
        Some(IcebergDeploymentText {
            value: "s3://private-warehouse/catalog",
            sensitive: true,
        }),
    )
    .unwrap();
    assert_eq!(
        result.rest_uri.as_deref(),
        Some("https://private-rest.invalid/path")
    );
    assert_eq!(result.warehouse_uri, "s3://private-warehouse/catalog");
    assert!(
        result
            .properties
            .iter()
            .any(|(key, value)| key == "uri" && value == "https://private-rest.invalid/path")
    );
    assert!(
        result
            .properties
            .iter()
            .any(|(key, value)| key == "iceberg.catalog.warehouse"
                && value == "s3://private-warehouse/catalog")
    );
    let nested = format!(
        "{:#?}",
        Ok::<_, IcebergRestDeploymentError>(vec![result.clone(), result])
    );
    assert!(!nested.contains("private-rest"));
    assert!(!nested.contains("private-warehouse"));
    assert!(nested.contains("<redacted>"));
}

#[test]
fn provider_validation_refuses_bad_endpoint_without_an_input_bearing_source() {
    let error = prepare_rest_deployment_configuration(
        IcebergDeploymentText {
            value: "https://private invalid/path",
            sensitive: true,
        },
        None,
    )
    .unwrap_err();
    assert_eq!(error, IcebergRestDeploymentError::InvalidUri);
    assert!(!error.to_string().contains("private"));
    assert!(!format!("{error:?}").contains("private"));
    assert!(error.source().is_none());
}
