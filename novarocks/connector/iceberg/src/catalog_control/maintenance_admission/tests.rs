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

//! Check the table and duration inputs together before retention is planned.

use super::*;
use novarocks_connector_types::ConnectorMaintenanceDuration;

fn inputs(retention: &str, minimum: Option<&str>) -> ConnectorMaintenanceRetention {
    ConnectorMaintenanceRetention {
        requested: ConnectorMaintenanceDuration::parse(retention).unwrap(),
        session_minimum: minimum.map(|text| ConnectorMaintenanceDuration::parse(text).unwrap()),
    }
}

#[test]
fn each_retention_procedure_honors_the_exact_threshold_and_original_units() {
    let catalog = IcebergCatalogMaintenanceConfig::default();
    for procedure in [
        RetentionProcedure::ExpireSnapshots,
        RetentionProcedure::RemoveOrphanFiles,
    ] {
        assert!(
            validate_retention_procedure(
                procedure,
                3,
                None,
                "s3://warehouse/path",
                "s.t",
                inputs("168h", None),
                catalog,
                false,
            )
            .is_ok()
        );
        let error = validate_retention_procedure(
            procedure,
            3,
            None,
            "s3://warehouse/path",
            "s.t",
            inputs("24h", Some("168h")),
            catalog,
            false,
        )
        .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(error.message().contains("Retention specified (24.00h) is shorter than the minimum retention configured in the system (168.00h)"));
        assert!(
            validate_retention_procedure(
                procedure,
                3,
                None,
                "s3://warehouse/path",
                "s.t",
                inputs("24h", Some("1d")),
                catalog,
                false,
            )
            .is_ok()
        );
    }
}

#[test]
fn location_provider_and_future_formats_refuse_both_procedures() {
    let catalog = IcebergCatalogMaintenanceConfig::default();
    for procedure in [
        RetentionProcedure::ExpireSnapshots,
        RetentionProcedure::RemoveOrphanFiles,
    ] {
        for (format, connector, detail) in [
            (4, None, "Table s.t format version is 4."),
            (
                3,
                Some("custom.Writer"),
                "Table s.t specifies custom.Writer as a location provider.",
            ),
        ] {
            let error = validate_retention_procedure(
                procedure,
                format,
                connector,
                "s3://warehouse/path",
                "s.t",
                inputs("1d", None),
                catalog,
                false,
            )
            .unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            assert!(error.public_failure_detail().unwrap().contains(detail));
        }
    }
}

#[test]
fn retention_requires_client_object_deletion_at_the_actual_table_root() {
    for procedure in [
        RetentionProcedure::ExpireSnapshots,
        RetentionProcedure::RemoveOrphanFiles,
    ] {
        let validate = |location| {
            validate_retention_procedure(
                procedure,
                2,
                None,
                location,
                "s.t",
                inputs("7d", None),
                IcebergCatalogMaintenanceConfig::default(),
                false,
            )
        };
        let error = validate("s3://orders--table-s3").unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert!(error.public_failure_detail().unwrap().contains("S3 Tables"));
        validate("s3://orders--table-s3/orders").unwrap();
        validate("s3://warehouse/orders--table-s3").unwrap();
    }
}
