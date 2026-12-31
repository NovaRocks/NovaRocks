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

//! Validation shared by the two explicit retention procedures.

use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorMaintenanceRetention,
};

use crate::catalog_config::{
    EXPIRE_SNAPSHOTS_MIN_RETENTION, EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY,
    IcebergCatalogMaintenanceConfig, REMOVE_ORPHAN_FILES_MIN_RETENTION,
    REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
};

#[derive(Clone, Copy)]
pub(super) enum RetentionProcedure {
    ExpireSnapshots,
    RemoveOrphanFiles,
}

pub(super) fn validate_retention_procedure(
    procedure: RetentionProcedure,
    format_version: u8,
    location_provider: Option<&str>,
    location: &str,
    table_name: &str,
    retention: ConnectorMaintenanceRetention,
    configuration: IcebergCatalogMaintenanceConfig,
    private_default: bool,
) -> Result<(), ConnectorError> {
    let (name, catalog_minimum, config_property, session_property) = match procedure {
        RetentionProcedure::ExpireSnapshots => (
            "expire_snapshots",
            configuration.expire_snapshots_min_retention,
            EXPIRE_SNAPSHOTS_MIN_RETENTION,
            EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY,
        ),
        RetentionProcedure::RemoveOrphanFiles => (
            "remove_orphan_files",
            configuration.remove_orphan_files_min_retention,
            REMOVE_ORPHAN_FILES_MIN_RETENTION,
            REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
        ),
    };
    validate_retention_table(
        name,
        format_version,
        location_provider,
        location,
        table_name,
    )?;
    let minimum = retention.session_minimum.unwrap_or(catalog_minimum);
    if retention.requested.is_shorter_than(minimum) {
        let minimum = if retention.session_minimum.is_none() && private_default {
            "<redacted>".to_owned()
        } else {
            minimum.to_string()
        };
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            format!(
                "Retention specified ({}) is shorter than the minimum retention configured in the system ({}). Minimum retention can be changed with {} configuration property or iceberg.{} session property",
                retention.requested, minimum, config_property, session_property,
            ),
        ).with_public_failure_detail());
    }
    Ok(())
}

pub(super) fn validate_retention_table(
    name: &str,
    format_version: u8,
    location_provider: Option<&str>,
    location: &str,
    table_name: &str,
) -> Result<(), ConnectorError> {
    // Both procedures delete objects. Expiration must fail before the
    // snapshot edit, since reclamation would run after the catalog commit.
    if super::statistics::is_s3_tables_location(location) {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            format!("{name} is not supported for S3 Tables"),
        )
        .with_public_failure_detail());
    }
    if format_version > 3 {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            format!("{name} is not supported for Iceberg table format version > 3. Table {table_name} format version is {format_version}."),
        ).with_public_failure_detail());
    }
    if let Some(connector) = location_provider {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            format!(
                "Table {table_name} specifies {connector} as a location provider. Writing to Iceberg tables with custom location provider is not supported."
            ),
        ).with_public_failure_detail());
    }
    Ok(())
}

#[cfg(test)]
#[path = "maintenance_admission/tests.rs"]
mod tests;
