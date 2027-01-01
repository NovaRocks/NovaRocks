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

use std::fmt;

use crate::catalog::publication::{EVIDENCE_TIMEOUT, parse_publication_budget};

use super::{
    ADD_FILES_ENABLED, COMPRESSION_CODEC, ConnectorMaintenanceDuration,
    DYNAMIC_FILTERING_WAIT_TIMEOUT, EXPIRE_SNAPSHOTS_MIN_RETENTION,
    EXTENDED_STATISTICS_COLLECT_ON_WRITE, INCREMENTAL_REFRESH_ENABLED,
    INCREMENTAL_REFRESH_SESSION_PROPERTY, IcebergCatalogConfiguration,
    IcebergCatalogMaintenanceConfig, IcebergCatalogManifestReadConfig, IcebergCatalogReadConfig,
    IcebergCatalogWriteConfig, IcebergDeploymentText, MAX_PARTITIONS_PER_WRITER,
    PARQUET_MAX_READ_BLOCK_ROW_COUNT, PARQUET_MAX_READ_BLOCK_SIZE, PLANNING_THREADS,
    QUERY_PARTITION_FILTER_REQUIRED, QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS,
    REFRESH_MAX_SNAPSHOTS, REFRESH_SNAPSHOT_RETENTION, REGISTER_TABLE_ENABLED,
    REMOVE_ORPHAN_FILES_MIN_RETENTION, REST_VIEW_ENDPOINTS_ENABLED_PROPERTY,
    REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY, SORTED_WRITING_ENABLED, SPLIT_MANAGER_THREADS,
    TABLE_STATISTICS_ENABLED, TARGET_MAX_FILE_SIZE, parse_catalog_parquet_read_rows,
    parse_dynamic_filtering_wait_timeout, parse_file_size, parse_max_partitions_per_writer,
    parse_parquet_read_block_size, parse_refresh_max, parse_refresh_retention, parse_thread_count,
};

/// Canonical property text consumed by this deployment role.
#[derive(Default)]
pub struct IcebergCatalogDeploymentSettings<'a> {
    pub max_partitions_per_writer: Option<&'a str>,
    pub target_max_file_size: Option<&'a str>,
    pub compression_codec: Option<&'a str>,
    pub sorted_writing_enabled: Option<&'a str>,
    pub unique_table_location: Option<&'a str>,
    pub metadata_parallelism: Option<&'a str>,
    pub planning_threads: Option<&'a str>,
    pub split_manager_threads: Option<&'a str>,
    pub register_table_enabled: Option<&'a str>,
    pub add_files_enabled: Option<&'a str>,
    pub refresh_snapshot_retention: Option<&'a str>,
    pub refresh_max_snapshots_to_expire: Option<&'a str>,
    pub expire_snapshots_min_retention: Option<&'a str>,
    pub remove_orphan_files_min_retention: Option<&'a str>,
    pub parquet_max_read_block_row_count: Option<&'a str>,
    pub parquet_max_read_block_size: Option<&'a str>,
    pub statistics_enabled: Option<&'a str>,
    pub query_partition_filter_required: Option<&'a str>,
    pub query_partition_filter_required_schemas: Option<&'a str>,
    pub collect_extended_statistics_on_write: Option<&'a str>,
    pub incremental_refresh_enabled: Option<IcebergDeploymentText<'a>>,
    pub dynamic_filtering_wait_timeout: Option<&'a str>,
    pub private_session_defaults: &'a [(&'static str, &'static str)],
    pub publication_evidence_timeout: Option<&'a str>,
    pub rest_view_endpoints_enabled: Option<&'a str>,
    pub rest_view_storage_table_enabled: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergCatalogDeploymentSettingsError {
    property_key: &'static str,
}

impl IcebergCatalogDeploymentSettingsError {
    pub const fn property_key(self) -> &'static str {
        self.property_key
    }
}

impl fmt::Display for IcebergCatalogDeploymentSettingsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "Invalid Iceberg catalog property {}",
            self.property_key
        )
    }
}

impl std::error::Error for IcebergCatalogDeploymentSettingsError {}

impl IcebergCatalogConfiguration {
    /// Apply the role's validated common settings together. A missing setting
    /// leaves its previously prepared value and declaration intact.
    pub fn apply_deployment_settings(
        &mut self,
        settings: IcebergCatalogDeploymentSettings<'_>,
    ) -> Result<(), IcebergCatalogDeploymentSettingsError> {
        let write = IcebergCatalogWriteConfig {
            compression_codec: apply(
                COMPRESSION_CODEC,
                settings.compression_codec,
                self.write.compression_codec,
                |text| crate::table_properties::layout::codec(text).ok(),
            )?,
            max_partitions_per_writer: apply(
                MAX_PARTITIONS_PER_WRITER,
                settings.max_partitions_per_writer,
                self.write.max_partitions_per_writer,
                |value| {
                    parse_max_partitions_per_writer(Some(value))
                        .ok()
                        .map(|value| value as u32)
                },
            )?,
            target_file_size_bytes: apply(
                TARGET_MAX_FILE_SIZE,
                settings.target_max_file_size,
                self.write.target_file_size_bytes,
                parse_file_size,
            )?,
        };
        let read = IcebergCatalogReadConfig {
            max_read_rows: apply(
                PARQUET_MAX_READ_BLOCK_ROW_COUNT,
                settings.parquet_max_read_block_row_count,
                self.read.max_read_rows,
                |value| parse_catalog_parquet_read_rows(value).ok(),
            )?,
            max_read_bytes: apply(
                PARQUET_MAX_READ_BLOCK_SIZE,
                settings.parquet_max_read_block_size,
                self.read.max_read_bytes,
                |value| parse_parquet_read_block_size(value).ok(),
            )?,
        };
        let manifest_reads = IcebergCatalogManifestReadConfig {
            planning: apply(
                PLANNING_THREADS,
                settings.planning_threads,
                self.manifest_reads.planning,
                parse_thread_count,
            )?,
            split_manager: apply(
                SPLIT_MANAGER_THREADS,
                settings.split_manager_threads,
                self.manifest_reads.split_manager,
                parse_thread_count,
            )?,
        };
        let maintenance = IcebergCatalogMaintenanceConfig {
            refresh_snapshot_retention_ms: apply(
                REFRESH_SNAPSHOT_RETENTION,
                settings.refresh_snapshot_retention,
                self.maintenance.refresh_snapshot_retention_ms,
                parse_refresh_retention,
            )?,
            refresh_max_snapshots_to_expire: apply(
                REFRESH_MAX_SNAPSHOTS,
                settings.refresh_max_snapshots_to_expire,
                self.maintenance.refresh_max_snapshots_to_expire,
                parse_refresh_max,
            )?,
            expire_snapshots_min_retention: apply(
                EXPIRE_SNAPSHOTS_MIN_RETENTION,
                settings.expire_snapshots_min_retention,
                self.maintenance.expire_snapshots_min_retention,
                ConnectorMaintenanceDuration::parse,
            )?,
            remove_orphan_files_min_retention: apply(
                REMOVE_ORPHAN_FILES_MIN_RETENTION,
                settings.remove_orphan_files_min_retention,
                self.maintenance.remove_orphan_files_min_retention,
                ConnectorMaintenanceDuration::parse,
            )?,
        };
        let register_table_enabled = apply(
            REGISTER_TABLE_ENABLED,
            settings.register_table_enabled,
            self.register_table_enabled,
            |value| novarocks_config_value::parse_boolean(value).ok(),
        )?;
        let add_files_enabled = apply(
            ADD_FILES_ENABLED,
            settings.add_files_enabled,
            self.add_files_enabled,
            |value| value.parse::<bool>().ok(),
        )?;
        let mut session = self.session.clone();
        session.sorted_writing_enabled = apply(
            SORTED_WRITING_ENABLED,
            settings.sorted_writing_enabled,
            session.sorted_writing_enabled,
            |text| novarocks_config_value::parse_boolean(text).ok(),
        )?;
        session.query_partition_filter_required = apply(
            QUERY_PARTITION_FILTER_REQUIRED,
            settings.query_partition_filter_required,
            session.query_partition_filter_required,
            |v| novarocks_config_value::parse_boolean(v).ok(),
        )?;
        if let Some(schemas) = settings.query_partition_filter_required_schemas {
            session.query_partition_filter_required_schemas =
                super::IcebergCatalogSessionConfig::filter_schemas(schemas);
        }
        session.statistics_enabled = apply(
            TABLE_STATISTICS_ENABLED,
            settings.statistics_enabled,
            session.statistics_enabled,
            |value| novarocks_config_value::parse_boolean(value).ok(),
        )?;
        session.collect_extended_statistics_on_write = apply(
            EXTENDED_STATISTICS_COLLECT_ON_WRITE,
            settings.collect_extended_statistics_on_write,
            session.collect_extended_statistics_on_write,
            |value| novarocks_config_value::parse_boolean(value).ok(),
        )?;
        session.incremental_refresh_enabled = apply(
            INCREMENTAL_REFRESH_ENABLED,
            settings
                .incremental_refresh_enabled
                .as_ref()
                .map(|text| text.value),
            session.incremental_refresh_enabled,
            |value| novarocks_config_value::parse_boolean(value).ok(),
        )?;
        session.dynamic_filtering_wait_timeout = apply(
            DYNAMIC_FILTERING_WAIT_TIMEOUT,
            settings.dynamic_filtering_wait_timeout,
            session.dynamic_filtering_wait_timeout,
            parse_dynamic_filtering_wait_timeout,
        )?;
        session.private_defaults.extend(
            settings
                .private_session_defaults
                .iter()
                .map(|(_, name)| *name),
        );
        if settings
            .incremental_refresh_enabled
            .as_ref()
            .is_some_and(|text| text.sensitive)
        {
            session
                .private_defaults
                .insert(INCREMENTAL_REFRESH_SESSION_PROPERTY);
        }
        if let Some(value) = settings.publication_evidence_timeout {
            parse_publication_budget(EVIDENCE_TIMEOUT, value).map_err(|_| {
                IcebergCatalogDeploymentSettingsError {
                    property_key: EVIDENCE_TIMEOUT,
                }
            })?;
        }
        if let Some(value) = settings.metadata_parallelism
            && value.parse::<i32>().ok().is_none_or(|n| n < 1)
        {
            return Err(IcebergCatalogDeploymentSettingsError {
                property_key: "iceberg.metadata.parallelism",
            });
        }
        for (property_key, value) in [
            (
                "iceberg.unique-table-location",
                settings.unique_table_location,
            ),
            (
                REST_VIEW_ENDPOINTS_ENABLED_PROPERTY,
                settings.rest_view_endpoints_enabled,
            ),
            (
                REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY,
                settings.rest_view_storage_table_enabled,
            ),
        ] {
            if let Some(value) = value {
                novarocks_config_value::parse_boolean(value)
                    .map_err(|_| IcebergCatalogDeploymentSettingsError { property_key })?;
            }
        }
        for (key, value) in [
            (
                "iceberg.unique-table-location",
                settings.unique_table_location,
            ),
            (
                "iceberg.metadata.parallelism",
                settings.metadata_parallelism,
            ),
            (EVIDENCE_TIMEOUT, settings.publication_evidence_timeout),
            (
                REST_VIEW_ENDPOINTS_ENABLED_PROPERTY,
                settings.rest_view_endpoints_enabled,
            ),
            (
                REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY,
                settings.rest_view_storage_table_enabled,
            ),
            (
                MAX_PARTITIONS_PER_WRITER,
                settings.max_partitions_per_writer,
            ),
            (TARGET_MAX_FILE_SIZE, settings.target_max_file_size),
            (COMPRESSION_CODEC, settings.compression_codec),
            (SORTED_WRITING_ENABLED, settings.sorted_writing_enabled),
            (PLANNING_THREADS, settings.planning_threads),
            (SPLIT_MANAGER_THREADS, settings.split_manager_threads),
            (REGISTER_TABLE_ENABLED, settings.register_table_enabled),
            (ADD_FILES_ENABLED, settings.add_files_enabled),
            (TABLE_STATISTICS_ENABLED, settings.statistics_enabled),
            (
                QUERY_PARTITION_FILTER_REQUIRED,
                settings.query_partition_filter_required,
            ),
            (
                QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS,
                settings.query_partition_filter_required_schemas,
            ),
            (
                EXTENDED_STATISTICS_COLLECT_ON_WRITE,
                settings.collect_extended_statistics_on_write,
            ),
            (
                DYNAMIC_FILTERING_WAIT_TIMEOUT,
                settings.dynamic_filtering_wait_timeout,
            ),
            (
                REFRESH_SNAPSHOT_RETENTION,
                settings.refresh_snapshot_retention,
            ),
            (
                REFRESH_MAX_SNAPSHOTS,
                settings.refresh_max_snapshots_to_expire,
            ),
            (
                EXPIRE_SNAPSHOTS_MIN_RETENTION,
                settings.expire_snapshots_min_retention,
            ),
            (
                REMOVE_ORPHAN_FILES_MIN_RETENTION,
                settings.remove_orphan_files_min_retention,
            ),
            (
                PARQUET_MAX_READ_BLOCK_ROW_COUNT,
                settings.parquet_max_read_block_row_count,
            ),
            (
                PARQUET_MAX_READ_BLOCK_SIZE,
                settings.parquet_max_read_block_size,
            ),
        ] {
            if let Some(value) = value {
                self.properties.retain(|(existing, _)| existing != key);
                if !settings
                    .private_session_defaults
                    .iter()
                    .any(|(private_key, _)| *private_key == key)
                {
                    self.properties.push((key.to_owned(), value.to_owned()));
                }
            }
        }
        self.properties
            .sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        self.write = write;
        self.read = read;
        self.manifest_reads = manifest_reads;
        self.maintenance = maintenance;
        self.register_table_enabled = register_table_enabled;
        self.add_files_enabled = add_files_enabled;
        self.session = session;
        Ok(())
    }
}

fn apply<T>(
    property_key: &'static str,
    configured: Option<&str>,
    previous: T,
    parse: impl FnOnce(&str) -> Option<T>,
) -> Result<T, IcebergCatalogDeploymentSettingsError> {
    match configured {
        Some(value) => parse(value).ok_or(IcebergCatalogDeploymentSettingsError { property_key }),
        None => Ok(previous),
    }
}

#[cfg(test)]
mod tests;
