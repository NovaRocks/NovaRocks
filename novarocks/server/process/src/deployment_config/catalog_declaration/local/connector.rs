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

use anyhow::{Result, anyhow};
use novarocks_cluster_types::ClusterRole;
use novarocks_config_value::parse_boolean;
use novarocks_iceberg::catalog_config::declarations::{
    OAUTH_EXCHANGE, OAUTH_REFRESH, REST_SESSION, REST_SESSION_TIMEOUT, REST_URI,
};
use novarocks_iceberg::catalog_config::{
    IcebergCatalogConfiguration, IcebergCatalogDeploymentSettings, IcebergCatalogKind,
    IcebergOAuth2DeploymentInput, IcebergRestDeploymentAuthentication,
    IcebergRestDeploymentHeaders, IcebergRestDeploymentInput,
    PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY, PreparedIcebergRestDeployment,
    REST_SERVER_ROUTING_HEADERS_PROPERTY, REST_VIEW_ENDPOINTS_ENABLED_PROPERTY,
    REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY, prepare_hms_deployment_configuration,
    prepare_role_rest_deployment_configuration,
};

use super::IcebergRoleInputs;

const REST_HTTP_HEADERS: &str = "iceberg.rest-catalog.http-headers";

impl IcebergRoleInputs {
    pub fn parquet_use_column_index(&self) -> Result<bool> {
        self.optional_boolean(novarocks_iceberg::catalog_config::PARQUET_USE_COLUMN_INDEX)
            .map(|enabled| enabled.unwrap_or(true))
    }

    pub fn prepare_rest(&self) -> Result<Option<PreparedIcebergRestDeployment>> {
        if self.kind != IcebergCatalogKind::Rest {
            return Ok(None);
        }
        let headers =
            self.for_connector(REST_HTTP_HEADERS)
                .map(|input| IcebergRestDeploymentHeaders {
                    value: input.value,
                    private_ranges: self.private_ranges(REST_HTTP_HEADERS),
                });
        let authentication = if self.uses_oauth2() {
            IcebergRestDeploymentAuthentication::OAuth2(IcebergOAuth2DeploymentInput {
                credential: self.value("iceberg.rest-catalog.oauth2.credential"),
                token: self.value("iceberg.rest-catalog.oauth2.token"),
                server_uri: self.for_connector("iceberg.rest-catalog.oauth2.server-uri"),
                scope: self.value("iceberg.rest-catalog.oauth2.scope"),
                token_refresh_enabled: self.optional_boolean(OAUTH_REFRESH)?,
                token_exchange_enabled: self.optional_boolean(OAUTH_EXCHANGE)?,
            })
        } else {
            IcebergRestDeploymentAuthentication::None
        };
        let mut prepared = prepare_role_rest_deployment_configuration(IcebergRestDeploymentInput {
            role: self.role,
            uri: self.for_connector(REST_URI),
            warehouse: self.for_connector("iceberg.rest-catalog.warehouse"),
            prefix: self.for_connector("iceberg.rest-catalog.prefix"),
            http_headers: headers,
            server_routing_headers: self.value(REST_SERVER_ROUTING_HEADERS_PROPERTY),
            allowed_credential_origins: self.credential_origins.clone(),
            session: self.value(REST_SESSION),
            session_timeout: self.value(REST_SESSION_TIMEOUT),
            vended_credentials_enabled: self.vended,
            authentication,
        })
        .map_err(|error| self.connector_error(error.property_key(), error))?;
        prepared
            .access
            .configure_client(self.security, |key| self.value(key))
            .map_err(|(key, reason)| self.connector_error(key, reason))?;
        self.apply_settings(&mut prepared.catalog)?;
        prepared
            .configure_names_and_timeouts(|key| self.value(key))
            .map_err(|(key, reason)| self.connector_error(key, reason))?;
        Ok(Some(prepared))
    }

    /// Only the coordinator owns Hive metastore access. Workers use the
    /// role-local storage inputs for the actual task.
    pub fn prepare_hms_control(&self) -> Result<Option<IcebergCatalogConfiguration>> {
        if self.kind != IcebergCatalogKind::Hive || self.role != ClusterRole::Coordinator {
            return Ok(None);
        }
        let mut prepared = prepare_hms_deployment_configuration(
            self.for_connector("hive.metastore.uri"),
            self.for_connector("hms.warehouse"),
            self.value("hive.metastore.authentication.type"),
        )
        .map_err(|error| self.connector_error(error.property_key(), error))?;
        self.apply_settings(&mut prepared)?;
        Ok(Some(prepared))
    }

    pub fn prepare_glue_control(&self) -> Result<Option<IcebergCatalogConfiguration>> {
        if self.role != ClusterRole::Coordinator {
            return Ok(None);
        }
        let mut prepared =
            novarocks_iceberg::catalog_config::prepare_glue_deployment_configuration(|key| {
                self.for_connector(key)
            })
            .map_err(|key| self.connector_error(key, "Invalid Glue catalog property"))?;
        self.apply_settings(&mut prepared)?;
        Ok(Some(prepared))
    }

    fn apply_settings(&self, configuration: &mut IcebergCatalogConfiguration) -> Result<()> {
        configuration
            .apply_table_defaults(|key| self.value(key))
            .map_err(|key| self.connector_error(key, "Invalid Iceberg table default"))?;
        let private_session_defaults: Vec<_> = [
            ("iceberg.sorted-writing-enabled", "sorted_writing_enabled"),
            (
                "iceberg.max-partitions-per-writer",
                "max_partitions_per_writer",
            ),
            (
                "iceberg.expire-snapshots.min-retention",
                "expire_snapshots_min_retention",
            ),
            (
                "iceberg.remove-orphan-files.min-retention",
                "remove_orphan_files_min_retention",
            ),
            (
                "parquet.max-read-block-row-count",
                "parquet_max_read_block_row_count",
            ),
            ("iceberg.table-statistics-enabled", "statistics_enabled"),
            (
                "iceberg.query-partition-filter-required-schemas",
                "query_partition_filter_required_schemas",
            ),
            (
                "iceberg.query-partition-filter-required",
                "query_partition_filter_required",
            ),
            (
                "iceberg.extended-statistics.collect-on-write",
                "collect_extended_statistics_on_write",
            ),
            ("parquet.max-read-block-size", "parquet_max_read_block_size"),
            (
                "iceberg.dynamic-filtering.wait-timeout",
                "dynamic_filtering_wait_timeout",
            ),
        ]
        .into_iter()
        .filter(|(config_key, _)| {
            self.for_connector(config_key)
                .is_some_and(|text| text.sensitive)
        })
        .collect();
        configuration
            .apply_deployment_settings(IcebergCatalogDeploymentSettings {
                max_partitions_per_writer: self.value("iceberg.max-partitions-per-writer"),
                target_max_file_size: self.value("iceberg.target-max-file-size"),
                compression_codec: self.value("iceberg.compression-codec"),
                sorted_writing_enabled: self.value("iceberg.sorted-writing-enabled"),
                unique_table_location: self.value("iceberg.unique-table-location"),
                metadata_parallelism: self.value("iceberg.metadata.parallelism"),
                planning_threads: self.value("iceberg.planning-threads"),
                split_manager_threads: self.value("iceberg.split-manager-threads"),
                register_table_enabled: self.value("iceberg.register-table-procedure.enabled"),
                add_files_enabled: self.value("iceberg.add-files-procedure.enabled"),
                refresh_snapshot_retention: self
                    .value("iceberg.materialized-views.refresh-snapshot-retention-period"),
                refresh_max_snapshots_to_expire: self
                    .value("iceberg.materialized-views.refresh-max-snapshots-to-expire"),
                expire_snapshots_min_retention: self
                    .value("iceberg.expire-snapshots.min-retention"),
                remove_orphan_files_min_retention: self
                    .value("iceberg.remove-orphan-files.min-retention"),
                parquet_max_read_block_row_count: self.value("parquet.max-read-block-row-count"),
                parquet_max_read_block_size: self.value("parquet.max-read-block-size"),
                statistics_enabled: self.value("iceberg.table-statistics-enabled"),
                query_partition_filter_required_schemas: self
                    .value("iceberg.query-partition-filter-required-schemas"),
                query_partition_filter_required: self
                    .value("iceberg.query-partition-filter-required"),
                collect_extended_statistics_on_write: self
                    .value("iceberg.extended-statistics.collect-on-write"),
                incremental_refresh_enabled: self
                    .for_connector("iceberg.incremental-refresh-enabled"),
                dynamic_filtering_wait_timeout: self
                    .value("iceberg.dynamic-filtering.wait-timeout"),
                private_session_defaults: &private_session_defaults,
                publication_evidence_timeout: self.value(PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY),
                rest_view_endpoints_enabled: self.value(REST_VIEW_ENDPOINTS_ENABLED_PROPERTY),
                rest_view_storage_table_enabled: self
                    .value(REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY),
            })
            .map_err(|error| self.connector_error(error.property_key(), error))
    }

    fn value(&self, key: &str) -> Option<&str> {
        self.for_connector(key).map(|input| input.value)
    }

    fn optional_boolean(&self, key: &str) -> Result<Option<bool>> {
        self.value(key)
            .map(|value| {
                parse_boolean(value)
                    .map_err(|_| self.connector_error(key, "requires true or false"))
            })
            .transpose()
    }

    fn connector_error(&self, key: &str, reason: impl std::fmt::Display) -> anyhow::Error {
        if let Some(property) = self.properties.get(key) {
            anyhow!(
                "{}:{} property {key}: {reason}",
                property.source.display(),
                property.line
            )
        } else {
            anyhow!(
                "catalog {} property {key}: {reason}",
                self.handle.catalog_name().as_str()
            )
        }
    }
}

mod storage;
