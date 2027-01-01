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

//! Connector-owned normalization of Iceberg catalog configuration.
//!
//! This is deliberately limited to connector configuration. Catalog clients,
//! caches, and control generations are added by the control runtime; SQL and
//! application table projections never enter this module.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{Debug, Formatter};

use novarocks_fs::{
    AliyunEcsStorageScope, ObjectStoreConfig, ObjectStoreEndpointConfig,
    normalize_aws_s3_catalog_properties, object_store_config_from_aws_s3_catalog_properties,
};

use novarocks_cluster_types::ClusterRole;
use novarocks_connector_api::connector::read_stack::ConnectorSession;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorMaintenanceDuration, ConnectorValue,
};
pub use novarocks_connector_types::{
    EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY,
    REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
};
use novarocks_resource_api::SelectedThriftServiceOrigin;

pub use crate::catalog::publication::EVIDENCE_TIMEOUT as PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY;
use crate::rest_protocol::binding::{is_authentication_header, is_protocol_header};

mod credential_origins;
pub mod declarations;
mod definition;
mod deployment_settings;
mod oauth2;
mod rest_deployment;
pub(crate) use rest_deployment::RestClientSettings;
mod signing;
pub(crate) use signing::RestSigning;
mod storage_deployment;
pub use credential_origins::{
    IcebergRestCredentialOrigins, InvalidIcebergRestCredentialOrigin,
    REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY,
};
pub use definition::{
    IcebergCatalogDefinitionValue, IcebergCatalogReference, IcebergCatalogTemplateSegment,
    IcebergSensitiveTemplateSegment, static_iceberg_catalog_version,
};
pub use deployment_settings::{
    IcebergCatalogDeploymentSettings, IcebergCatalogDeploymentSettingsError,
};
pub use oauth2::{IcebergOAuth2Credential, IcebergOAuth2Identity, IcebergOAuth2IdentityError};
pub use rest_deployment::{
    IcebergOAuth2Deployment, IcebergOAuth2DeploymentInput, IcebergRestDeploymentAccess,
    IcebergRestDeploymentAuthentication, IcebergRestDeploymentHeaders, IcebergRestDeploymentInput,
    IcebergRestDeploymentPreflightError, IcebergRestSession, PreparedIcebergRestDeployment,
    prepare_role_rest_deployment_configuration,
};
pub use storage_deployment::{
    IcebergS3Deployment, IcebergS3DeploymentAuthority, IcebergS3DeploymentError,
    IcebergS3DeploymentInput, prepare_s3_deployment,
};

/// The canonical scopes covered by the declaration for each consumer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergEcsStorageScopes {
    pub metadata: AliyunEcsStorageScope,
    pub data: AliyunEcsStorageScope,
}

impl IcebergEcsStorageScopes {
    pub fn for_role(&self, role: ClusterRole) -> &AliyunEcsStorageScope {
        match role {
            ClusterRole::Coordinator => &self.metadata,
            ClusterRole::Worker => &self.data,
        }
    }
}

/// The two catalog switches are independent of role-local manager settings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergCacheConfig {
    file_system_enabled: bool,
    metadata_enabled: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergCachePolicy {
    Direct,
    MetadataMemory,
    Disk,
}

impl IcebergCacheConfig {
    pub fn parse<'a>(lookup: impl Fn(&str) -> Option<&'a str>) -> Result<Self, String> {
        let flag = |key: &str, default| {
            lookup(key).map_or(Ok(default), |value| {
                novarocks_config_value::parse_boolean(value)
                    .map_err(|_| format!("Iceberg catalog property {key} requires true or false"))
            })
        };
        Ok(Self {
            file_system_enabled: flag(declarations::FS_CACHE_ENABLED, false)?,
            metadata_enabled: flag(declarations::METADATA_CACHE_ENABLED, true)?,
        })
    }

    pub(crate) fn from_execution_properties(
        properties: &novarocks_connector_types::CatalogProperties,
    ) -> Result<Self, String> {
        Self::parse(|key| {
            properties
                .execution_properties()
                .iter()
                .find(|property| property.key() == key)
                .map(|property| property.value())
        })
    }

    /// Each role checks its own manager, even when the configured TTL is zero.
    pub fn select(self, role: ClusterRole, has_disk: bool) -> Result<IcebergCachePolicy, String> {
        if self.file_system_enabled {
            return has_disk.then_some(IcebergCachePolicy::Disk).ok_or_else(|| {
                "fs.cache.enabled requires a local alluxio cache manager".to_owned()
            });
        }
        if self.metadata_enabled && role == ClusterRole::Coordinator {
            Ok(IcebergCachePolicy::MetadataMemory)
        } else {
            Ok(IcebergCachePolicy::Direct)
        }
    }
}

/// Catalog property declaring which request headers a REST server may supply
/// through `/v1/config` and still route an execution node's requests (L15).
///
/// A comma-separated list of case-insensitive header names. A server-supplied
/// header that is not declared here never becomes a public routing header.
pub const REST_SERVER_ROUTING_HEADERS_PROPERTY: &str = "iceberg.rest.server-routing-headers";

/// Prefix of the persistent request headers a REST catalog definition carries.
const REST_HEADER_PROPERTY_PREFIX: &str = "header.";

/// The upstream property that selects an authentication scheme. NovaRocks
/// injects its own auth owner, so upstream never reads it (L5).
const REST_AUTH_TYPE_PROPERTY: &str = "rest.auth.type";

const REST_AUTHENTICATION_SOURCE: &str = "REST catalog authentication is only possible through \
the catalog's CatalogControl or DataCredentialVending credential binding";

pub const MAX_PARTITIONS_PER_WRITER: &str = "iceberg.max-partitions-per-writer";
pub const MAX_PARTITIONS_PER_WRITER_SESSION_PROPERTY: &str = "max_partitions_per_writer";
const TARGET_MAX_FILE_SIZE: &str = "iceberg.target-max-file-size";
pub const PLANNING_THREADS: &str = "iceberg.planning-threads";
pub const SPLIT_MANAGER_THREADS: &str = "iceberg.split-manager-threads";
const REGISTER_TABLE_ENABLED: &str = "iceberg.register-table-procedure.enabled";
const ADD_FILES_ENABLED: &str = "iceberg.add-files-procedure.enabled";
pub(crate) const DEFAULT_MAX_PARTITIONS_PER_WRITER: u32 = 100;
pub(crate) const DEFAULT_TARGET_FILE_SIZE_BYTES: u64 = 1 << 30;

pub const PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY: &str = "parquet_max_read_block_row_count";
pub const PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY: &str = "parquet_max_read_block_size";
pub const PARQUET_MAX_READ_BLOCK_ROW_COUNT: &str = "parquet.max-read-block-row-count";
pub const PARQUET_MAX_READ_BLOCK_SIZE: &str = "parquet.max-read-block-size";
pub const PARQUET_USE_COLUMN_INDEX: &str = "parquet.use-column-index";
pub const PARQUET_USE_COLUMN_INDEX_SESSION_PROPERTY: &str = "parquet_use_column_index";
pub const TABLE_STATISTICS_ENABLED: &str = "iceberg.table-statistics-enabled";
pub const SORTED_WRITING_ENABLED: &str = "iceberg.sorted-writing-enabled";
pub const COMPRESSION_CODEC: &str = "iceberg.compression-codec";
pub const QUERY_PARTITION_FILTER_REQUIRED: &str = "iceberg.query-partition-filter-required";
pub const QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS: &str =
    "iceberg.query-partition-filter-required-schemas";
pub const STATISTICS_ENABLED_SESSION_PROPERTY: &str = "statistics_enabled";
pub const EXTENDED_STATISTICS_COLLECT_ON_WRITE: &str =
    "iceberg.extended-statistics.collect-on-write";
pub const COLLECT_EXTENDED_STATISTICS_ON_WRITE_SESSION_PROPERTY: &str =
    "collect_extended_statistics_on_write";
pub const INCREMENTAL_REFRESH_ENABLED: &str = "iceberg.incremental-refresh-enabled";
pub const INCREMENTAL_REFRESH_SESSION_PROPERTY: &str = "incremental_refresh_enabled";
pub const DYNAMIC_FILTERING_WAIT_TIMEOUT: &str = "iceberg.dynamic-filtering.wait-timeout";
pub const DYNAMIC_FILTERING_WAIT_TIMEOUT_SESSION_PROPERTY: &str = "dynamic_filtering_wait_timeout";
const DEFAULT_DYNAMIC_FILTERING_WAIT_TIMEOUT: &str = "1s";
const DEFAULT_PARQUET_MAX_READ_ROWS: i32 = 8192;
const DEFAULT_PARQUET_MAX_READ_SIZE: &str = "16MB";
const DEFAULT_PARQUET_MAX_READ_BYTES: i64 = 16 << 20;

/// Parquet decode sizing retained by the exact catalog generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergCatalogReadConfig {
    pub max_read_rows: u32,
    pub max_read_bytes: i64,
}

impl Default for IcebergCatalogReadConfig {
    fn default() -> Self {
        Self {
            max_read_rows: DEFAULT_PARQUET_MAX_READ_ROWS as u32,
            max_read_bytes: DEFAULT_PARQUET_MAX_READ_BYTES,
        }
    }
}

impl IcebergCatalogReadConfig {
    fn parse(properties: &HashMap<String, String>) -> Result<(Self, &str), String> {
        let rows = properties
            .get(PARQUET_MAX_READ_BLOCK_ROW_COUNT)
            .map(|text| parse_catalog_parquet_read_rows(text))
            .transpose()?
            .unwrap_or(DEFAULT_PARQUET_MAX_READ_ROWS as u32);
        let size = properties
            .get(PARQUET_MAX_READ_BLOCK_SIZE)
            .map(String::as_str)
            .unwrap_or(DEFAULT_PARQUET_MAX_READ_SIZE);
        Ok((
            Self {
                max_read_rows: rows,
                max_read_bytes: parse_parquet_read_block_size(size)?,
            },
            size,
        ))
    }

    pub fn session_defaults(properties: &[(String, String)]) -> Result<(i32, String), String> {
        let properties = normalized_properties(properties);
        let (config, size) = Self::parse(&properties)?;
        Ok((config.max_read_rows as i32, size.to_owned()))
    }
}

fn parse_catalog_parquet_read_rows(value: &str) -> Result<u32, String> {
    let rows = value
        .trim()
        .parse::<i32>()
        .map_err(|_| format!("{PARQUET_MAX_READ_BLOCK_ROW_COUNT} requires a SQL INTEGER"))?;
    validate_parquet_read_block_rows(rows)
}

pub fn validate_parquet_read_block_rows(rows: i32) -> Result<u32, String> {
    if (128..=65536).contains(&rows) {
        Ok(rows as u32)
    } else {
        Err(format!(
            "{PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY} must be between 128 and 65536: {rows}"
        ))
    }
}

pub fn parse_parquet_read_block_size(size: &str) -> Result<i64, String> {
    use crate::table_properties::DataSizeParseFailure;
    crate::table_properties::parse_airlift_data_size(size, || Ok(()), DataSizeParseFailure::message)
}

/// Catalog-local defaults for writer settings frozen when a write begins.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergCatalogWriteConfig {
    pub(crate) max_partitions_per_writer: u32,
    pub(crate) compression_codec: &'static str,
    pub(crate) target_file_size_bytes: u64,
}

impl Default for IcebergCatalogWriteConfig {
    fn default() -> Self {
        Self {
            max_partitions_per_writer: DEFAULT_MAX_PARTITIONS_PER_WRITER,
            compression_codec: "zstd",
            target_file_size_bytes: DEFAULT_TARGET_FILE_SIZE_BYTES,
        }
    }
}

impl IcebergCatalogWriteConfig {
    fn parse(properties: &HashMap<String, String>) -> Result<Self, String> {
        let max_partitions_per_writer = parse_max_partitions_per_writer(
            properties
                .get(MAX_PARTITIONS_PER_WRITER)
                .map(String::as_str),
        )? as u32;
        let target_file_size_bytes = match properties.get(TARGET_MAX_FILE_SIZE) {
            Some(value) => parse_file_size(value).ok_or_else(|| {
                format!(
                    "Iceberg catalog property {TARGET_MAX_FILE_SIZE} requires a positive byte size"
                )
            })?,
            None => DEFAULT_TARGET_FILE_SIZE_BYTES,
        };
        Ok(Self {
            max_partitions_per_writer,
            target_file_size_bytes,
            compression_codec: properties
                .get(COMPRESSION_CODEC)
                .map(|text| {
                    crate::table_properties::layout::codec(text)
                        .map_err(|_| format!("Invalid {COMPRESSION_CODEC} for Parquet"))
                })
                .transpose()?
                .unwrap_or("zstd"),
        })
    }

    /// The catalog session declaration uses the same positive SQL INTEGER
    /// as connector materialization, without opening or authenticating a catalog.
    pub fn max_partitions_from_properties(properties: &[(String, String)]) -> Result<i32, String> {
        parse_max_partitions_per_writer(
            properties.iter().rev().find_map(|(key, value)| {
                (key == MAX_PARTITIONS_PER_WRITER).then_some(value.as_str())
            }),
        )
    }

    pub fn max_partitions_per_writer(self) -> u32 {
        self.max_partitions_per_writer
    }
}

fn parse_max_partitions_per_writer(value: Option<&str>) -> Result<i32, String> {
    let Some(value) = value else {
        return Ok(DEFAULT_MAX_PARTITIONS_PER_WRITER as i32);
    };
    value
        .trim()
        .parse::<i32>()
        .ok()
        .filter(|limit| *limit > 0)
        .ok_or_else(|| {
            format!("Iceberg catalog property {MAX_PARTITIONS_PER_WRITER} requires a positive SQL INTEGER")
        })
}

/// How many manifests one catalog generation reads at a time. Statistics read
/// during planning and files observed when a scan opens are counted apart.
/// Zero reads the manifests of a statement one after another.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergCatalogManifestReadConfig {
    pub planning: u32,
    pub split_manager: u32,
}

impl Default for IcebergCatalogManifestReadConfig {
    /// The defaults of Trino 484, from the cores of this coordinator.
    fn default() -> Self {
        let twice = available_cores().saturating_mul(2);
        Self {
            planning: twice,
            split_manager: twice.min(MAX_DEFAULT_SPLIT_MANAGER_THREADS),
        }
    }
}

/// Trino's default stops growing here. A configured value may exceed it.
const MAX_DEFAULT_SPLIT_MANAGER_THREADS: u32 = 32;

impl IcebergCatalogManifestReadConfig {
    fn parse(properties: &HashMap<String, String>) -> Result<Self, String> {
        let default = Self::default();
        let threads = |property, default| {
            match properties.get(property) {
            Some(value) => parse_thread_count(value).ok_or_else(|| {
                format!(
                    "Iceberg catalog property {property} requires a non-negative integer or a multiple of the cores such as 2C"
                )
            }),
            None => Ok(default),
        }
        };
        Ok(Self {
            planning: threads(PLANNING_THREADS, default.planning)?,
            split_manager: threads(SPLIT_MANAGER_THREADS, default.split_manager)?,
        })
    }
}

fn available_cores() -> u32 {
    std::thread::available_parallelism()
        .map_or(1, |cores| u32::try_from(cores.get()).unwrap_or(u32::MAX))
}

fn parse_thread_count(value: &str) -> Option<u32> {
    parse_thread_count_for(value, available_cores())
}

/// Trino's `ThreadCount` text: an integer, or a positive multiple of the cores.
fn parse_thread_count_for(value: &str, cores: u32) -> Option<u32> {
    let threads = match value.strip_suffix('C') {
        Some(multiplier) => multiplier
            .trim()
            .parse::<i64>()
            .ok()
            .filter(|multiplier| *multiplier > 0)?
            .checked_mul(i64::from(cores))?,
        None => value.parse::<i64>().ok()?,
    };
    i32::try_from(threads)
        .ok()
        .and_then(|threads| u32::try_from(threads).ok())
}

fn parse_file_size(value: &str) -> Option<u64> {
    let value = value.trim();
    let unit_start = value
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(unit_start);
    if unit.is_empty() {
        return number
            .parse::<std::num::NonZeroU64>()
            .ok()
            .map(std::num::NonZeroU64::get);
    }
    let multiplier: u128 = match unit.trim().to_ascii_lowercase().as_str() {
        "b" => 1,
        "kb" | "kib" => 1 << 10,
        "mb" | "mib" => 1 << 20,
        "gb" | "gib" => 1 << 30,
        "tb" | "tib" => 1 << 40,
        "pb" | "pib" => 1 << 50,
        _ => return None,
    };
    if number.ends_with('.') {
        return None;
    }
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let whole = whole.parse::<u64>().ok()?;
    let fraction = fraction.trim_end_matches('0');
    let fractional_bytes = if fraction.is_empty() {
        0
    } else {
        let numerator = fraction.parse::<u128>().ok()?.checked_mul(multiplier)?;
        numerator / 10u128.checked_pow(fraction.len().try_into().ok()?)?
    };
    let bytes = u64::try_from(u128::from(whole) * multiplier + fractional_bytes).ok()?;
    (bytes != 0).then_some(bytes)
}

pub const REFRESH_SNAPSHOT_RETENTION: &str =
    "iceberg.materialized-views.refresh-snapshot-retention-period";
pub const REFRESH_MAX_SNAPSHOTS: &str =
    "iceberg.materialized-views.refresh-max-snapshots-to-expire";

fn parse_refresh_retention(value: &str) -> Option<i64> {
    ConnectorMaintenanceDuration::parse(value)?
        .rounded_millis()
        .filter(|ms| *ms >= 0)
}
fn parse_refresh_max(value: &str) -> Option<u32> {
    value.trim().parse::<i32>().ok()?.try_into().ok()
}

pub const EXPIRE_SNAPSHOTS_MIN_RETENTION: &str = "iceberg.expire-snapshots.min-retention";
pub const REMOVE_ORPHAN_FILES_MIN_RETENTION: &str = "iceberg.remove-orphan-files.min-retention";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IcebergCatalogMaintenanceConfig {
    pub refresh_snapshot_retention_ms: i64,
    pub refresh_max_snapshots_to_expire: u32,
    pub expire_snapshots_min_retention: ConnectorMaintenanceDuration,
    pub remove_orphan_files_min_retention: ConnectorMaintenanceDuration,
}

impl Default for IcebergCatalogMaintenanceConfig {
    fn default() -> Self {
        Self {
            refresh_snapshot_retention_ms: 4 * 60 * 60 * 1000,
            refresh_max_snapshots_to_expire: 200,
            expire_snapshots_min_retention: ConnectorMaintenanceDuration::SEVEN_DAYS,
            remove_orphan_files_min_retention: ConnectorMaintenanceDuration::SEVEN_DAYS,
        }
    }
}

impl IcebergCatalogMaintenanceConfig {
    fn parse(properties: &HashMap<String, String>) -> Result<Self, String> {
        let retention = |property| match properties.get(property) {
            Some(text) => ConnectorMaintenanceDuration::parse(text)
                .ok_or_else(|| format!("Invalid duration for Iceberg catalog property {property}")),
            None => Ok(ConnectorMaintenanceDuration::SEVEN_DAYS),
        };
        Ok(Self {
            refresh_snapshot_retention_ms: properties.get(REFRESH_SNAPSHOT_RETENTION).map(|v|parse_refresh_retention(v).ok_or_else(||format!("Invalid duration for Iceberg catalog property {REFRESH_SNAPSHOT_RETENTION}"))).transpose()?.unwrap_or(Self::default().refresh_snapshot_retention_ms),
refresh_max_snapshots_to_expire:properties.get(REFRESH_MAX_SNAPSHOTS).map(|v|parse_refresh_max(v).ok_or_else(||format!("Invalid count for Iceberg catalog property {REFRESH_MAX_SNAPSHOTS}"))).transpose()?.unwrap_or(Self::default().refresh_max_snapshots_to_expire),
expire_snapshots_min_retention: retention(EXPIRE_SNAPSHOTS_MIN_RETENTION)?,
            remove_orphan_files_min_retention: retention(REMOVE_ORPHAN_FILES_MIN_RETENTION)?,
        })
    }

    pub fn from_properties(properties: &[(String, String)]) -> Result<Self, String> {
        Self::parse(&normalized_properties(properties))
    }
}

mod glue;
pub(crate) use glue::GlueSettings;
pub use glue::prepare_glue_deployment_configuration;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergCatalogKind {
    Glue,
    Rest,
    Hive,
}

pub const REST_VIEW_ENDPOINTS_ENABLED_PROPERTY: &str =
    "iceberg.rest-catalog.view-endpoints-enabled";
pub const REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY: &str =
    "iceberg.rest.view-storage-table.enabled";

pub(crate) fn rest_view_boolean(
    properties: &HashMap<String, String>,
    key: &'static str,
    default: bool,
) -> Result<bool, String> {
    match properties.get(key) {
        Some(value) => novarocks_config_value::parse_boolean(value)
            .map_err(|_| format!("Iceberg catalog property {key} requires true or false")),
        None => Ok(default),
    }
}

#[derive(Clone)]
pub struct IcebergCatalogConfiguration {
    pub kind: IcebergCatalogKind,
    pub warehouse_uri: String,
    pub rest_uri: Option<String>,
    pub hms_uris: Option<String>,
    pub(crate) glue: Option<GlueSettings>,
    pub(crate) table_defaults: crate::table_properties::TableDefaults,
    pub properties: Vec<(String, String)>,
    pub object_store_config: Option<ObjectStoreConfig>,
    pub write: IcebergCatalogWriteConfig,
    pub read: IcebergCatalogReadConfig,
    pub manifest_reads: IcebergCatalogManifestReadConfig,
    pub add_files_enabled: bool,
    pub register_table_enabled: bool,
    pub maintenance: IcebergCatalogMaintenanceConfig,
    pub session: IcebergCatalogSessionConfig,
    pub(crate) deployment_sensitivity: DeploymentSensitivity,
}

/// Parse a wait that is usable in whole milliseconds, as Trino rounds it.
pub fn parse_dynamic_filtering_wait_timeout(text: &str) -> Option<ConnectorMaintenanceDuration> {
    ConnectorMaintenanceDuration::parse(text)
        .filter(|wait| wait.rounded_millis().is_some_and(|millis| millis >= 0))
}

#[derive(Clone)]
pub struct IcebergCatalogSessionConfig {
    pub statistics_enabled: bool,
    pub query_partition_filter_required: bool,
    pub sorted_writing_enabled: bool,
    pub query_partition_filter_required_schemas: Vec<String>,
    pub collect_extended_statistics_on_write: bool,
    pub incremental_refresh_enabled: bool,
    pub dynamic_filtering_wait_timeout: ConnectorMaintenanceDuration,
    private_defaults: std::collections::BTreeSet<&'static str>,
}

impl Default for IcebergCatalogSessionConfig {
    fn default() -> Self {
        Self {
            statistics_enabled: true,
            query_partition_filter_required: false,
            sorted_writing_enabled: true,
            query_partition_filter_required_schemas: Vec::new(),
            collect_extended_statistics_on_write: true,
            incremental_refresh_enabled: true,
            dynamic_filtering_wait_timeout: Self::default_dynamic_filtering_wait_timeout(),
            private_defaults: Default::default(),
        }
    }
}

impl IcebergCatalogSessionConfig {
    fn default_dynamic_filtering_wait_timeout() -> ConnectorMaintenanceDuration {
        parse_dynamic_filtering_wait_timeout(DEFAULT_DYNAMIC_FILTERING_WAIT_TIMEOUT)
            .expect("the built-in dynamic filter wait is a valid duration")
    }

    /// The first-batch dynamic filter wait of one statement: its own override
    /// for this catalog, or else the catalog default.
    pub(crate) fn effective_dynamic_filtering_wait(
        &self,
        session: &ConnectorSession,
    ) -> Result<std::time::Duration, ConnectorError> {
        let invalid = || {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!(
                    "Invalid Iceberg session property {DYNAMIC_FILTERING_WAIT_TIMEOUT_SESSION_PROPERTY}"
                ),
            )
        };
        let wait = match session.property(DYNAMIC_FILTERING_WAIT_TIMEOUT_SESSION_PROPERTY) {
            Some(ConnectorValue::Varchar(text)) => {
                parse_dynamic_filtering_wait_timeout(text).ok_or_else(invalid)?
            }
            Some(_) => return Err(invalid()),
            None => self.dynamic_filtering_wait_timeout,
        };
        wait.rounded_millis()
            .and_then(|millis| u64::try_from(millis).ok())
            .map(std::time::Duration::from_millis)
            .ok_or_else(invalid)
    }

    fn filter_schemas(text: &str) -> Vec<String> {
        text.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_lowercase)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }
    fn parse(properties: &HashMap<String, String>) -> Result<Self, String> {
        let flag = |key, default| {
            properties.get(key).map_or(Ok(default), |text| {
                novarocks_config_value::parse_boolean(text)
                    .map_err(|_| format!("{key} requires true or false"))
            })
        };
        Ok(Self {
            statistics_enabled: flag(TABLE_STATISTICS_ENABLED, true)?,
            query_partition_filter_required: flag(QUERY_PARTITION_FILTER_REQUIRED, false)?,
            sorted_writing_enabled: flag(SORTED_WRITING_ENABLED, true)?,
            query_partition_filter_required_schemas: properties
                .get(QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS)
                .map(|v| Self::filter_schemas(v))
                .unwrap_or_default(),
            collect_extended_statistics_on_write: flag(EXTENDED_STATISTICS_COLLECT_ON_WRITE, true)?,
            incremental_refresh_enabled: flag(INCREMENTAL_REFRESH_ENABLED, true)?,
            dynamic_filtering_wait_timeout: match properties.get(DYNAMIC_FILTERING_WAIT_TIMEOUT) {
                Some(text) => parse_dynamic_filtering_wait_timeout(text).ok_or_else(|| {
                    format!("{DYNAMIC_FILTERING_WAIT_TIMEOUT} requires a nonnegative duration")
                })?,
                None => Self::default_dynamic_filtering_wait_timeout(),
            },
            private_defaults: Default::default(),
        })
    }

    pub fn is_private(&self, property: &'static str) -> bool {
        self.private_defaults.contains(property)
    }
}

impl IcebergCatalogConfiguration {
    pub fn session_defaults(&self) -> novarocks_connector_api::connector::ConnectorSessionDefaults {
        use novarocks_connector_api::connector::{
            ConnectorSessionDefault as D, ConnectorSessionDefaultValue as V,
        };
        let project = |name, value| {
            let default = if self.session.is_private(name) {
                D::Private(value)
            } else {
                D::Public(value)
            };
            (name, default)
        };
        [
            project(
                MAX_PARTITIONS_PER_WRITER_SESSION_PROPERTY,
                V::Integer(self.write.max_partitions_per_writer as i32),
            ),
            project(
                PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY,
                V::Integer(self.read.max_read_rows as i32),
            ),
            project(
                PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY,
                V::DataSize(self.read.max_read_bytes as u64),
            ),
            project(
                EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY,
                V::Duration(self.maintenance.expire_snapshots_min_retention),
            ),
            project(
                REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
                V::Duration(self.maintenance.remove_orphan_files_min_retention),
            ),
            project(
                STATISTICS_ENABLED_SESSION_PROPERTY,
                V::Boolean(self.session.statistics_enabled),
            ),
            project(
                "sorted_writing_enabled",
                V::Boolean(self.session.sorted_writing_enabled),
            ),
            project(
                "query_partition_filter_required",
                V::Boolean(self.session.query_partition_filter_required),
            ),
            project(
                "query_partition_filter_required_schemas",
                V::SchemaNames(self.session.query_partition_filter_required_schemas.clone()),
            ),
            project(
                COLLECT_EXTENDED_STATISTICS_ON_WRITE_SESSION_PROPERTY,
                V::Boolean(self.session.collect_extended_statistics_on_write),
            ),
            project(
                INCREMENTAL_REFRESH_SESSION_PROPERTY,
                V::Boolean(self.session.incremental_refresh_enabled),
            ),
            project(
                DYNAMIC_FILTERING_WAIT_TIMEOUT_SESSION_PROPERTY,
                V::Duration(self.session.dynamic_filtering_wait_timeout),
            ),
            (PARQUET_USE_COLUMN_INDEX_SESSION_PROPERTY, D::ExecutionNode),
        ]
        .into_iter()
        .collect()
    }

    /// Discard the short-lived parser bridge used only to validate legacy
    /// property syntax. Production catalog generations retain no object-store
    /// secret material; their bound access capability stays role-local.
    pub fn without_object_store_config(mut self) -> Self {
        self.object_store_config = None;
        self
    }
}

impl IcebergCatalogConfiguration {
    /// The validated persistent REST definition: its local `header.*`
    /// entries and the declared server-supplied routing headers.
    ///
    /// Parsing already rejects an invalid definition; generation construction
    /// calls this again so a configuration assembled any other way cannot
    /// reach the REST client unchecked (L5, L15, L26).
    pub fn rest_persistent_definition(&self) -> Result<RestPersistentDefinition, String> {
        if self.kind != IcebergCatalogKind::Rest {
            return Err(format!(
                "REST persistent definition requested for {:?} configuration",
                self.kind
            ));
        }
        rest_persistent_definition(
            self.properties
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
    }
}

/// Request facts from the catalog's persistent REST definition.
///
/// Deployment header values can come from private references. Their source is
/// retained by the role-local access configuration. Debug prints names only.
#[derive(Clone, Eq, PartialEq)]
pub struct RestPersistentDefinition {
    /// `header.<name>` entries, lowercase names in ascending order.
    headers: Vec<(String, String)>,
    /// Lowercase names from `iceberg.rest.server-routing-headers`.
    server_routing_headers: BTreeSet<String>,
}

impl RestPersistentDefinition {
    pub fn headers(&self) -> &[(String, String)] {
        &self.headers
    }

    pub fn server_routing_headers(&self) -> &BTreeSet<String> {
        &self.server_routing_headers
    }
}

impl Debug for RestPersistentDefinition {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RestPersistentDefinition")
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>(),
            )
            .field("server_routing_headers", &self.server_routing_headers)
            .finish()
    }
}

/// Validate the persistent REST definition and extract its header facts.
///
/// Authorization belongs to the role-local auth owner alone (L5): a
/// `header.*` entry with an authentication-class name, or an explicit
/// `rest.auth.type`, would configure authentication outside the role's
/// identity, so either fails. Protocol headers are set per request by the
/// client (L26) and cannot be configured either.
fn rest_persistent_definition<'a>(
    properties: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<RestPersistentDefinition, String> {
    let mut headers = BTreeMap::new();
    let mut server_routing_headers = BTreeSet::new();
    for (key, value) in properties {
        if key.eq_ignore_ascii_case(REST_AUTH_TYPE_PROPERTY) {
            return Err(format!(
                "REST Iceberg catalog property `{key}` is not supported: {REST_AUTHENTICATION_SOURCE}"
            ));
        }
        if key.eq_ignore_ascii_case(REST_SERVER_ROUTING_HEADERS_PROPERTY) {
            server_routing_headers = parse_server_routing_headers(value)?;
            continue;
        }
        let Some(name) = strip_prefix_ignore_ascii_case(key, REST_HEADER_PROPERTY_PREFIX) else {
            continue;
        };
        let name = name.to_ascii_lowercase();
        validate_header_name(&name, || format!("REST Iceberg catalog property `{key}`"))?;
        if is_authentication_header(&name) {
            return Err(format!(
                "REST Iceberg catalog property `{key}` sets the authentication header `{name}`: \
                 {REST_AUTHENTICATION_SOURCE}"
            ));
        }
        if is_protocol_header(&name) {
            return Err(format!(
                "REST Iceberg catalog property `{key}` sets `{name}`, a protocol header the REST \
                 client sets on every request; a catalog definition may carry only routing \
                 headers, and {REST_AUTHENTICATION_SOURCE}"
            ));
        }
        reqwest::header::HeaderValue::from_str(value).map_err(|_| {
            format!("REST Iceberg catalog property `{key}` has an invalid header value")
        })?;
        if headers.insert(name.clone(), value.to_string()).is_some() {
            return Err(format!(
                "REST Iceberg catalog definition sets header `{name}` more than once"
            ));
        }
    }
    Ok(RestPersistentDefinition {
        headers: headers.into_iter().collect(),
        server_routing_headers,
    })
}

/// Parse the declared server-supplied routing header names: comma-separated,
/// trimmed, case-insensitive; duplicates collapse, empty entries fail.
fn parse_server_routing_headers(value: &str) -> Result<BTreeSet<String>, String> {
    let subject =
        || format!("REST Iceberg catalog property `{REST_SERVER_ROUTING_HEADERS_PROPERTY}`");
    let mut names = BTreeSet::new();
    for entry in value.split(',') {
        let name = entry.trim().to_ascii_lowercase();
        if name.is_empty() {
            return Err(format!("{} contains an empty header name", subject()));
        }
        validate_header_name(&name, subject)?;
        if is_authentication_header(&name) {
            return Err(format!(
                "{} declares the authentication header `{name}`; a server-supplied \
                 authentication header is never accepted, and {REST_AUTHENTICATION_SOURCE}",
                subject()
            ));
        }
        if is_protocol_header(&name) {
            return Err(format!(
                "{} declares `{name}`, a protocol header the REST client sets on every \
                 request; it never routes a request",
                subject()
            ));
        }
        names.insert(name);
    }
    Ok(names)
}

fn validate_header_name(name: &str, subject: impl Fn() -> String) -> Result<(), String> {
    if name.is_empty() {
        return Err(format!("{} names no header", subject()));
    }
    reqwest::header::HeaderName::from_bytes(name.as_bytes())
        .map(|_| ())
        .map_err(|_| format!("{} names an invalid header `{name}`", subject()))
}

fn strip_prefix_ignore_ascii_case<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    let head = value.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| &value[prefix.len()..])
}

/// An already-resolved text input from one deployment role. Only the
/// original owner may use the text to construct its domain configuration.
pub struct IcebergDeploymentText<'a> {
    pub value: &'a str,
    pub sensitive: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergRestDeploymentError {
    InvalidUri,
    InvalidConfiguration,
}

impl std::fmt::Display for IcebergRestDeploymentError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::InvalidUri => {
                "Iceberg REST catalog requires an HTTP or HTTPS endpoint with a host"
            }
            Self::InvalidConfiguration => "Invalid Iceberg REST catalog configuration",
        })
    }
}

impl std::error::Error for IcebergRestDeploymentError {}

#[derive(Clone, Copy, Default)]
pub(crate) struct DeploymentSensitivity {
    uri: bool,
    warehouse: bool,
}

impl DeploymentSensitivity {
    fn endpoint(self, endpoint: Option<&str>) -> Option<&str> {
        endpoint.map(|value| if self.uri { "<redacted>" } else { value })
    }
}

/// Construct the REST configuration without opening the catalog or binding
/// credentials. The prepared role retains the sensitivity of each input.
pub fn prepare_rest_deployment_configuration(
    uri: IcebergDeploymentText<'_>,
    warehouse: Option<IcebergDeploymentText<'_>>,
) -> Result<IcebergCatalogConfiguration, IcebergRestDeploymentError> {
    if !crate::rest_protocol::binding::valid_rest_endpoint(uri.value) {
        return Err(IcebergRestDeploymentError::InvalidUri);
    }
    let mut properties = HashMap::from([("uri".to_owned(), uri.value.to_owned())]);
    let warehouse_sensitive = warehouse.as_ref().is_some_and(|input| input.sensitive);
    if let Some(warehouse) = warehouse {
        properties.insert("warehouse".to_owned(), warehouse.value.to_owned());
    }
    let mut config = parse_rest_configuration(properties, None, None)
        .map_err(|_| IcebergRestDeploymentError::InvalidConfiguration)?;
    config.deployment_sensitivity = DeploymentSensitivity {
        uri: uri.sensitive,
        warehouse: warehouse_sensitive,
    };
    Ok(config)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergHmsDeploymentError {
    MissingUri,
    InvalidUri,
    MissingWarehouse,
    EmptyWarehouse,
    UnsupportedAuthentication,
    InvalidConfiguration,
}

impl IcebergHmsDeploymentError {
    /// The property to which the role's preparation diagnostics are attached.
    pub const fn property_key(self) -> &'static str {
        match self {
            Self::MissingUri | Self::InvalidUri | Self::InvalidConfiguration => {
                "hive.metastore.uri"
            }
            Self::MissingWarehouse | Self::EmptyWarehouse => "hms.warehouse",
            Self::UnsupportedAuthentication => "hive.metastore.authentication.type",
        }
    }
}

impl std::fmt::Display for IcebergHmsDeploymentError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::MissingUri => "Iceberg HMS catalog requires hive.metastore.uri",
            Self::InvalidUri => "hive.metastore.uri requires one thrift://host:port endpoint",
            Self::MissingWarehouse => "Iceberg HMS catalog requires hms.warehouse",
            Self::EmptyWarehouse => "hms.warehouse requires a nonempty location",
            Self::UnsupportedAuthentication => {
                "hive.metastore.authentication.type only supports NONE"
            }
            Self::InvalidConfiguration => "Invalid Iceberg HMS catalog configuration",
        })
    }
}

impl std::error::Error for IcebergHmsDeploymentError {}

/// Preflight the role-local HMS definition without opening the catalog or
/// resolving its host. The legacy catalog property path retains its behavior.
pub fn prepare_hms_deployment_configuration(
    uri: Option<IcebergDeploymentText<'_>>,
    warehouse: Option<IcebergDeploymentText<'_>>,
    authentication_type: Option<&str>,
) -> Result<IcebergCatalogConfiguration, IcebergHmsDeploymentError> {
    use IcebergHmsDeploymentError as Error;

    if authentication_type.is_some_and(|value| !value.trim().eq_ignore_ascii_case("NONE")) {
        return Err(Error::UnsupportedAuthentication);
    }
    let uri = uri.ok_or(Error::MissingUri)?;
    let endpoint = uri.value.trim();
    if !valid_hms_endpoint(endpoint) {
        return Err(Error::InvalidUri);
    }
    let warehouse = warehouse.ok_or(Error::MissingWarehouse)?;
    if warehouse.value.trim().is_empty() {
        return Err(Error::EmptyWarehouse);
    }
    let properties = HashMap::from([
        ("hive.metastore.uris".to_owned(), endpoint.to_owned()),
        (
            "iceberg.catalog.warehouse".to_owned(),
            warehouse.value.to_owned(),
        ),
    ]);
    let mut config = parse_hive_configuration(properties, None, None)
        .map_err(|_| Error::InvalidConfiguration)?;
    config.deployment_sensitivity = DeploymentSensitivity {
        uri: uri.sensitive,
        warehouse: warehouse.sensitive,
    };
    Ok(config)
}

fn valid_hms_endpoint(value: &str) -> bool {
    let Some(authority) = value.strip_prefix("thrift://") else {
        return false;
    };
    // Reuse the address admission used by HMS dependency selection before
    // handing the unresolved address to the SDK.
    if SelectedThriftServiceOrigin::from_selected_address(authority).is_err() {
        return false;
    }
    url::Url::parse(value).is_ok_and(|uri| {
        uri.port().is_some()
            && match uri.host() {
                Some(url::Host::Ipv4(_) | url::Host::Ipv6(_)) => true,
                Some(url::Host::Domain(host)) => valid_hms_domain(host),
                None => false,
            }
    })
}

fn valid_hms_domain(host: &str) -> bool {
    // Trino 484 requires a server-based host (java.net.URI.getHost).
    let host = host.strip_suffix('.').unwrap_or(host);
    if let Some((_, suffix)) = host.rsplit_once('.')
        && !suffix
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphabetic)
    {
        let mut labels = host.split('.');
        return labels.clone().count() == 4 && labels.all(|label| label.parse::<u8>().is_ok());
    }
    host.split('.').all(|label| {
        let bytes = label.as_bytes();
        bytes.first().is_some_and(u8::is_ascii_alphanumeric)
            && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
            && bytes
                .iter()
                .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
    })
}

impl IcebergCatalogConfiguration {
    pub fn apply_table_defaults<'a>(
        &mut self,
        input: impl Fn(&'static str) -> Option<&'a str>,
    ) -> Result<(), &'static str> {
        self.table_defaults = crate::table_properties::TableDefaults::parse(input)?;
        Ok(())
    }
}

impl Debug for IcebergCatalogConfiguration {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let warehouse = if self.deployment_sensitivity.warehouse {
            "<redacted>"
        } else {
            self.warehouse_uri.as_str()
        };
        formatter
            .debug_struct("IcebergCatalogConfiguration")
            .field("kind", &self.kind)
            .field("warehouse_uri", &warehouse)
            .field(
                "rest_uri",
                &self
                    .deployment_sensitivity
                    .endpoint(self.rest_uri.as_deref()),
            )
            .field(
                "hms_uris",
                &self
                    .deployment_sensitivity
                    .endpoint(self.hms_uris.as_deref()),
            )
            .field("property_count", &self.properties.len())
            .field("object_store_config", &self.object_store_config)
            .field("write", &self.write)
            .field("manifest_reads", &self.manifest_reads)
            .field("add_files_enabled", &self.add_files_enabled)
            .finish()
    }
}

pub fn parse_catalog_configuration(
    catalog_name: &str,
    properties: &[(String, String)],
) -> Result<IcebergCatalogConfiguration, String> {
    parse_catalog_configuration_with_object_store_binding(catalog_name, properties, None)
}

/// Parse catalog properties with credentials injected by the process
/// composition root.  Catalog properties may provide the same credentials for
/// a CREATE request, but they must match the role-local binding: a connector
/// generation can never depend on a credential that its BE installers do not
/// also possess.
pub fn parse_catalog_configuration_with_object_store_binding(
    _catalog_name: &str,
    properties: &[(String, String)],
    injected_object_store_config: Option<&ObjectStoreConfig>,
) -> Result<IcebergCatalogConfiguration, String> {
    parse_catalog_configuration_with_binding_facts(properties, injected_object_store_config, None)
}

/// Parse using only an already admitted endpoint. No credential material is
/// acquired or copied merely to normalize a catalog or its warehouse identity.
pub fn parse_catalog_configuration_with_object_store_endpoint_binding(
    _catalog_name: &str,
    properties: &[(String, String)],
    endpoint_binding: Option<&ObjectStoreEndpointConfig>,
) -> Result<IcebergCatalogConfiguration, String> {
    if let Some(endpoint) = endpoint_binding {
        let supplied = object_store_endpoint_config_from_catalog_properties(properties)?;
        if supplied
            .as_ref()
            .is_some_and(|supplied| supplied != endpoint)
        {
            return Err("catalog endpoint differs from its admitted object-store binding".into());
        }
    }
    parse_catalog_configuration_with_binding_facts(properties, None, endpoint_binding)
}

// Design: ADR-0303 (docs/adr/ADR-0303-iceberg-writes-through-rest-catalogs.md)
fn parse_catalog_configuration_with_binding_facts(
    properties: &[(String, String)],
    injected_object_store_config: Option<&ObjectStoreConfig>,
    endpoint_binding: Option<&ObjectStoreEndpointConfig>,
) -> Result<IcebergCatalogConfiguration, String> {
    let properties = normalized_properties(properties);
    if let Some(kind) = properties.get("type")
        && !kind.eq_ignore_ascii_case("iceberg")
    {
        return Err(format!(
            "standalone iceberg catalog only supports type=iceberg, got {kind}"
        ));
    }
    match properties.get("iceberg.catalog.type") {
        Some(value) if value.eq_ignore_ascii_case("rest") => {
            parse_rest_configuration(properties, injected_object_store_config, endpoint_binding)
        }
        Some(value) if value.eq_ignore_ascii_case("hive") => {
            parse_hive_configuration(properties, injected_object_store_config, endpoint_binding)
        }
        _ => Err("Iceberg catalog requires iceberg.catalog.type=rest or hive; see docs/guides/zh/user-guide/configuration/catalogs.md".into()),
    }
}

fn parse_add_files_enabled(properties: &HashMap<String, String>) -> Result<bool, String> {
    properties
        .get(ADD_FILES_ENABLED)
        .map_or(Ok(false), |value| {
            value.parse::<bool>().map_err(|_| {
                format!("Iceberg catalog property {ADD_FILES_ENABLED} requires true or false")
            })
        })
}

fn parse_rest_configuration(
    properties: HashMap<String, String>,
    injected_object_store_config: Option<&ObjectStoreConfig>,
    endpoint_binding: Option<&ObjectStoreEndpointConfig>,
) -> Result<IcebergCatalogConfiguration, String> {
    normalize_rest_configuration(
        properties,
        injected_object_store_config,
        endpoint_binding,
        RestUriSource::ExistingProperties,
    )
}

enum RestUriSource {
    ExistingProperties,
    RoleLocal(Option<String>),
}

fn normalize_rest_configuration(
    mut properties: HashMap<String, String>,
    injected_object_store_config: Option<&ObjectStoreConfig>,
    endpoint_binding: Option<&ObjectStoreEndpointConfig>,
    uri_source: RestUriSource,
) -> Result<IcebergCatalogConfiguration, String> {
    rest_view_boolean(&properties, REST_VIEW_ENDPOINTS_ENABLED_PROPERTY, true)?;
    rest_view_boolean(&properties, REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY, false)?;
    let write = IcebergCatalogWriteConfig::parse(&properties)?;
    let (read, _) = IcebergCatalogReadConfig::parse(&properties)?;
    let manifest_reads = IcebergCatalogManifestReadConfig::parse(&properties)?;
    let add_files_enabled = parse_add_files_enabled(&properties)?;
    let maintenance = IcebergCatalogMaintenanceConfig::parse(&properties)?;
    // Every REST configuration passes here, so a definition that would let a
    // property override the role's authentication never yields a
    // configuration a generation could be built from.
    rest_persistent_definition(
        properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )?;
    let uri = match uri_source {
        RestUriSource::ExistingProperties => Some(
            properties
                .get("uri")
                .or_else(|| properties.get("iceberg.catalog.uri"))
                .cloned()
                .ok_or_else(|| {
                    "REST iceberg catalog requires `uri` property pointing at the REST endpoint"
                        .to_string()
                })?,
        ),
        RestUriSource::RoleLocal(uri) => uri,
    };
    let warehouse_uri = properties
        .get("warehouse")
        .or_else(|| properties.get("iceberg.catalog.warehouse"))
        .cloned()
        .unwrap_or_default();
    let object_store_config = if endpoint_binding.is_some() {
        None
    } else {
        resolve_object_store_config(&properties, injected_object_store_config)?
    };
    properties.insert("type".to_string(), "iceberg".to_string());
    properties.insert("iceberg.catalog.type".to_string(), "rest".to_string());
    if let Some(uri) = &uri {
        properties.insert("uri".to_string(), uri.clone());
    }
    if !warehouse_uri.is_empty() {
        properties.insert(
            "iceberg.catalog.warehouse".to_string(),
            warehouse_uri.clone(),
        );
    }
    Ok(IcebergCatalogConfiguration {
        read,
        write,
        manifest_reads,
        add_files_enabled,
        register_table_enabled: false,
        maintenance,
        session: IcebergCatalogSessionConfig::parse(&properties)?,
        kind: IcebergCatalogKind::Rest,
        warehouse_uri,
        rest_uri: uri,
        glue: None,
        table_defaults: crate::table_properties::TableDefaults::parse(|key| {
            properties.get(key).map(String::as_str)
        })
        .map_err(|key| format!("Invalid Iceberg table default: {key}"))?,
        hms_uris: None,
        properties: sorted_properties(&properties),
        object_store_config,
        deployment_sensitivity: Default::default(),
    })
}

fn parse_hive_configuration(
    mut properties: HashMap<String, String>,
    injected_object_store_config: Option<&ObjectStoreConfig>,
    endpoint_binding: Option<&ObjectStoreEndpointConfig>,
) -> Result<IcebergCatalogConfiguration, String> {
    let write = IcebergCatalogWriteConfig::parse(&properties)?;
    let (read, _) = IcebergCatalogReadConfig::parse(&properties)?;
    let manifest_reads = IcebergCatalogManifestReadConfig::parse(&properties)?;
    let add_files_enabled = parse_add_files_enabled(&properties)?;
    let maintenance = IcebergCatalogMaintenanceConfig::parse(&properties)?;
    for key in properties.keys() {
        let normalized = key.to_ascii_lowercase();
        if normalized.contains("kerberos")
            || normalized.contains("sasl")
            || normalized.contains("keytab")
            || normalized.contains("principal")
        {
            return Err(format!(
                "hive iceberg catalog v1 supports plaintext thrift only; unsupported auth property `{key}`"
            ));
        }
    }
    let raw_uris = properties
        .get("hive.metastore.uris")
        .or_else(|| properties.get("iceberg.catalog.hive.metastore.uris"))
        .cloned()
        .ok_or_else(|| {
            "hive iceberg catalog requires `hive.metastore.uris` (e.g. thrift://host:9083)"
                .to_string()
        })?;
    let first_uri = raw_uris
        .split(',')
        .map(str::trim)
        .find(|value| !value.is_empty())
        .ok_or_else(|| "hive.metastore.uris is empty".to_string())?
        .to_string();
    let hms_uris = first_uri
        .strip_prefix("thrift://")
        .unwrap_or(&first_uri)
        .to_string();
    let warehouse_uri = properties
        .get("iceberg.catalog.warehouse")
        .or_else(|| properties.get("warehouse"))
        .or_else(|| properties.get("hive.metastore.warehouse.dir"))
        .cloned()
        .unwrap_or_default();
    let object_store_config = if endpoint_binding.is_some() {
        None
    } else {
        resolve_object_store_config(&properties, injected_object_store_config)?
    };
    properties.insert("type".to_string(), "iceberg".to_string());
    properties.insert("iceberg.catalog.type".to_string(), "hive".to_string());
    properties.insert("hive.metastore.uris".to_string(), first_uri);
    if !warehouse_uri.is_empty() {
        properties.insert(
            "iceberg.catalog.warehouse".to_string(),
            warehouse_uri.clone(),
        );
    }
    Ok(IcebergCatalogConfiguration {
        read,
        write,
        manifest_reads,
        add_files_enabled,
        register_table_enabled: false,
        maintenance,
        session: IcebergCatalogSessionConfig::parse(&properties)?,
        kind: IcebergCatalogKind::Hive,
        warehouse_uri,
        rest_uri: None,
        glue: None,
        table_defaults: crate::table_properties::TableDefaults::parse(|key| {
            properties.get(key).map(String::as_str)
        })
        .map_err(|key| format!("Invalid Iceberg table default: {key}"))?,
        hms_uris: Some(hms_uris),
        properties: sorted_properties(&properties),
        object_store_config,
        deployment_sensitivity: Default::default(),
    })
}

fn normalized_properties(properties: &[(String, String)]) -> HashMap<String, String> {
    let raw = properties.iter().cloned().collect::<BTreeMap<_, _>>();
    normalize_aws_s3_catalog_properties(&raw)
        .into_iter()
        .collect()
}

fn object_store_config(
    properties: &HashMap<String, String>,
) -> Result<Option<ObjectStoreConfig>, String> {
    let properties = properties
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    object_store_config_from_aws_s3_catalog_properties(&properties)
}

/// Reconcile the credentials a catalog statement supplies with the
/// server-composed binding.
///
/// The binding is authoritative for every value it states, so a statement may
/// not contradict it. Silence is not contradiction: catalog statements state
/// only what they need, and the composition root cannot express every optional
/// knob, so a value only one side states is kept rather than dropped.
fn merge_object_store_config(
    supplied: &ObjectStoreConfig,
    injected: &ObjectStoreConfig,
) -> Result<ObjectStoreConfig, String> {
    fn conflict() -> String {
        "Iceberg catalog object-store credentials do not match the server-composed binding"
            .to_string()
    }
    fn merge<T: Clone + PartialEq>(
        supplied: &Option<T>,
        injected: &Option<T>,
    ) -> Result<Option<T>, String> {
        match (supplied, injected) {
            (Some(supplied), Some(injected)) if supplied != injected => Err(conflict()),
            (_, Some(injected)) => Ok(Some(injected.clone())),
            (supplied, None) => Ok(supplied.clone()),
        }
    }

    if supplied.endpoint != injected.endpoint
        || supplied.access_key_id != injected.access_key_id
        || supplied.access_key_secret != injected.access_key_secret
    {
        return Err(conflict());
    }
    Ok(ObjectStoreConfig {
        endpoint: injected.endpoint.clone(),
        access_key_id: injected.access_key_id.clone(),
        access_key_secret: injected.access_key_secret.clone(),
        session_token: merge(&supplied.session_token, &injected.session_token)?,
        enable_path_style_access: merge(
            &supplied.enable_path_style_access,
            &injected.enable_path_style_access,
        )?,
        region: merge(&supplied.region, &injected.region)?,
        retry_max_times: merge(&supplied.retry_max_times, &injected.retry_max_times)?,
        retry_min_delay_ms: merge(&supplied.retry_min_delay_ms, &injected.retry_min_delay_ms)?,
        retry_max_delay_ms: merge(&supplied.retry_max_delay_ms, &injected.retry_max_delay_ms)?,
        timeout_ms: merge(&supplied.timeout_ms, &injected.timeout_ms)?,
        io_timeout_ms: merge(&supplied.io_timeout_ms, &injected.io_timeout_ms)?,
    })
}

fn resolve_object_store_config(
    properties: &HashMap<String, String>,
    injected: Option<&ObjectStoreConfig>,
) -> Result<Option<ObjectStoreConfig>, String> {
    let supplied = object_store_config(properties)?;
    match (supplied, injected) {
        (Some(supplied), Some(injected)) => {
            Ok(Some(merge_object_store_config(&supplied, injected)?))
        }
        // The legacy parser remains useful to connector unit tests and tools
        // that only construct a catalog configuration. Production factory
        // construction performs the stronger role-resource check after
        // parsing, where it can distinguish an omitted binding from this
        // standalone configuration path.
        (Some(supplied), None) => Ok(Some(supplied)),
        (None, Some(injected)) => Ok(Some(injected.clone())),
        (None, None) => Ok(None),
    }
}

/// Decode only the non-secret object-store endpoint settings carried by an
/// immutable catalog definition. Static credential material is deliberately
/// resolved by the role-local credential registry, never from these
/// properties.
pub fn object_store_endpoint_config_from_catalog_properties(
    properties: &[(String, String)],
) -> Result<Option<ObjectStoreEndpointConfig>, String> {
    let properties = normalized_properties(properties);
    let endpoint = ["aws.s3.endpoint", "aws.s3.endpoint_url"]
        .into_iter()
        .find_map(|key| properties.get(key).map(String::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let Some(endpoint) = endpoint else {
        return Ok(None);
    };

    let optional = |key: &str| {
        properties
            .get(key)
            .map(String::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    let parse_bool = |key: &str| -> Result<Option<bool>, String> {
        optional(key)
            .map(|value| match value.to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" => Ok(true),
                "false" | "0" | "no" => Ok(false),
                _ => Err(format!("invalid {key} boolean value")),
            })
            .transpose()
    };
    let parse_number = |key: &str| -> Result<Option<u64>, String> {
        optional(key)
            .map(|value| {
                value
                    .parse::<u64>()
                    .map_err(|_| format!("invalid {key} value"))
            })
            .transpose()
    };

    let retry_max_times = optional("aws.s3.max_retries")
        .or_else(|| optional("aws.s3.retry_max_times"))
        .map(|value| {
            value
                .parse::<usize>()
                .map_err(|_| "invalid aws.s3.max_retries value".to_string())
        })
        .transpose()?;
    let timeout_ms = optional("aws.s3.request_timeout_ms")
        .or_else(|| optional("aws.s3.timeout_ms"))
        .map(|value| {
            value
                .parse::<u64>()
                .map_err(|_| "invalid aws.s3.request_timeout_ms value".to_string())
        })
        .transpose()?;

    Ok(Some(ObjectStoreEndpointConfig {
        endpoint: endpoint.to_string(),
        protocol: novarocks_fs::ObjectStoreProtocol::S3,
        enable_path_style_access: parse_bool("aws.s3.enable_path_style_access")?,
        region: optional("aws.s3.region").map(str::to_string),
        retry_max_times,
        retry_min_delay_ms: parse_number("aws.s3.retry_min_delay_ms")?,
        retry_max_delay_ms: parse_number("aws.s3.retry_max_delay_ms")?,
        timeout_ms,
        io_timeout_ms: parse_number("aws.s3.io_timeout_ms")?,
    }))
}

fn sorted_properties(properties: &HashMap<String, String>) -> Vec<(String, String)> {
    let mut entries = properties
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<Vec<_>>();
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    entries
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod maintenance_configuration_tests {
    use super::*;

    #[test]
    fn catalog_maintenance_durations_default_and_preserve_configured_units() {
        let defaults = IcebergCatalogMaintenanceConfig::from_properties(&[]).unwrap();
        assert_eq!(defaults, IcebergCatalogMaintenanceConfig::default());
        let parsed = IcebergCatalogMaintenanceConfig::from_properties(&[
            (EXPIRE_SNAPSHOTS_MIN_RETENTION.into(), "168h".into()),
            (REMOVE_ORPHAN_FILES_MIN_RETENTION.into(), "5d".into()),
        ])
        .unwrap();
        assert_eq!(parsed.expire_snapshots_min_retention.to_string(), "168.00h");
        assert_eq!(
            parsed.remove_orphan_files_min_retention.rounded_millis(),
            Some(5 * 86_400_000)
        );
        assert!(
            IcebergCatalogMaintenanceConfig::from_properties(&[(
                REMOVE_ORPHAN_FILES_MIN_RETENTION.into(),
                "-1d".into()
            ),])
            .is_err()
        );
    }
}
