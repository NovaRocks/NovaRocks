// SPDX-License-Identifier: Apache-2.0

//! Properties of a single installed Hive catalog.
// Design: ADR-0484 (docs/adr/ADR-0484-bind-hive-discovery-to-the-installed-catalog.md)
use anyhow::{Result, ensure};
use novarocks_access_control_rules::{ConnectorPolicy, FileConfig};
use novarocks_config_declaration::{
    CatalogDeclarationSet, CatalogPropertyDeclaration, Component, DefaultPolicy, Policy,
    ValueSyntax,
};
use novarocks_connector_types::ConnectorMaintenanceDuration;
use novarocks_hive_metastore::Client;
use std::collections::BTreeMap;
use std::sync::Arc;

const OWNER: Component = Component {
    name: env!("CARGO_PKG_NAME"),
    issue: None,
};
const fn property(
    key: &'static str,
    default: DefaultPolicy,
    sensitive: bool,
    description: &'static str,
) -> CatalogPropertyDeclaration {
    CatalogPropertyDeclaration {
        key,
        catalog_kinds: &["hive"],
        policy: Policy::Supported(ValueSyntax::Text),
        default,
        sensitive,
        owner: OWNER,
        recovery: None,
        description,
    }
}

pub const ICEBERG_CATALOG: &str = "hive.iceberg-catalog-name";
pub const SESSION_ICEBERG_CATALOG: &str = "iceberg_catalog_name";
pub const REQUIRE_FILTER: &str = "hive.query-partition-filter-required";
pub const FILTER_SCHEMAS: &str = "hive.query-partition-filter-required-schemas";
pub const SESSION_REQUIRE_FILTER: &str = "query_partition_filter_required";
pub const SESSION_FILTER_SCHEMAS: &str = "query_partition_filter_required_schemas";
pub const IGNORE_ABSENT: &str = "hive.ignore-absent-partitions";
pub const SESSION_IGNORE_ABSENT: &str = "ignore_absent_partitions";
const RECURSIVE: &str = "hive.recursive-directories";
const GLACIER: &str = "hive.s3-glacier-filter";
const GLACIER_ALIAS: &str = "hive.s3.storage-class-filter";
const PROJECTION: &str = "hive.partition-projection-enabled";
const MIN_BATCH: &str = "hive.metastore.partition-batch-size.min";
const MAX_BATCH: &str = "hive.metastore.partition-batch-size.max";
const RATE: &str = "hive.max-splits-per-second";
pub const DYNAMIC_FILTERING_WAIT_TIMEOUT: &str = "hive.dynamic-filtering.wait-timeout";
pub const SESSION_DYNAMIC_FILTERING_WAIT_TIMEOUT: &str = "dynamic_filtering_wait_timeout";
const WAIT_ALIAS: &str = "hive.dynamic-filtering-probe-blocking-timeout";
const DEFAULT_WAIT: &str = "0m";
pub const SIZE: &str = "hive.max-split-size";
pub const PARQUET_SIZE: &str = "hive.parquet.max-split-size";
pub const WEIGHTED: &str = "hive.size-based-split-weights-enabled";
pub const MIN_WEIGHT: &str = "hive.minimum-assigned-split-weight";
pub const SESSION_SIZE: &str = "max_split_size";
pub const SESSION_PARQUET_SIZE: &str = "parquet_max_split_size";
pub const SESSION_WEIGHTED: &str = "size_based_split_weights_enabled";
pub const SESSION_MIN_WEIGHT: &str = "minimum_assigned_split_weight";
const OUTSTANDING: &str = "hive.max-outstanding-splits";
const BUFFER: &str = "hive.max-outstanding-splits-size";
const LOADERS: &str = "hive.split-loader-concurrency";
const ITERATORS: &str = "hive.max-split-iterator-threads";
const SCAN: &str = "hive.max-partitions-per-scan";
const EAGER: &str = "hive.max-partitions-for-eager-load";
const COMPACT: &str = "hive.domain-compaction-threshold";
const CANONICAL: &str = "hive.metastore.thrift.assume-canonical-partition-keys";
const ZONE: &str = "hive.parquet.time-zone";
pub const ROW_PROJECTION: &str = "hive.projection-pushdown-enabled";
pub const SESSION_ROW_PROJECTION: &str = "projection_pushdown_enabled";
pub const NAMES: &str = "hive.parquet.use-column-names";
pub const SESSION_NAMES: &str = "parquet_use_column_names";
pub const PRECISION: &str = "hive.timestamp-precision";
pub const SESSION_PRECISION: &str = "timestamp_precision";
pub const PRECISIONS: &[&str] = &["MILLISECONDS", "MICROSECONDS", "NANOSECONDS"];
mod file_cache;
pub mod parquet;
pub const STATISTICS: &str = "hive.table-statistics-enabled";
pub const SAMPLE: &str = "hive.partition-statistics-sample-size";
pub const IGNORE_CORRUPT: &str = "hive.ignore-corrupted-statistics";
pub const SPARK_FALLBACK: &str = "hive.metastore.thrift.use-spark-table-statistics-fallback";
pub const SESSION_STATISTICS: &str = "statistics_enabled";
pub const SESSION_SAMPLE: &str = "partition_statistics_sample_size";
pub const SESSION_IGNORE_CORRUPT: &str = "ignore_corrupted_statistics";

#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct StatisticsSettings {
    pub enabled: bool,
    pub sample: usize,
    pub ignore_corrupt: bool,
    pub spark: bool,
}
pub(crate) use file_cache::FileCacheSettings;
const FILE_TABLES: &str = "hive.file-status-cache-tables";
const FILE_EXCLUDED: &str = "hive.file-status-cache.excluded-tables";
const FILE_TTL: &str = "hive.file-status-cache-expire-time";
const FILE_BYTES: &str = "hive.file-status-cache.max-retained-size";
const QUERY_FILE_BYTES: &str = "hive.per-transaction-file-status-cache.max-retained-size";
const FILE_COUNT: &str = "hive.file-status-cache-size";
const QUERY_FILE_COUNT: &str = "hive.per-transaction-file-status-cache-maximum-size";
const STATS_TTL: &str = "hive.metastore-stats-cache-ttl";
const CACHE_REFRESH: &str = "hive.metastore-refresh-interval";
const REFRESH_MAX: &str = "hive.metastore-refresh-max-threads";
const MISSING_STATS: &str = "hive.metastore-cache.cache-missing-stats";
const CACHE_TTL: &str = "hive.metastore-cache-ttl";
const CACHE_LIMIT: &str = "hive.metastore-cache-maximum-size";
const QUERY_LIMIT: &str = "hive.per-transaction-metastore-cache-maximum-size";
const CACHE_PARTS: &str = "hive.metastore-cache.cache-partitions";
const MISSING: &str = "hive.metastore-cache.cache-missing";
const MISSING_PARTS: &str = "hive.metastore-cache.cache-missing-partitions";
const CONNECT: &str = "hive.metastore.thrift.client.connect-timeout";
const READ: &str = "hive.metastore.thrift.client.read-timeout";
const IMPERSONATION: &str = "hive.metastore.thrift.impersonation.enabled";
const SECURITY: &str = "hive.security";
const RULES: &str = "security.config-file";
const POINTER: &str = "security.json-pointer";
const REFRESH: &str = "security.refresh-period";
pub const FILE_SECURITY_KEYS: &[&str] = &[RULES, POINTER, REFRESH];
const TLS: &str = "hive.metastore.thrift.client.ssl.enabled";

use DefaultPolicy::{Required, Trino, Unavailable};
const TIMEOUT_ALIAS: &str = "hive.metastore-timeout";
const IMPERSONATION_ALIAS: &str = "hive.metastore.impersonation-enabled";
const fn alias(key: &'static str, setting: &'static str) -> CatalogPropertyDeclaration {
    CatalogPropertyDeclaration {
        policy: Policy::Mapped {
            syntax: ValueSyntax::Text,
            setting,
        },
        ..property(key, Unavailable, false, setting)
    }
}
/// These names belong to the NovaRocks role extension, never to Trino's catalog.
pub fn extension(key: &str) -> bool {
    matches!(
        key,
        "s3.credential-source"
            | "s3.role-name"
            | "s3.storage-protocol"
            | "s3.metadata.scope-prefixes-file"
            | "s3.data.scope-prefixes-file"
    )
}
pub fn targets(key: &str) -> Option<&'static [&'static str]> {
    match key {
        "fs.native-s3.enabled" => Some(&["fs.s3.enabled"]),
        FILE_COUNT => Some(&[FILE_BYTES]),
        QUERY_FILE_COUNT => Some(&[QUERY_FILE_BYTES]),
        GLACIER_ALIAS => Some(&[GLACIER]),
        WAIT_ALIAS => Some(&[DYNAMIC_FILTERING_WAIT_TIMEOUT]),
        TIMEOUT_ALIAS => Some(&[CONNECT, READ]),
        IMPERSONATION_ALIAS => Some(&[IMPERSONATION]),
        _ => None,
    }
}
/// Interpret the original setter only after role-local references have been
/// resolved. Both legacy HiveConfig counters budget one KiB per entry.
pub fn canonical_value(spelling: &str, value: String) -> Result<String> {
    if !matches!(spelling, FILE_COUNT | QUERY_FILE_COUNT) {
        return Ok(value);
    }
    let count = value
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 0 && n.checked_mul(1024).is_some())
        .ok_or_else(|| anyhow::anyhow!("Invalid Hive cache size for {spelling}"))?;
    Ok(format!("{count}kB"))
}

pub const DECLARATIONS: CatalogDeclarationSet = CatalogDeclarationSet {
    connector: crate::CONNECTOR_NAME,
    owner: OWNER,
    properties: &[
        property(STATISTICS, Trino("true"), false, "Expose table statistics"),
        property(
            SAMPLE,
            Trino("100"),
            false,
            "Maximum partition statistics sample size",
        ),
        property(
            IGNORE_CORRUPT,
            Trino("false"),
            false,
            "Ignore corrupted statistics",
        ),
        property(
            SPARK_FALLBACK,
            Trino("true"),
            false,
            "Use Spark statistics when Hive statistics are unavailable",
        ),
        property(
            parquet::IGNORE,
            Trino("false"),
            false,
            "Ignore Parquet statistics when pruning files",
        ),
        property(
            parquet::INDEX,
            Trino("true"),
            false,
            "Use Parquet page indexes to skip rows",
        ),
        property(
            parquet::BLOOM,
            Trino("true"),
            false,
            "Use Parquet Bloom filters to skip row groups",
        ),
        property(
            parquet::BLOCK,
            Trino("16MB"),
            false,
            "Target maximum size of a decoded Parquet batch",
        ),
        property(
            parquet::ROWS,
            Trino("8192"),
            false,
            "Maximum number of rows in a Parquet batch",
        ),
        property(
            parquet::SMALL,
            Trino("3MB"),
            false,
            "Read small Parquet files in a single request",
        ),
        property(
            parquet::GAP,
            Trino("1MB"),
            false,
            "Maximum gap between merged Parquet reads",
        ),
        property(
            parquet::BUFFER,
            Trino("8MB"),
            false,
            "Maximum size of a merged Parquet read",
        ),
        property(
            parquet::FOOTER,
            Trino("48kB"),
            false,
            "Bytes to fetch on the initial Parquet footer read",
        ),
        property(
            parquet::MAX_FOOTER,
            Trino("15MB"),
            false,
            "Maximum Parquet footer size including its trailer",
        ),
        property(
            parquet::MAX_PAGE,
            Trino("500MB"),
            false,
            "Maximum uncompressed Parquet page size",
        ),
        property(
            FILE_TABLES,
            Trino(""),
            false,
            "Tables whose directory listings are shared by this catalog",
        ),
        property(
            FILE_EXCLUDED,
            Trino(""),
            false,
            "Table patterns excluded from shared directory listings",
        ),
        property(
            FILE_TTL,
            Trino("1m"),
            false,
            "Lifetime of complete shared directory listings",
        ),
        property(
            FILE_BYTES,
            Trino("1GB"),
            false,
            "Retained size of shared directory listings",
        ),
        property(
            QUERY_FILE_BYTES,
            Trino("100MB"),
            false,
            "Retained size of directory listings per request",
        ),
        alias(
            FILE_COUNT,
            "Alias of hive.file-status-cache.max-retained-size in kilobytes",
        ),
        alias(
            QUERY_FILE_COUNT,
            "Alias of hive.per-transaction-file-status-cache.max-retained-size in kilobytes",
        ),
        property(
            STATS_TTL,
            DefaultPolicy::DerivedByOwner("max(hive.metastore-cache-ttl, 5m)"),
            false,
            "Lifetime of shared column statistics",
        ),
        property(
            CACHE_REFRESH,
            Unavailable,
            false,
            "Interval before a shared read triggers a background refresh",
        ),
        property(
            REFRESH_MAX,
            Trino("10"),
            false,
            "Concurrent background metastore refreshes per catalog",
        ),
        property(
            MISSING_STATS,
            DefaultPolicy::DerivedByOwner(MISSING),
            false,
            "Cache missing column statistics",
        ),
        property(
            CACHE_TTL,
            Trino("0s"),
            false,
            "Lifetime of shared metastore metadata",
        ),
        property(
            CACHE_LIMIT,
            Trino("20000"),
            false,
            "Maximum entries in each shared metastore cache",
        ),
        property(
            QUERY_LIMIT,
            Trino("1000"),
            false,
            "Maximum entries per metastore cache within a request",
        ),
        property(
            CACHE_PARTS,
            Trino("true"),
            false,
            "Share partition metadata and statistics across requests",
        ),
        property(
            MISSING,
            Trino("true"),
            false,
            "Cache missing databases and tables",
        ),
        property(
            MISSING_PARTS,
            DefaultPolicy::DerivedByOwner(MISSING),
            false,
            "Cache missing partitions",
        ),
        property(
            MIN_BATCH,
            Trino("10"),
            false,
            "Initial number of partition names per batch",
        ),
        property(
            MAX_BATCH,
            Trino("100"),
            false,
            "Upper bound for subsequent partition batch sizes",
        ),
        property(
            RATE,
            Unavailable,
            false,
            "Maximum Hive split delivery rate per scan",
        ),
        property(
            DYNAMIC_FILTERING_WAIT_TIMEOUT,
            Trino(DEFAULT_WAIT),
            false,
            "Duration to wait for completion of dynamic filters during split generation",
        ),
        alias(WAIT_ALIAS, "Alias of hive.dynamic-filtering.wait-timeout"),
        property(
            SIZE,
            Trino("64MB"),
            false,
            "General split size used to normalize Hive split weights",
        ),
        property(
            PARQUET_SIZE,
            Trino("120MB"),
            false,
            "Maximum size of a splittable Hive Parquet range",
        ),
        property(
            WEIGHTED,
            Trino("true"),
            false,
            "Estimate Hive split weights from range lengths",
        ),
        property(
            MIN_WEIGHT,
            Trino("0.05"),
            false,
            "Minimum weight for a size-based Hive split",
        ),
        property(
            OUTSTANDING,
            Trino("3000"),
            false,
            "Number of queued Hive split descriptors per scan",
        ),
        property(
            BUFFER,
            Trino("256MB"),
            false,
            "Maximum retained size of queued Hive split descriptors per scan",
        ),
        property(
            LOADERS,
            Trino("64"),
            false,
            "Concurrent split loaders per Hive scan",
        ),
        property(
            ITERATORS,
            Trino("1000"),
            false,
            "Concurrent split loading operations per Hive catalog",
        ),
        property(
            IGNORE_ABSENT,
            Trino("false"),
            false,
            "Ignore missing partition directories",
        ),
        property(
            RECURSIVE,
            Trino("false"),
            false,
            "Read nested directories under Hive table and partition locations",
        ),
        property(
            GLACIER,
            Trino("READ_ALL"),
            false,
            "Filter S3 Glacier and Deep Archive objects during file listing",
        ),
        alias(GLACIER_ALIAS, "Alias of hive.s3-glacier-filter"),
        property(
            REQUIRE_FILTER,
            Trino("false"),
            false,
            "Require a partition column filter",
        ),
        property(
            FILTER_SCHEMAS,
            Trino(""),
            false,
            "Schemas requiring a partition filter when enabled",
        ),
        property(
            SCAN,
            Trino("1000000"),
            false,
            "Maximum partitions loaded per scan",
        ),
        property(
            EAGER,
            Trino("100000"),
            false,
            "Maximum partitions retained during planning",
        ),
        property(
            COMPACT,
            Trino("1000"),
            false,
            "Range count above which to simplify a column domain",
        ),
        property(
            PROJECTION,
            Trino("true"),
            false,
            "Enable AWS Athena partition projection",
        ),
        property(
            CANONICAL,
            Trino("false"),
            false,
            "Assume canonical partition key spelling for metastore filtering",
        ),
        property(
            ICEBERG_CATALOG,
            Unavailable,
            false,
            "Catalog for Iceberg tables",
        ),
        property(
            "fs.s3.enabled",
            Trino("false"),
            false,
            "Enable the S3 filesystem",
        ),
        alias("fs.native-s3.enabled", "Alias of fs.s3.enabled"),
        property("s3.endpoint", Unavailable, false, "S3 service endpoint"),
        property("s3.region", Unavailable, false, "S3 region"),
        property(
            "s3.auth-type",
            Trino("DEFAULT"),
            false,
            "Authentication mode for S3",
        ),
        property(
            "s3.cross-region-access",
            Trino("false"),
            false,
            "Resolve bucket region for S3 requests",
        ),
        property(
            "s3.path-style-access",
            Trino("false"),
            false,
            "Use path-style S3 requests",
        ),
        property(
            "s3.aws-access-key",
            Unavailable,
            true,
            "Role-local S3 access key",
        ),
        property(
            "s3.aws-secret-key",
            Unavailable,
            true,
            "Role-local S3 secret key",
        ),
        property("s3.iam-role", Unavailable, false, "IAM role ARN"),
        property(
            "s3.external-id",
            Unavailable,
            true,
            "Role-local external ID for AssumeRole",
        ),
        property(
            "s3.role-session-name",
            Trino("trino-filesystem"),
            false,
            "AssumeRole session name",
        ),
        property(
            "s3.sts.endpoint",
            Unavailable,
            false,
            "AssumeRole STS endpoint",
        ),
        property("s3.sts.region", Unavailable, false, "AssumeRole STS region"),
        property(
            "s3.storage-protocol",
            DefaultPolicy::Fixed("s3"),
            false,
            "S3 or native OSS protocol",
        ),
        property(
            "s3.credential-source",
            Unavailable,
            false,
            "Use Aliyun ECS role credentials",
        ),
        property("s3.role-name", Unavailable, false, "ECS RAM role name"),
        property(
            "s3.metadata.scope-prefixes-file",
            Unavailable,
            false,
            "ECS scope for Hive directory listing",
        ),
        property(
            "s3.data.scope-prefixes-file",
            Unavailable,
            false,
            "ECS scope for Hive file reads",
        ),
        property(
            "hive.metastore",
            Trino("THRIFT"),
            false,
            "Only the Thrift metastore is supported",
        ),
        alias(
            TIMEOUT_ALIAS,
            "Sets both HMS connection and socket read timeouts",
        ),
        alias(
            IMPERSONATION_ALIAS,
            "Alias of hive.metastore.thrift.impersonation.enabled",
        ),
        property(
            "hive.metastore.uri",
            Required,
            false,
            "Ordered Thrift endpoints",
        ),
        property(
            "hive.metastore.thrift.catalog-name",
            Unavailable,
            false,
            "Named HMS catalog",
        ),
        property(
            "hive.metastore.authentication.type",
            Trino("NONE"),
            false,
            "Only NONE authentication",
        ),
        property(
            "hive.metastore.username",
            Unavailable,
            true,
            "Fixed coordinator HMS user for set_ugi",
        ),
        property(
            IMPERSONATION,
            Trino("false"),
            false,
            "User impersonation must be disabled",
        ),
        property(CONNECT, Trino("10s"), false, "HMS connection timeout"),
        property(READ, Trino("10s"), false, "HMS socket read timeout"),
        property(
            "hive.metastore.thrift.client.max-retries",
            Trino("9"),
            false,
            "HMS method retries",
        ),
        property(
            "hive.metastore.thrift.client.min-backoff-delay",
            Trino("1s"),
            false,
            "Initial HMS retry delay",
        ),
        property(
            "hive.metastore.thrift.client.max-backoff-delay",
            Trino("2s"),
            false,
            "Maximum HMS retry delay",
        ),
        property(
            "hive.metastore.thrift.client.backoff-scale-factor",
            Trino("2"),
            false,
            "HMS retry delay multiplier",
        ),
        property(
            "hive.metastore.thrift.client.max-retry-time",
            Trino("30s"),
            false,
            "HMS retry time",
        ),
        property(TLS, Trino("false"), false, "Verify the HMS server over TLS"),
        property(
            "hive.metastore.thrift.client.ssl.trust-certificate",
            Unavailable,
            true,
            "Coordinator PEM trust bundle",
        ),
        property(
            "hive.metastore.thrift.client.ssl.key",
            Unavailable,
            true,
            "Coordinator PEM client key and certificate chain",
        ),
        property(
            "hive.metastore.thrift.client.ssl.key-password",
            Unavailable,
            true,
            "Encrypted PEM key password",
        ),
        property(
            SECURITY,
            Trino("allow-all"),
            false,
            "Hive catalog policy, allow-all, read-only, file or system",
        ),
        property(
            RULES,
            Unavailable,
            true,
            "Coordinator rule file or URL required in file mode",
        ),
        property(
            POINTER,
            Trino(""),
            true,
            "JSON pointer to the Hive catalog rules",
        ),
        property(
            REFRESH,
            Unavailable,
            true,
            "Refresh interval for the Hive catalog rules",
        ),
        property(
            ZONE,
            DefaultPolicy::DerivedByOwner("Local time zone of each node"),
            false,
            "Time zone for legacy INT96 and UTC-adjusted Parquet timestamps",
        ),
        property(
            ROW_PROJECTION,
            Trino("true"),
            false,
            "Read only required fields from a row type",
        ),
        property(
            NAMES,
            Trino("true"),
            false,
            "Match Parquet columns by name. When disabled, top-level columns use file order",
        ),
        property(
            PRECISION,
            Trino("MILLISECONDS"),
            false,
            "Timestamp precision for data columns",
        ),
    ],
};

pub fn precision(value: &str) -> Option<&'static str> {
    PRECISIONS
        .iter()
        .copied()
        .find(|unit| unit.eq_ignore_ascii_case(value))
}

#[derive(Clone, Copy)]
pub(crate) struct PartitionSettings {
    pub(crate) projection: bool,
    pub(crate) scan: usize,
    pub(crate) eager: usize,
    pub(crate) compact: usize,
    pub(crate) canonical: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GlacierFilter {
    All,
    NonGlacier,
    NonGlacierAndRestored,
}

#[derive(Clone, Copy)]
pub(crate) struct FileSettings {
    pub(crate) recursive: bool,
    pub(crate) ignore_absent: bool,
    pub(crate) glacier: GlacierFilter,
}

#[derive(Clone, Copy)]
pub(crate) struct SplitSettings {
    pub(crate) general: u64,
    pub(crate) parquet: u64,
    pub(crate) weighted: bool,
    pub(crate) minimum: f64,
}

pub fn split_size(text: &str) -> Option<u64> {
    novarocks_config_value::parse_data_size(text)
        .ok()
        .filter(|value| *value > 0)
}
pub fn valid_weight(weight: f64) -> bool {
    weight > 0.0 && weight <= 1.0
}

pub fn parse_dynamic_filtering_wait_timeout(text: &str) -> Option<ConnectorMaintenanceDuration> {
    ConnectorMaintenanceDuration::parse(text)
        .filter(|wait| wait.rounded_millis().is_some_and(|millis| millis >= 0))
}

#[derive(Clone, Copy)]
pub(crate) struct LoaderSettings {
    pub(crate) wait: ConnectorMaintenanceDuration,
    pub(crate) rate: Option<usize>,
    pub(crate) splits: SplitSettings,
    pub(crate) outstanding: usize,
    pub(crate) buffer_bytes: u64,
    pub(crate) first_batch: usize,
    pub(crate) max_batch: usize,
    pub(crate) concurrency: usize,
    pub(crate) catalog_concurrency: usize,
}

#[derive(Clone)]
pub struct Config {
    pub(crate) statistics: StatisticsSettings,
    pub(crate) parquet: parquet::Settings,
    pub(crate) cache: crate::cache::Settings,
    pub(crate) file_cache: FileCacheSettings,
    pub(crate) zone: crate::read::temporal::Zone,
    pub(crate) row_projection: bool,
    pub(crate) by_name: bool,
    pub(crate) loaders: LoaderSettings,
    pub(crate) files: FileSettings,
    pub(crate) partitions: PartitionSettings,
    require_filter: bool,
    filter_schemas: Vec<String>,
    pub(crate) iceberg_catalog: Option<String>,
    pub policy: Option<ConnectorPolicy>,
    pub(crate) precision: &'static str,
    pub(crate) client: Option<Arc<Client>>,
}
impl Config {
    pub fn session_defaults(&self) -> novarocks_connector_api::connector::ConnectorSessionDefaults {
        use novarocks_connector_api::connector::ConnectorSessionDefaultValue::{
            Boolean, DataSize, DoubleBits, Duration, Integer, RedirectCatalog, SchemaNames,
        };
        use novarocks_connector_api::connector::{
            ConnectorSessionDefault::Public, ConnectorSessionDefaultValue::Enum,
        };
        BTreeMap::from([
            (SESSION_STATISTICS, Public(Boolean(self.statistics.enabled))),
            (
                SESSION_SAMPLE,
                Public(Integer(self.statistics.sample as i32)),
            ),
            (
                SESSION_IGNORE_CORRUPT,
                Public(Boolean(self.statistics.ignore_corrupt)),
            ),
            (
                parquet::SESSION_IGNORE,
                Public(Boolean(self.parquet.ignore_statistics)),
            ),
            (
                parquet::SESSION_INDEX,
                Public(Boolean(self.parquet.io.enable_parquet_reader_page_index)),
            ),
            (
                parquet::SESSION_BLOOM,
                Public(Boolean(self.parquet.leaf.use_bloom_filter)),
            ),
            (
                parquet::SESSION_BLOCK,
                Public(DataSize(self.parquet.sizing.max_read_bytes)),
            ),
            (
                parquet::SESSION_ROWS,
                Public(Integer(self.parquet.sizing.max_read_rows.get() as i32)),
            ),
            (
                parquet::SESSION_SMALL,
                Public(DataSize(self.parquet.leaf.small_file_threshold)),
            ),
            (
                SESSION_DYNAMIC_FILTERING_WAIT_TIMEOUT,
                Public(Duration(self.loaders.wait)),
            ),
            (SESSION_SIZE, Public(DataSize(self.loaders.splits.general))),
            (
                SESSION_PARQUET_SIZE,
                Public(DataSize(self.loaders.splits.parquet)),
            ),
            (
                SESSION_WEIGHTED,
                Public(Boolean(self.loaders.splits.weighted)),
            ),
            (
                SESSION_MIN_WEIGHT,
                Public(DoubleBits(self.loaders.splits.minimum.to_bits())),
            ),
            (SESSION_ROW_PROJECTION, Public(Boolean(self.row_projection))),
            (SESSION_NAMES, Public(Boolean(self.by_name))),
            (SESSION_PRECISION, Public(Enum(self.precision))),
            (
                SESSION_IGNORE_ABSENT,
                Public(Boolean(self.files.ignore_absent)),
            ),
            (SESSION_REQUIRE_FILTER, Public(Boolean(self.require_filter))),
            (
                SESSION_FILTER_SCHEMAS,
                Public(SchemaNames(self.filter_schemas.clone())),
            ),
            (
                SESSION_ICEBERG_CATALOG,
                Public(RedirectCatalog(self.iceberg_catalog.clone())),
            ),
        ])
    }

    pub fn parse(values: &BTreeMap<String, String>, coordinator: bool) -> Result<Self> {
        let get = |key: &str| values.get(key).map(String::as_str);
        ensure!(
            get("hive.metastore")
                .unwrap_or("THRIFT")
                .eq_ignore_ascii_case("THRIFT"),
            "Only the Thrift hive.metastore is supported"
        );
        let mode = get(SECURITY)
            .unwrap_or("allow-all")
            .to_ascii_lowercase()
            .replace('_', "-");
        if mode != "file" {
            for key in FILE_SECURITY_KEYS {
                ensure!(get(key).is_none(), "{key} requires hive.security=file");
            }
        }
        let policy = match mode.as_str() {
            // In system mode only the system policies restrict the request.
            // Our control binding always carries a connector policy, so use
            // its identity operation after the mandatory system checks.
            "allow-all" | "system" => coordinator.then_some(ConnectorPolicy::AllowAll),
            "read-only" => coordinator.then_some(ConnectorPolicy::ReadOnly),
            "file" => {
                let rules = get(RULES).ok_or_else(|| {
                    anyhow::anyhow!("hive.security=file requires security.config-file")
                })?;
                coordinator
                    .then(|| {
                        FileConfig::new(rules, get(POINTER), get(REFRESH))
                            .map(ConnectorPolicy::File)
                            .map_err(|error| anyhow::anyhow!("{}", error.reason))
                    })
                    .transpose()?
            }
            _ => anyhow::bail!("Unsupported hive.security mode"),
        };
        let precision = precision(get(PRECISION).unwrap_or("MILLISECONDS"))
            .ok_or_else(|| anyhow::anyhow!("Invalid hive.timestamp-precision"))?;
        ensure!(
            matches!(
                novarocks_config_value::parse_boolean(get(IMPERSONATION).unwrap_or("false")),
                Ok(false)
            ),
            "{IMPERSONATION} must be false"
        );
        let client = if coordinator {
            Some(Arc::new(Client::from_properties(get)?))
        } else {
            Client::validate_public_properties(get)?;
            None
        };
        let positive = |key, default| -> Result<usize> {
            let n = get(key)
                .unwrap_or(default)
                .parse::<i32>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| anyhow::anyhow!("{key} requires a positive integer"))?;
            Ok(n as usize)
        };
        let flag = |key, default| {
            novarocks_config_value::parse_boolean(get(key).unwrap_or(default))
                .map_err(|_| anyhow::anyhow!("{key} requires true or false"))
        };
        let capacity = |key, default| -> Result<usize> {
            get(key)
                .unwrap_or(default)
                .parse::<i64>()
                .ok()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|n| *n > 0)
                .ok_or_else(|| anyhow::anyhow!("{key} requires a positive integer"))
        };
        let duration = |key, default| -> Result<std::time::Duration> {
            let value = novarocks_config_value::parse_duration(get(key).unwrap_or(default))
                .map_err(|_| anyhow::anyhow!("{key} requires a duration"))?;
            ensure!(
                value.millis() >= 0.0,
                "{key} requires a non-negative duration"
            );
            if key == CACHE_REFRESH {
                ensure!(value.millis() >= 1.0, "{key} requires at least 1ms");
            }
            Ok(std::time::Duration::from_millis(
                value
                    .round_millis()
                    .map_err(|_| anyhow::anyhow!("{key} exceeds the duration range"))?,
            ))
        };
        let size = |key, default| {
            split_size(get(key).unwrap_or(default))
                .ok_or_else(|| anyhow::anyhow!("{key} requires a positive data size"))
        };
        let ttl = duration(CACHE_TTL, "0s")?;
        Ok(Self {
            statistics: StatisticsSettings {
                enabled: flag(STATISTICS, "true")?,
                sample: positive(SAMPLE, "100")?,
                ignore_corrupt: flag(IGNORE_CORRUPT, "false")?,
                spark: flag(SPARK_FALLBACK, "true")?,
            },
            parquet: parquet::Settings::parse(values)?,
            file_cache: FileCacheSettings::parse(values, duration(FILE_TTL, "1m")?)?,
            cache: crate::cache::Settings {
                ttl,
                stats_ttl: get(STATS_TTL)
                    .map(|v| duration(STATS_TTL, v))
                    .transpose()?
                    .unwrap_or_else(|| ttl.max(std::time::Duration::from_secs(300))),
                refresh: get(CACHE_REFRESH)
                    .map(|v| duration(CACHE_REFRESH, v))
                    .transpose()?,
                refresh_max: positive(REFRESH_MAX, "10")?,
                missing_stats: flag(MISSING_STATS, get(MISSING).unwrap_or("true"))?,
                capacity: capacity(CACHE_LIMIT, "20000")?,
                query_capacity: capacity(QUERY_LIMIT, "1000")?,
                partitions: flag(CACHE_PARTS, "true")?,
                missing: flag(MISSING, "true")?,
                missing_partitions: flag(MISSING_PARTS, get(MISSING).unwrap_or("true"))?,
            },
            loaders: LoaderSettings {
                wait: parse_dynamic_filtering_wait_timeout(
                    get(DYNAMIC_FILTERING_WAIT_TIMEOUT).unwrap_or(DEFAULT_WAIT),
                )
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "{DYNAMIC_FILTERING_WAIT_TIMEOUT} requires a nonnegative duration"
                    )
                })?,
                rate: get(RATE).map(|value| positive(RATE, value)).transpose()?,
                splits: SplitSettings {
                    general: size(SIZE, "64MB")?,
                    parquet: size(PARQUET_SIZE, "120MB")?,
                    weighted: flag(WEIGHTED, "true")?,
                    minimum: get(MIN_WEIGHT)
                        .unwrap_or("0.05")
                        .parse::<f64>()
                        .ok()
                        .filter(|w| valid_weight(*w))
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "{MIN_WEIGHT} must be greater than zero and at most one"
                            )
                        })?,
                },
                outstanding: positive(OUTSTANDING, "3000")?,
                buffer_bytes: novarocks_config_value::parse_data_size(
                    get(BUFFER).unwrap_or("256MB"),
                )
                .ok()
                .filter(|n| *n >= 1024 * 1024)
                .ok_or_else(|| anyhow::anyhow!("{BUFFER} requires at least 1MB"))?,
                first_batch: positive(MIN_BATCH, "10")?,
                max_batch: positive(MAX_BATCH, "100")?,
                concurrency: positive(LOADERS, "64")?,
                catalog_concurrency: positive(ITERATORS, "1000")?,
            },
            zone: crate::read::temporal::Zone::parse(get(ZONE))?,
            row_projection: flag(ROW_PROJECTION, "true")?,
            by_name: flag(NAMES, "true")?,
            files: FileSettings {
                recursive: flag(RECURSIVE, "false")?,
                ignore_absent: flag(IGNORE_ABSENT, "false")?,
                glacier: match get(GLACIER)
                    .unwrap_or("READ_ALL")
                    .to_ascii_uppercase()
                    .replace('-', "_")
                    .as_str()
                {
                    "READ_ALL" => GlacierFilter::All,
                    "READ_NON_GLACIER" => GlacierFilter::NonGlacier,
                    "READ_NON_GLACIER_AND_RESTORED" => GlacierFilter::NonGlacierAndRestored,
                    _ => anyhow::bail!(
                        "{GLACIER} requires READ_ALL, READ_NON_GLACIER or READ_NON_GLACIER_AND_RESTORED"
                    ),
                },
            },
            partitions: PartitionSettings {
                scan: positive(SCAN, "1000000")?,
                eager: positive(EAGER, "100000")?,
                compact: positive(COMPACT, "1000")?,
                projection: flag(PROJECTION, "true")?,
                canonical: flag(CANONICAL, "false")?,
            },
            require_filter: flag(REQUIRE_FILTER, "false")?,
            filter_schemas: get(FILTER_SCHEMAS)
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_lowercase)
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect(),
            iceberg_catalog: get(ICEBERG_CATALOG).map(str::to_owned),
            policy,
            precision,
            client,
        })
    }
}

#[cfg(test)]
mod tests;
