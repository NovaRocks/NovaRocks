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

//! Iceberg property declarations for deployment preparation and definition hashing.

use std::fmt;

use novarocks_config_declaration::{
    CatalogDeclarationSet, CatalogPropertyDeclaration, Component, DefaultPolicy, Policy, Recovery,
    Roles, ValueSyntax,
};
use novarocks_config_value::{parse_boolean, parse_duration, parse_enum};

use super::{
    ADD_FILES_ENABLED, COMPRESSION_CODEC, DYNAMIC_FILTERING_WAIT_TIMEOUT,
    EXPIRE_SNAPSHOTS_MIN_RETENTION, EXTENDED_STATISTICS_COLLECT_ON_WRITE,
    INCREMENTAL_REFRESH_ENABLED, IcebergCatalogKind, IcebergRestSession, MAX_PARTITIONS_PER_WRITER,
    PARQUET_MAX_READ_BLOCK_ROW_COUNT, PARQUET_MAX_READ_BLOCK_SIZE, PARQUET_USE_COLUMN_INDEX,
    PLANNING_THREADS, PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY, QUERY_PARTITION_FILTER_REQUIRED,
    QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS, REFRESH_MAX_SNAPSHOTS, REFRESH_SNAPSHOT_RETENTION,
    REGISTER_TABLE_ENABLED, REMOVE_ORPHAN_FILES_MIN_RETENTION,
    REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY, REST_SERVER_ROUTING_HEADERS_PROPERTY,
    REST_VIEW_ENDPOINTS_ENABLED_PROPERTY, REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY,
    SORTED_WRITING_ENABLED, SPLIT_MANAGER_THREADS, TABLE_STATISTICS_ENABLED, TARGET_MAX_FILE_SIZE,
};

pub const CONNECTOR_NAME: &str = "connector.name";
pub const CATALOG_TYPE: &str = "iceberg.catalog.type";
pub const CATALOG_TYPE_GUIDANCE: &str = "requires REST, GLUE or HIVE_METASTORE; see docs/guides/zh/user-guide/configuration/catalogs.md";
pub const FS_CACHE_ENABLED: &str = "fs.cache.enabled";
pub const METADATA_CACHE_ENABLED: &str = "iceberg.metadata-cache.enabled";
pub const S3_ENABLED: &str = "fs.s3.enabled";
pub const S3_PATH_STYLE: &str = "s3.path-style-access";
pub const STORAGE_PROTOCOL: &str = "s3.storage-protocol";
pub const ICEBERG_METADATA_SCOPE_FILE: &str = "s3.metadata.scope-prefixes-file";
pub const ICEBERG_DATA_SCOPE_FILE: &str = "s3.data.scope-prefixes-file";
pub const REST_URI: &str = "iceberg.rest-catalog.uri";
pub const REST_SECURITY: &str = "iceberg.rest-catalog.security";
pub const REST_SESSION: &str = "iceberg.rest-catalog.session";
pub const REST_SESSION_TIMEOUT: &str = "iceberg.rest-catalog.session-timeout";
pub const REST_NESTED: &str = "iceberg.rest-catalog.nested-namespace-enabled";
pub const REST_MATCH: &str = "iceberg.rest-catalog.case-insensitive-name-matching";
pub const REST_CACHE_TTL: &str = "iceberg.rest-catalog.case-insensitive-name-matching.cache-ttl";
pub const REST_CACHE_MAX: &str =
    "iceberg.rest-catalog.case-insensitive-name-matching.cache-max-size";
pub const REST_LIST_CACHE: &str =
    "iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.enabled";
pub const REST_LIST_MAX: &str =
    "iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.max-size";
pub const REST_CONNECT: &str = "iceberg.rest-catalog.connection-timeout";
pub const REST_SOCKET: &str = "iceberg.rest-catalog.socket-timeout";
pub(super) const DEFAULT_SESSION_TIMEOUT: &str = "1h";
pub const REST_VENDING: &str = "iceberg.rest-catalog.vended-credentials-enabled";
pub const REST_HTTP_HEADERS: &str = "iceberg.rest-catalog.http-headers";
pub const OAUTH_REFRESH: &str = "iceberg.rest-catalog.oauth2.token-refresh-enabled";
pub const OAUTH_EXCHANGE: &str = "iceberg.rest-catalog.oauth2.token-exchange-enabled";

const OWNER: Component = Component {
    name: "novarocks-iceberg",
    issue: None,
};
const HMS: &[&str] = &["HIVE_METASTORE"];
const REST: &[&str] = &["REST"];
const GLUE: &[&str] = &["GLUE"];
const ALL: &[&str] = &["HIVE_METASTORE", "REST", "GLUE"];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogPropertySource {
    Trino,
    Extension,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Profile {
    pub kind: IcebergCatalogKind,
    pub s3_enabled: bool,
    pub security: RestSecurity,
    pub vended: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RoleUse {
    Consume(Roles),
    /// Immutable scope or origin facts are used after definition preparation.
    Frozen,
    Inactive {
        /// A reference in the selector can make this extension active on another role.
        selector: Option<&'static str>,
        rejection: Rejection,
    },
}

#[derive(Clone, Copy)]
enum Consumption {
    Role(Roles),
    RestIdentity,
    Frozen,
}

#[derive(Clone, Copy)]
enum Binding {
    Core,
    S3,
    OAuth2,
    SigV4,
}

#[derive(Clone, Copy)]
enum Check {
    ConnectorPreflight,
    CatalogType,
    StorageProtocol,
    Boolean,
    DisabledCapability,
    Security,
    RestSecurity,
    RestSession,
    Vending,
}

#[derive(Clone, Copy)]
enum Canonicalization {
    Unchanged,
    CatalogType,
    StorageProtocol,
    Boolean,
    StrictBoolean,
    Security,
    RestSecurity,
    RestSession,
    S3Auth,
}

#[derive(Clone, Copy)]
enum DigestDefault {
    None,
    Always,
    S3,
    Rest,
    RestOAuth2,
    RestSigV4,
    Glue,
}

#[derive(Clone, Copy)]
struct Rule {
    declaration: CatalogPropertyDeclaration,
    source: CatalogPropertySource,
    consumption: Consumption,
    binding: Binding,
    inactive_selector: Option<&'static str>,
    inactive_rejection: Rejection,
    check: Check,
    canonicalization: Canonicalization,
    digest_default: DigestDefault,
}

impl Rule {
    const fn new(
        key: &'static str,
        catalog_kinds: &'static [&'static str],
        policy: Policy,
        default: DefaultPolicy,
        consumption: Consumption,
        description: &'static str,
    ) -> Self {
        Self {
            declaration: CatalogPropertyDeclaration {
                key,
                catalog_kinds,
                policy,
                default,
                sensitive: false,
                owner: OWNER,
                recovery: None,
                description,
            },
            source: CatalogPropertySource::Trino,
            consumption,
            binding: Binding::Core,
            inactive_selector: None,
            inactive_rejection: Rejection::InactiveProfile,
            check: Check::ConnectorPreflight,
            canonicalization: Canonicalization::Unchanged,
            digest_default: DigestDefault::None,
        }
    }

    const fn sensitive(mut self) -> Self {
        self.declaration.sensitive = true;
        self
    }

    const fn private_source(
        mut self,
        source: CatalogPropertySource,
        selector: Option<&'static str>,
    ) -> Self {
        self.source = source;
        self.inactive_selector = selector;
        self
    }

    const fn disabled_capability(mut self, recovery: &'static str, binding: Binding) -> Self {
        self.binding = binding;
        self.check = Check::DisabledCapability;
        self.declaration.recovery = Some(Recovery(recovery));
        self
    }

    const fn binding(mut self, binding: Binding) -> Self {
        self.binding = binding;
        self
    }

    const fn check(mut self, check: Check, canonicalization: Canonicalization) -> Self {
        self.check = check;
        self.canonicalization = canonicalization;
        self
    }

    const fn canonicalize(mut self, canonicalization: Canonicalization) -> Self {
        self.canonicalization = canonicalization;
        self
    }

    const fn digest(mut self, default: DigestDefault) -> Self {
        assert!(matches!(self.declaration.default, Trino(_) | Fixed(_)));
        self.digest_default = default;
        self
    }

    const fn requires_hive(mut self) -> Self {
        self.inactive_rejection = Rejection::RequiresHive;
        self
    }

    fn role_use(self, profile: Profile) -> RoleUse {
        let available = self
            .declaration
            .catalog_kinds
            .contains(&catalog_kind_label(profile.kind))
            && match self.binding {
                Binding::Core => true,
                Binding::S3 => profile.s3_enabled,
                Binding::OAuth2 => profile.security == RestSecurity::OAuth2,
                Binding::SigV4 => profile.security == RestSecurity::SigV4,
            };
        if !available {
            return RoleUse::Inactive {
                selector: self.inactive_selector,
                rejection: self.inactive_rejection,
            };
        }
        match self.consumption {
            Consumption::Role(roles) => RoleUse::Consume(roles),
            Consumption::RestIdentity if profile.vended => RoleUse::Consume(Roles::Both),
            Consumption::RestIdentity => RoleUse::Consume(Roles::Fe),
            Consumption::Frozen => RoleUse::Frozen,
        }
    }
}

use CatalogPropertySource::Extension;
use Consumption::{Frozen, RestIdentity, Role};
use DefaultPolicy::{DerivedByOwner, Fixed, Required, Trino, Unavailable};
use Policy::{Mapped, Supported};
use Roles::{Be, Both, Fe};
use ValueSyntax::{Boolean, Duration, Enum, List, NonEmptyText, Text};

const SECURITY_VALUES: &[&str] = &["ALLOW_ALL", "READ_ONLY", "FILE"];
pub const FILE_SECURITY_KEYS: &[&str] = &[
    "security.config-file",
    "security.json-pointer",
    "security.refresh-period",
];

pub fn file_security(mode: Option<&str>) -> Result<bool, Rejection> {
    parse_enum(mode.unwrap_or("ALLOW_ALL"), SECURITY_VALUES)
        .map(|v| v == "FILE")
        .map_err(|_| Rejection::UnsupportedIcebergSecurity)
}

pub fn access_control<'a>(
    value: impl Fn(&str) -> Option<&'a str>,
) -> Result<novarocks_access_control_rules::ConnectorPolicy, &'static str> {
    use novarocks_access_control_rules::{ConnectorPolicy, FileConfig};
    let mode = parse_enum(
        value("iceberg.security").unwrap_or("ALLOW_ALL"),
        SECURITY_VALUES,
    )
    .map_err(|_| "Unsupported iceberg.security")?;
    match mode {
        "ALLOW_ALL" => Ok(ConnectorPolicy::AllowAll),
        "READ_ONLY" => Ok(ConnectorPolicy::ReadOnly),
        "FILE" => Ok(ConnectorPolicy::File(
            FileConfig::new(
                value("security.config-file").ok_or("Missing security.config-file")?,
                value("security.json-pointer"),
                value("security.refresh-period"),
            )
            .map_err(|error| error.reason)?,
        )),
        _ => unreachable!("validated Iceberg security mode"),
    }
}

use novarocks_storage_deployment::S3_AUTH_TYPES;
const REST_SECURITY_VALUES: &[&str] = &["NONE", "OAUTH2", "SIGV4"];
pub const REST_SIGNING_NAME: &str = "iceberg.rest-catalog.signing-name";
pub const REST_MAX_RETRIES: &str = "iceberg.rest-catalog.max-retries";
pub const REST_SERVER_LOCATION: &str =
    "iceberg.rest-catalog.server-assigned-table-location-enabled";
pub const DEFAULT_SIGNING_NAME: &str = "execute-api";
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RestSecurity {
    #[default]
    None,
    OAuth2,
    SigV4,
}
const REST_SESSION_VALUES: &[&str] = &["NONE", "USER"];
const HMS_AUTHENTICATION_VALUES: &[&str] = &["NONE"];
const STORAGE_PROTOCOL_VALUES: &[&str] = &["s3", "oss"];

macro_rules! rules {
    ($(
        $key:expr, $catalog_kinds:expr, $policy:expr, $default:expr, $consumer:expr,
            $description:literal $(=> $modifier:ident($($argument:expr),*))*;
    )*) => {
        &[$(
            Rule::new($key, $catalog_kinds, $policy, $default, $consumer, $description)
                $(.$modifier($($argument),*))*
        ),*]
    };
}

const RULES: &[Rule] = rules! {
    CONNECTOR_NAME, ALL, Policy::Required, Required, Role(Both),
        "Literal Iceberg connector name";
    CATALOG_TYPE, ALL, Supported(Enum(ALL)), Required, Role(Both),
        "Explicit REST, Glue or read-only Hive Metastore catalog"
        => check(Check::CatalogType, Canonicalization::CatalogType);
    S3_ENABLED, ALL, Supported(Boolean), Trino("false"), Role(Both),
        "Enable the S3 filesystem"
        => check(Check::Boolean, Canonicalization::Boolean)
        => digest(DigestDefault::Always);
    S3_PATH_STYLE, ALL, Supported(Boolean), Trino("false"), Role(Both),
        "Use path-style S3 requests"
        => binding(Binding::S3)
        => canonicalize(Canonicalization::Boolean)
        => digest(DigestDefault::S3);
    "s3.endpoint", ALL, Supported(Text), Unavailable, Role(Both),
        "S3 service endpoint"
        => binding(Binding::S3);
    "s3.region", ALL, Supported(Text), Unavailable, Role(Both),
        "S3 region"
        => binding(Binding::S3);
    "s3.auth-type", ALL, Supported(Enum(S3_AUTH_TYPES)), Trino("DEFAULT"), Role(Both),
        "Authentication mode for accessing S3"
        => binding(Binding::S3)
        => canonicalize(Canonicalization::S3Auth)
        => digest(DigestDefault::S3);
    "s3.iam-role", ALL, Supported(Text), Unavailable, Role(Both),
        "IAM role ARN for S3 access"
        => binding(Binding::S3);
    "s3.role-session-name", ALL, Supported(Text), Trino("trino-filesystem"), Role(Both),
        "Role session name for S3 AssumeRole"
        => binding(Binding::S3)
        => digest(DigestDefault::S3);
    "s3.external-id", ALL, Supported(Text), Unavailable, Role(Both),
        "External ID for S3 AssumeRole"
        => binding(Binding::S3)
        => sensitive();
    "s3.sts.endpoint", ALL, Supported(Text), Unavailable, Role(Both),
        "STS endpoint for S3 AssumeRole"
        => binding(Binding::S3);
    "s3.sts.region", ALL, Supported(Text), Unavailable, Role(Both),
        "STS region for S3 AssumeRole"
        => binding(Binding::S3);
    "s3.aws-access-key", ALL, Supported(Text), Unavailable, Role(Both),
        "Role-local S3 access key"
        => binding(Binding::S3)
        => sensitive();
    "s3.aws-secret-key", ALL, Supported(Text), Unavailable, Role(Both),
        "Role-local S3 secret key"
        => binding(Binding::S3)
        => sensitive();
    REST_URI, REST, Mapped { syntax: NonEmptyText, setting: "REST endpoint" }, Required, RestIdentity,
        "REST endpoint for catalog control or credential vending";
    "iceberg.rest-catalog.warehouse", REST, Mapped { syntax: Text, setting: "REST warehouse" }, Unavailable, Role(Fe),
        "Initial REST warehouse";
    "iceberg.rest-catalog.prefix", REST, Supported(Text), Unavailable, Role(Fe),
        "Initial REST catalog prefix";
    REST_HTTP_HEADERS, REST, Supported(List), Unavailable, Role(Fe),
        "Initial REST request headers"
        => sensitive();
    REST_SECURITY, REST, Supported(Enum(REST_SECURITY_VALUES)), Trino("NONE"), Role(Both),
        "Select the role-local REST authentication scheme"
        => check(Check::RestSecurity, Canonicalization::RestSecurity)
        => digest(DigestDefault::Rest);
    REST_SIGNING_NAME, REST, Supported(Text), Trino(DEFAULT_SIGNING_NAME), RestIdentity,
        "AWS signing service for the REST catalog"
        => binding(Binding::SigV4)
        => digest(DigestDefault::RestSigV4);
    REST_MAX_RETRIES, REST, Supported(Text), Trino("5"), RestIdentity,
        "Maximum REST retries after the first attempt"
        => digest(DigestDefault::Rest);
    REST_SERVER_LOCATION, REST, Supported(Boolean), Trino("false"), Role(Fe),
        "Let the REST server assign unspecified table locations"
        => check(Check::Boolean, Canonicalization::Boolean)
        => digest(DigestDefault::Rest);
    REST_SESSION, REST, Supported(Enum(REST_SESSION_VALUES)), Trino("NONE"), Role(Both),
        "Select shared or per-user REST catalog sessions"
        => check(Check::RestSession, Canonicalization::RestSession)
        => digest(DigestDefault::Rest);
    REST_NESTED, REST, Supported(Boolean), Trino("false"), Role(Fe),
        "Enable multi-level Iceberg namespaces"
        => check(Check::Boolean, Canonicalization::Boolean);
    REST_MATCH, REST, Supported(Boolean), Trino("false"), Role(Fe),
        "Resolve visible namespace and table names without regard to case"
        => check(Check::Boolean, Canonicalization::Boolean);
    REST_CACHE_TTL, REST, Supported(Duration), Trino("1m"), Role(Fe),
        "Keep resolved names for this long after insertion";
    REST_CACHE_MAX, REST, Supported(Text), Trino("10000"), Role(Fe),
        "Maximum number of cached name mappings";
    REST_LIST_CACHE, REST, Supported(Boolean), Trino("true"), Role(Fe),
        "Reuse visible namespace and table listings for name resolution"
        => check(Check::Boolean, Canonicalization::Boolean);
    REST_LIST_MAX, REST, Supported(Text), Trino("10000"), Role(Fe),
        "Maximum combined weight of cached listings";
    REST_CONNECT, REST, Supported(Duration), Unavailable, Role(Both),
        "Maximum time to establish a REST connection";
    REST_SOCKET, REST, Supported(Duration), Unavailable, Role(Both),
        "Maximum wait between REST response reads";
    REST_SESSION_TIMEOUT, REST, Supported(Duration), Trino(DEFAULT_SESSION_TIMEOUT), Role(Both),
        "Duration to keep an idle REST authentication session in cache"
        => digest(DigestDefault::Rest);
    REST_VENDING, REST, Supported(Boolean), Trino("false"), Role(Both),
        "Acquire short-lived storage credentials from the REST catalog"
        => check(Check::Vending, Canonicalization::Boolean)
        => digest(DigestDefault::Rest);
    "iceberg.rest-catalog.oauth2.credential", REST, Supported(Text), Unavailable, RestIdentity,
        "Role-local REST OAuth2 client credential"
        => binding(Binding::OAuth2)
        => sensitive();
    "iceberg.rest-catalog.oauth2.token", REST, Supported(Text), Unavailable, RestIdentity,
        "Role-local REST OAuth2 token"
        => binding(Binding::OAuth2)
        => sensitive();
    "iceberg.rest-catalog.oauth2.server-uri", REST, Supported(Text), Unavailable, RestIdentity,
        "REST OAuth2 token endpoint"
        => binding(Binding::OAuth2);
    "iceberg.rest-catalog.oauth2.scope", REST, Supported(Text), Unavailable, RestIdentity,
        "Role-local REST OAuth2 scope"
        => binding(Binding::OAuth2)
        => sensitive();
    OAUTH_REFRESH, REST, Supported(Boolean), Fixed("true"), RestIdentity,
        "Refresh the role-local REST OAuth2 token"
        => binding(Binding::OAuth2)
        => canonicalize(Canonicalization::Boolean)
        => digest(DigestDefault::RestOAuth2);
    OAUTH_EXCHANGE, REST, Supported(Boolean), Fixed("true"), RestIdentity,
        "Exchange the role-local REST OAuth2 token"
        => binding(Binding::OAuth2)
        => canonicalize(Canonicalization::Boolean)
        => digest(DigestDefault::RestOAuth2);
    "hive.metastore.glue.catalogid", GLUE, Supported(Text), Unavailable, Role(Fe),
        "Glue Data Catalog ID";
    "hive.metastore.glue.region", GLUE, Supported(Text), Unavailable, Role(Fe),
        "Glue service region";
    "hive.metastore.glue.endpoint-url", GLUE, Supported(Text), Unavailable, Role(Fe),
        "Glue service endpoint";
    "hive.metastore.glue.pin-client-to-current-region", GLUE, Supported(Boolean), Trino("false"), Role(Fe),
        "Resolve the current AWS region when no explicit region is supplied"
        => canonicalize(Canonicalization::Boolean)
        => digest(DigestDefault::Glue);
    "hive.metastore.glue.aws-access-key", GLUE, Supported(Text), Unavailable, Role(Fe),
        "Coordinator access key for Glue"
        => sensitive();
    "hive.metastore.glue.aws-secret-key", GLUE, Supported(Text), Unavailable, Role(Fe),
        "Coordinator secret key for Glue"
        => sensitive();
    "hive.metastore.glue.use-web-identity-token-credentials-provider", GLUE, Supported(Boolean), Trino("false"), Role(Fe),
        "Use a web identity token for Glue"
        => canonicalize(Canonicalization::Boolean)
        => digest(DigestDefault::Glue);
    "hive.metastore.glue.iam-role", GLUE, Supported(Text), Unavailable, Role(Fe),
        "IAM role ARN for Glue";
    "hive.metastore.glue.external-id", GLUE, Supported(Text), Unavailable, Role(Fe),
        "External ID for the Glue role"
        => sensitive();
    "hive.metastore.glue.sts.region", GLUE, Supported(Text), Unavailable, Role(Fe),
        "Region of STS for Glue";
    "hive.metastore.glue.sts.endpoint", GLUE, Supported(Text), Unavailable, Role(Fe),
        "Endpoint of STS for Glue";
    "hive.metastore.glue.max-connections", GLUE, Supported(Text), Trino("30"), Role(Fe),
        "Maximum simultaneous Glue calls"
        => digest(DigestDefault::Glue);
    "hive.metastore.glue.skip-archive", GLUE, Supported(Boolean), Trino("true"), Role(Fe),
        "Skip archival of previous Glue table versions on update"
        => canonicalize(Canonicalization::Boolean)
        => digest(DigestDefault::Glue);
    "hive.metastore.glue.max-error-retries", GLUE, Supported(Text), Trino("10"), Role(Fe),
        "Maximum number of Glue attempts including the initial request"
        => digest(DigestDefault::Glue);
    "hive.metastore.glue.default-warehouse-dir", GLUE, Supported(Text), Unavailable, Role(Fe),
        "Fallback warehouse directory for Glue";
    "iceberg.glue.cache-table-metadata", GLUE, Supported(Boolean), Trino("true"), Role(Fe),
        "Cache Iceberg column metadata in Glue"
        => canonicalize(Canonicalization::Boolean)
        => digest(DigestDefault::Glue);
    "iceberg.metadata.parallelism", ALL, Supported(Text), Trino("8"), Role(Fe),
        "Maximum concurrent database listings"
        => digest(DigestDefault::Always);
    "iceberg.unique-table-location", ALL, Supported(Boolean), Trino("true"), Role(Fe),
        "Append a random identifier to generated table locations"
        => canonicalize(Canonicalization::Boolean)
        => digest(DigestDefault::Always);
    "iceberg.max-commit-retry", ALL, Supported(Text), Unavailable, Role(Fe),
        "Default number of additional Iceberg commit retries";
    "iceberg.max-previous-versions", ALL, Supported(Text), Unavailable, Role(Fe),
        "Default retained Iceberg metadata versions";
    "iceberg.delete-after-commit-enabled", ALL, Supported(Boolean), Unavailable, Role(Fe),
        "Default cleanup of old metadata after commit"
        => canonicalize(Canonicalization::Boolean);
    "iceberg.hive-catalog-name", HMS, Supported(Text), Unavailable, Role(Fe),
        "Catalog for non-Iceberg tables in Hive Metastore"
        => requires_hive();
    "hive.metastore.uri", HMS, Supported(NonEmptyText), Required, Role(Fe),
        "Ordered Hive Metastore Thrift endpoints"
        => requires_hive();
    "hive.metastore.authentication.type", HMS, Supported(Enum(HMS_AUTHENTICATION_VALUES)), Trino("NONE"), Role(Fe),
        "Hive Metastore authentication mode supports NONE"
        => requires_hive();
    "hive.metastore.username", HMS, Supported(Text), Unavailable, Role(Fe),
        "Fixed coordinator user for set_ugi"
        => requires_hive()
        => sensitive();
    "hive.metastore.thrift.catalog-name", HMS, Supported(Text), Unavailable, Role(Fe),
        "Named Hive Metastore catalog"
        => requires_hive();
    "hive.metastore.thrift.client.connect-timeout", HMS, Supported(Text), Trino("10s"), Role(Fe),
        "Connection timeout"
        => requires_hive();
    "hive.metastore.thrift.client.read-timeout", HMS, Supported(Text), Trino("10s"), Role(Fe),
        "Read timeout"
        => requires_hive();
    "hive.metastore.thrift.client.max-retries", HMS, Supported(Text), Trino("9"), Role(Fe),
        "Maximum method retries"
        => requires_hive();
    "hive.metastore.thrift.client.min-backoff-delay", HMS, Supported(Text), Trino("1s"), Role(Fe),
        "Initial retry delay"
        => requires_hive();
    "hive.metastore.thrift.client.max-backoff-delay", HMS, Supported(Text), Trino("2s"), Role(Fe),
        "Maximum retry delay"
        => requires_hive();
    "hive.metastore.thrift.client.backoff-scale-factor", HMS, Supported(Text), Trino("2"), Role(Fe),
        "Retry delay multiplier"
        => requires_hive();
    "hive.metastore.thrift.client.max-retry-time", HMS, Supported(Text), Trino("30s"), Role(Fe),
        "Maximum retry time"
        => requires_hive();
    "hive.metastore.thrift.client.ssl.enabled", HMS, Supported(Text), Trino("false"), Role(Fe),
        "Verify the metastore using TLS"
        => requires_hive();
    "hive.metastore.thrift.client.ssl.trust-certificate", HMS, Supported(Text), Unavailable, Role(Fe),
        "Coordinator PEM trust bundle"
        => requires_hive()
        => sensitive();
    "hive.metastore.thrift.client.ssl.key", HMS, Supported(Text), Unavailable, Role(Fe),
        "Coordinator PEM private key and certificate chain"
        => requires_hive()
        => sensitive();
    "hive.metastore.thrift.client.ssl.key-password", HMS, Supported(Text), Unavailable, Role(Fe),
        "Password for the encrypted coordinator key"
        => requires_hive()
        => sensitive();
    "hms.warehouse", HMS, Supported(NonEmptyText), Required, Role(Fe),
        "Hive warehouse"
        => private_source(Extension, Some(CATALOG_TYPE));
    REST_SERVER_ROUTING_HEADERS_PROPERTY, REST, Supported(List), Unavailable, Role(Fe),
        "Permitted server-supplied REST routing header names"
        => private_source(Extension, Some(CATALOG_TYPE));
    REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY, REST, Supported(List), Unavailable, Frozen,
        "Additional literal origins that may receive role-local REST credentials"
        => private_source(Extension, Some(CATALOG_TYPE));
    REST_VIEW_ENDPOINTS_ENABLED_PROPERTY, REST, Supported(Boolean), Fixed("true"), Role(Both),
        "Default REST view endpoint capability"
        => canonicalize(Canonicalization::StrictBoolean);
    REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY, REST, Supported(Boolean), Fixed("false"), Role(Both),
        "REST view storage table capability"
        => private_source(Extension, None)
        => canonicalize(Canonicalization::StrictBoolean);
    "s3.session-token", ALL, Supported(Text), Unavailable, Role(Both),
        "Role-local S3 session token"
        => private_source(Extension, Some(S3_ENABLED))
        => binding(Binding::S3)
        => sensitive();
    "s3.credential-source", ALL, Supported(Enum(&["aliyun-ecs-ram-role"])), Unavailable, Role(Both),
        "Select the role-local ECS RAM credential source"
        => private_source(Extension, Some(S3_ENABLED))
        => binding(Binding::S3);
    "s3.role-name", ALL, Supported(NonEmptyText), Unavailable, Role(Both),
        "ECS RAM role name"
        => private_source(Extension, Some(S3_ENABLED))
        => binding(Binding::S3);
    STORAGE_PROTOCOL, ALL, Supported(Enum(STORAGE_PROTOCOL_VALUES)), Fixed("s3"), Role(Both),
        "Literal S3 or native OSS storage protocol shared by all roles"
        => private_source(Extension, Some(S3_ENABLED))
        => binding(Binding::S3)
        => check(Check::StorageProtocol, Canonicalization::StorageProtocol);
    ICEBERG_METADATA_SCOPE_FILE, ALL, Supported(NonEmptyText), Unavailable, Frozen,
        "Literal scope file for Iceberg metadata access"
        => private_source(Extension, Some(S3_ENABLED))
        => binding(Binding::S3);
    ICEBERG_DATA_SCOPE_FILE, ALL, Supported(NonEmptyText), Unavailable, Frozen,
        "Literal scope file for Iceberg data access"
        => private_source(Extension, Some(S3_ENABLED))
        => binding(Binding::S3);
    REGISTER_TABLE_ENABLED, &["REST", "GLUE"], Supported(Boolean), Trino("false"), Role(Fe),
        "Enable the register_table procedure"
        => canonicalize(Canonicalization::Boolean);
    ADD_FILES_ENABLED, ALL, Supported(Boolean), Trino("false"), Role(Fe),
        "Enable the add_files procedure"
        => canonicalize(Canonicalization::Boolean);
    MAX_PARTITIONS_PER_WRITER, ALL, Supported(Text), Trino("100"), Role(Fe),
        "Maximum partitions per Iceberg writer";
    TARGET_MAX_FILE_SIZE, ALL, Supported(ValueSyntax::DataSize), Trino("1GB"), Role(Fe),
        "Target size of Iceberg data files";
    COMPRESSION_CODEC, ALL, Supported(Text), Trino("ZSTD"), Role(Fe),
        "Compression codec for Iceberg data files";
    SORTED_WRITING_ENABLED, ALL, Supported(Boolean), Trino("true"), Role(Fe),
        "Enable sorted writing to Iceberg tables";
    "iceberg.object-store-layout.enabled", ALL, Supported(Boolean), Trino("false"), Role(Fe),
        "Enable object store layout for new Iceberg tables";
    PLANNING_THREADS, ALL, Supported(Text), DerivedByOwner("Twice the coordinator cores"), Role(Fe),
        "Manifests read at a time for planning statistics, as a count or a multiple of the cores such as 2C";
    SPLIT_MANAGER_THREADS, ALL, Supported(Text), DerivedByOwner("Twice the coordinator cores, at most 32"), Role(Fe),
        "Manifests read at a time to discover scan files or reclaim expired snapshot files, as a count or a multiple of the cores such as 2C";
    REFRESH_SNAPSHOT_RETENTION, ALL, Supported(Duration), Trino("4h"), Role(Fe),
        "Retention period for materialized view storage snapshots after refresh";
    REFRESH_MAX_SNAPSHOTS, ALL, Supported(Text), Trino("200"), Role(Fe),
        "Snapshot expiration batch size per materialized view storage table after refresh (zero disables expiration)";
    EXPIRE_SNAPSHOTS_MIN_RETENTION, ALL, Supported(Duration), Trino("7d"), Role(Fe),
        "Minimum snapshot expiration retention";
    REMOVE_ORPHAN_FILES_MIN_RETENTION, ALL, Supported(Duration), Trino("7d"), Role(Fe),
        "Minimum orphan file retention";
    TABLE_STATISTICS_ENABLED, ALL, Supported(Boolean), Trino("true"), Role(Fe),
        "Expose table statistics";
QUERY_PARTITION_FILTER_REQUIRED, ALL, Supported(Boolean), Trino("false"), Role(Fe),
        "Require a filter on partitioned table scans";
QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS, ALL, Supported(Text), Trino(""), Role(Fe),
        "Schemas requiring partition filters when enabled";
    EXTENDED_STATISTICS_COLLECT_ON_WRITE, ALL, Supported(Boolean), Trino("true"), Role(Fe),
        "Collect extended statistics during writes";
    INCREMENTAL_REFRESH_ENABLED, ALL, Supported(Boolean), Fixed("true"), Role(Fe),
        "Enable incremental materialized-view refresh";
    DYNAMIC_FILTERING_WAIT_TIMEOUT, ALL, Supported(Duration), Trino("1s"), Role(Fe),
        "Duration to wait for completion of dynamic filters during split generation";
    PARQUET_MAX_READ_BLOCK_ROW_COUNT, ALL, Supported(Text), Trino("8192"), Role(Fe),
        "Maximum rows in a Parquet read block";
    PARQUET_MAX_READ_BLOCK_SIZE, ALL, Supported(ValueSyntax::DataSize), Trino("16MB"), Role(Fe),
        "Maximum size of a Parquet read block";
    PARQUET_USE_COLUMN_INDEX, ALL, Supported(Boolean), Fixed("true"), Role(Be),
        "Use Parquet page indexes on execution nodes";
    PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY, REST, Supported(Text), Fixed("300000"), Role(Fe),
        "REST publication evidence timeout in milliseconds"
        => private_source(Extension, Some(CATALOG_TYPE));
    "fs.hadoop.enabled", ALL, Supported(Boolean), Fixed("false"), Role(Both),
        "Hadoop filesystem access must remain disabled"
        => disabled_capability("Provide a supported Hadoop filesystem binding", Binding::Core);
    "fs.azure.enabled", ALL, Supported(Boolean), Fixed("false"), Role(Both),
        "Azure filesystem access must remain disabled"
        => disabled_capability("Provide a supported Azure filesystem binding", Binding::Core);
    "fs.gcs.enabled", ALL, Supported(Boolean), Fixed("false"), Role(Both),
        "GCS filesystem access must remain disabled"
        => disabled_capability("Provide a supported GCS filesystem binding", Binding::Core);
    "fs.local.enabled", ALL, Supported(Boolean), Fixed("false"), Role(Both),
        "Trino local filesystem access must remain disabled"
        => disabled_capability("Provide an equivalent Trino local filesystem binding", Binding::Core);
    FS_CACHE_ENABLED, ALL, Supported(Boolean), Trino("false"), Role(Both),
        "Select the alluxio file system cache on every node"
        => check(Check::Boolean, Canonicalization::Boolean)
        => digest(DigestDefault::Always);
    METADATA_CACHE_ENABLED, ALL, Supported(Boolean), Trino("true"), Role(Both),
        "Cache Iceberg metadata files in coordinator memory when fs.cache.enabled is false"
        => check(Check::Boolean, Canonicalization::Boolean)
        => digest(DigestDefault::Always);
    "s3.security-mapping.enabled", ALL, Supported(Boolean), Fixed("false"), Role(Both),
        "Trino S3 security mapping must remain disabled"
        => disabled_capability("Provide an equivalent role-local S3 security mapping", Binding::S3);
    "iceberg.security", ALL, Supported(Enum(SECURITY_VALUES)), Trino("ALLOW_ALL"), Role(Both),
        "Catalog access control implementation"
        => check(Check::Security, Canonicalization::Security);
    "security.config-file", ALL, Supported(NonEmptyText), Required, Role(Fe),
        "Catalog authorization JSON file or URL"
        => sensitive();
    "security.json-pointer", ALL, Supported(Text), Trino(""), Role(Fe),
        "JSON Pointer to the catalog authorization rules";
    "security.refresh-period", ALL, Supported(Duration), Unavailable, Role(Fe),
        "Catalog authorization rules refresh interval";
};

const fn public_declarations() -> [CatalogPropertyDeclaration; RULES.len()] {
    let mut declarations = [RULES[0].declaration; RULES.len()];
    let mut index = 0;
    while index < RULES.len() {
        declarations[index] = RULES[index].declaration;
        index += 1;
    }
    declarations
}

pub const DECLARATIONS: CatalogDeclarationSet = CatalogDeclarationSet {
    connector: "iceberg",
    owner: OWNER,
    properties: &public_declarations(),
};

fn rule(key: &str) -> Option<&'static Rule> {
    RULES.iter().find(|row| row.declaration.key == key)
}

pub fn declaration(key: &str) -> Option<&'static CatalogPropertyDeclaration> {
    rule(key).map(|row| &row.declaration)
}

pub fn source(key: &str) -> Option<CatalogPropertySource> {
    rule(key).map(|row| row.source)
}

pub fn role_use(key: &str, profile: Profile) -> Option<RoleUse> {
    rule(key).map(|row| row.role_use(profile))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Rejection {
    Undeclared,
    InactiveProfile,
    RequiresHive,
    RequiresTrinoCatalogType,
    InvalidStorageProtocol,
    InvalidBoolean,
    UnsupportedCapability,
    UnsupportedIcebergSecurity,
    UnsupportedRestSecurity,
    UnsupportedRestSession,
    VendingRequiresS3,
}

impl fmt::Display for Rejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Undeclared => "is not declared by the Iceberg connector",
            Self::InactiveProfile => "is not applicable to the selected Iceberg profile",
            Self::RequiresHive => "requires HIVE_METASTORE",
            Self::RequiresTrinoCatalogType => CATALOG_TYPE_GUIDANCE,
            Self::InvalidStorageProtocol => "requires s3 or oss",
            Self::InvalidBoolean => "requires true or false",
            Self::UnsupportedCapability => "enables an unsupported capability",
            Self::UnsupportedIcebergSecurity => "requires ALLOW_ALL, READ_ONLY or FILE",
            Self::UnsupportedRestSecurity => "supports NONE, OAUTH2 or SIGV4",
            Self::UnsupportedRestSession => "supports NONE or USER",
            Self::VendingRequiresS3 => "requires fs.s3.enabled=true",
        })
    }
}

impl std::error::Error for Rejection {}

fn catalog_kind_label(kind: IcebergCatalogKind) -> &'static str {
    match kind {
        IcebergCatalogKind::Glue => "GLUE",
        IcebergCatalogKind::Hive => "HIVE_METASTORE",
        IcebergCatalogKind::Rest => "REST",
    }
}

fn canonical_catalog_type(value: &str) -> Result<&'static str, Rejection> {
    parse_enum(value, ALL).map_err(|_| Rejection::RequiresTrinoCatalogType)
}

/// Interpret the catalog type before choosing the role's active Trino profile.
pub fn catalog_kind(value: Option<&str>) -> Result<IcebergCatalogKind, Rejection> {
    match canonical_catalog_type(value.ok_or(Rejection::RequiresTrinoCatalogType)?)? {
        "GLUE" => Ok(IcebergCatalogKind::Glue),
        "REST" => Ok(IcebergCatalogKind::Rest),
        "HIVE_METASTORE" => Ok(IcebergCatalogKind::Hive),
        _ => Err(Rejection::RequiresTrinoCatalogType),
    }
}

fn storage_protocol(value: &str) -> Result<&str, Rejection> {
    match value {
        "s3" | "oss" => Ok(value),
        _ => Err(Rejection::InvalidStorageProtocol),
    }
}

pub fn rest_security(value: &str) -> Result<RestSecurity, Rejection> {
    match parse_enum(value, REST_SECURITY_VALUES) {
        Ok("NONE") => Ok(RestSecurity::None),
        Ok("OAUTH2") => Ok(RestSecurity::OAuth2),
        Ok("SIGV4") => Ok(RestSecurity::SigV4),
        _ => Err(Rejection::UnsupportedRestSecurity),
    }
}

pub(super) fn rest_session(value: &str) -> Result<IcebergRestSession, Rejection> {
    match parse_enum(value, REST_SESSION_VALUES) {
        Ok("NONE") => Ok(IcebergRestSession::None),
        Ok("USER") => Ok(IcebergRestSession::User),
        _ => Err(Rejection::UnsupportedRestSession),
    }
}

pub(super) fn session_timeout_ms(value: &str) -> Option<u64> {
    parse_duration(value)
        .and_then(|duration| duration.round_millis())
        .ok()
}

fn boolean(value: &str) -> Result<bool, Rejection> {
    parse_boolean(value).map_err(|_| Rejection::InvalidBoolean)
}

/// Check restrictions needed while binding the role's profile. The Connector's
/// existing deployment preflight still validates the resulting typed inputs.
pub fn validate(key: &str, value: &str, profile: Profile) -> Result<(), Rejection> {
    let row = rule(key).ok_or(Rejection::Undeclared)?;
    if let RoleUse::Inactive { rejection, .. } = row.role_use(profile) {
        return Err(rejection);
    }
    match row.check {
        Check::ConnectorPreflight => Ok(()),
        Check::CatalogType => catalog_kind(Some(value)).map(|_| ()),
        Check::StorageProtocol => storage_protocol(value).map(|_| ()),
        Check::Boolean => boolean(value).map(|_| ()),
        Check::DisabledCapability if boolean(value)? => Err(Rejection::UnsupportedCapability),
        Check::DisabledCapability => Ok(()),
        Check::Security => parse_enum(value, SECURITY_VALUES)
            .map(|_| ())
            .map_err(|_| Rejection::UnsupportedIcebergSecurity),
        Check::RestSecurity => rest_security(value).map(|_| ()),
        Check::RestSession => rest_session(value).map(|_| ()),
        Check::Vending if boolean(value)? && !profile.s3_enabled => {
            Err(Rejection::VendingRequiresS3)
        }
        Check::Vending => Ok(()),
    }
}

/// Canonicalize a public literal before hashing, using the original
/// configuration rules. Invalid literals without an early check are kept for
/// validation after role binding, and unlisted inputs remain byte-exact.
pub fn normalize_definition_literal<'a>(key: &str, value: &'a str) -> Result<&'a str, Rejection> {
    let normalization = rule(key).map_or(Canonicalization::Unchanged, |row| row.canonicalization);
    Ok(match normalization {
        Canonicalization::Unchanged => value,
        Canonicalization::CatalogType => canonical_catalog_type(value)?,
        Canonicalization::StorageProtocol => storage_protocol(value)?,
        Canonicalization::Boolean => match parse_boolean(value) {
            Ok(true) => "true",
            Ok(false) => "false",
            Err(_) => value,
        },
        Canonicalization::StrictBoolean => {
            if boolean(value)? {
                "true"
            } else {
                "false"
            }
        }
        Canonicalization::Security => parse_enum(value, SECURITY_VALUES).unwrap_or(value),
        Canonicalization::RestSecurity => parse_enum(value, REST_SECURITY_VALUES).unwrap_or(value),
        Canonicalization::S3Auth => parse_enum(value, S3_AUTH_TYPES).unwrap_or(value),
        Canonicalization::RestSession => parse_enum(value, REST_SESSION_VALUES).unwrap_or(value),
    })
}

/// Defaults included in the static definition identity. A selector containing
/// an unexpanded reference cannot activate conditional defaults.
pub fn digest_defaults(
    kind: Option<IcebergCatalogKind>,
    s3_enabled: bool,
    security: RestSecurity,
) -> impl Iterator<Item = (&'static str, &'static str)> {
    let rest = kind == Some(IcebergCatalogKind::Rest);
    RULES.iter().filter_map(move |row| {
        let include = match row.digest_default {
            DigestDefault::None => false,
            DigestDefault::Always => true,
            DigestDefault::S3 => s3_enabled,
            DigestDefault::Rest => rest,
            DigestDefault::Glue => kind == Some(IcebergCatalogKind::Glue),
            DigestDefault::RestOAuth2 => rest && security == RestSecurity::OAuth2,
            DigestDefault::RestSigV4 => rest && security == RestSecurity::SigV4,
        };
        match (include, row.declaration.default) {
            (true, Trino(value) | Fixed(value)) => Some((row.declaration.key, value)),
            _ => None,
        }
    })
}
