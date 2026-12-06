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
use novarocks_config_value::{parse_boolean, parse_enum};

use super::{
    ADD_FILES_ENABLED, EXPIRE_SNAPSHOTS_MIN_RETENTION, INCREMENTAL_REFRESH_ENABLED,
    IcebergCatalogKind, MAX_PARTITIONS_PER_WRITER, PARQUET_MAX_READ_BLOCK_ROW_COUNT,
    PARQUET_MAX_READ_BLOCK_SIZE, PARQUET_USE_COLUMN_INDEX, PUBLICATION_EVIDENCE_TIMEOUT_PROPERTY,
    REMOVE_ORPHAN_FILES_MIN_RETENTION, REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY,
    REST_SERVER_ROUTING_HEADERS_PROPERTY, REST_VIEW_ENDPOINTS_ENABLED_PROPERTY,
    REST_VIEW_STORAGE_TABLE_ENABLED_PROPERTY, TARGET_MAX_FILE_SIZE,
};

pub const CONNECTOR_NAME: &str = "connector.name";
pub const CATALOG_TYPE: &str = "iceberg.catalog.type";
pub const S3_ENABLED: &str = "fs.s3.enabled";
pub const S3_PATH_STYLE: &str = "s3.path-style-access";
pub const ICEBERG_METADATA_SCOPE_FILE: &str = "s3.metadata.scope-prefixes-file";
pub const ICEBERG_DATA_SCOPE_FILE: &str = "s3.data.scope-prefixes-file";
pub const REST_URI: &str = "iceberg.rest-catalog.uri";
pub const REST_SECURITY: &str = "iceberg.rest-catalog.security";
pub const REST_SESSION: &str = "iceberg.rest-catalog.session";
pub const REST_VENDING: &str = "iceberg.rest-catalog.vended-credentials-enabled";
pub const REST_HTTP_HEADERS: &str = "iceberg.rest-catalog.http-headers";
pub const OAUTH_REFRESH: &str = "iceberg.rest-catalog.oauth2.token-refresh-enabled";
pub const OAUTH_EXCHANGE: &str = "iceberg.rest-catalog.oauth2.token-exchange-enabled";

const OWNER: Component = Component {
    name: "novarocks-iceberg",
    issue: None,
};
const HMS: &[&str] = &["HIVE_METASTORE"];
const HADOOP: &[&str] = &["HADOOP"];
const REST: &[&str] = &["REST"];
const ALL: &[&str] = &["HIVE_METASTORE", "HADOOP", "REST"];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogPropertySource {
    Trino,
    Extension,
    Proprietary,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Profile {
    pub kind: IcebergCatalogKind,
    pub s3_enabled: bool,
    pub oauth2: bool,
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
}

#[derive(Clone, Copy)]
enum Check {
    ProviderPreflight,
    CatalogType,
    Boolean,
    DisabledCapability,
    AllowAll,
    RestSecurity,
    RestSession,
    Vending,
}

#[derive(Clone, Copy)]
enum Canonicalization {
    Unchanged,
    CatalogType,
    Boolean,
    StrictBoolean,
    RestSecurity,
    RestSession,
}

#[derive(Clone, Copy)]
enum DigestDefault {
    None,
    Always,
    S3,
    Rest,
    RestOAuth2,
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
            check: Check::ProviderPreflight,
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
                Binding::OAuth2 => profile.oauth2,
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

use CatalogPropertySource::{Extension, Proprietary};
use Consumption::{Frozen, RestIdentity, Role};
use DefaultPolicy::{Fixed, Required, Trino, Unavailable};
use Policy::{Mapped, Supported};
use Roles::{Be, Both, Fe};
use ValueSyntax::{Boolean, Duration, Enum, List, NonEmptyText, Text};

const REST_SECURITY_VALUES: &[&str] = &["NONE", "OAUTH2"];
const REST_SESSION_VALUES: &[&str] = &["NONE"];
const TRINO_CATALOG_KINDS: &[&str] = &["HIVE_METASTORE", "REST"];
const HADOOP_CATALOG_KINDS: &[&str] = &["HADOOP"];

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
        "Literal Iceberg provider name";
    CATALOG_TYPE, ALL, Supported(Enum(ALL)), Trino("HIVE_METASTORE"), Role(Both),
        "Iceberg catalog type selected by the deployment format"
        => check(Check::CatalogType, Canonicalization::CatalogType)
        => digest(DigestDefault::Always);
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
    REST_SESSION, REST, Supported(Enum(REST_SESSION_VALUES)), Trino("NONE"), Role(Both),
        "REST session mode supports NONE"
        => check(Check::RestSession, Canonicalization::RestSession)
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
    "hive.metastore.uri", HMS, Supported(NonEmptyText), Required, Role(Fe),
        "Hive Metastore Thrift endpoint"
        => requires_hive();
    "hive.metastore.authentication.type", HMS, Supported(Enum(REST_SESSION_VALUES)), Trino("NONE"), Role(Fe),
        "Hive Metastore authentication mode supports NONE"
        => requires_hive();
    "hms.warehouse", HMS, Supported(NonEmptyText), Required, Role(Fe),
        "Hive warehouse"
        => private_source(Extension, Some(CATALOG_TYPE));
    "iceberg.catalog.warehouse", HADOOP, Supported(NonEmptyText), Required, Role(Both),
        "Hadoop warehouse"
        => private_source(Proprietary, None);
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
    ICEBERG_METADATA_SCOPE_FILE, ALL, Supported(NonEmptyText), Unavailable, Frozen,
        "Literal scope file for Iceberg metadata access"
        => private_source(Extension, Some(S3_ENABLED))
        => binding(Binding::S3);
    ICEBERG_DATA_SCOPE_FILE, ALL, Supported(NonEmptyText), Unavailable, Frozen,
        "Literal scope file for Iceberg data access"
        => private_source(Extension, Some(S3_ENABLED))
        => binding(Binding::S3);
    ADD_FILES_ENABLED, ALL, Supported(Boolean), Trino("false"), Role(Fe),
        "Enable the add_files procedure"
        => canonicalize(Canonicalization::Boolean);
    MAX_PARTITIONS_PER_WRITER, ALL, Supported(Text), Trino("100"), Role(Fe),
        "Maximum partitions per Iceberg writer";
    TARGET_MAX_FILE_SIZE, ALL, Supported(ValueSyntax::DataSize), Trino("1GB"), Role(Fe),
        "Target size of Iceberg data files";
    EXPIRE_SNAPSHOTS_MIN_RETENTION, ALL, Supported(Duration), Trino("7d"), Role(Fe),
        "Minimum snapshot expiration retention";
    REMOVE_ORPHAN_FILES_MIN_RETENTION, ALL, Supported(Duration), Trino("7d"), Role(Fe),
        "Minimum orphan file retention";
    INCREMENTAL_REFRESH_ENABLED, ALL, Supported(Boolean), Fixed("true"), Role(Fe),
        "Enable incremental materialized-view refresh";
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
    "fs.cache.enabled", ALL, Supported(Boolean), Fixed("false"), Role(Both),
        "Trino filesystem caching must remain disabled"
        => disabled_capability("Provide an equivalent catalog filesystem cache", Binding::Core);
    "s3.security-mapping.enabled", ALL, Supported(Boolean), Fixed("false"), Role(Both),
        "Trino S3 security mapping must remain disabled"
        => disabled_capability("Provide an equivalent role-local S3 security mapping", Binding::S3);
    "iceberg.security", ALL, Supported(Enum(&["ALLOW_ALL"])), Fixed("ALLOW_ALL"), Role(Both),
        "Catalog security mode supports ALLOW_ALL"
        => check(Check::AllowAll, Canonicalization::Unchanged);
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
    InvalidTrinoCatalogType,
    InvalidHadoopCatalogType,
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
            Self::Undeclared => "is not declared by the Iceberg provider",
            Self::InactiveProfile => "is not applicable to the selected Iceberg profile",
            Self::RequiresHive => "requires HIVE_METASTORE",
            Self::RequiresTrinoCatalogType => "requires REST or HIVE_METASTORE",
            Self::InvalidTrinoCatalogType => "unsupported Trino Iceberg catalog type",
            Self::InvalidHadoopCatalogType => "expected Hadoop catalog type",
            Self::InvalidBoolean => "requires true or false",
            Self::UnsupportedCapability => "enables an unsupported capability",
            Self::UnsupportedIcebergSecurity => "only supports ALLOW_ALL",
            Self::UnsupportedRestSecurity => "supports NONE or OAUTH2",
            Self::UnsupportedRestSession => "only supports NONE",
            Self::VendingRequiresS3 => "requires fs.s3.enabled=true",
        })
    }
}

impl std::error::Error for Rejection {}

fn catalog_kind_label(kind: IcebergCatalogKind) -> &'static str {
    match kind {
        IcebergCatalogKind::Hive => "HIVE_METASTORE",
        IcebergCatalogKind::Hadoop => "HADOOP",
        IcebergCatalogKind::Rest => "REST",
    }
}

fn canonical_catalog_type(value: &str, proprietary: bool) -> Result<&'static str, Rejection> {
    if proprietary {
        parse_enum(value, HADOOP_CATALOG_KINDS).map_err(|_| Rejection::InvalidHadoopCatalogType)
    } else {
        parse_enum(value, TRINO_CATALOG_KINDS).map_err(|_| Rejection::InvalidTrinoCatalogType)
    }
}

/// Interpret the catalog type before choosing the role's active Trino profile.
pub fn catalog_kind(
    value: Option<&str>,
    proprietary: bool,
) -> Result<IcebergCatalogKind, Rejection> {
    match (value, proprietary) {
        (None, true) => Err(Rejection::InvalidHadoopCatalogType),
        (None, false) => Ok(IcebergCatalogKind::Hive),
        (Some(value), true) => {
            canonical_catalog_type(value, true)?;
            Ok(IcebergCatalogKind::Hadoop)
        }
        (Some(value), false) => {
            match canonical_catalog_type(value, false)
                .map_err(|_| Rejection::RequiresTrinoCatalogType)?
            {
                "REST" => Ok(IcebergCatalogKind::Rest),
                "HIVE_METASTORE" => Ok(IcebergCatalogKind::Hive),
                _ => Err(Rejection::RequiresTrinoCatalogType),
            }
        }
    }
}

pub fn rest_oauth2(value: &str) -> Result<bool, Rejection> {
    parse_enum(value, REST_SECURITY_VALUES)
        .map(|authentication| authentication == "OAUTH2")
        .map_err(|_| Rejection::UnsupportedRestSecurity)
}

fn boolean(value: &str) -> Result<bool, Rejection> {
    parse_boolean(value).map_err(|_| Rejection::InvalidBoolean)
}

/// Check restrictions needed while binding the role's profile. The Provider's
/// existing deployment preflight still validates the resulting typed inputs.
pub fn validate(key: &str, value: &str, profile: Profile) -> Result<(), Rejection> {
    let row = rule(key).ok_or(Rejection::Undeclared)?;
    if let RoleUse::Inactive { rejection, .. } = row.role_use(profile) {
        return Err(rejection);
    }
    match row.check {
        Check::ProviderPreflight => Ok(()),
        Check::CatalogType => {
            catalog_kind(Some(value), profile.kind == IcebergCatalogKind::Hadoop).map(|_| ())
        }
        Check::Boolean => boolean(value).map(|_| ()),
        Check::DisabledCapability if boolean(value)? => Err(Rejection::UnsupportedCapability),
        Check::DisabledCapability => Ok(()),
        Check::AllowAll => parse_enum(value, &["ALLOW_ALL"])
            .map(|_| ())
            .map_err(|_| Rejection::UnsupportedIcebergSecurity),
        Check::RestSecurity => rest_oauth2(value).map(|_| ()),
        Check::RestSession => parse_enum(value, REST_SESSION_VALUES)
            .map(|_| ())
            .map_err(|_| Rejection::UnsupportedRestSession),
        Check::Vending if boolean(value)? && !profile.s3_enabled => {
            Err(Rejection::VendingRequiresS3)
        }
        Check::Vending => Ok(()),
    }
}

/// Canonicalize a public literal before hashing, using the original
/// configuration rules. Invalid literals without an early check are kept for
/// validation after role binding, and unlisted inputs remain byte-exact.
pub fn normalize_definition_literal<'a>(
    key: &str,
    value: &'a str,
    proprietary: bool,
) -> Result<&'a str, Rejection> {
    let normalization = rule(key).map_or(Canonicalization::Unchanged, |row| row.canonicalization);
    Ok(match normalization {
        Canonicalization::Unchanged => value,
        Canonicalization::CatalogType => canonical_catalog_type(value, proprietary)?,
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
        Canonicalization::RestSecurity => parse_enum(value, REST_SECURITY_VALUES).unwrap_or(value),
        Canonicalization::RestSession => parse_enum(value, REST_SESSION_VALUES).unwrap_or(value),
    })
}

/// Defaults included in the static definition identity. A selector containing
/// an unexpanded reference cannot activate conditional defaults.
pub fn digest_defaults(
    kind: Option<IcebergCatalogKind>,
    s3_enabled: bool,
    oauth2: bool,
) -> impl Iterator<Item = (&'static str, &'static str)> {
    let rest = kind == Some(IcebergCatalogKind::Rest);
    RULES.iter().filter_map(move |row| {
        let include = match row.digest_default {
            DigestDefault::None => false,
            DigestDefault::Always => true,
            DigestDefault::S3 => s3_enabled,
            DigestDefault::Rest => rest,
            DigestDefault::RestOAuth2 => rest && oauth2,
        };
        match (include, row.declaration.default) {
            (true, Trino(value) | Fixed(value)) => Some((row.declaration.key, value)),
            _ => None,
        }
    })
}
