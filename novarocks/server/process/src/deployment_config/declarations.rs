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

use std::collections::BTreeMap;
use std::fmt;
use std::sync::OnceLock;

use novarocks_cluster_types::ClusterRole;
pub use novarocks_config_declaration::{
    CatalogDeclarationSet, CatalogPropertyDeclaration, Component, DeclarationSet, DefaultPolicy,
    FilePurpose, Impact, Policy, PropertyDeclaration, Recovery, Role, Roles, ValueSyntax,
};
use serde::{Deserialize, Deserializer};

use super::report::DiagnosticKind;
use super::resource::ProtectionKey;

pub(crate) const SERVER: Component = Component {
    name: "novarocks-server-process",
    issue: None,
};

pub(crate) const DISCOVERY_URI: &str = "discovery.uri";

pub(crate) const fn role_of(role: ClusterRole) -> Role {
    match role {
        ClusterRole::Coordinator => Role::Fe,
        ClusterRole::Worker => Role::Be,
    }
}

pub(crate) const fn roles_include(roles: Roles, role: ClusterRole) -> bool {
    roles.includes(role_of(role))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistryError {
    InvalidInventory,
    InvalidDeclaration(&'static str),
    DuplicateDeclaration(&'static str),
}

impl fmt::Display for RegistryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInventory => {
                formatter.write_str("Invalid embedded Trino 484 configuration inventory")
            }
            Self::InvalidDeclaration(key) => {
                write!(formatter, "Invalid declaration for property {key:?}")
            }
            Self::DuplicateDeclaration(key) => {
                write!(formatter, "Duplicate declaration for property {key:?}")
            }
        }
    }
}

impl std::error::Error for RegistryError {}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub(super) enum Domain {
    Server,
    Node,
    Catalog,
    Log,
}

impl Domain {
    pub(super) fn of(purpose: FilePurpose) -> Option<Self> {
        match purpose {
            FilePurpose::Node => Some(Self::Node),
            FilePurpose::Server => Some(Self::Server),
            FilePurpose::Catalog => Some(Self::Catalog),
            FilePurpose::Logging => Some(Self::Log),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
pub(super) struct Profile {
    pub(super) id: String,
    pub(super) complete: bool,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(super) enum KeyKind {
    Canonical,
    Legacy,
    Defunct,
}

#[derive(Deserialize)]
pub(super) struct InventoryKey {
    pub(super) domain: Domain,
    pub(super) binding_class: String,
    pub(super) spelling: String,
    pub(super) canonical: Option<String>,
    pub(super) kind: KeyKind,
    pub(super) sensitive: bool,
    pub(super) legacy_setter: Option<String>,
    pub(super) profiles: Vec<String>,
    pub(super) trino_default: Option<String>,
}

impl InventoryKey {
    pub(super) fn applies_to(&self, profile: &str) -> bool {
        self.profiles.is_empty() || self.profiles.iter().any(|value| value == profile)
    }
}

#[derive(Deserialize)]
pub(super) struct PluginFile {
    pub(super) id: String,
    pub(super) default_path: Option<String>,
    pub(super) path_key: Option<String>,
    pub(super) path_selection: PathSelection,
    pub(super) roles: Vec<TrinoRole>,
    pub(super) activation: PluginActivation,
    #[serde(deserialize_with = "deserialize_impact")]
    pub(super) impact: Impact,
    pub(super) owner: String,
    pub(super) selector: Option<PluginSelector>,
    pub(super) source: String,
}

fn deserialize_impact<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Impact, D::Error> {
    let text = String::deserialize(deserializer)?;
    match text.as_str() {
        "performance" => Ok(Impact::Performance),
        "observability" => Ok(Impact::Observability),
        "security" => Ok(Impact::Security),
        "result-semantics" => Ok(Impact::Result),
        "persistence" => Ok(Impact::Persistence),
        "resource-protection" => Ok(Impact::ResourceProtection),
        "unclassified" => Ok(Impact::Unclassified),
        _ => Err(serde::de::Error::custom("Unknown deployment impact")),
    }
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub(super) enum PathSelection {
    Fixed,
    ReplaceNonemptyList,
    ReplaceList,
    ReplaceSingle,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub(super) enum PluginActivation {
    OptionalDefault,
    RequiredWhenSelected,
    ExplicitOnly,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub(super) enum TrinoRole {
    Coordinator,
    Worker,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub(super) enum PluginSelector {
    PasswordRequired,
    HeaderRequired,
    CertificateRequired,
    DynamicCatalog,
    SpoolingEnabled,
}

#[derive(Deserialize)]
pub(super) struct Inventory {
    schema_version: u32,
    pub(super) profiles: Vec<Profile>,
    pub(super) keys: Vec<InventoryKey>,
    pub(super) plugin_files: Vec<PluginFile>,
}

impl Inventory {
    fn load() -> Result<Self, RegistryError> {
        let inventory: Self = serde_json::from_str(include_str!("trino_484_keys.json"))
            .map_err(|_| RegistryError::InvalidInventory)?;
        if inventory.schema_version != 1 {
            return Err(RegistryError::InvalidInventory);
        }
        for key in &inventory.keys {
            let profiles_exist = key
                .profiles
                .iter()
                .all(|id| inventory.profiles.iter().any(|profile| &profile.id == id));
            if !profiles_exist {
                return Err(RegistryError::InvalidInventory);
            }
            if key.kind == KeyKind::Legacy {
                let target = key
                    .canonical
                    .as_deref()
                    .ok_or(RegistryError::InvalidInventory)?;
                if !inventory.keys.iter().any(|candidate| {
                    candidate.domain == key.domain
                        && candidate.kind == KeyKind::Canonical
                        && candidate.spelling == target
                        && key
                            .profiles
                            .iter()
                            .all(|profile| candidate.applies_to(profile))
                }) {
                    return Err(RegistryError::InvalidInventory);
                }
            }
        }
        Ok(inventory)
    }

    pub(super) fn keys_for<'a>(
        &'a self,
        domain: Domain,
        spelling: &'a str,
    ) -> impl Iterator<Item = &'a InventoryKey> + 'a {
        self.keys
            .iter()
            .filter(move |key| key.domain == domain && key.spelling == spelling)
    }

    pub(super) fn complete(&self, profile: &str) -> bool {
        self.profiles
            .iter()
            .any(|entry| entry.id == profile && entry.complete)
    }
}

pub struct DeclarationRegistry {
    pub(super) upstream: &'static Inventory,
    declarations: BTreeMap<FilePurpose, BTreeMap<&'static str, &'static PropertyDeclaration>>,
    catalog_sets: BTreeMap<&'static str, CatalogDeclarationSet>,
}

impl DeclarationRegistry {
    pub(crate) fn trino_484() -> Result<&'static Self, RegistryError> {
        static INVENTORY: OnceLock<Result<Inventory, RegistryError>> = OnceLock::new();
        static REGISTRY: OnceLock<Result<DeclarationRegistry, RegistryError>> = OnceLock::new();
        REGISTRY
            .get_or_init(|| {
                let upstream = INVENTORY
                    .get_or_init(Inventory::load)
                    .as_ref()
                    .map_err(|error| *error)?;
                Self::compose(
                    upstream,
                    &[DECLARATIONS],
                    &[
                        novarocks_iceberg::catalog_config::declarations::DECLARATIONS,
                        novarocks_paimon::role_binding::DECLARATIONS,
                        novarocks_mysql::config::DECLARATIONS,
                    ],
                )
            })
            .as_ref()
            .map_err(|error| *error)
    }

    fn compose(
        upstream: &'static Inventory,
        sets: &[DeclarationSet],
        catalogs: &[CatalogDeclarationSet],
    ) -> Result<Self, RegistryError> {
        let mut declarations = BTreeMap::<_, BTreeMap<_, _>>::new();
        for declaration in sets.iter().flat_map(|set| set.properties) {
            let known = match Domain::of(declaration.purpose) {
                Some(domain) if domain != Domain::Log => upstream
                    .keys_for(domain, declaration.key)
                    .find(|key| key.kind == KeyKind::Canonical),
                _ => None,
            };
            let recognized = known.is_some()
                || declaration.purpose == FilePurpose::Sidecar
                || (declaration.purpose == FilePurpose::Plugin
                    && (super::plugins::security_property(declaration.key)
                        || super::cache_managers::is_property(declaration.key)));
            let valid_owner = !declaration.owner.name.is_empty()
                && (!declaration.policy.needs_recovery()
                    || declaration
                        .recovery
                        .is_some_and(|recovery| !recovery.0.is_empty()));
            if !recognized
                || !valid_owner
                || declaration.key.is_empty()
                || !declaration.policy.is_valid()
                || known.is_some_and(|key| key.sensitive && !declaration.sensitive)
            {
                return Err(RegistryError::InvalidDeclaration(declaration.key));
            }
            if declarations
                .entry(declaration.purpose)
                .or_default()
                .insert(declaration.key, declaration)
                .is_some()
            {
                return Err(RegistryError::DuplicateDeclaration(declaration.key));
            }
        }
        let mut catalog_sets = BTreeMap::new();
        for catalog in catalogs {
            let mut keys = std::collections::BTreeSet::new();
            if catalog.connector.is_empty() || catalog.owner.name.is_empty() {
                return Err(RegistryError::InvalidDeclaration(catalog.connector));
            }
            for entry in catalog.properties {
                if !keys.insert(entry.key) {
                    return Err(RegistryError::DuplicateDeclaration(entry.key));
                }
                let sensitive_upstream = upstream.keys_for(Domain::Catalog, entry.key).any(|key| {
                    key.kind == KeyKind::Canonical
                        && key.sensitive
                        && (key.profiles.is_empty()
                            || key.profiles.iter().any(|profile| {
                                profile
                                    .strip_prefix(catalog.connector)
                                    .is_some_and(|suffix| suffix.starts_with('-'))
                            }))
                });
                if entry.key.is_empty()
                    || entry.owner.name.is_empty()
                    || !entry.policy.is_valid()
                    || (entry.policy.needs_recovery()
                        && entry.recovery.is_none_or(|recovery| recovery.0.is_empty()))
                    || (sensitive_upstream && !entry.sensitive)
                {
                    return Err(RegistryError::InvalidDeclaration(entry.key));
                }
            }
            if catalog_sets.insert(catalog.connector, *catalog).is_some() {
                return Err(RegistryError::DuplicateDeclaration(catalog.connector));
            }
        }
        Ok(Self {
            upstream,
            declarations,
            catalog_sets,
        })
    }

    pub(super) fn declaration(
        &self,
        purpose: FilePurpose,
        key: &str,
    ) -> Option<PropertyDeclaration> {
        self.declarations
            .get(&purpose)?
            .get(key)
            .map(|declaration| **declaration)
    }

    pub(super) fn catalog_owner(&self, connector: &str) -> Option<Component> {
        self.catalog_sets
            .get(connector)
            .map(|catalog| catalog.owner)
    }

    pub(super) fn catalog_declarations(&self) -> impl Iterator<Item = &CatalogDeclarationSet> {
        self.catalog_sets.values()
    }

    pub(super) fn catalog_declaration(
        &self,
        connector: &str,
        key: &str,
    ) -> Option<&'static CatalogPropertyDeclaration> {
        self.catalog_sets
            .get(connector)?
            .properties
            .iter()
            .find(|entry| entry.key == key)
    }

    pub(super) fn public_declaration(&self, key: &str) -> Option<PropertyDeclaration> {
        self.declaration(FilePurpose::Node, key)
            .or_else(|| self.declaration(FilePurpose::Server, key))
    }
}

/// Get the exact declaration for an owner-authored key.
pub(crate) fn declared(purpose: FilePurpose, key: &str) -> &'static PropertyDeclaration {
    DECLARATIONS
        .properties
        .iter()
        .find(|row| row.purpose == purpose && row.key == key)
        .unwrap_or_else(|| panic!("Missing Server declaration for {purpose:?} property {key}"))
}

pub(crate) fn public_declaration(key: &str) -> &'static PropertyDeclaration {
    DECLARATIONS
        .properties
        .iter()
        .find(|row| {
            matches!(row.purpose, FilePurpose::Node | FilePurpose::Server) && row.key == key
        })
        .unwrap_or_else(|| panic!("Missing Server declaration for public property {key}"))
}

use DefaultPolicy::{DerivedByOwner, Fixed, Required, Trino, Unavailable};
use FilePurpose::{Node, Plugin, Server, Sidecar};
use Policy::{AcceptedNoEffect, Resource, Supported};
use Roles::{Be, Both, Fe};
use ValueSyntax::{Boolean, DataSize, Duration, Enum, List, NonEmptyText, Text};

macro_rules! role_inputs {
    (@sensitive) => { false };
    (@sensitive $sensitive:expr) => { $sensitive };
    (@recovery) => { None };
    (@recovery $recovery:expr) => { Some(Recovery($recovery)) };
    ($( $purpose:ident, $key:expr, $roles:ident, $policy:expr, $default:expr,
        $description:literal $(, $sensitive:expr)? $(=> $recovery:literal)? ;)*) => {
        &[$(PropertyDeclaration {
            purpose: $purpose,
            key: $key,
            roles: $roles,
            policy: $policy,
            default: $default,
            sensitive: role_inputs!(@sensitive $($sensitive)?),
            session_property: None,
            description: $description,
            owner: SERVER,
            recovery: role_inputs!(@recovery $($recovery)?),
        }),*]
    };
}

pub(crate) const DECLARATIONS: DeclarationSet = DeclarationSet {
    owner: SERVER,
    properties: role_inputs! {
    Server, "web-ui.enabled", Fe, Supported(Boolean), DerivedByOwner("Installed web UI files"),
        "Serve the installed web UI";
    Server, "web-ui.authentication.type", Fe, Supported(Enum(&["FORM", "INSECURE", "FIXED", "JWT", "OAUTH2"])), DerivedByOwner("SQL authentication methods"),
        "Web UI authentication";
    Server, "web-ui.user", Fe, Supported(NonEmptyText), Unavailable,
        "Fixed web UI identity";
    Server, "web-ui.session-timeout", Fe, Supported(Duration), Trino("1d"),
        "Web UI session lifetime";
    Server, "web-ui.shared-secret", Fe, Supported(NonEmptyText), Unavailable,
        "Web UI session signing secret", true;
    Plugin, "cache-manager.name", Both, Supported(Enum(&["memory", "alluxio"])), Required,
        "Cache manager selected by literal name";
    Plugin, "fs.cache.directories", Both, Supported(List), Required,
        "Absolute local cache directories in capacity order";
    Plugin, "fs.cache.max-sizes", Both, Supported(List), Trino(""),
        "One data size per directory, mutually exclusive with disk usage percentages";
    Plugin, "fs.cache.max-disk-usage-percentages", Both, Supported(List), Trino(""),
        "One integer from 0 to 100 per directory, based on total filesystem space";
    Plugin, "fs.cache.page-size", Both, Supported(DataSize), Trino("1MB"),
        "Size of a cache page, from 64kB to 15MB";
    Plugin, "fs.cache.ttl", Both, Supported(Duration), Trino("7d"),
        "Time to retain a disk page, rounded to seconds";
    Plugin, "fs.memory-cache.max-size", Both, Supported(DataSize), DerivedByOwner("Process memory bound divided by 50"),
        "Total retained cache weight, defaulting to two percent of the process memory bound";
    Plugin, "fs.memory-cache.max-content-length", Both, Supported(DataSize), Trino("8MB"),
        "Largest eligible whole metadata file, up to 15MB";
    Plugin, "fs.memory-cache.ttl", Both, Supported(Duration), Trino("1h"),
        "Time to retain a file after insertion";
    Plugin, "access-control.name", Both, Supported(Enum(&["default", "allow-all", "read-only", "file"])), Required,
        "System access control implementation";
    Plugin, "security.config-file", Both, Supported(NonEmptyText), Required,
        "Authorization JSON file or URL", true;
    Plugin, "security.json-pointer", Both, Supported(Text), Trino(""),
        "JSON Pointer to the authorization rules";
    Plugin, "security.refresh-period", Both, Supported(Duration), Unavailable,
        "Authorization rules refresh interval";
    Plugin, "password-authenticator.name", Both, Supported(Enum(&["file", "ldap"])), Required,
        "PASSWORD authenticator implementation";
    Plugin, "ldap.url", Both, Supported(NonEmptyText), Required,
        "Space-separated LDAP directory addresses", true;
    Plugin, "ldap.allow-insecure", Both, Supported(Boolean), Trino("false"),
        "Allow plaintext LDAP";
    Plugin, "ldap.ignore-referrals", Both, Supported(Boolean), Trino("false"),
        "Ignore directory referrals";
    Plugin, "ldap.user-bind-pattern", Both, Supported(Text), Unavailable,
        "Ordered direct bind templates", true;
    Plugin, "ldap.user-base-dn", Both, Supported(Text), Unavailable,
        "Directory search base", true;
    Plugin, "ldap.group-auth-pattern", Both, Supported(NonEmptyText), Unavailable,
        "Login qualification filter", true;
    Plugin, "ldap.bind-dn", Both, Supported(NonEmptyText), Unavailable,
        "Service account DN", true;
    Plugin, "ldap.bind-password", Both, Supported(NonEmptyText), Unavailable,
        "Service account credential", true;
    Plugin, "ldap.timeout.connect", Both, Supported(Duration), Trino("1m"),
        "Connection and bind timeout";
    Plugin, "ldap.timeout.read", Both, Supported(Duration), Trino("1m"),
        "Search read timeout";
    Plugin, "ldap.cache-ttl", Both, Supported(Duration), Trino("1h"),
        "Successful login cache lifetime";
    Plugin, "ldap.ssl.keystore.path", Both, Supported(NonEmptyText), Unavailable,
        "LDAP client certificate in a PEM, JKS or PKCS#12 file", true;
    Plugin, "ldap.ssl.truststore.path", Both, Supported(NonEmptyText), Unavailable,
        "Trusted LDAP certificates in a PEM, JKS or PKCS#12 file", true;
    Plugin, "ldap.ssl.keystore.password", Both, Supported(Text), Unavailable,
        "Password of the LDAP client certificate file", true;
    Plugin, "ldap.ssl.truststore.password", Both, Supported(Text), Unavailable,
        "Password of the trusted LDAP certificate file", true;
    Plugin, "group-provider.name", Both, Supported(Enum(&["file", "ldap"])), Required,
        "Group provider implementation";
    Plugin, "ldap.admin-user", Both, Supported(Text), Required,
        "DN that looks up LDAP groups, empty for anonymous access", true;
    Plugin, "ldap.admin-password", Both, Supported(Text), Required,
        "Password of the DN that looks up LDAP groups", true;
    Plugin, "ldap.user-search-filter", Both, Supported(Text), Trino("(uid={0})"),
        "Filter that finds the user entry, with {0} as the user name", true;
    Plugin, "ldap.group-name-attribute", Both, Supported(Text), Trino("cn"),
        "Attribute that names a group";
    Plugin, "ldap.use-group-filter", Both, Supported(Boolean), Trino("false"),
        "Search group entries instead of reading the user entry";
    Plugin, "ldap.user-member-of-attribute", Both, Supported(NonEmptyText), Trino("memberOf"),
        "User attribute that lists group DNs";
    Plugin, "ldap.group-base-dn", Both, Supported(Text), Unavailable,
        "Group search base, required with ldap.use-group-filter", true;
    Plugin, "ldap.group-search-filter", Both, Supported(Text), Unavailable,
        "Additional filter for group entries", true;
    Plugin, "ldap.group-search-member-attribute", Both, Supported(Text), Trino("member"),
        "Group attribute that lists member DNs";
    Plugin, "file.password-file", Both, Supported(NonEmptyText), Required,
        "Password hash file", true;
    Plugin, "file.group-file", Both, Supported(NonEmptyText), Required,
        "Group membership file", true;
    Plugin, "file.refresh-period", Both, Supported(Duration), Trino("5s"),
        "Password or group file refresh interval (minimum 1ms)";
    Plugin, "file.auth-token-cache.max-size", Both, Supported(Text), Trino("1000"),
        "Cached results per password file generation (0 disables)";
    Plugin, "group-provider.group-case", Both, Supported(Enum(&["KEEP", "LOWER", "UPPER"])), Trino("KEEP"),
        "Group name normalization";
    Node, "node.data-dir", Both, Supported(NonEmptyText), Unavailable,
        "Launcher data directory";
    Node, "node.environment", Both, Supported(NonEmptyText), Required,
        "Deployment environment";
    Node, "node.id", Both, Supported(NonEmptyText), Unavailable,
        "Deployment node identity";
    Node, "node.bind-ip", Both, Supported(NonEmptyText), Unavailable,
        "Address for role listeners";
    Node, "node.internal-address", Both, Supported(NonEmptyText), Unavailable,
        "Address advertised by the role";
    Node, "node.internal-address-source", Both, Supported(Enum(&["IP", "HOSTNAME", "FQDN", "IP_ENCODED_AS_HOSTNAME"])), Trino("IP"),
        "Automatic node address source";
    Node, "node.prefer-ipv6-address", Both, Supported(Boolean), Unavailable,
        "Preferred address family";
    Server, "coordinator", Both, Supported(Boolean), Trino("true"),
        "Trino role checked against the selected NovaRocks role";
    Server, "node-scheduler.include-coordinator", Fe, AcceptedNoEffect(Impact::Performance), Trino("true"),
        "Trino coordinator scheduling preference";
    Server, "node-scheduler.cache-preferred-hosts-count", Fe, Supported(Text), Trino("2"),
        "Number of preferred workers per split cache key, from 1 to 2147483647";
    Server, "node-scheduler.optimized-local-scheduling", Both, Supported(Boolean), Trino("true"),
        "Prefer local workers for eligible splits on the coordinator, with no effect on workers";
    Server, "http-server.http.enabled", Both, Supported(Boolean), Trino("true"),
        "Enable the primary HTTP listener";
    Server, "http-server.http.port", Both, Supported(Text), Trino("8080"),
        "Role HTTP port, with zero selecting an ephemeral port";
    Server, "http-server.https.enabled", Both, Supported(Boolean), Trino("false"),
        "Enable the primary HTTPS listener";
    Server, "http-server.https.port", Both, Supported(Text), Trino("8443"),
        "Role HTTPS port, with zero selecting an ephemeral port";
    Server, "http-server.https.keystore.path", Both, Supported(NonEmptyText), Unavailable,
        "PEM certificate chain and matching unencrypted PKCS#1 or PKCS#8 private key", true;
    Server, "http-server.https.ssl-context.refresh-time", Both, Supported(Duration), Trino("1m"),
        "HTTPS PEM refresh interval";
    Server, "http-server.net.max-idle-time", Both, Supported(Duration), Trino("200s"),
        "HTTP and HTTPS connection idle timeout";
    Server, "http-server.process-forwarded", Both, Supported(Enum(&["REJECT", "IGNORE", "ACCEPT", "true", "false"])), Trino("REJECT"),
        "Policy for forwarded request headers";
    Server, "http-server.authentication.type", Both, Supported(List), Trino("insecure"),
        "Ordered authentication methods for effective HTTPS";
    Server, "http-server.authentication.allow-insecure-over-http", Both, Supported(Boolean), DerivedByOwner("Trino HTTPS, forwarded mode and authentication methods"),
        "Whether HTTP self-identification is permitted";
    Server, "http-server.authentication.insecure.user-mapping.pattern", Both, Supported(Text), Unavailable,
        "INSECURE identity mapping pattern", true;
    Server, "http-server.authentication.insecure.user-mapping.file", Both, Supported(NonEmptyText), Unavailable,
        "INSECURE identity mapping rules", true;
    Server, "http-server.authentication.password.user-mapping.pattern", Both, Supported(Text), Unavailable,
        "PASSWORD identity mapping pattern", true;
    Server, "http-server.authentication.password.user-mapping.file", Both, Supported(NonEmptyText), Unavailable,
        "PASSWORD identity mapping rules", true;
    Server, "http-server.authentication.oauth2.issuer", Fe, Supported(Text), Required,
        "OAuth2 Provider issuer", true;
    Server, "http-server.authentication.oauth2.client-id", Fe, Supported(Text), Required,
        "OAuth2 Coordinator client identifier", true;
    Server, "http-server.authentication.oauth2.client-secret", Fe, Supported(Text), Required,
        "OAuth2 Coordinator client secret", true;
    Server, "http-server.authentication.oauth2.state-key", Fe, Supported(Text), Unavailable,
        "OAuth2 State signing secret", true;
    Server, "http-server.authentication.oauth2.challenge-timeout", Fe, Supported(Duration), Trino("15m"),
        "OAuth2 Authorization challenge lifetime";
    Server, "http-server.authentication.oauth2.domain-hint", Fe, Supported(Text), Unavailable,
        "OAuth2 Account selection domain";
    Server, "http-server.authentication.oauth2.refresh-tokens", Fe, Supported(Boolean), Trino("false"),
        "OAuth2 Enable refresh tokens for interactive login";
    Server, "http-server.authentication.oauth2.refresh-tokens.secret-key", Fe, Supported(Text), Unavailable,
        "OAuth2 Base64 AES key for issued tokens", true;
    Server, "http-server.authentication.oauth2.refresh-tokens.issued-token.timeout", Fe, Supported(Duration), Trino("1h"),
        "OAuth2 Lifetime of each issued token";
    Server, "http-server.authentication.oauth2.refresh-tokens.issued-token.issuer", Fe, Supported(NonEmptyText), Trino("Trino_coordinator"),
        "OAuth2 Issuer prefix for versioned coordinator tokens";
    Server, "http-server.authentication.oauth2.refresh-tokens.issued-token.audience", Fe, Supported(NonEmptyText), Trino("Trino_coordinator"),
        "OAuth2 Audience for coordinator tokens";
    Server, "http-server.authentication.oauth2.oidc.discovery", Fe, Supported(Boolean), Trino("true"),
        "OAuth2 Discover OpenID Connect endpoints";
    Server, "http-server.authentication.oauth2.oidc.discovery.timeout", Fe, Supported(Duration), Trino("30s"),
        "OAuth2 Discovery retry window";
    Server, "http-server.authentication.oauth2.oidc.use-userinfo-endpoint", Fe, Supported(Boolean), Trino("true"),
        "OAuth2 Use the discovered or explicit UserInfo endpoint";
    Server, "http-server.authentication.oauth2.auth-url", Fe, Supported(Text), Unavailable,
        "OAuth2 Authorization endpoint", true;
    Server, "http-server.authentication.oauth2.token-url", Fe, Supported(Text), Unavailable,
        "OAuth2 Token endpoint", true;
    Server, "http-server.authentication.oauth2.jwks-url", Fe, Supported(Text), Unavailable,
        "OAuth2 Public signing key endpoint", true;
    Server, "http-server.authentication.oauth2.userinfo-url", Fe, Supported(Text), Unavailable,
        "OAuth2 UserInfo endpoint", true;
    Server, "http-server.authentication.oauth2.end-session-url", Fe, Supported(Text), Unavailable,
        "OAuth2 Static end session endpoint", true;
    Server, "http-server.authentication.oauth2.access-token-issuer", Fe, Supported(Text), Unavailable,
        "OAuth2 Expected access token issuer", true;
    Server, "http-server.authentication.oauth2.scopes", Fe, Supported(List), Trino("openid"),
        "OAuth2 Requested scopes";
    Server, "http-server.authentication.oauth2.principal-field", Fe, Supported(Text), Trino("sub"),
        "OAuth2 User identity claim";
    Server, "http-server.authentication.oauth2.user-mapping.file", Fe, Supported(NonEmptyText), Unavailable,
        "OAuth2 User mapping rules", true;
    Server, "http-server.authentication.oauth2.user-mapping.pattern", Fe, Supported(Text), Unavailable,
        "OAuth2 User mapping pattern", true;
    Server, "http-server.authentication.oauth2.additional-audiences", Fe, Supported(List), Unavailable,
        "OAuth2 Additional trusted audiences";
    Server, "http-server.authentication.oauth2.jwt-type", Fe, Supported(Text), Unavailable,
        "OAuth2 Expected JWT type", true;
    Server, "http-server.authentication.oauth2.max-clock-skew", Fe, Supported(Duration), Trino("1m"),
        "OAuth2 Allowed clock skew";
    Server, "http-server.authentication.jwt.key-file", Both, Supported(NonEmptyText), Unavailable,
        "Verification key path, template or JWKS URL", true;
    Server, "http-server.authentication.jwt.principal-field", Both, Supported(NonEmptyText), Trino("sub"),
        "String principal claim", true;
    Server, "http-server.authentication.jwt.required-issuer", Both, Supported(NonEmptyText), Unavailable,
        "Required token issuer", true;
    Server, "http-server.authentication.jwt.required-audience", Both, Supported(NonEmptyText), Unavailable,
        "Required token audience", true;
    Server, "http-server.authentication.jwt.user-mapping.pattern", Both, Supported(NonEmptyText), Unavailable,
        "JWT identity mapping pattern", true;
    Server, "http-server.authentication.jwt.user-mapping.file", Both, Supported(NonEmptyText), Unavailable,
        "JWT identity mapping rules", true;
    Server, "management.user", Both, Supported(NonEmptyText), Unavailable,
        "Fixed management identity", true;
    Server, "management.user.https-enabled", Both, Supported(Boolean), Trino("false"),
        "Apply the fixed management identity to HTTPS";
    Server, DISCOVERY_URI, Both, Supported(List), Unavailable,
        "HTTP(S) discovery URI list; required for workers, optional on the coordinator";
    Server, "internal-communication.shared-secret", Both, Supported(NonEmptyText), Required,
        "Role-local deployment trust input for RPC and worker announcements", true;
    Server, "internal-communication.https.required", Both, Supported(Boolean), Trino("false"),
        "Whether public HTTPS is required for internal communication";
    Server, "internal-communication.https.keystore.path", Both, Policy::Unsupported(Impact::Security), Unavailable,
        "Internal HTTPS keystore is unsupported" => "Support internal TLS stores beyond automatic certificates";
    Server, "internal-communication.https.keystore.key", Both, Policy::Unsupported(Impact::Security), Unavailable,
        "Internal HTTPS keystore password is unsupported", true => "Support internal TLS stores beyond automatic certificates";
    Server, "internal-communication.https.truststore.path", Both, Policy::Unsupported(Impact::Security), Unavailable,
        "Internal HTTPS truststore is unsupported" => "Support internal TLS stores beyond automatic certificates";
    Server, "internal-communication.https.truststore.key", Both, Policy::Unsupported(Impact::Security), Unavailable,
        "Internal HTTPS truststore password is unsupported", true => "Support internal TLS stores beyond automatic certificates";
    Server, "catalog.management", Both, Supported(Enum(&["static", "dynamic"])), Trino("static"),
        "Role catalog management source";
    Server, "catalog.store", Fe, Supported(Enum(&["memory"])), Unavailable,
        "Dynamic catalog store used by the development coordinator";
    Server, "catalog.config-dir", Both, Supported(NonEmptyText), Trino("etc/catalog"),
        "Directory of public static catalog definitions";
    Server, "catalog.disabled-catalogs", Both, Supported(List), Unavailable,
        "Public catalog names omitted from the static batch";
    Server, "sql.forced-session-time-zone", Fe, Supported(NonEmptyText), Unavailable,
        "Forced time zone for SQL sessions";
    Server, "retry-policy", Fe, Supported(Enum(&["NONE"])), Trino("NONE"),
        "Only NONE is supported for statement execution";
    Server, "query.client.timeout", Fe, Supported(Duration), Trino("5m"),
        "Idle Trino statement client timeout";
    Server, "query.remote-task.max-error-duration", Fe, Supported(Duration), Trino("1m"),
        "Error window for remote task operations, status subscriptions, Root result reads and separate remote cleanup";
    Server, "task.client.timeout", Be, Supported(Duration), Trino("2m"),
        "Time without a live subscription or valid access before local abandonment";
    Server, "task.info.max-age", Be, Supported(Duration), Trino("5m"),
        "Time to keep the details of a finished Task for the web interface";
    Server, "task.info-update-interval", Fe, Supported(Duration), Trino("3s"),
        "Interval between diagnostic updates of a running Task";
    Server, "task.cpu-timer-enabled", Be, Supported(Boolean), Trino("true"),
        "Measure the CPU time of Tasks on this worker";
    Server, "task.per-operator-cpu-timer-enabled", Be, Supported(Boolean), Trino("true"),
        "Split measured CPU time by operator call";
    Server, "task.termination-timeout", Both, Supported(Duration), Trino("1m"),
        "Time to wait for local work to terminate before detaching it";
    Server, "task.concurrency", Both, Supported(Text), DerivedByOwner("Available processors, at least two"),
        "Local computation width request for this role";
    Server, "task.max-worker-threads", Both, Supported(Text), DerivedByOwner("Available processors"),
        "Driver threads on the worker, as a count or a multiple of available processors";
    Server, "task.max-drivers-per-task", Both, Supported(Text), Trino("2147483647"),
        "Maximum active scan splits per task on the worker";
    Server, "task.min-drivers", Both, AcceptedNoEffect(Impact::Performance), Unavailable,
        "Worker minimum driver target is not applied";
    Server, "task.min-drivers-per-task", Both, AcceptedNoEffect(Impact::Performance), Unavailable,
        "Per-task driver reservation is not applied";
    Server, "task.initial-splits-per-node", Both, AcceptedNoEffect(Impact::Performance), Unavailable,
        "Initial split target is not applied";
    Server, "task.split-concurrency-adjustment-interval", Both, AcceptedNoEffect(Impact::Performance), Unavailable,
        "Periodic split concurrency adjustment is not applied";
    Server, "shutdown.grace-period", Both, Supported(Duration), Trino("2m"),
        "Wait before and after in-flight work during a remote worker shutdown; no effect on the coordinator";
    Server, "query.max-run-time", Fe, Supported(Duration), Trino("100d"),
        "Total time of a query after its effective session is fixed";
    Server, "query.max-planning-time", Fe, Supported(Duration), Trino("10m"),
        "Time one planning segment of a query may take before the query fails";
    Server, "query-manager.required-workers", Fe, Supported(Text), Trino("1"),
        "Active workers a statement needs before it starts distributed work";
    Server, "query-manager.required-workers-max-wait", Fe, Supported(Duration), Trino("5m"),
        "Longest time a statement waits for the required active workers before it fails";
    Server, "query.max-concurrent-queries", Fe, Supported(Text), Trino("1000"),
        "Maximum running statements in the default global resource group";
    Server, "query.max-queued-queries", Fe, Supported(Text), Trino("5000"),
        "Maximum waiting statements in the default global resource group";
    Server, "query.max-history", Fe, Supported(Text), Trino("100"),
        "Number of completed queries retained before age-based expiration";
    Server, "query.min-expire-age", Fe, Supported(Duration), Trino("15m"),
        "Minimum age of a completed query eligible for expiration";
    Server, "query.reported-rule-stats-limit", Fe, Supported(Text), Trino("10"),
        "Optimizer rules listed in the details of a query, the slowest first";
    Server, "hide-inaccessible-columns", Fe, Supported(Boolean), Trino("false"),
        "Hide inaccessible columns in SELECT *";
    Server, "max-recursion-depth", Fe, Supported(Text), Trino("10"),
        "Maximum permitted recursive query depth";
    Server, "join-distribution-type", Fe, Supported(Enum(&["BROADCAST", "PARTITIONED", "AUTOMATIC"])), Trino("AUTOMATIC"),
        "Default distribution for eligible joins";
    Server, "join-max-broadcast-table-size", Fe, Supported(DataSize), Trino("100MB"),
        "Maximum estimated table size for automatic broadcast joins";
    Server, "optimizer.rewrite-filtering-semi-join-to-inner-join", Fe, Supported(Boolean), Trino("true"),
        "Use ordinary equality for eligible filtering IN subqueries";
    Server, "distributed-sort", Both, Supported(Boolean), Trino("true"),
        "Parallelize sort across multiple nodes";
    Server, "optimizer.skip-redundant-sort", Both, Supported(Boolean), Trino("true"),
        "Skip query ordering that no result or row count can observe";
    Server, "optimizer.optimize-top-n-ranking", Both, Supported(Boolean), Trino("true"),
        "Use TopN for eligible ordered rankings";
    Server, "optimizer.join-reordering-strategy", Fe, Supported(Enum(&["NONE", "ELIMINATE_CROSS_JOINS", "AUTOMATIC"])), Trino("AUTOMATIC"),
        "Default strategy for reordering joins";
    Server, "optimizer.max-reordered-joins", Fe, Supported(Text), Trino("8"),
        "Maximum number of joins reordered as one group";
    Server, "enable-dynamic-filtering", Fe, Supported(Boolean), Trino("true"),
        "Allow placement of dynamic filters in eligible queries";
    Server, "query.max-length", Fe, Supported(Text), Trino("1000000"),
        "Maximum SQL text length in UTF-16 code units";
    Server, "query.max-memory-per-node", Both, Resource(ProtectionKey::QueryMemoryPerNode.request()), Unavailable,
        "Logical-query memory protection per backend" => "Enforce the per-node query memory limit in the Worker memory pool";
    Server, "query.low-memory-killer.policy", Fe, Supported(Text), Trino("total-reservation-on-blocked-nodes"),
        "Choose the largest query reservation on blocked nodes or across all reporting nodes";
    Server, "query.max-memory", Fe, Resource(ProtectionKey::QueryUserMemory.request()), Unavailable,
        "Sampled whole-query user memory across current workers" => "Enforce query memory across execution processes";
    Server, "query.max-total-memory", Fe, Resource(ProtectionKey::QueryTotalMemory.request()), Unavailable,
        "Sampled whole-query total memory, currently equal to user memory" => "Enforce combined query and revocable memory across execution processes";
    Server, "memory.heap-headroom-per-node", Be, Resource(ProtectionKey::HeapHeadroom.request()), Unavailable,
        "Reserve for untracked allocations" => "Reserve process headroom outside governed capacity";
    Server, "task.max-local-exchange-buffer-size", Be, Supported(DataSize), Trino("128MB"),
        "Shared retained byte watermark per local exchange or fan-in queue";
    Server, "exchange.max-response-size", Be, Supported(DataSize), Trino("16MB"),
        "Preferred Exchange delivery size advertised by the receiving Worker";
    Server, "exchange.http-client.max-response-content-length", Be, Supported(DataSize), Trino("64MB"),
        "Maximum Exchange delivery protobuf length on the receiving Worker";
    Server, "exchange.max-buffer-size", Be, Supported(DataSize), Trino("32MB"),
        "Outstanding wire payload bytes per exchange receive instance";
    Server, "sink.max-buffer-size", Be, Supported(DataSize), Trino("32MB"),
        "Soft threshold in bytes for each Exchange output group and Root queue";
    Server, "driver.max-page-partitioning-buffer-size", Be, Supported(DataSize), Trino("32MB"),
        "Partitioned output buffer budget used to derive the byte target per destination";
    Server, "log.enable-console", Both, Supported(Boolean), Fixed("true"),
        "Console log output";
    Server, "log.path", Both, Supported(Text), Fixed("console"),
        "Console or rolling log destination";
    Server, "log.levels-file", Both, Supported(NonEmptyText), Unavailable,
        "File specifying levels of individual loggers";
    Server, "log.max-size", Both, Supported(DataSize), Trino("100MB"),
        "Maximum active log file size";
    Server, "log.max-total-size", Both, Supported(DataSize), Trino("1GB"),
        "Total log size including retained files";
    Server, "access-control.config-files", Both, Supported(List), Trino(""),
        "Selects access control files";
    Server, "cache-manager.config-files", Both, Supported(List), Trino(""),
        "Cache manager files loaded on this node";
    Server, "event-listener.config-files", Fe, Supported(List), Trino(""),
        "Selects event listener files";
    Server, "exchange-manager.config-file", Both, Supported(NonEmptyText), Unavailable,
        "Selects the exchange manager file";
    Server, "password-authenticator.config-files", Both, Supported(List), Trino("etc/password-authenticator.properties"),
        "Ordered password authenticator files";
    Server, "plugin.dir", Both, Policy::Unsupported(Impact::Security), Trino("plugin"),
        "Selects directories from which Trino loads plugin code" => "Use the connectors registered by NovaRocks";
    Sidecar, "novarocks.catalog.skip-catalogs", Both, Supported(Text), Fixed("[]"),
        "Literal catalog names skipped by NovaRocks";
    Sidecar, "novarocks.cluster.heartbeat-interval-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.cluster.heartbeat-timeout-retries", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.internal-communication.advertise-control-port", Be, Supported(Text), DerivedByOwner("Worker Control listen port"),
        "Advertised BE RPC control port";
    Sidecar, "novarocks.internal-communication.advertise-port", Be, Supported(Text), DerivedByOwner("Worker Data listen port"),
        "Advertised RPC port";
    Sidecar, "novarocks.internal-communication.bind-ip", Be, Supported(Text), Unavailable,
        "RPC bind address";
    Sidecar, "novarocks.internal-communication.control-port", Be, Supported(Text), Fixed("9081"),
        "Worker RPC Control listen port, default 9081";
    Sidecar, "novarocks.internal-communication.port", Be, Supported(Text), Fixed("9080"),
        "Worker RPC Data listen port, default 9080";
    Sidecar, "novarocks.internal-communication.tls.certificate-chain-path", Be, Supported(Text), Unavailable,
        "Worker RPC listener certificate chain path, required in PEM mode";
    Sidecar, "novarocks.internal-communication.tls.private-key-path", Be, Supported(Text), Unavailable,
        "Worker RPC listener private key path, required in PEM mode", true;
    Sidecar, "novarocks.internal-communication.tls.trust-roots-path", Both, Supported(Text), Unavailable,
        "RPC client trust roots path, required in PEM mode";
    Sidecar, "novarocks.internal-communication.transport", Both, Supported(Text), Fixed("h2c"),
        "RPC transport";
    Sidecar, "novarocks.public-source.http-server.http.port", Both, Supported(Text), Unavailable,
        "Authorize an exact whole-value reference for a published field";
    Sidecar, "novarocks.public-source.node.bind-ip", Both, Supported(Text), Unavailable,
        "Authorize an exact whole-value reference for a published field";
    Sidecar, "novarocks.public-source.node.environment", Both, Supported(Text), Unavailable,
        "Authorize an exact whole-value reference for a published field";
    Sidecar, "novarocks.public-source.node.id", Both, Supported(Text), Unavailable,
        "Authorize an exact whole-value reference for a published field";
    Sidecar, "novarocks.public-source.node.internal-address", Both, Supported(Text), Unavailable,
        "Authorize an exact whole-value reference for a published field";
    Sidecar, "novarocks.public-source.novarocks.internal-communication.bind-ip", Be, Supported(Text), Unavailable,
        "Authorize an exact whole-value reference for a published field";
    Sidecar, "novarocks.public-source.novarocks.internal-communication.control-port", Be, Supported(Text), Unavailable,
        "Authorize an exact whole-value reference for a published field";
    Sidecar, "novarocks.public-source.novarocks.internal-communication.port", Be, Supported(Text), Unavailable,
        "Authorize an exact whole-value reference for a published field";
    Sidecar, "novarocks.public-source.http-server.https.port", Both, Supported(Text), Unavailable,
        "Authorize an exact whole-value reference for a published field";
    Sidecar, "novarocks.runtime.catalog-bind-failed-retention-ms", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.catalog-bind-max-failed", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.catalog-bind-provider-max-concurrent", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.catalog-bind-provider-min-interval-ms", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.catalog-bind-transient-retry-cooldown-ms", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.catalog-materialization-attempt-timeout-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.catalog-materialization-max-inflight", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.catalog-materialization-retry-initial-backoff-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.catalog-materialization-retry-max-backoff-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.mv-rewrite-index-reconciliation-interval-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.catalog-prune-interval-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.catalog-prune-max-inflight", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.catalog-prune-rpc-timeout-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.connector-split-initial-dynamic-filter-wait-cap-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.coordination-runtime-worker-threads", Both, Supported(Text), DerivedByOwner("Available parallelism of this role"),
        "Coordination threads for this role. Zero selects available parallelism.";
    Sidecar, "novarocks.runtime.data-runtime-max-blocking-threads", Both, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.data-runtime-worker-threads", Both, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.exchange-transport-timeout-ms", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.execution-services.sink-io-max-blocking-threads", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.execution-services.sink-io-worker-threads", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.coordinator-workload.logical-rows-delivery-capacity", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.internal-communication-ingress.control-request-max-bytes", Both, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Bytes";
    Sidecar, "novarocks.runtime.internal-communication-ingress.control-response-max-bytes", Both, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Bytes";
    Sidecar, "novarocks.runtime.internal-communication-ingress.control-worker-threads", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.internal-communication-ingress.max-blocking-threads", Both, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes", Both, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Bytes";
    Sidecar, "novarocks.runtime.internal-communication-ingress.ordinary-response-max-bytes", Both, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Bytes";
    Sidecar, "novarocks.runtime.internal-communication-ingress.worker-threads", Both, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.io-coalesce-read-enable", Both, Supported(Boolean), DerivedByOwner("Configured by the role runtime"),
        "Boolean";
    Sidecar, "novarocks.runtime.io-coalesce-read-max-buffer-size", Both, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Bytes";
    Sidecar, "novarocks.runtime.io-coalesce-read-max-distance-size", Both, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Bytes";
    Sidecar, "novarocks.runtime.mem-limit", Both, Supported(Text), Unavailable,
        "Process memory bound";
    Sidecar, "novarocks.runtime.optimizer-query-mem-limit-bytes", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Bytes";
    Sidecar, "novarocks.runtime.pipeline-exec-thread-pool-thread-num", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Coordinator CPU executor thread count";
    Sidecar, "novarocks.runtime.prefetch-input-bytes-per-stream", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Bytes";
    Sidecar, "novarocks.runtime.prefetch-max-candidates", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.prefetch-pause-release-ms", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.prefetch-progress-bucket-ms", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.prefetch-rearm-ms", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.query-control-pre-start-timeout-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.query-control-task-update-retry-initial-backoff-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.query-control-task-update-retry-max-backoff-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.query-control-task-update-rpc-timeout-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.runtime-filter-scan-wait-time-ms-override", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.runtime-filter-wait-timeout-ms-override", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.scan-io-max-blocking-threads", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.scan-io-worker-threads", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.scan-range-process-window", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.scan-range-queue-capacity", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.scan-range-source-window", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.runtime.task-operation-create-wait-cap-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.task-operation-update-wait-cap-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.runtime.task-preparation-max-workers", Be, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Count";
    Sidecar, "novarocks.server.coordinator-cleanup-timeout-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    Sidecar, "novarocks.server.coordinator-drain-timeout-ms", Fe, Supported(Text), DerivedByOwner("Configured by the role runtime"),
        "Milliseconds";
    },
};

impl DeclarationRegistry {
    pub(super) fn bind_key(
        &self,
        purpose: FilePurpose,
        profile: &str,
        exact_binding: bool,
        spelling: &str,
    ) -> Result<Option<&'static InventoryKey>, DiagnosticKind> {
        let Some(domain) = Domain::of(purpose) else {
            return self
                .declaration(purpose, spelling)
                .map(|_| None)
                .ok_or(DiagnosticKind::UnknownKey);
        };
        let mut known = false;
        let mut active = Vec::new();
        for key in self
            .upstream
            .keys
            .iter()
            .filter(|entry| entry.domain == domain && entry.spelling == spelling)
        {
            known = true;
            if key.applies_to(profile) {
                active.push(key);
            }
        }
        if let Some(key) = active
            .iter()
            .copied()
            .find(|key| key.kind == KeyKind::Canonical)
        {
            return Ok(Some(key));
        }
        let mut legacy = active
            .iter()
            .copied()
            .filter(|key| key.kind == KeyKind::Legacy);
        if let Some(key) = legacy.next() {
            if legacy.any(|other| other.canonical != key.canonical) {
                return Err(DiagnosticKind::AliasConflict);
            }
            return Ok(Some(key));
        }
        if !active.is_empty() {
            return Err(DiagnosticKind::DefunctKey);
        }
        if !exact_binding || !self.upstream.complete(profile) {
            return Err(DiagnosticKind::UnverifiedCoverage);
        }
        Err(if known {
            DiagnosticKind::WrongBinding
        } else {
            DiagnosticKind::UnknownKey
        })
    }
}

#[cfg(test)]
mod binding_tests {
    use super::*;

    #[test]
    fn verifies_every_server_declaration_and_rejects_duplicate_and_invalid_contributions() {
        let upstream = DeclarationRegistry::trino_484().unwrap().upstream;
        let duplicate = DeclarationRegistry::compose(upstream, &[DECLARATIONS, DECLARATIONS], &[]);
        assert!(matches!(
            duplicate,
            Err(RegistryError::DuplicateDeclaration(_))
        ));

        const NODE_DATA: &[PropertyDeclaration] = role_inputs! {
            Node, "node.data-dir", Both, Supported(NonEmptyText), Unavailable,
                "Launcher data directory";
        };
        const WRONG_DOMAIN: DeclarationSet = DeclarationSet {
            owner: SERVER,
            properties: &[PropertyDeclaration {
                purpose: Server,
                ..NODE_DATA[0]
            }],
        };
        assert!(matches!(
            DeclarationRegistry::compose(upstream, &[WRONG_DOMAIN], &[]),
            Err(RegistryError::InvalidDeclaration("node.data-dir"))
        ));

        const MISSING_RECOVERY: DeclarationSet = DeclarationSet {
            owner: SERVER,
            properties: &[PropertyDeclaration {
                policy: Policy::Unsupported(Impact::Security),
                recovery: None,
                ..NODE_DATA[0]
            }],
        };
        assert!(matches!(
            DeclarationRegistry::compose(upstream, &[MISSING_RECOVERY], &[]),
            Err(RegistryError::InvalidDeclaration("node.data-dir"))
        ));
    }

    #[test]
    fn a_connector_cannot_make_upstream_sensitive_material_public() {
        const INSECURE: CatalogDeclarationSet = CatalogDeclarationSet {
            connector: "iceberg",
            owner: SERVER,
            properties: &[CatalogPropertyDeclaration {
                key: "s3.aws-secret-key",
                catalog_kinds: &[],
                policy: Policy::Supported(Text),
                default: DefaultPolicy::Unavailable,
                sensitive: false,
                owner: SERVER,
                recovery: None,
                description: "Test the upstream sensitivity floor",
            }],
        };
        let upstream = DeclarationRegistry::trino_484().unwrap().upstream;
        assert!(matches!(
            DeclarationRegistry::compose(upstream, &[DECLARATIONS], &[INSECURE]),
            Err(RegistryError::InvalidDeclaration("s3.aws-secret-key"))
        ));
    }

    #[test]
    fn hms_legacy_timeout_cannot_select_only_one_of_its_two_bindings() {
        let registry = DeclarationRegistry::trino_484().unwrap();
        let profile = "iceberg-hms-coordinator";
        assert!(matches!(
            registry.bind_key(
                FilePurpose::Catalog,
                profile,
                true,
                "hive.metastore-timeout"
            ),
            Err(DiagnosticKind::AliasConflict)
        ));
        for key in [
            "hive.metastore.thrift.client.connect-timeout",
            "hive.metastore.thrift.client.read-timeout",
        ] {
            assert!(matches!(
                registry.bind_key(FilePurpose::Catalog, profile, true, key),
                Ok(Some(binding)) if binding.kind == KeyKind::Canonical
            ));
        }
    }
}
