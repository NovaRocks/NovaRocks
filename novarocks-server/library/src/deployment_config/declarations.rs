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

use novarocks_types::ClusterRole;
use serde::Deserialize;

use super::report::{FilePurpose, Impact};
use super::resource::ProtectionKey;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Roles {
    Fe,
    Be,
    Both,
}

impl Roles {
    pub(super) fn includes(self, role: ClusterRole) -> bool {
        matches!(
            (self, role),
            (Self::Both, _) | (Self::Fe, ClusterRole::Fe) | (Self::Be, ClusterRole::Be)
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ValueSyntax {
    Text,
    NonEmptyText,
    Boolean,
    Port,
    Enum(&'static [&'static str]),
    List,
    DataSize,
    Duration,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Policy {
    Supported(ValueSyntax),
    Mapped {
        syntax: ValueSyntax,
        setting: &'static str,
    },
    AcceptedNoEffect(Impact),
    Unsupported(Impact),
    Resource(ProtectionKey),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DefaultPolicy {
    Trino(&'static str),
    Fixed(&'static str),
    Required,
    Unavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PropertyDeclaration {
    pub purpose: FilePurpose,
    pub key: &'static str,
    pub roles: Roles,
    pub policy: Policy,
    pub default: DefaultPolicy,
    pub sensitive: bool,
    pub session_property: Option<&'static str>,
    pub description: &'static str,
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
    pub(super) impact: Impact,
    pub(super) owner: String,
    pub(super) selector: Option<PluginSelector>,
    pub(super) source: String,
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
    pub(super) declarations: BTreeMap<(FilePurpose, &'static str), PropertyDeclaration>,
}

impl DeclarationRegistry {
    /// Combine Trino 484 facts with the capability owners' declarations.
    pub fn trino_484(additional: &[PropertyDeclaration]) -> Result<Self, RegistryError> {
        static INVENTORY: OnceLock<Result<Inventory, RegistryError>> = OnceLock::new();
        let upstream = INVENTORY
            .get_or_init(Inventory::load)
            .as_ref()
            .map_err(|error| *error)?;
        let mut declarations = BTreeMap::new();
        for declaration in super::impact::DECLARATIONS.iter().chain(additional) {
            let recognized = match Domain::of(declaration.purpose) {
                Some(domain) if domain != Domain::Log => upstream
                    .keys_for(domain, declaration.key)
                    .any(|key| key.kind == KeyKind::Canonical),
                None => declaration.purpose == FilePurpose::Sidecar,
                _ => false,
            };
            let valid_no_effect = !matches!(
                declaration.policy,
                Policy::AcceptedNoEffect(impact)
                    if !matches!(impact, Impact::Performance | Impact::Observability)
            );
            if !recognized || declaration.key.is_empty() || !valid_no_effect {
                return Err(RegistryError::InvalidDeclaration(declaration.key));
            }
            if declarations
                .insert((declaration.purpose, declaration.key), *declaration)
                .is_some()
            {
                return Err(RegistryError::DuplicateDeclaration(declaration.key));
            }
        }
        Ok(Self {
            upstream,
            declarations,
        })
    }

    /// Logical defaults for which callers can supply resolved path observations.
    pub fn default_plugin_paths(&self) -> impl Iterator<Item = &str> {
        self.upstream
            .plugin_files
            .iter()
            .filter_map(|file| file.default_path.as_deref())
    }

    pub(super) fn declaration(
        &self,
        purpose: FilePurpose,
        key: &str,
    ) -> Option<PropertyDeclaration> {
        self.declarations
            .values()
            .find(|entry| entry.purpose == purpose && entry.key == key)
            .copied()
    }
}

/// Directory launch binds node and server Properties as one layered input.
/// The legacy single-file preparation API still describes its own capabilities.
pub(super) fn role_public_declaration(key: &str) -> Option<PropertyDeclaration> {
    ROLE_PUBLIC_INPUTS
        .iter()
        .find(|entry| entry.key == key)
        .copied()
}

use DefaultPolicy::{Fixed, Required, Trino, Unavailable};
use FilePurpose::{Node, Server};
use Policy::{AcceptedNoEffect, Resource, Supported};
use Roles::{Both, Fe};
use ValueSyntax::{Boolean, DataSize, Duration, Enum, List, NonEmptyText, Text};

macro_rules! role_inputs {
    (@sensitive) => { false };
    (@sensitive $sensitive:expr) => { $sensitive };
    ($( $purpose:ident, $key:literal, $roles:ident, $policy:expr, $default:expr,
        $description:literal $(, $sensitive:expr)? ;)*) => {
        &[$(PropertyDeclaration {
            purpose: $purpose,
            key: $key,
            roles: $roles,
            policy: $policy,
            default: $default,
            sensitive: role_inputs!(@sensitive $($sensitive)?),
            session_property: None,
            description: $description,
        }),*]
    };
}

const ROLE_PUBLIC_INPUTS: &[PropertyDeclaration] = role_inputs! {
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
    Server, "http-server.http.enabled", Both, Supported(Boolean), Trino("true"),
        "Required HTTP listener";
    Server, "http-server.http.port", Both, Supported(Text), Trino("8080"),
        "Role HTTP port, with zero selecting an ephemeral port";
    Server, "http-server.https.enabled", Both, Supported(Boolean), Trino("false"),
        "Whether public HTTPS was requested";
    Server, "http-server.process-forwarded", Both, Supported(Enum(&["REJECT", "IGNORE", "ACCEPT"])), Trino("REJECT"),
        "Policy for forwarded request headers";
    Server, "http-server.authentication.type", Both, Supported(List), Unavailable,
        "Explicit HTTP authentication policy";
    Server, "http-server.authentication.allow-insecure-over-http", Both, Supported(Boolean), Unavailable,
        "Whether HTTP self-identification is permitted";
    Server, "management.user", Both, Policy::Unsupported(Impact::Security), Unavailable,
        "Management impersonation requires a supported authentication policy";
    Server, "management.user.https-enabled", Both, Policy::Unsupported(Impact::Security), Unavailable,
        "Management impersonation requires a supported authentication policy";
    Server, "discovery.uri", Both, Supported(NonEmptyText), Unavailable,
        "Trino discovery endpoint declared by the deployment";
    Server, "internal-communication.shared-secret", Both, Supported(NonEmptyText), Required,
        "Role-local Native Trust input", true;
    Server, "internal-communication.https.required", Both, Supported(Boolean), Trino("false"),
        "Whether public HTTPS is required for internal communication";
    Server, "internal-communication.https.keystore.path", Both, Policy::Unsupported(Impact::Security), Unavailable,
        "A public HTTPS keystore requires HTTPS support";
    Server, "internal-communication.https.keystore.key", Both, Policy::Unsupported(Impact::Security), Unavailable,
        "A public HTTPS keystore password requires HTTPS support", true;
    Server, "internal-communication.https.truststore.path", Both, Policy::Unsupported(Impact::Security), Unavailable,
        "A public HTTPS truststore requires HTTPS support";
    Server, "internal-communication.https.truststore.key", Both, Policy::Unsupported(Impact::Security), Unavailable,
        "A public HTTPS truststore password requires HTTPS support", true;
    Server, "catalog.management", Both, Supported(Enum(&["static", "dynamic"])), Trino("static"),
        "Role catalog management source";
    Server, "catalog.store", Fe, Supported(Enum(&["memory"])), Unavailable,
        "Dynamic catalog store used by the development frontend";
    Server, "catalog.config-dir", Both, Supported(NonEmptyText), Trino("etc/catalog"),
        "Directory of public static catalog definitions";
    Server, "catalog.disabled-catalogs", Both, Supported(List), Unavailable,
        "Public catalog names omitted from the static batch";
    Server, "query.client.timeout", Fe, Supported(Duration), Trino("5m"),
        "Idle Trino statement client timeout";
    Server, "query.max-run-time", Fe, Supported(Duration), Trino("100d"),
        "Total time of a query after its effective session is fixed";
    Server, "max-recursion-depth", Fe, Supported(Text), Trino("10"),
        "Maximum permitted recursive query depth";
    Server, "enable-dynamic-filtering", Fe, Supported(Boolean), Trino("true"),
        "Allow placement of dynamic filters in eligible queries";
    Server, "query.max-length", Fe, Supported(Text), Trino("1000000"),
        "Maximum SQL text length in UTF-16 code units";
    Server, "query.max-memory-per-node", Both, Resource(ProtectionKey::NodeQueryMemory), Unavailable,
        "Logical-query memory protection per backend";
    Server, "query.max-memory", Fe, Resource(ProtectionKey::QueryUserMemory), Unavailable,
        "Whole-query user memory";
    Server, "query.max-total-memory", Fe, Resource(ProtectionKey::QueryTotalMemory), Unavailable,
        "Whole-query user and revocable memory";
    Server, "memory.heap-headroom-per-node", Both, Resource(ProtectionKey::HeapHeadroom), Unavailable,
        "Reserve for untracked allocations";
    Server, "log.path", Both, Supported(Text), Fixed("console"),
        "Console or rolling log destination";
    Server, "log.levels-file", Both, Supported(NonEmptyText), Unavailable,
        "File specifying levels of individual loggers";
    Server, "log.max-size", Both, Supported(DataSize), Trino("100MB"),
        "Maximum active log file size";
    Server, "log.max-total-size", Both, Supported(DataSize), Trino("1GB"),
        "Total log size including retained files";
};
