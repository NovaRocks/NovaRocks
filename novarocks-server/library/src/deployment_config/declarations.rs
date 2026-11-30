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

#[derive(Clone, Copy, Deserialize)]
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
