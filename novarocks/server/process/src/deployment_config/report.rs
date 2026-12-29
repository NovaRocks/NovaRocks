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
use std::path::PathBuf;

use novarocks_cluster_types::ClusterRole;

use super::declarations::{DefaultPolicy, InventoryKey, KeyKind, Policy, PropertyDeclaration};
pub use super::declarations::{FilePurpose, Impact};
use super::resource::ProtectionReport;
use super::{
    properties::PropertyErrorKind,
    references::{NamespaceErrorKind, ResolveError},
};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Source {
    pub purpose: FilePurpose,
    pub path: PathBuf,
    pub key: Option<String>,
    pub line: Option<usize>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PropertiesFailure {
    MalformedUnicodeEscape,
    UnpairedSurrogate,
    NonUtf8Key,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DiagnosticKind {
    UnobservedFile,
    MissingFile,
    UnreadableFile(std::io::ErrorKind),
    InvalidProperties(PropertiesFailure),
    NonUtf8Value,
    InvalidSecrets,
    InvalidNamespace,
    DuplicateNamespace,
    UnsupportedSecretProvider,
    UndeclaredNamespace,
    MissingEnvironment,
    NonUtf8Environment,
    InvalidPublicSource,
    UnauthorizedPublicReference,
    DuplicateFile,
    UnknownKey,
    UnverifiedCoverage,
    WrongBinding,
    DefunctKey,
    AliasConflict,
    UnsupportedLegacyConversion,
    Unsupported(Impact),
    InvalidValue,
    InvalidTemplateCandidate(usize),
    MissingValue,
    UnsupportedPlugin(Impact),
    ConnectorConfiguration,
    UnfulfilledProtection,
    MissingDefaultProtection,
}

impl From<PropertyErrorKind> for DiagnosticKind {
    fn from(kind: PropertyErrorKind) -> Self {
        Self::InvalidProperties(match kind {
            PropertyErrorKind::MalformedUnicodeEscape => PropertiesFailure::MalformedUnicodeEscape,
            PropertyErrorKind::UnpairedSurrogate => PropertiesFailure::UnpairedSurrogate,
            PropertyErrorKind::NonUtf8Key => PropertiesFailure::NonUtf8Key,
        })
    }
}

impl From<NamespaceErrorKind> for DiagnosticKind {
    fn from(kind: NamespaceErrorKind) -> Self {
        match kind {
            NamespaceErrorKind::InvalidToml | NamespaceErrorKind::InvalidDeclaration => {
                Self::InvalidSecrets
            }
            NamespaceErrorKind::InvalidNamespace => Self::InvalidNamespace,
            NamespaceErrorKind::DuplicateNamespace => Self::DuplicateNamespace,
            NamespaceErrorKind::UnsupportedProvider => Self::UnsupportedSecretProvider,
        }
    }
}

impl From<ResolveError> for DiagnosticKind {
    fn from(error: ResolveError) -> Self {
        match error {
            ResolveError::UndeclaredNamespace => Self::UndeclaredNamespace,
            ResolveError::MissingEnvironment => Self::MissingEnvironment,
            ResolveError::NonUtf8Environment => Self::NonUtf8Environment,
        }
    }
}

/// The place and reason of an error inside the file or expression that a
/// property selects.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ContentOrigin {
    /// Absent when the path comes from a sensitive reference, or when the
    /// property already identifies the file.
    pub file: Option<PathBuf>,
    /// A field such as `rules[1].pattern`.
    pub path: Option<String>,
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub reason: String,
}

impl ContentOrigin {
    /// Describe the place without the reason. Empty when no place is known.
    pub(crate) fn location(&self) -> String {
        let mut parts = Vec::new();
        parts.extend(self.path.clone());
        parts.extend(self.line.map(|line| format!("line {line}")));
        parts.extend(self.column.map(|column| format!("column {column}")));
        parts.extend(self.file.as_ref().map(|file| format!("in {file:?}")));
        parts.join(" ")
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Diagnostic {
    pub node: String,
    pub role: Option<ClusterRole>,
    pub(crate) defaulted_coordinator: bool,
    pub source: Source,
    pub kind: DiagnosticKind,
    /// Frozen declaration or loader evidence. User-supplied value text is never used here.
    pub basis: Option<&'static str>,
    pub content: Option<ContentOrigin>,
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} {:?} source {:?}",
            self.role
                .map_or("Unselected role", crate::launch::role_name),
            self.source.purpose,
            self.source.path
        )?;
        if let Some(key) = &self.source.key {
            write!(formatter, ", property {key:?}")?;
        }
        if let Some(line) = self.source.line {
            write!(formatter, ", line {line}")?;
        }
        match self.kind {
            DiagnosticKind::InvalidTemplateCandidate(index) => {
                write!(formatter, ": invalid template candidate {index}")?
            }
            _ => write!(formatter, ": {:?}", self.kind)?,
        }
        if let Some(basis) = self.basis {
            write!(formatter, " ({basis})")?;
        }
        if let Some(content) = &self.content {
            match content.location().as_str() {
                "" => write!(formatter, ": {}", content.reason)?,
                location => write!(formatter, ": {location}: {}", content.reason)?,
            }
        }
        if self.defaulted_coordinator {
            write!(formatter, "; {}", super::DEFAULT_COORDINATOR_HINT)?;
        }
        Ok(())
    }
}

impl std::error::Error for Diagnostic {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReferenceUse {
    Literal,
    Whole,
    Mixed,
    /// An unused value that consists of opaque launcher bytes.
    Unavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DefaultSource {
    Trino,
    FixedByOwner,
    DerivedByOwner,
    Required,
    NotApplicable,
    Unavailable,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PropertyDefault {
    pub reference: Option<String>,
    pub fixed: Option<String>,
    pub source: DefaultSource,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RuntimeState {
    Effective(String),
    Redacted,
    AcceptedNoEffect,
    OtherRole,
    Unavailable,
    Rejected,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PropertyStatus {
    Supported,
    Mapped,
    AcceptedNoEffect,
    Unsupported(Impact),
    ResourceProtection,
    Rejected(DiagnosticKind),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PropertyReport {
    pub property: String,
    pub source: Source,
    pub default: PropertyDefault,
    pub runtime: RuntimeState,
    pub description: &'static str,
    pub reference: Option<ReferenceUse>,
    pub status: PropertyStatus,
    pub legacy_alias: bool,
    pub protection: Option<ProtectionReport>,
    pub(crate) launcher_override: Option<LauncherOverride>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LauncherOverride {
    pub(crate) explicit: bool,
    pub(crate) value: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PluginState {
    NotApplicable,
    Replaced,
    Absent,
    Active,
    ActiveNoEffect,
    Rejected,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PluginReport {
    pub id: String,
    pub source: Source,
    pub state: PluginState,
    pub impact: Impact,
    pub owner: String,
    pub loader: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EffectiveReport {
    pub node: String,
    pub properties: Vec<PropertyReport>,
    pub catalog_properties: Vec<CatalogPropertyReport>,
    pub plugins: Vec<PluginReport>,
}

impl EffectiveReport {
    /// Attribute a missing setting to its selected plugin, without inventing
    /// a file or line for a manager supplied by the engine.
    pub(super) fn record_plugin_default(&mut self, origin: &Source, key: &str, text: &str) {
        let source = Source {
            purpose: FilePurpose::Plugin,
            path: origin.path.clone(),
            key: Some(key.to_owned()),
            line: None,
        };
        let declaration = *super::declared(FilePurpose::Plugin, key);
        let mut row = property_report(
            key,
            source,
            Some(declaration),
            None,
            declaration.description,
        );
        if declaration.default == DefaultPolicy::Required {
            row.default.source = DefaultSource::Trino;
            row.default.reference = Some(text.to_owned());
        }
        row.runtime = RuntimeState::Effective(text.to_owned());
        self.properties.push(row);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogPropertyReport {
    pub catalog: String,
    pub property: PropertyReport,
    pub sensitive: bool,
    pub owner: &'static str,
    pub recovery: Option<&'static str>,
    pub impact: Option<Impact>,
}

pub(super) struct CatalogObservation<'a> {
    pub catalog: &'a str,
    pub connector: &'static str,
    pub key: &'a str,
    pub source: Source,
    pub runtime: RuntimeState,
    pub reference: Option<ReferenceUse>,
    pub sensitive: bool,
}

pub(super) fn catalog_property_report(
    registry: &super::DeclarationRegistry,
    observation: CatalogObservation<'_>,
) -> CatalogPropertyReport {
    use super::declarations::{Domain, Roles, SERVER};

    let declaration = registry.catalog_declaration(observation.connector, observation.key);
    let metadata = registry
        .upstream
        .keys_for(Domain::Catalog, observation.key)
        .filter(|key| key.kind == KeyKind::Canonical)
        .find(|key| {
            key.profiles.is_empty()
                || key.profiles.iter().any(|profile| {
                    profile
                        .strip_prefix(observation.connector)
                        .is_some_and(|suffix| suffix.starts_with('-'))
                })
        });
    let sensitive = observation.sensitive
        || declaration.is_some_and(|entry| entry.sensitive)
        || metadata.is_some_and(|key| key.sensitive);
    let owner = declaration
        .map(|entry| entry.owner)
        .or_else(|| registry.catalog_owner(observation.connector))
        .unwrap_or(SERVER);
    let policy = declaration
        .map(|entry| entry.policy)
        .or_else(|| {
            metadata.map(|key| super::impact::classify(&key.binding_class, observation.key).0)
        })
        .unwrap_or(Policy::Unsupported(Impact::Unclassified));
    let report_declaration = declaration.map(|entry| PropertyDeclaration {
        purpose: FilePurpose::Catalog,
        key: entry.key,
        roles: Roles::Both,
        policy: entry.policy,
        default: entry.default,
        sensitive,
        session_property: None,
        description: entry.description,
        owner,
        recovery: entry.recovery,
    });
    let description = declaration.map_or("Trino catalog property", |entry| entry.description);
    let mut row = property_report(
        observation.key,
        observation.source,
        report_declaration,
        metadata,
        description,
    );
    row.legacy_alias = row
        .source
        .key
        .as_deref()
        .is_some_and(|spelling| spelling != observation.key);
    row.reference = observation.reference;
    if sensitive {
        row.default.reference = None;
        row.default.fixed = None;
    }
    row.runtime = if sensitive {
        RuntimeState::Redacted
    } else {
        observation.runtime
    };
    if row.runtime == RuntimeState::AcceptedNoEffect {
        row.status = PropertyStatus::AcceptedNoEffect;
    }
    CatalogPropertyReport {
        catalog: observation.catalog.to_owned(),
        property: row,
        sensitive,
        owner: owner.name,
        recovery: declaration
            .and_then(|entry| entry.recovery)
            .map(|recovery| recovery.0),
        impact: match policy {
            Policy::AcceptedNoEffect(impact) | Policy::Unsupported(impact) => Some(impact),
            _ => None,
        },
    }
}

fn policy_of(
    declaration: Option<PropertyDeclaration>,
    metadata: Option<&InventoryKey>,
    key: &str,
) -> (Policy, &'static str) {
    if let Some(declaration) = declaration {
        return (declaration.policy, declaration.description);
    }
    if let Some(metadata) = metadata {
        return super::impact::classify(&metadata.binding_class, key);
    }
    (
        Policy::Unsupported(Impact::Unclassified),
        "No capability owner declaration",
    )
}

pub(super) fn property_report(
    property: &str,
    source: Source,
    declaration: Option<PropertyDeclaration>,
    metadata: Option<&InventoryKey>,
    description: &'static str,
) -> PropertyReport {
    let policy = policy_of(declaration, metadata, property).0;
    let status = match policy {
        Policy::Supported(_) | Policy::Required => PropertyStatus::Supported,
        Policy::Mapped { .. } => PropertyStatus::Mapped,
        Policy::AcceptedNoEffect(_) => PropertyStatus::AcceptedNoEffect,
        Policy::Unsupported(impact) => PropertyStatus::Unsupported(impact),
        Policy::Resource(_) => PropertyStatus::ResourceProtection,
    };
    let mut reference = metadata
        .filter(|metadata| !metadata.sensitive)
        .and_then(|metadata| metadata.trino_default.clone());
    let fixed = declaration.and_then(|declaration| {
        let DefaultPolicy::Fixed(value) = declaration.default else {
            return None;
        };
        Some(
            if declaration.sensitive {
                "<redacted>"
            } else {
                value
            }
            .to_owned(),
        )
    });
    let source_kind = match declaration.map(|declaration| declaration.default) {
        Some(DefaultPolicy::Trino(value)) => {
            reference = Some(if declaration.is_some_and(|entry| entry.sensitive) {
                "<redacted>".to_owned()
            } else {
                value.to_owned()
            });
            DefaultSource::Trino
        }
        Some(DefaultPolicy::Fixed(_)) => DefaultSource::FixedByOwner,
        Some(DefaultPolicy::DerivedByOwner(_)) => DefaultSource::DerivedByOwner,
        Some(DefaultPolicy::Required) => DefaultSource::Required,
        _ => DefaultSource::Unavailable,
    };
    PropertyReport {
        property: property.to_owned(),
        source,
        default: PropertyDefault {
            reference,
            fixed,
            source: source_kind,
        },
        runtime: RuntimeState::Unavailable,
        description,
        reference: None,
        status,
        legacy_alias: metadata.is_some_and(|key| key.kind == KeyKind::Legacy),
        protection: None,
        launcher_override: None,
    }
}

#[cfg(test)]
mod tests;
