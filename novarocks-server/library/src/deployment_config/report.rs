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

use novarocks_types::ClusterRole;

use super::resource::ProtectionReport;
use super::{
    properties::PropertyErrorKind,
    references::{NamespaceErrorKind, ResolveError},
};

/// A caller chooses the reader by purpose before supplying the file bytes.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum FilePurpose {
    Node,
    Server,
    Logging,
    Sidecar,
    Catalog,
    Secrets,
    Plugin,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Source {
    pub purpose: FilePurpose,
    pub path: PathBuf,
    pub key: Option<String>,
    pub line: Option<usize>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Impact {
    Performance,
    Observability,
    Security,
    #[serde(rename = "result-semantics")]
    Result,
    Persistence,
    ResourceProtection,
    Unclassified,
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
    MissingValue,
    UnsupportedPlugin(Impact),
    ProviderConfiguration,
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Diagnostic {
    pub node: String,
    pub role: ClusterRole,
    pub source: Source,
    pub kind: DiagnosticKind,
    /// Frozen declaration or loader evidence. User-supplied value text is never used here.
    pub basis: Option<&'static str>,
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{:?} node {:?}, {:?} file {:?}",
            self.role, self.node, self.source.purpose, self.source.path
        )?;
        if let Some(key) = &self.source.key {
            write!(formatter, ", property {key:?}")?;
        }
        if let Some(line) = self.source.line {
            write!(formatter, ", line {line}")?;
        }
        write!(formatter, ": {:?}", self.kind)?;
        if let Some(basis) = self.basis {
            write!(formatter, " ({basis})")?;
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
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PluginState {
    NotApplicable,
    Replaced,
    Absent,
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
    pub role: ClusterRole,
    pub properties: Vec<PropertyReport>,
    pub plugins: Vec<PluginReport>,
}
