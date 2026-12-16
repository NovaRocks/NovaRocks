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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use anyhow::Result;
use novarocks_cluster_types::ClusterRole;
use novarocks_config_value::{parse_boolean, parse_enum};
use novarocks_connector_types::CatalogManagementMode;

use crate::launch::{LaunchLocation, role_name};

use super::declarations::{Domain, InventoryKey, KeyKind, retired_role_key};
use super::properties::{self, RawProperty};
use super::references::{EnvNamespaces, ReferenceShape, References, WholeReferenceIdentity};
use super::report::property_report;
use super::value::ResolvedText;
use super::{
    DeclarationRegistry, DefaultSource, Diagnostic, DiagnosticKind, EffectiveReport, FilePurpose,
    Policy, PropertyDeclaration, PropertyStatus, ReferenceUse, Roles, RuntimeState, Source,
    node_properties, public_declaration, roles_include,
};

pub(crate) const DEFAULT_COORDINATOR_HINT: &str =
    "coordinator defaults to true; worker directories must set coordinator=false";

const PUBLIC_SOURCE_PREFIX: &str = "novarocks.public-source.";
const CATALOG_MANAGEMENT: &str = "catalog.management";
const CATALOG_STORE: &str = "catalog.store";
const LOG_LEVELS_FILE: &str = "log.levels-file";

const PUBLISHED_FIELDS: &[(&str, Roles)] = &[
    ("node.environment", Roles::Both),
    ("node.id", Roles::Both),
    ("node.internal-address", Roles::Both),
    ("node.bind-ip", Roles::Both),
    ("http-server.http.port", Roles::Both),
    ("novarocks.internal-communication.port", Roles::Be),
    ("novarocks.internal-communication.control-port", Roles::Be),
    ("novarocks.internal-communication.bind-ip", Roles::Be),
    ("novarocks.internal-communication.advertise-port", Roles::Be),
    (
        "novarocks.internal-communication.advertise-control-port",
        Roles::Be,
    ),
    ("http-server.https.port", Roles::Both),
];

pub(crate) struct RoleObservation {
    pub(crate) etc_dir: PathBuf,
    pub(crate) expected: Option<ClusterRole>,
    pub(crate) actual: Option<ClusterRole>,
    pub(crate) catalog_preparation_started: bool,
    pub(crate) warnings: Vec<String>,
    pub(super) properties: Option<ObservedRoleProperties>,
    restart: Option<RestartSelection>,
}

struct RestartSelection {
    node: BTreeMap<String, RawProperty>,
    data: (PathBuf, Option<Source>),
}

#[derive(Default)]
pub(super) struct ObservedRoleProperties {
    pub(super) node: BTreeMap<String, RawProperty>,
    pub(super) public: BTreeMap<String, RawProperty>,
    pub(super) sidecar: BTreeMap<String, RawProperty>,
}

impl RoleObservation {
    pub(crate) fn new(etc_dir: PathBuf, expected: Option<ClusterRole>, capture: bool) -> Self {
        Self {
            etc_dir,
            expected,
            actual: None,
            catalog_preparation_started: false,
            warnings: Vec::new(),
            properties: capture.then(ObservedRoleProperties::default),
            restart: None,
        }
    }

    pub(crate) fn observe_restart_data_dir(
        &mut self,
        location: &LaunchLocation,
    ) -> Result<PathBuf> {
        self.pin_publication()?;
        let source = file_source(FilePurpose::Node, self.etc_dir.join("node.properties"));
        let node = observe_properties(None, &source, false)?;
        let data = node.get("node.data-dir").cloned();
        let data =
            instance_data_directory(location, None, data, &source).map_err(|(source, kind)| {
                diagnostic(None, &source, kind, Some("Launcher data directory"))
            })?;
        let path = data.0.clone();
        self.restart = Some(RestartSelection { node, data });
        Ok(path)
    }

    fn pin_publication(&mut self) -> Result<(), Diagnostic> {
        self.etc_dir = self.etc_dir.canonicalize().map_err(|error| {
            diagnostic(
                None,
                &file_source(FilePurpose::Server, self.etc_dir.clone()),
                DiagnosticKind::UnreadableFile(error.kind()),
                Some("Selected role configuration directory"),
            )
        })?;
        Ok(())
    }
}

/// An observed role input keeps the deployment publication and reference lookup
/// together until the configuration owners have projected their settings.
pub(crate) struct RoleDirectory {
    etc_dir: PathBuf,
    data_dir: PathBuf,
    role: Option<ClusterRole>,
    defaulted_coordinator: bool,
    mode: CatalogManagementMode,
    registry: &'static DeclarationRegistry,
    public: BTreeMap<String, RoleEntry>,
    sidecar: BTreeMap<String, RoleEntry>,
    published_sources: BTreeMap<String, WholeReferenceIdentity>,
    namespaces: EnvNamespaces,
    environment: RoleEnvironment,
    warnings: Vec<String>,
    report: EffectiveReport,
}

type EnvLookup = dyn FnMut(&str) -> Option<OsString>;

struct RoleEnvironment {
    resolve: Box<EnvLookup>,
    observed: BTreeMap<String, Option<OsString>>,
}

impl RoleEnvironment {
    fn get(&mut self, key: &str) -> Option<OsString> {
        self.observed
            .entry(key.to_owned())
            .or_insert_with(|| (self.resolve)(key))
            .clone()
    }
}

struct RoleEntry {
    raw: RawProperty,
    source: Source,
    metadata: Option<&'static InventoryKey>,
}

/// The owner can parse the exact value. Display and Debug never reveal it.
pub(crate) struct RoleValue {
    pub(crate) source: Source,
    shape: ReferenceUse,
    text: ResolvedText<'static>,
}

impl RoleValue {
    pub(crate) fn as_str(&self) -> &str {
        self.text.for_owner()
    }

    pub(crate) fn is_sensitive(&self) -> bool {
        self.text.is_sensitive()
    }

    pub(crate) fn reference_use(&self) -> ReferenceUse {
        self.shape
    }
}

impl fmt::Debug for RoleValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RoleValue")
            .field("source", &self.source)
            .field("reference_use", &self.shape)
            .field("sensitive", &self.is_sensitive())
            .finish_non_exhaustive()
    }
}

/// Preserve the selected path for local I/O and a separate source for diagnostics.
pub(crate) struct RolePath {
    path: PathBuf,
    source: Source,
    sensitive: bool,
}

impl RolePath {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn report_value(&self) -> RuntimeState {
        if self.sensitive {
            RuntimeState::Redacted
        } else {
            RuntimeState::Effective(self.path.to_string_lossy().into_owned())
        }
    }

    pub(crate) fn read_optional(
        &self,
        input: &RoleDirectory,
    ) -> Result<Option<Vec<u8>>, Diagnostic> {
        read_optional(&self.path).map_err(|kind| self.error(input, kind))
    }

    pub(crate) fn error(&self, input: &RoleDirectory, kind: DiagnosticKind) -> Diagnostic {
        input.error(&self.source, kind, Some("Selected file or directory"))
    }
}

impl RoleDirectory {
    pub(crate) fn read(
        slot: &mut RoleObservation,
        location: &LaunchLocation,
        data_dir: Option<&Path>,
        node_id: Option<&str>,
    ) -> Result<Self> {
        Self::read_observed(
            slot,
            location,
            data_dir,
            node_id,
            cfg!(novarocks_dev_controls),
            |key| std::env::var_os(key),
        )
    }

    #[cfg(test)]
    pub(super) fn read_with_env(
        etc_dir: &Path,
        startup_cwd: &Path,
        install_root: &Path,
        role: ClusterRole,
        development_controls: bool,
        lookup: impl FnMut(&str) -> Option<OsString> + 'static,
    ) -> Result<Self> {
        let location = LaunchLocation {
            cwd: startup_cwd.to_owned(),
            install_root: install_root.to_owned(),
        };
        let mut slot = RoleObservation::new(location.etc_dir(Some(etc_dir)), Some(role), false);
        Self::read_observed(
            &mut slot,
            &location,
            None,
            None,
            development_controls,
            lookup,
        )
    }

    fn read_observed(
        slot: &mut RoleObservation,
        location: &LaunchLocation,
        data_override: Option<&Path>,
        node_id: Option<&str>,
        development_controls: bool,
        lookup: impl FnMut(&str) -> Option<OsString> + 'static,
    ) -> Result<Self> {
        let restart = slot.restart.take();
        if restart.is_none() {
            slot.pin_publication()?;
        }
        let etc_dir = slot.etc_dir.clone();
        let registry = DeclarationRegistry::trino_484()?;
        let config_source = file_source(FilePurpose::Server, etc_dir.join("config.properties"));
        let node_source = file_source(FilePurpose::Node, etc_dir.join("node.properties"));
        let sidecar_source =
            file_source(FilePurpose::Sidecar, etc_dir.join("novarocks.properties"));
        let secrets_source = file_source(FilePurpose::Secrets, etc_dir.join("secrets.toml"));
        let mut config = observe_properties(None, &config_source, true)?;
        let (mut node, data_root) = match restart {
            Some(selection) => (selection.node, Some(selection.data)),
            None => (observe_properties(None, &node_source, false)?, None),
        };
        let sidecar = observe_properties(None, &sidecar_source, false)?;
        if let Some(observed) = &mut slot.properties {
            observed.node.clone_from(&node);
            observed.public.clone_from(&config);
            observed.sidecar.clone_from(&sidecar);
        }
        let secrets = read_optional(&secrets_source.path)
            .map_err(|kind| diagnostic(None, &secrets_source, kind, None))?;
        let namespaces = EnvNamespaces::parse(secrets.as_deref()).map_err(|error| {
            let mut source = secrets_source;
            source.line = Some(error.line);
            diagnostic(None, &source, error.kind.into(), None)
        })?;

        let data = node.remove("node.data-dir");
        let misplaced_data = config.remove("node.data-dir");

        // First choose the winning spelling. Alias conflicts are checked after
        // the node layer has replaced same-spelling server properties.
        let mut spellings = entries(config, &config_source);
        spellings.extend(entries(node, &node_source));
        let mut public = BTreeMap::new();
        for (key, mut entry) in spellings {
            entry.metadata = public_metadata(registry, &key);
            let canonical = entry
                .metadata
                .and_then(|key| key.canonical.as_deref())
                .unwrap_or(&key);
            if public.contains_key(canonical) {
                return Err(diagnostic(
                    None,
                    &entry.source,
                    DiagnosticKind::AliasConflict,
                    Some("Specify a public property using only one spelling"),
                )
                .into());
            }
            public.insert(canonical.to_owned(), entry);
        }

        if let Some(id) = node_id {
            public.insert(
                "node.id".to_owned(),
                cli_entry("-Dnode.id", id.as_bytes().to_vec()),
            );
        }
        let mut input = Self {
            etc_dir,
            data_dir: location.install_root.clone(),
            role: None,
            defaulted_coordinator: false,
            mode: CatalogManagementMode::Static,
            registry,
            public,
            sidecar: entries(sidecar, &sidecar_source),
            published_sources: BTreeMap::new(),
            namespaces,
            environment: RoleEnvironment {
                resolve: Box::new(lookup),
                observed: BTreeMap::new(),
            },
            warnings: Vec::new(),
            report: EffectiveReport {
                node: String::new(),
                properties: Vec::new(),
                catalog_properties: Vec::new(),
                plugins: Vec::new(),
            },
        };
        let role = input.select_role()?;
        slot.actual = Some(role);
        if let Some(expected) = slot.expected
            && role != expected
        {
            let source = input
                .observed_public_source("coordinator")
                .cloned()
                .unwrap_or_else(|| input.source(FilePurpose::Server, "coordinator"));
            return Err(anyhow::Error::new(input.error(
                &source,
                DiagnosticKind::WrongBinding,
                Some("The coordinator property does not match the expected all-in-one role"),
            ))
            .context(format!(
                "Expected {} in the {} directory",
                role_name(expected),
                slot.etc_dir.display()
            )));
        }
        if let Some(raw) = misplaced_data
            && data.is_none()
        {
            return Err(input
                .error(
                    &entry_source(&config_source, "node.data-dir", raw.line),
                    DiagnosticKind::WrongBinding,
                    Some("Launcher selects node.data-dir from node.properties"),
                )
                .into());
        }
        let (path, source) = match data_root {
            Some(frozen) => frozen,
            None => instance_data_directory(location, data_override, data, &node_source).map_err(
                |(source, kind)| input.error(&source, kind, Some("Launcher data directory")),
            )?,
        };
        input.record_data_directory(path, source);
        for (key, entry) in &input.sidecar {
            if let Some(replacement) = retired_role_key(key) {
                return Err(input
                    .error(&entry.source, DiagnosticKind::DefunctKey, Some(replacement))
                    .into());
            }
            if let Some(declaration) = registry.declaration(FilePurpose::Sidecar, key)
                && let Policy::Unsupported(impact) = declaration.policy
            {
                return Err(input
                    .error(
                        &entry.source,
                        DiagnosticKind::Unsupported(impact),
                        Some(
                            declaration
                                .recovery
                                .map_or(declaration.description, |recovery| recovery.0),
                        ),
                    )
                    .into());
            }
        }
        let mut published_sources = BTreeMap::new();
        let registrations = input
            .sidecar
            .extract_if(.., |key, _| key.starts_with(PUBLIC_SOURCE_PREFIX))
            .collect::<Vec<_>>();
        for (key, entry) in registrations {
            let field = &key[PUBLIC_SOURCE_PREFIX.len()..];
            let source = entry.source;
            if !published_field_roles(field).is_some_and(|roles| roles_include(roles, role)) {
                return Err(input
                    .error(
                        &source,
                        DiagnosticKind::InvalidPublicSource,
                        Some(
                            if role == ClusterRole::Coordinator
                                && published_field_roles(field) == Some(Roles::Be)
                                && field.starts_with("novarocks.internal-communication.")
                            {
                                "The coordinator has no RPC listener"
                            } else {
                                "Expected an exact publishable field for this role"
                            },
                        ),
                    )
                    .into());
            }
            let identity = std::str::from_utf8(&entry.raw.value)
                .ok()
                .and_then(|binding| input.namespaces.identity_for_binding(binding))
                .ok_or_else(|| {
                    input.error(
                        &source,
                        DiagnosticKind::InvalidPublicSource,
                        Some("Expected a literal declared environment namespace and variable name"),
                    )
                })?;
            published_sources.insert(field.to_owned(), identity);
        }
        input.published_sources = published_sources;
        input.select_catalog_mode(development_controls)?;
        Ok(input)
    }

    pub(crate) fn etc_dir(&self) -> &Path {
        &self.etc_dir
    }

    pub(crate) fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub(crate) fn role(&self) -> ClusterRole {
        self.role
            .expect("role-dependent preparation follows role selection")
    }

    pub(crate) fn defaulted_coordinator(&self) -> bool {
        self.defaulted_coordinator
    }

    pub(crate) fn warn(&mut self, message: impl Into<String>) {
        self.warnings.push(message.into());
    }

    pub(crate) fn take_warnings(&mut self) -> Vec<String> {
        std::mem::take(&mut self.warnings)
    }

    pub(crate) fn catalog_mode(&self) -> CatalogManagementMode {
        self.mode
    }

    #[cfg(test)]
    pub(crate) fn contains_public(&self, canonical: &str) -> bool {
        self.public_source(canonical).is_some()
    }

    pub(crate) fn public_source(&self, canonical: &str) -> Option<&Source> {
        self.public.get(canonical).map(|entry| &entry.source)
    }

    pub(crate) fn observed_public_source(&self, canonical: &str) -> Option<&Source> {
        self.public_source(canonical).or_else(|| {
            self.report
                .properties
                .iter()
                .rev()
                .find(|row| {
                    row.property == canonical
                        && row.reference.is_some()
                        && matches!(row.source.purpose, FilePurpose::Node | FilePurpose::Server)
                })
                .map(|row| &row.source)
        })
    }

    pub(crate) fn source(&self, purpose: FilePurpose, key: &str) -> Source {
        let filename = match purpose {
            FilePurpose::Node => "node.properties",
            FilePurpose::Server => "config.properties",
            FilePurpose::Logging => "log.properties",
            FilePurpose::Sidecar => "novarocks.properties",
            FilePurpose::Secrets => "secrets.toml",
            FilePurpose::Plugin | FilePurpose::Catalog => "",
            FilePurpose::CommandLine => return cli_source(key),
        };
        Source {
            key: Some(key.to_owned()),
            ..file_source(purpose, self.etc_dir.join(filename))
        }
    }

    pub(crate) fn error(
        &self,
        source: &Source,
        kind: DiagnosticKind,
        basis: Option<&'static str>,
    ) -> Diagnostic {
        let mut failure = diagnostic(self.role, source, kind, basis);
        failure.node.clone_from(&self.report.node);
        failure.defaulted_coordinator = self.defaulted_coordinator;
        failure
    }

    pub(crate) fn loader_path(&self, value: &str) -> PathBuf {
        let path = Path::new(value);
        let path = path.strip_prefix(".").unwrap_or(path);
        match path.strip_prefix("etc") {
            Ok(relative) => self.etc_dir.join(relative),
            Err(_) => self.data_dir.join(path),
        }
    }

    pub(crate) fn resolve_loader_path(&self, value: &RoleValue) -> RolePath {
        self.resolve_path(self.loader_path(value.as_str()), value)
    }

    pub(crate) fn resolve_data_path(&self, value: &RoleValue) -> RolePath {
        self.resolve_path(self.data_dir.join(value.as_str()), value)
    }

    pub(crate) fn resolve_etc_path(&self, value: &RoleValue) -> RolePath {
        self.resolve_path(self.etc_dir.join(value.as_str()), value)
    }

    fn resolve_path(&self, path: PathBuf, value: &RoleValue) -> RolePath {
        RolePath {
            path,
            source: value.source.clone(),
            sensitive: value.is_sensitive(),
        }
    }

    pub(crate) fn lookup_env(&mut self, key: &str) -> Option<OsString> {
        self.environment.get(key)
    }

    pub(super) fn reference_context(
        &mut self,
    ) -> (&EnvNamespaces, impl FnMut(&str) -> Option<OsString> + '_) {
        let environment = &mut self.environment;
        (&self.namespaces, move |key| environment.get(key))
    }

    pub(crate) fn registry(&self) -> &'static DeclarationRegistry {
        self.registry
    }

    pub(crate) fn take_public(
        &mut self,
        declaration: &PropertyDeclaration,
    ) -> Result<Option<RoleValue>, Diagnostic> {
        let Some(entry) = self.public.remove(declaration.key) else {
            return Ok(None);
        };
        if !roles_include(declaration.roles, self.role()) {
            return Err(self.error(
                &entry.source,
                DiagnosticKind::WrongBinding,
                Some("Property is unavailable for this role"),
            ));
        }
        self.resolve(declaration.key, entry, false).map(Some)
    }

    pub(crate) fn take_sidecar(
        &mut self,
        declaration: &PropertyDeclaration,
    ) -> Result<Option<RoleValue>, Diagnostic> {
        self.take_sidecar_setting(declaration, false)
    }

    pub(crate) fn take_sidecar_literal(
        &mut self,
        declaration: &PropertyDeclaration,
    ) -> Result<Option<RoleValue>, Diagnostic> {
        self.take_sidecar_setting(declaration, true)
    }

    fn take_sidecar_setting(
        &mut self,
        declaration: &PropertyDeclaration,
        literal: bool,
    ) -> Result<Option<RoleValue>, Diagnostic> {
        let Some(entry) = self.sidecar.remove(declaration.key) else {
            return Ok(None);
        };
        if !roles_include(declaration.roles, self.role()) {
            return Err(self.error(
                &entry.source,
                DiagnosticKind::WrongBinding,
                Some(
                    if self.role() == ClusterRole::Coordinator
                        && declaration
                            .key
                            .starts_with("novarocks.internal-communication.")
                    {
                        "The coordinator has no RPC listener"
                    } else {
                        "Property is unavailable for this role"
                    },
                ),
            ));
        }
        self.resolve(declaration.key, entry, literal).map(Some)
    }

    pub(super) fn resolve_plugin(
        &mut self,
        key: &str,
        source: Source,
        raw: RawProperty,
    ) -> Result<RoleValue, Diagnostic> {
        self.resolve(
            key,
            RoleEntry {
                source,
                raw,
                metadata: None,
            },
            false,
        )
    }

    fn resolve(
        &mut self,
        canonical: &str,
        entry: RoleEntry,
        literal: bool,
    ) -> Result<RoleValue, Diagnostic> {
        let source = &entry.source;
        let value = std::str::from_utf8(&entry.raw.value)
            .map_err(|_| self.error(source, DiagnosticKind::NonUtf8Value, None))?;
        let reference =
            References::scan(if literal || source.purpose == FilePurpose::CommandLine {
                ""
            } else {
                value
            });
        let shape = reference_use(reference.shape());
        let published_field = published_field_roles(canonical).is_some();
        if published_field
            && shape != ReferenceUse::Literal
            && (shape != ReferenceUse::Whole
                || !reference.whole_identity().as_ref().is_some_and(|identity| {
                    self.published_sources.get(canonical) == Some(identity)
                }))
        {
            return Err(self.error(
                source,
                DiagnosticKind::UnauthorizedPublicReference,
                Some("A publishable field requires one authorized whole-value reference"),
            ));
        }
        let sensitive = entry.metadata.is_some_and(|metadata| metadata.sensitive)
            || self
                .declaration(source.purpose, canonical)
                .is_some_and(|entry| entry.sensitive)
            || (!published_field && shape != ReferenceUse::Literal);
        let text = if literal || source.purpose == FilePurpose::CommandLine {
            value.to_owned()
        } else {
            reference
                .resolve(&self.namespaces, &mut |key| self.environment.get(key))
                .map_err(|error| self.error(source, error.into(), None))?
                .into_owned()
        };
        Ok(RoleValue {
            source: entry.source,
            shape,
            text: ResolvedText::new(Cow::Owned(text), sensitive),
        })
    }

    fn record_data_directory(&mut self, path: PathBuf, explicit: Option<Source>) {
        self.data_dir = path;
        let path = RuntimeState::Effective(self.data_dir.to_string_lossy().into_owned());
        if let Some(source) = explicit {
            let value = RoleValue {
                source,
                shape: ReferenceUse::Literal,
                text: ResolvedText::new(Cow::Borrowed(""), false),
            };
            self.record_value("node.data-dir", &value, path, "Launcher data directory");
        } else {
            self.record_default(
                FilePurpose::Node,
                "node.data-dir",
                path,
                DefaultSource::DerivedByOwner,
                "Installation directory",
            );
        }
    }

    fn select_role(&mut self) -> Result<ClusterRole, Diagnostic> {
        let coordinator = self
            .public
            .remove("coordinator")
            .map(|entry| self.resolve("coordinator", entry, false))
            .transpose()?;
        let is_coordinator = coordinator
            .as_ref()
            .map(|value| {
                parse_boolean(value.as_str()).map_err(|_| {
                    self.error(
                        &value.source,
                        DiagnosticKind::InvalidValue,
                        Some("Expected a Boolean coordinator property"),
                    )
                })
            })
            .transpose()?
            .unwrap_or(true);
        let role = if is_coordinator {
            ClusterRole::Coordinator
        } else {
            ClusterRole::Worker
        };
        self.defaulted_coordinator = coordinator.is_none();
        self.role = Some(role);
        self.report.node = role_name(role).to_owned();
        self.record_control(
            "coordinator",
            coordinator,
            "true",
            "Selected Trino coordinator role",
        );
        Ok(role)
    }

    fn select_catalog_mode(&mut self, development_controls: bool) -> Result<(), Diagnostic> {
        let management = self.take_public(public_declaration(CATALOG_MANAGEMENT))?;
        let mode = management
            .as_ref()
            .map(|value| {
                parse_enum(value.as_str(), &["static", "dynamic"]).map_err(|_| {
                    self.error(
                        &value.source,
                        DiagnosticKind::InvalidValue,
                        Some("Expected static or dynamic catalog management"),
                    )
                })
            })
            .transpose()?
            .unwrap_or("static");
        if mode == "dynamic" && !development_controls {
            let source = &management
                .as_ref()
                .expect("dynamic mode is explicit")
                .source;
            return Err(self.error(
                source,
                DiagnosticKind::WrongBinding,
                Some("Dynamic catalog management requires a development build"),
            ));
        }
        if mode == "dynamic" {
            self.mode = CatalogManagementMode::DevMemory;
        }
        self.record_control(
            CATALOG_MANAGEMENT,
            management,
            "static",
            "Selected role catalog mode",
        );

        if self.mode == CatalogManagementMode::Static || self.role() == ClusterRole::Worker {
            if let Some(entry) = self.public.get(CATALOG_STORE) {
                return Err(self.error(
                    &entry.source,
                    DiagnosticKind::WrongBinding,
                    Some("Catalog store is only available to a dynamic coordinator"),
                ));
            }
        } else {
            let store = self
                .take_public(public_declaration(CATALOG_STORE))?
                .ok_or_else(|| {
                    self.error(
                        &self.source(FilePurpose::Server, CATALOG_STORE),
                        DiagnosticKind::MissingValue,
                        Some("Dynamic coordinator requires an explicit memory catalog store"),
                    )
                })?;
            if store.as_str() != "memory" {
                return Err(self.error(
                    &store.source,
                    DiagnosticKind::InvalidValue,
                    Some("Dynamic coordinator requires an explicit memory catalog store"),
                ));
            }
            self.record_control(
                CATALOG_STORE,
                Some(store),
                "memory",
                "Development memory store",
            );
        }

        if self.mode == CatalogManagementMode::DevMemory {
            for key in ["catalog.config-dir", "catalog.disabled-catalogs"] {
                if let Some(entry) = self.public.get(key) {
                    return Err(self.error(
                        &entry.source,
                        DiagnosticKind::WrongBinding,
                        Some("Property is only available in static catalog mode"),
                    ));
                }
            }
        }
        Ok(())
    }

    fn record_control(
        &mut self,
        key: &str,
        value: Option<RoleValue>,
        default: &str,
        description: &'static str,
    ) {
        if let Some(value) = value {
            self.record_value(
                key,
                &value,
                RuntimeState::Effective(value.as_str().to_owned()),
                description,
            );
        } else {
            self.record_default(
                FilePurpose::Server,
                key,
                RuntimeState::Effective(default.to_owned()),
                DefaultSource::Trino,
                description,
            );
        }
    }

    pub(crate) fn take_logging_levels(
        &mut self,
    ) -> Result<Option<BTreeMap<String, RoleValue>>, Diagnostic> {
        let default_path = self.etc_dir.join("log.properties");
        let default_source = file_source(FilePurpose::Logging, default_path.clone());
        let default =
            read_optional(&default_path).map_err(|kind| self.error(&default_source, kind, None))?;
        let (bytes, source, private_origin) = if let Some(bytes) = default {
            self.public.remove(LOG_LEVELS_FILE);
            self.record_default(
                FilePurpose::Logging,
                LOG_LEVELS_FILE,
                RuntimeState::Effective(default_path.to_string_lossy().into_owned()),
                DefaultSource::DerivedByOwner,
                "Launcher role logging level file",
            );
            (bytes, default_source, None)
        } else if let Some(value) = self.take_public(public_declaration(LOG_LEVELS_FILE))? {
            let selected = self.resolve_loader_path(&value);
            let bytes = selected
                .read_optional(self)?
                .ok_or_else(|| selected.error(self, DiagnosticKind::MissingFile))?;
            self.record_value(
                LOG_LEVELS_FILE,
                &value,
                selected.report_value(),
                "Selected logging level file",
            );
            let private_origin = selected.sensitive.then_some(value.source);
            (
                bytes,
                file_source(FilePurpose::Logging, selected.path),
                private_origin,
            )
        } else {
            return Ok(None);
        };
        let rows = parse_properties(self.role, &source, &bytes).map_err(|error| {
            if let Some(origin) = &private_origin {
                self.error(origin, error.kind, Some("Selected logging level file"))
            } else {
                error
            }
        })?;
        let mut levels = BTreeMap::new();
        for (key, raw) in rows {
            let source = private_origin
                .clone()
                .unwrap_or_else(|| entry_source(&source, &key, raw.line));
            let level = std::str::from_utf8(&raw.value)
                .ok()
                .and_then(properties::logger_level)
                .ok_or_else(|| {
                    self.error(
                        &source,
                        DiagnosticKind::InvalidValue,
                        Some("Expected an Airlift logger level"),
                    )
                })?;
            levels.insert(
                key,
                RoleValue {
                    source,
                    shape: ReferenceUse::Literal,
                    text: ResolvedText::new(Cow::Owned(level), false),
                },
            );
        }
        Ok(Some(levels))
    }

    pub(crate) fn report_mut(&mut self) -> &mut EffectiveReport {
        &mut self.report
    }

    pub(crate) fn record_value(
        &mut self,
        canonical: &str,
        value: &RoleValue,
        runtime: RuntimeState,
        description: &'static str,
    ) {
        let metadata = value
            .source
            .key
            .as_deref()
            .and_then(|key| public_metadata(self.registry, key))
            .filter(|metadata| {
                metadata.canonical.as_deref().unwrap_or(&metadata.spelling) == canonical
            });
        let declaration = self.declaration(value.source.purpose, canonical);
        let mut row = property_report(
            canonical,
            value.source.clone(),
            declaration,
            metadata,
            description,
        );
        row.legacy_alias = metadata.is_some_and(|binding| binding.kind == KeyKind::Legacy);
        row.reference = Some(value.reference_use());
        row.status = role_runtime_status(runtime == RuntimeState::AcceptedNoEffect, row.status);
        row.runtime = if value.is_sensitive() && matches!(runtime, RuntimeState::Effective(_)) {
            RuntimeState::Redacted
        } else {
            runtime
        };
        self.report.properties.push(row);
    }

    pub(crate) fn record_default(
        &mut self,
        purpose: FilePurpose,
        key: &str,
        runtime: RuntimeState,
        default_source: DefaultSource,
        description: &'static str,
    ) {
        let metadata = public_metadata(self.registry, key);
        let declaration = self.declaration(purpose, key);
        let mut row = property_report(
            key,
            self.source(purpose, key),
            declaration,
            metadata,
            description,
        );
        row.default.source = default_source;
        row.status = role_runtime_status(runtime == RuntimeState::AcceptedNoEffect, row.status);
        row.runtime = runtime;
        self.report.properties.push(row);
    }

    fn declaration(&self, purpose: FilePurpose, key: &str) -> Option<super::PropertyDeclaration> {
        if matches!(
            purpose,
            FilePurpose::Node | FilePurpose::Server | FilePurpose::CommandLine
        ) {
            self.registry.public_declaration(key)
        } else {
            self.registry.declaration(purpose, key)
        }
    }

    fn record_entry_no_effect(
        &mut self,
        canonical: &str,
        entry: RoleEntry,
        description: &'static str,
    ) {
        let spelling = entry.source.key.as_deref().unwrap_or(canonical);
        let declaration = self.declaration(entry.source.purpose, canonical);
        let legacy_alias = canonical != spelling;
        let mut row = property_report(
            canonical,
            entry.source,
            declaration,
            entry.metadata,
            description,
        );
        row.legacy_alias = legacy_alias;
        row.reference = Some(raw_reference_use(&entry.raw));
        row.runtime = RuntimeState::AcceptedNoEffect;
        row.status = PropertyStatus::AcceptedNoEffect;
        self.report.properties.push(row);
    }

    pub(crate) fn finish(mut self) -> Result<EffectiveReport, Diagnostic> {
        if let Some((key, entry)) = self.sidecar.first_key_value() {
            if let Some(declaration) = self.declaration(FilePurpose::Sidecar, key)
                && let Policy::Unsupported(impact) = declaration.policy
            {
                return Err(self.error(
                    &entry.source,
                    DiagnosticKind::Unsupported(impact),
                    Some(
                        declaration
                            .recovery
                            .map_or(declaration.description, |recovery| recovery.0),
                    ),
                ));
            }
            return Err(self.error(
                &entry.source,
                DiagnosticKind::UnknownKey,
                Some("Undeclared NovaRocks role property"),
            ));
        }

        let profile = match (self.role(), self.mode) {
            (ClusterRole::Coordinator, CatalogManagementMode::Static) => "server-coordinator",
            (ClusterRole::Worker, CatalogManagementMode::Static) => "server-worker",
            (ClusterRole::Coordinator, CatalogManagementMode::DevMemory) => {
                "server-coordinator-dynamic"
            }
            (ClusterRole::Worker, CatalogManagementMode::DevMemory) => "server-worker-dynamic",
        };
        for (key, entry) in std::mem::take(&mut self.public) {
            let spelling = entry.source.key.as_deref().unwrap_or(&key);
            let purpose = match entry.metadata.map(|metadata| metadata.domain) {
                Some(Domain::Node) => FilePurpose::Node,
                Some(Domain::Server) => FilePurpose::Server,
                _ => entry.source.purpose,
            };
            let metadata = self
                .registry
                .bind_key(purpose, profile, true, spelling)
                .map_err(|kind| self.error(&entry.source, kind, None))?;
            let (policy, description) = self
                .declaration(purpose, &key)
                .map(|decl| (decl.policy, decl.description))
                .or_else(|| {
                    metadata.map(|metadata| super::impact::classify(&metadata.binding_class, &key))
                })
                .expect("known public binding has inventory metadata");
            if matches!(policy, Policy::AcceptedNoEffect(_)) {
                self.record_entry_no_effect(&key, entry, description);
                continue;
            }
            let kind = match policy {
                Policy::Unsupported(impact) => DiagnosticKind::Unsupported(impact),
                _ => DiagnosticKind::Unsupported(super::Impact::Unclassified),
            };
            return Err(self.error(&entry.source, kind, Some(description)));
        }
        self.report.properties.sort_by(|left, right| {
            (&left.source, &left.property).cmp(&(&right.source, &right.property))
        });
        self.report
            .plugins
            .sort_by(|left, right| (&left.source, &left.id).cmp(&(&right.source, &right.id)));
        Ok(self.report)
    }
}

fn file_source(purpose: FilePurpose, path: PathBuf) -> Source {
    Source {
        purpose,
        path,
        key: None,
        line: None,
    }
}

fn entry_source(file: &Source, key: &str, line: usize) -> Source {
    Source {
        key: Some(key.to_owned()),
        line: Some(line),
        ..file.clone()
    }
}

pub(crate) fn cli_source(key: &str) -> Source {
    Source {
        purpose: FilePurpose::CommandLine,
        path: PathBuf::from("command line"),
        key: Some(key.to_owned()),
        line: None,
    }
}

fn cli_entry(key: &str, value: Vec<u8>) -> RoleEntry {
    RoleEntry {
        raw: RawProperty { value, line: 0 },
        source: cli_source(key),
        metadata: None,
    }
}

fn diagnostic(
    role: Option<ClusterRole>,
    source: &Source,
    kind: DiagnosticKind,
    basis: Option<&'static str>,
) -> Diagnostic {
    Diagnostic {
        node: role.map_or("", role_name).to_owned(),
        role,
        source: source.clone(),
        kind,
        basis,
        defaulted_coordinator: false,
    }
}

fn read_optional(path: &Path) -> Result<Option<Vec<u8>>, DiagnosticKind> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(DiagnosticKind::UnreadableFile(error.kind())),
    }
}

fn observe_properties(
    role: Option<ClusterRole>,
    source: &Source,
    required: bool,
) -> Result<BTreeMap<String, RawProperty>, Diagnostic> {
    match read_optional(&source.path).map_err(|kind| diagnostic(role, source, kind, None))? {
        Some(bytes) => parse_properties(role, source, &bytes),
        None if required => Err(diagnostic(role, source, DiagnosticKind::MissingFile, None)),
        None => Ok(BTreeMap::new()),
    }
}

fn parse_properties(
    role: Option<ClusterRole>,
    source: &Source,
    bytes: &[u8],
) -> Result<BTreeMap<String, RawProperty>, Diagnostic> {
    let parsed = if source.purpose == FilePurpose::Node {
        node_properties::read(bytes)
    } else {
        properties::read(bytes)
    };
    parsed.map_err(|error| {
        let mut source = source.clone();
        source.key = error.key;
        source.line = Some(error.line);
        diagnostic(role, &source, error.kind.into(), None)
    })
}

fn entries(raw: BTreeMap<String, RawProperty>, file: &Source) -> BTreeMap<String, RoleEntry> {
    raw.into_iter()
        .map(|(key, raw)| {
            let source = entry_source(file, &key, raw.line);
            (
                key,
                RoleEntry {
                    raw,
                    source,
                    metadata: None,
                },
            )
        })
        .collect()
}

fn public_metadata(
    registry: &DeclarationRegistry,
    spelling: &str,
) -> Option<&'static InventoryKey> {
    let bindings = registry.upstream.keys.iter().filter(|metadata| {
        matches!(metadata.domain, Domain::Node | Domain::Server) && metadata.spelling == spelling
    });
    bindings.min_by_key(|metadata| match metadata.kind {
        KeyKind::Canonical => 0,
        KeyKind::Legacy => 1,
        KeyKind::Defunct => 2,
    })
}

fn published_field_roles(canonical: &str) -> Option<Roles> {
    PUBLISHED_FIELDS
        .iter()
        .find_map(|(field, roles)| (*field == canonical).then_some(*roles))
}

fn raw_reference_use(raw: &RawProperty) -> ReferenceUse {
    std::str::from_utf8(&raw.value).map_or(ReferenceUse::Unavailable, |text| {
        reference_use(References::scan(text).shape())
    })
}

fn reference_use(shape: ReferenceShape) -> ReferenceUse {
    match shape {
        ReferenceShape::Literal => ReferenceUse::Literal,
        ReferenceShape::Whole => ReferenceUse::Whole,
        ReferenceShape::Mixed => ReferenceUse::Mixed,
    }
}

fn role_runtime_status(no_effect: bool, declared: PropertyStatus) -> PropertyStatus {
    if no_effect {
        PropertyStatus::AcceptedNoEffect
    } else if declared == PropertyStatus::ResourceProtection {
        PropertyStatus::ResourceProtection
    } else {
        PropertyStatus::Mapped
    }
}

#[cfg(unix)]
fn node_path(bytes: &[u8]) -> Result<OsString, DiagnosticKind> {
    use std::os::unix::ffi::OsStringExt;
    if bytes.contains(&0) {
        return Err(DiagnosticKind::InvalidValue);
    }
    Ok(OsString::from_vec(bytes.to_vec()))
}

#[cfg(not(unix))]
fn node_path(bytes: &[u8]) -> Result<OsString, DiagnosticKind> {
    if bytes.contains(&0) {
        return Err(DiagnosticKind::InvalidValue);
    }
    std::str::from_utf8(bytes)
        .map(OsString::from)
        .map_err(|_| DiagnosticKind::NonUtf8Value)
}

pub(crate) fn process_data_dir(
    location: &LaunchLocation,
    etc_dir: &Path,
    data_override: Option<&Path>,
) -> Result<PathBuf> {
    let source = file_source(FilePurpose::Node, etc_dir.join("node.properties"));
    let data = if data_override.is_some() {
        None
    } else {
        observe_properties(None, &source, false)?.remove("node.data-dir")
    };
    instance_data_directory(location, data_override, data, &source)
        .map(|(path, _)| path)
        .map_err(|(source, kind)| {
            diagnostic(None, &source, kind, Some("Launcher data directory")).into()
        })
}

fn instance_data_directory(
    location: &LaunchLocation,
    data_override: Option<&Path>,
    data: Option<RawProperty>,
    node_source: &Source,
) -> Result<(PathBuf, Option<Source>), (Source, DiagnosticKind)> {
    if let Some(path) = data_override {
        return Ok((location.cwd.join(path), Some(cli_source("--data-dir"))));
    }
    if let Some(data) = data.filter(|data| !data.value.is_empty()) {
        let source = entry_source(node_source, "node.data-dir", data.line);
        let path = node_path(&data.value).map_err(|kind| (source.clone(), kind))?;
        return Ok((clean_absolute_path(&location.cwd.join(path)), Some(source)));
    }
    Ok((location.install_root.clone(), None))
}

fn clean_absolute_path(path: &Path) -> PathBuf {
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                clean.pop();
            }
            Component::CurDir => (),
            component => clean.push(component.as_os_str()),
        }
    }
    clean
}

#[cfg(test)]
mod tests;
