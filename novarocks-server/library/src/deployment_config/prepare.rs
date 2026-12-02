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
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use novarocks_config_value::{parse_boolean, parse_enum};
use novarocks_connector_iceberg::catalog_config::IcebergCatalogConfiguration;
use novarocks_types::ClusterRole;

use super::declarations::{
    DeclarationRegistry, DefaultPolicy, Domain, InventoryKey, KeyKind, Policy, PropertyDeclaration,
};
use super::properties::{PropertyErrorKind, RawProperty};
use super::references::{
    EnvNamespaces, NamespaceErrorKind, ReferenceShape, References, ResolveError,
    WholeReferenceIdentity,
};
use super::report::*;
use super::resource::ResourceProtectionOwner;
use super::value::{OwnerValue, PreparedProperty, ResolvedText};

#[derive(Clone, Copy)]
pub enum FileObservation<'a> {
    Present(&'a [u8]),
    Missing,
    Unreadable(std::io::ErrorKind),
    Unobserved,
}

pub struct FileInput<'a> {
    pub purpose: FilePurpose,
    pub path: &'a Path,
    pub observation: FileObservation<'a>,
}

pub struct PluginObservation<'a> {
    /// The upstream file reference, before the caller resolves the directory.
    pub configured_path: &'a Path,
    pub path: &'a Path,
    pub observation: FileObservation<'a>,
}

pub struct DeploymentInput<'a> {
    pub node: &'a str,
    pub role: ClusterRole,
    pub files: &'a [FileInput<'a>],
    pub plugins: &'a [PluginObservation<'a>],
    pub resource_owner: Option<&'a dyn ResourceProtectionOwner>,
}

#[derive(Debug, Default)]
pub(super) struct PreparedFile {
    pub(super) properties: BTreeMap<String, PreparedProperty>,
    whole_references: BTreeMap<String, WholeReferenceIdentity>,
}

#[derive(Debug)]
pub struct PreparedDeployment {
    pub role: ClusterRole,
    files: BTreeMap<FilePurpose, BTreeMap<PathBuf, PreparedFile>>,
    iceberg: BTreeMap<PathBuf, IcebergCatalogConfiguration>,
}

impl PreparedDeployment {
    pub fn property(
        &self,
        purpose: FilePurpose,
        path: &Path,
        key: &str,
    ) -> Option<&PreparedProperty> {
        self.files.get(&purpose)?.get(path)?.properties.get(key)
    }

    pub fn whole_reference(
        &self,
        purpose: FilePurpose,
        path: &Path,
        key: &str,
    ) -> Option<&WholeReferenceIdentity> {
        self.files
            .get(&purpose)?
            .get(path)?
            .whole_references
            .get(key)
    }

    pub fn iceberg_rest_catalog(&self, path: &Path) -> Option<&IcebergCatalogConfiguration> {
        self.iceberg.get(path)
    }
}

#[derive(Debug)]
pub struct PreparationResult {
    pub snapshot: Option<PreparedDeployment>,
    pub report: EffectiveReport,
    pub diagnostics: Vec<Diagnostic>,
}

impl DeclarationRegistry {
    pub fn prepare(&self, input: DeploymentInput<'_>) -> PreparationResult {
        self.prepare_with_env(input, |key| {
            // POSIX environment lookup cannot address these names.
            if key.contains(['=', '\0']) {
                None
            } else {
                std::env::var_os(key)
            }
        })
    }

    // Design: ADR-0282 (docs/adr/ADR-0282-role-local-trino-properties-preparation.md)
    pub fn prepare_with_env(
        &self,
        input: DeploymentInput<'_>,
        mut lookup: impl FnMut(&str) -> Option<OsString>,
    ) -> PreparationResult {
        let mut preparation = Preparation {
            registry: self,
            node: input.node,
            role: input.role,
            resource_owner: input.resource_owner,
            rejected: false,
            diagnostics: Vec::new(),
            report: EffectiveReport {
                node: input.node.to_owned(),
                role: input.role,
                properties: Vec::new(),
                plugins: Vec::new(),
            },
        };
        let mut snapshot = PreparedDeployment {
            role: input.role,
            files: BTreeMap::new(),
            iceberg: BTreeMap::new(),
        };
        let mut identities = BTreeSet::new();
        let mut files = BTreeMap::new();
        for file in input.files {
            let identity = (
                file.purpose,
                (file.purpose == FilePurpose::Catalog).then_some(file.path),
            );
            if file.purpose == FilePurpose::Plugin || !identities.insert(identity) {
                preparation.reject(source(file), DiagnosticKind::DuplicateFile, None);
                continue;
            }
            match file.observation {
                FileObservation::Present(bytes) => {
                    files.insert((file.purpose, file.path), (file, bytes));
                }
                FileObservation::Missing => {}
                FileObservation::Unreadable(reason) => {
                    preparation.reject(source(file), DiagnosticKind::UnreadableFile(reason), None)
                }
                FileObservation::Unobserved => {
                    preparation.reject(source(file), DiagnosticKind::UnobservedFile, None)
                }
            }
        }

        let secrets = files
            .iter()
            .find_map(|((purpose, _), file)| (*purpose == FilePurpose::Secrets).then_some(*file));
        let namespaces = EnvNamespaces::parse(secrets.map(|(_, bytes)| bytes));
        match namespaces {
            Ok(namespaces) if !preparation.rejected => {
                let mut inspected_server = false;
                for ((purpose, path), (file, bytes)) in files {
                    if purpose != FilePurpose::Secrets {
                        let properties = if purpose == FilePurpose::Node {
                            super::node_properties::read(bytes)
                        } else {
                            super::properties::read(bytes)
                        };
                        match properties {
                            Ok(properties) => {
                                let prepared = preparation.prepare_file(
                                    file,
                                    &properties,
                                    &namespaces,
                                    &mut lookup,
                                    input.plugins,
                                );
                                if let Some(config) = prepared.catalog {
                                    snapshot.iceberg.insert(path.to_owned(), config);
                                }
                                snapshot
                                    .files
                                    .entry(purpose)
                                    .or_default()
                                    .insert(path.to_owned(), prepared.file);
                            }
                            Err(error) => {
                                let mut origin = source(file);
                                origin.line = Some(error.line);
                                origin.key = error.key;
                                let failure = match error.kind {
                                    PropertyErrorKind::MalformedUnicodeEscape => {
                                        PropertiesFailure::MalformedUnicodeEscape
                                    }
                                    PropertyErrorKind::UnpairedSurrogate => {
                                        PropertiesFailure::UnpairedSurrogate
                                    }
                                    PropertyErrorKind::NonUtf8Key => PropertiesFailure::NonUtf8Key,
                                };
                                preparation.reject(
                                    origin,
                                    DiagnosticKind::InvalidProperties(failure),
                                    None,
                                );
                            }
                        }
                        inspected_server |= purpose == FilePurpose::Server;
                    }
                }
                if !inspected_server {
                    super::plugins::inspect(&mut preparation, &Default::default(), input.plugins);
                }
            }
            Ok(_) => {}
            Err(error) => {
                let mut origin =
                    source(secrets.expect("only a supplied namespace file can fail").0);
                origin.line = Some(error.line);
                let kind = match error.kind {
                    NamespaceErrorKind::InvalidToml | NamespaceErrorKind::InvalidDeclaration => {
                        DiagnosticKind::InvalidSecrets
                    }
                    NamespaceErrorKind::InvalidNamespace => DiagnosticKind::InvalidNamespace,
                    NamespaceErrorKind::DuplicateNamespace => DiagnosticKind::DuplicateNamespace,
                    NamespaceErrorKind::UnsupportedProvider => {
                        DiagnosticKind::UnsupportedSecretProvider
                    }
                };
                preparation.reject(origin, kind, None);
            }
        }
        preparation.report.properties.sort_by(|a, b| {
            (&a.source.purpose, &a.source.path, &a.property).cmp(&(
                &b.source.purpose,
                &b.source.path,
                &b.property,
            ))
        });
        preparation
            .report
            .plugins
            .sort_by(|a, b| (&a.id, &a.source).cmp(&(&b.id, &b.source)));
        preparation
            .diagnostics
            .sort_by(|a, b| a.source.cmp(&b.source));
        PreparationResult {
            snapshot: (!preparation.rejected).then_some(snapshot),
            report: preparation.report,
            diagnostics: preparation.diagnostics,
        }
    }
}

pub(super) struct Preparation<'a> {
    pub(super) registry: &'a DeclarationRegistry,
    node: &'a str,
    pub(super) role: ClusterRole,
    pub(super) resource_owner: Option<&'a dyn ResourceProtectionOwner>,
    rejected: bool,
    diagnostics: Vec<Diagnostic>,
    pub(super) report: EffectiveReport,
}

#[derive(Default)]
struct PreparedFileResult {
    file: PreparedFile,
    catalog: Option<IcebergCatalogConfiguration>,
}

fn source(file: &FileInput<'_>) -> Source {
    Source {
        purpose: file.purpose,
        path: file.path.to_owned(),
        key: None,
        line: None,
    }
}

pub(super) struct Entry<'a> {
    pub(super) source: Source,
    text: Option<&'a str>,
    references: Option<References<'a>>,
}

impl<'a> Entry<'a> {
    fn new(file: &FileInput<'_>, key: &str, raw: &'a RawProperty) -> Self {
        let text = std::str::from_utf8(&raw.value).ok();
        let references = match (file.purpose, key) {
            (FilePurpose::Logging, _) | (FilePurpose::Catalog, "connector.name") => None,
            _ => text.map(References::scan),
        };
        let mut origin = source(file);
        origin.key = Some(key.to_owned());
        origin.line = Some(raw.line);
        Self {
            source: origin,
            text,
            references,
        }
    }

    fn shape(&self) -> ReferenceUse {
        if self.text.is_none() {
            return ReferenceUse::Unavailable;
        }
        match self.references.as_ref().map(References::shape) {
            None | Some(ReferenceShape::Literal) => ReferenceUse::Literal,
            Some(ReferenceShape::Whole) => ReferenceUse::Whole,
            Some(ReferenceShape::Mixed) => ReferenceUse::Mixed,
        }
    }

    fn resolve(
        &self,
        sensitive: bool,
        namespaces: &EnvNamespaces,
        lookup: &mut impl FnMut(&str) -> Option<OsString>,
    ) -> Result<ResolvedText<'a>, DiagnosticKind> {
        let text = self.text.ok_or(DiagnosticKind::NonUtf8Value)?;
        let resolved = match &self.references {
            Some(references) => {
                references
                    .resolve(namespaces, lookup)
                    .map_err(|error| match error {
                        ResolveError::UndeclaredNamespace => DiagnosticKind::UndeclaredNamespace,
                        ResolveError::MissingEnvironment => DiagnosticKind::MissingEnvironment,
                        ResolveError::NonUtf8Environment => DiagnosticKind::NonUtf8Environment,
                    })?
            }
            None => Cow::Borrowed(text),
        };
        Ok(ResolvedText::new(
            resolved,
            sensitive || self.shape() != ReferenceUse::Literal,
        ))
    }
}

pub(super) struct FileEntries<'a, 'env, F> {
    entries: BTreeMap<&'a str, Entry<'a>>,
    resolved: BTreeMap<&'a str, ResolvedText<'a>>,
    namespaces: &'env EnvNamespaces,
    lookup: &'env mut F,
}

impl<'a, 'env, F: FnMut(&str) -> Option<OsString>> FileEntries<'a, 'env, F> {
    pub(super) fn control(
        &mut self,
        key: &str,
    ) -> Result<Option<(&ResolvedText<'a>, &Source)>, (Source, DiagnosticKind)> {
        let Some((spelling, entry)) = self.entries.get_key_value(key) else {
            return Ok(None);
        };
        if !self.resolved.contains_key(spelling) {
            let value = entry
                .resolve(false, self.namespaces, self.lookup)
                .map_err(|kind| (entry.source.clone(), kind))?;
            self.resolved.insert(spelling, value);
        }
        Ok(self
            .resolved
            .get(spelling)
            .map(|value| (value, &entry.source)))
    }
}

impl Preparation<'_> {
    pub(super) fn reject(
        &mut self,
        source: Source,
        kind: DiagnosticKind,
        basis: Option<&'static str>,
    ) {
        self.rejected = true;
        self.diagnose(source, kind, basis);
    }

    pub(super) fn diagnose(
        &mut self,
        source: Source,
        kind: DiagnosticKind,
        basis: Option<&'static str>,
    ) {
        self.diagnostics.push(Diagnostic {
            node: self.node.to_owned(),
            role: self.role,
            source,
            kind,
            basis,
        });
    }

    fn prepare_file(
        &mut self,
        file: &FileInput<'_>,
        properties: &BTreeMap<String, RawProperty>,
        namespaces: &EnvNamespaces,
        lookup: &mut impl FnMut(&str) -> Option<OsString>,
        plugins: &[PluginObservation<'_>],
    ) -> PreparedFileResult {
        let mut input = FileEntries {
            entries: properties
                .iter()
                .map(|(key, raw)| (key.as_str(), Entry::new(file, key, raw)))
                .collect(),
            resolved: BTreeMap::new(),
            namespaces,
            lookup,
        };
        let mut profile = match self.select_profile(file, &mut input) {
            Ok(profile) => profile,
            Err((origin, kind)) => {
                self.reject(origin, kind, None);
                return PreparedFileResult::default();
            }
        };
        let mut exact_binding = true;
        if file.purpose == FilePurpose::Server {
            match super::plugins::Controls::read(self, &mut input) {
                Ok(controls) => {
                    (profile, exact_binding) = controls.profile(profile);
                    super::plugins::inspect(self, &controls, plugins);
                }
                Err((origin, kind)) => {
                    self.reject(origin, kind, None);
                    return PreparedFileResult::default();
                }
            }
        }
        if file.purpose == FilePurpose::Logging {
            return PreparedFileResult {
                file: self.logging(input),
                catalog: None,
            };
        }

        let mut prepared = PreparedFile::default();
        let effective = self.bind_entries(file.purpose, profile, exact_binding, &input.entries);
        let mentioned: BTreeSet<_> = effective.keys().map(String::as_str).collect();
        for (canonical, property) in &effective {
            let Some((key, entry, metadata)) = property else {
                continue;
            };
            if let Some(identity) = entry
                .references
                .as_ref()
                .and_then(References::whole_identity)
            {
                prepared
                    .whole_references
                    .insert(canonical.clone(), identity);
            }
            let resolved = input.resolved.remove(key);
            let value = self.project_property(
                canonical,
                entry,
                *metadata,
                resolved,
                namespaces,
                input.lookup,
            );
            if let Some(value) = value {
                prepared.properties.insert(canonical.clone(), value);
            }
        }
        self.defaults(file, profile, &mentioned, &mut prepared);
        let catalog = self.project_catalog(file, &prepared);
        PreparedFileResult {
            file: prepared,
            catalog,
        }
    }

    fn select_profile(
        &self,
        file: &FileInput<'_>,
        input: &mut FileEntries<'_, '_, impl FnMut(&str) -> Option<OsString>>,
    ) -> Result<&'static str, (Source, DiagnosticKind)> {
        let coordinator = self.role == ClusterRole::Fe;
        if file.purpose != FilePurpose::Catalog {
            let mut dynamic = false;
            if file.purpose == FilePurpose::Server {
                if let Some((value, origin)) = input.control("coordinator")? {
                    let setting = parse_boolean(value.for_owner())
                        .map_err(|_| (origin.clone(), DiagnosticKind::InvalidValue))?;
                    if setting != coordinator {
                        return Err((origin.clone(), DiagnosticKind::WrongBinding));
                    }
                }
                if let Some((value, origin)) = input.control("catalog.management")? {
                    dynamic = parse_enum(value.for_owner(), &["static", "dynamic"])
                        .map_err(|_| (origin.clone(), DiagnosticKind::InvalidValue))?
                        == "dynamic";
                }
            }
            return Ok(match (coordinator, dynamic) {
                (true, false) => "server-coordinator",
                (false, false) => "server-worker",
                (true, true) => "server-coordinator-dynamic",
                (false, true) => "server-worker-dynamic",
            });
        }

        let Some((connector, origin)) = input.control("connector.name")? else {
            return Err((
                missing_property(file, "connector.name"),
                DiagnosticKind::MissingValue,
            ));
        };
        if connector.for_owner() != "iceberg" {
            return Err((
                origin.clone(),
                DiagnosticKind::Unsupported(Impact::Persistence),
            ));
        }
        let Some((catalog, origin)) = input.control("iceberg.catalog.type")? else {
            return Err((
                missing_property(file, "iceberg.catalog.type"),
                DiagnosticKind::MissingValue,
            ));
        };
        if parse_enum(catalog.for_owner(), &["rest"]).is_err() {
            return Err((
                origin.clone(),
                DiagnosticKind::Unsupported(Impact::Persistence),
            ));
        }
        for key in [
            "fs.hadoop.enabled",
            "fs.azure.enabled",
            "fs.gcs.enabled",
            "fs.local.enabled",
            "fs.cache.enabled",
        ] {
            if let Some((true, origin)) = self.catalog_boolean(input, key)? {
                return Err((origin, DiagnosticKind::Unsupported(Impact::Persistence)));
            }
        }
        let s3 = self
            .catalog_boolean(input, "fs.s3.enabled")?
            .is_some_and(|(enabled, _)| enabled);
        if s3
            && let Some((true, origin)) =
                self.catalog_boolean(input, "s3.security-mapping.enabled")?
        {
            return Err((origin, DiagnosticKind::Unsupported(Impact::Security)));
        }
        for (key, allow) in [
            ("iceberg.security", "ALLOW_ALL"),
            ("iceberg.rest-catalog.security", "NONE"),
        ] {
            if let Some((value, origin)) = input.control(key)?
                && parse_enum(value.for_owner(), &[allow]).is_err()
            {
                return Err((
                    origin.clone(),
                    DiagnosticKind::Unsupported(Impact::Security),
                ));
            }
        }
        Ok(match (coordinator, s3) {
            (true, true) => "iceberg-rest-s3-coordinator",
            (false, true) => "iceberg-rest-s3-worker",
            (true, false) => "iceberg-rest-coordinator",
            (false, false) => "iceberg-rest-worker",
        })
    }

    fn catalog_boolean(
        &self,
        input: &mut FileEntries<'_, '_, impl FnMut(&str) -> Option<OsString>>,
        canonical: &str,
    ) -> Result<Option<(bool, Source)>, (Source, DiagnosticKind)> {
        let aliases = self.registry.upstream.keys.iter().filter(|key| {
            key.domain == Domain::Catalog
                && key.kind == KeyKind::Legacy
                && key.canonical.as_deref() == Some(canonical)
        });
        let mut spelling = input.entries.get_key_value(canonical).map(|(&key, _)| key);
        for alias in aliases {
            if let Some((&key, entry)) = input.entries.get_key_value(alias.spelling.as_str()) {
                if spelling.is_some_and(|seen| seen != key) {
                    return Err((entry.source.clone(), DiagnosticKind::AliasConflict));
                }
                spelling = Some(key);
            }
        }
        let Some(spelling) = spelling else {
            return Ok(None);
        };
        input
            .control(spelling)?
            .map(|(value, origin)| {
                parse_boolean(value.for_owner())
                    .map(|setting| (setting, origin.clone()))
                    .map_err(|_| (origin.clone(), DiagnosticKind::InvalidValue))
            })
            .transpose()
    }

    fn bind_entries<'a>(
        &mut self,
        purpose: FilePurpose,
        profile: &str,
        exact_binding: bool,
        entries: &'a BTreeMap<&'a str, Entry<'a>>,
    ) -> BoundEntries<'a> {
        let mut effective = BTreeMap::new();
        for (&key, entry) in entries {
            let metadata = match self.registry.bind_key(purpose, profile, exact_binding, key) {
                Ok(metadata) => metadata,
                Err(kind) => {
                    self.reject(entry.source.clone(), kind, None);
                    let mut row =
                        property_report(key, entry.source.clone(), None, None, "Property binding");
                    row.runtime = RuntimeState::Rejected;
                    row.status = PropertyStatus::Rejected(kind);
                    self.report.properties.push(row);
                    continue;
                }
            };
            let canonical = metadata
                .and_then(|key| key.canonical.as_deref())
                .unwrap_or(key);
            match effective.entry(canonical.to_owned()) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(Some((key, entry, metadata)));
                }
                std::collections::btree_map::Entry::Occupied(mut slot) => {
                    self.reject(entry.source.clone(), DiagnosticKind::AliasConflict, None);
                    *slot.get_mut() = None;
                }
            }
        }
        effective
    }

    fn project_property(
        &mut self,
        canonical: &str,
        entry: &Entry<'_>,
        metadata: Option<&InventoryKey>,
        resolved: Option<ResolvedText<'_>>,
        namespaces: &EnvNamespaces,
        lookup: &mut impl FnMut(&str) -> Option<OsString>,
    ) -> Option<PreparedProperty> {
        let origin = &entry.source;
        let declaration = self.registry.declaration(origin.purpose, canonical);
        let (policy, description) = policy_of(declaration, metadata, canonical);
        let mut row = property_report(
            canonical,
            origin.clone(),
            declaration,
            metadata,
            description,
        );
        row.reference = Some(entry.shape());
        let sensitive = declaration.is_some_and(|entry| entry.sensitive)
            || metadata.is_some_and(|entry| entry.sensitive);
        let projected =
            if declaration.is_some_and(|declaration| !declaration.roles.includes(self.role)) {
                row.runtime = RuntimeState::OtherRole;
                Ok(None)
            } else {
                match policy {
                    Policy::AcceptedNoEffect(_) => {
                        row.runtime = RuntimeState::AcceptedNoEffect;
                        Ok(None)
                    }
                    Policy::Unsupported(impact) => Err(DiagnosticKind::Unsupported(impact)),
                    _ if metadata.is_some_and(|fact| fact.legacy_setter.is_some()) => {
                        Err(DiagnosticKind::UnsupportedLegacyConversion)
                    }
                    _ => {
                        let resolved = match resolved {
                            Some(value) => Ok(value),
                            None => entry.resolve(sensitive, namespaces, lookup),
                        };
                        resolved.and_then(|value| {
                            self.typed_projection(
                                declaration,
                                policy,
                                origin,
                                &value,
                                sensitive,
                                &mut row,
                            )
                        })
                    }
                }
            };
        let result = match projected {
            Ok(result) => result,
            Err(kind) => {
                self.reject(origin.clone(), kind, Some(description));
                row.runtime = RuntimeState::Rejected;
                None
            }
        };
        self.report.properties.push(row);
        result
    }

    fn typed_projection(
        &mut self,
        declaration: Option<PropertyDeclaration>,
        policy: Policy,
        source: &Source,
        text: &ResolvedText<'_>,
        sensitive: bool,
        row: &mut PropertyReport,
    ) -> Result<Option<PreparedProperty>, DiagnosticKind> {
        let sensitive = sensitive || text.is_sensitive();
        let (syntax, setting) = match policy {
            Policy::Supported(syntax) => (syntax, None),
            Policy::Mapped { syntax, setting } => (syntax, Some(setting)),
            Policy::Resource(key) => {
                return self.assess_protection(
                    key,
                    Some(text.for_owner()),
                    source,
                    sensitive,
                    None,
                    row,
                );
            }
            Policy::AcceptedNoEffect(_) | Policy::Unsupported(_) => {
                unreachable!("only consumed properties are projected")
            }
        };
        if row.property == "catalog.management" && text.for_owner().eq_ignore_ascii_case("dynamic")
        {
            return Err(DiagnosticKind::Unsupported(Impact::Persistence));
        }
        let value = syntax.parse(text.for_owner())?;
        let projected = PreparedProperty::new(
            source.clone(),
            setting,
            declaration.and_then(|entry| entry.session_property),
            sensitive,
            value,
        );
        row.runtime = projected.runtime();
        Ok(Some(projected))
    }

    fn defaults(
        &mut self,
        file: &FileInput<'_>,
        profile: &str,
        mentioned: &BTreeSet<&str>,
        prepared: &mut PreparedFile,
    ) {
        let mut defaults = BTreeMap::new();
        if let Some(domain) = Domain::of(file.purpose) {
            for key in self.registry.upstream.keys.iter().filter(|key| {
                key.domain == domain && key.kind == KeyKind::Canonical && key.applies_to(profile)
            }) {
                defaults.entry(key.spelling.as_str()).or_insert(Some(key));
            }
        }
        defaults.extend(
            self.registry
                .declarations
                .values()
                .filter(|entry| entry.purpose == file.purpose)
                .filter(|entry| Domain::of(entry.purpose).is_none())
                .map(|entry| (entry.key, None)),
        );
        for (canonical, metadata) in defaults {
            if mentioned.contains(canonical) {
                continue;
            }
            let declaration = self.registry.declaration(file.purpose, canonical);
            let (policy, description) = policy_of(declaration, metadata, canonical);
            let origin = missing_property(file, canonical);
            let mut row = property_report(
                canonical,
                origin.clone(),
                declaration,
                metadata,
                description,
            );
            let result = match declaration {
                Some(declaration) if !declaration.roles.includes(self.role) => {
                    row.runtime = RuntimeState::OtherRole;
                    row.default.source = DefaultSource::NotApplicable;
                    Ok(None)
                }
                Some(declaration) => match policy {
                    Policy::Resource(key) => {
                        let user_limit = prepared.properties.get("query.max-memory");
                        self.assess_protection(key, None, &origin, false, user_limit, &mut row)
                    }
                    Policy::Supported(_) | Policy::Mapped { .. } => match declaration.default {
                        DefaultPolicy::Required => Err(DiagnosticKind::MissingValue),
                        DefaultPolicy::Trino(value) | DefaultPolicy::Fixed(value) => {
                            let text =
                                ResolvedText::new(Cow::Borrowed(value), declaration.sensitive);
                            self.typed_projection(
                                Some(declaration),
                                policy,
                                &origin,
                                &text,
                                declaration.sensitive,
                                &mut row,
                            )
                        }
                        DefaultPolicy::Unavailable => Ok(None),
                    },
                    _ => Ok(None),
                },
                None => Ok(None),
            };
            match result {
                Ok(Some(value)) => {
                    prepared.properties.insert(canonical.to_owned(), value);
                }
                Ok(None) => {}
                Err(kind) => {
                    self.reject(origin, kind, Some(description));
                    row.runtime = RuntimeState::Rejected;
                }
            }
            self.report.properties.push(row);
        }
    }

    fn logging(
        &mut self,
        input: FileEntries<'_, '_, impl FnMut(&str) -> Option<OsString>>,
    ) -> PreparedFile {
        let mut prepared = PreparedFile::default();
        for (key, entry) in input.entries {
            let mut row = property_report(key, entry.source.clone(), None, None, "Logger level");
            row.reference = Some(ReferenceUse::Literal);
            row.status = PropertyStatus::Supported;
            let level = entry.text.map(str::to_uppercase).filter(|value| {
                matches!(
                    value.as_str(),
                    "OFF" | "ERROR" | "WARN" | "INFO" | "DEBUG" | "TRACE"
                )
            });
            if let Some(level) = level {
                let value =
                    PreparedProperty::new(entry.source, None, None, false, OwnerValue::Text(level));
                row.runtime = value.runtime();
                prepared.properties.insert(key.to_owned(), value);
            } else {
                self.reject(
                    entry.source,
                    DiagnosticKind::InvalidValue,
                    Some("Expected an Airlift logger level"),
                );
                row.runtime = RuntimeState::Rejected;
            }
            self.report.properties.push(row);
        }
        prepared
    }
}

type BoundEntries<'a> =
    BTreeMap<String, Option<(&'a str, &'a Entry<'a>, Option<&'static InventoryKey>)>>;

impl DeclarationRegistry {
    fn bind_key(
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

fn missing_property(file: &FileInput<'_>, key: &str) -> Source {
    let mut origin = source(file);
    origin.key = Some(key.to_owned());
    origin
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

fn property_report(
    property: &str,
    source: Source,
    declaration: Option<PropertyDeclaration>,
    metadata: Option<&InventoryKey>,
    description: &'static str,
) -> PropertyReport {
    let policy = policy_of(declaration, metadata, property).0;
    let status = match policy {
        Policy::Supported(_) => PropertyStatus::Supported,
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
    }
}

#[cfg(test)]
mod binding_tests {
    use super::*;

    #[test]
    fn hms_legacy_timeout_cannot_select_only_one_of_its_two_bindings() {
        let registry = DeclarationRegistry::trino_484(&[]).unwrap();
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
