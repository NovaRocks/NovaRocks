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

//! Public configuration projection shared by preflight output and startup logs.

use std::path::{Component as PathComponent, Path, PathBuf};

use anyhow::Result;
use novarocks_cluster_types::ClusterRole;
use serde::Serialize;
use serde_json::{Value, json};

use crate::launch::{
    LaunchArgs, LaunchLocation, PrintConfigFormat, ResolvedServerLaunch, RoleConfig, role_name,
};

use super::declarations::{DeclarationRegistry, SERVER};
use super::report::{
    DefaultSource, Diagnostic, DiagnosticKind, PluginState, PropertyReport, PropertyStatus,
    ReferenceUse, RuntimeState,
};
use super::resource::{ProtectionConstraint, ProtectionStatus};
use super::{FilePurpose, Impact};

#[derive(Serialize)]
struct Document {
    schema_version: u32,
    outcome: &'static str,
    development_controls: bool,
    roles: Vec<EffectiveRole>,
    diagnostics: Vec<Value>,
}

#[derive(Serialize)]
pub(crate) struct EffectiveRole {
    role: Option<&'static str>,
    expected_role: Option<&'static str>,
    pid_file: Option<PathBuf>,
    pid_file_origin: Option<&'static str>,
    etc_dir: PathBuf,
    node: Option<String>,
    properties: Vec<EffectiveProperty>,
    plugins: Vec<Value>,
    missing_default_protections: Vec<Value>,
    required_changes: Vec<Value>,
}

#[derive(Serialize)]
struct EffectiveProperty {
    file: PathBuf,
    catalog: Option<String>,
    key: String,
    line: Option<usize>,
    origin: &'static str,
    configured_origin: Option<&'static str>,
    default: EffectiveDefault,
    value: EffectiveValue,
    reference: Option<&'static str>,
    status: &'static str,
    impact: Option<&'static str>,
    sensitive: bool,
    legacy_alias: bool,
    description: &'static str,
    owner: &'static str,
    recovery: Option<&'static str>,
    protection: Option<Value>,
}

#[derive(Serialize)]
struct EffectiveDefault {
    value: Option<String>,
    source: &'static str,
}

#[derive(Serialize)]
struct EffectiveValue {
    state: &'static str,
    text: Option<String>,
}

impl Document {
    fn prepared(launch: &ResolvedServerLaunch, registry: &DeclarationRegistry) -> Self {
        let roles = match launch {
            ResolvedServerLaunch::Fe(role) | ResolvedServerLaunch::Be(role) => {
                vec![EffectiveRole::prepared(role, registry)]
            }
            ResolvedServerLaunch::AllInOne { fe, be } => {
                vec![
                    EffectiveRole::prepared(fe, registry),
                    EffectiveRole::prepared(be, registry),
                ]
            }
        };
        Self {
            schema_version: 2,
            outcome: "prepared",
            development_controls: cfg!(novarocks_dev_controls),
            roles,
            diagnostics: Vec::new(),
        }
    }

    fn rejected(roles: Vec<EffectiveRole>, diagnostic: Value) -> Self {
        Self {
            schema_version: 2,
            outcome: "rejected",
            development_controls: cfg!(novarocks_dev_controls),
            roles,
            diagnostics: vec![diagnostic],
        }
    }

    fn print(&self, format: PrintConfigFormat) -> Result<()> {
        match format {
            PrintConfigFormat::Json => println!("{}", serde_json::to_string(self)?),
            PrintConfigFormat::Table => {
                for role in &self.roles {
                    for line in role.table_lines() {
                        println!("{line}");
                    }
                }
                for diagnostic in &self.diagnostics {
                    println!("{}", diagnostic["message"].as_str().unwrap_or_default());
                }
            }
        }
        Ok(())
    }
}

impl EffectiveRole {
    fn prepared(role: &RoleConfig, registry: &DeclarationRegistry) -> Self {
        let mut effective = Self::new(Some(role.role), None, role.path.clone());
        effective.node = Some(role.report.node.clone());
        if let Some(pid_file) = &role.pid_file {
            effective.pid_file = Some(pid_file.path.clone());
            effective.pid_file_origin = Some(if pid_file.explicit {
                "command-line"
            } else {
                "launcher-default"
            });
        }
        effective.properties = role
            .report
            .properties
            .iter()
            .map(|row| EffectiveProperty::from_report(&role.path, row, registry))
            .collect();
        effective
            .properties
            .extend(role.report.catalog_properties.iter().map(|row| {
                let mut property =
                    EffectiveProperty::from_report(&role.path, &row.property, registry);
                property.catalog = Some(row.catalog.clone());
                property.owner = row.owner;
                property.recovery = row.recovery;
                property.impact = row.impact.map(Impact::as_str);
                property
            }));
        effective.properties.sort_by(|left, right| {
            (&left.catalog, &left.file, &left.key).cmp(&(&right.catalog, &right.file, &right.key))
        });
        effective.plugins = role
            .report
            .plugins
            .iter()
            .map(|row| {
                json!({
                    "id": row.id,
                    "file": role_relative(&role.path, &row.source.path),
                    "state": match row.state {
                        PluginState::NotApplicable => "not-applicable",
                        PluginState::Replaced => "replaced",
                        PluginState::Absent => "absent",
                        PluginState::Active => "active",
                        PluginState::ActiveNoEffect => "active-no-effect",
                        PluginState::Rejected => "rejected",
                    },
                    "impact": row.impact.as_str(),
                    "owner": row.owner,
                })
            })
            .collect();
        effective.missing_default_protections = role
            .memory_protections()
            .filter(|(_, protection)| protection.status == ProtectionStatus::Unavailable)
            .map(|(key, protection)| {
                json!({
                    "key": key, "trino_default": protection.trino_default,
                    "owner": protection.owner, "recovery": protection.recovery,
                })
            })
            .collect();
        effective
    }

    fn new(role: Option<ClusterRole>, expected: Option<ClusterRole>, etc_dir: PathBuf) -> Self {
        Self {
            role: role.map(role_name),
            expected_role: expected.map(role_name),
            pid_file: None,
            pid_file_origin: None,
            etc_dir,
            node: None,
            properties: Vec::new(),
            plugins: Vec::new(),
            missing_default_protections: Vec::new(),
            required_changes: Vec::new(),
        }
    }

    fn table_lines(&self) -> Vec<String> {
        let mut lines = vec![
            format!(
                "Role {} ({})",
                self.role.unwrap_or("unknown"),
                self.etc_dir.display()
            ),
            "Key | File | Default | Actual | Origin | Status | Impact | Owner".to_owned(),
        ];
        if let (Some(path), Some(origin)) = (&self.pid_file, self.pid_file_origin) {
            lines.insert(1, format!("PID file {} ({origin})", path.display()));
        }
        if let Some(expected) = self.expected_role {
            lines.insert(1, format!("Expected role {expected}"));
        }
        let mut current_catalog = None;
        for property in &self.properties {
            if current_catalog != property.catalog.as_deref() {
                current_catalog = property.catalog.as_deref();
                if let Some(name) = current_catalog {
                    lines.push(format!("Catalog {name}"));
                }
            }
            let value = property
                .value
                .text
                .as_deref()
                .unwrap_or(property.value.state);
            let default_value = property.default.value.as_deref().unwrap_or("—");
            lines.push(format!(
                "{} | {} | {} | {} | {} | {} | {} | {}",
                property.key.escape_debug(),
                property.file.display(),
                default_value.escape_debug(),
                value.escape_debug(),
                property.origin,
                property.status,
                property.impact.unwrap_or("—"),
                property.owner,
            ));
            if property.catalog.is_some()
                && property.key == novarocks_iceberg::catalog_config::declarations::FS_CACHE_ENABLED
                && !property.sensitive
            {
                lines.push(property.description.to_owned());
            }
        }
        if !self.missing_default_protections.is_empty() {
            lines.push("Missing default protections".to_owned());
            lines.extend(self.missing_default_protections.iter().map(|row| {
                format!(
                    "{} | {} | {}",
                    row["key"].as_str().unwrap_or_default(),
                    row["owner"].as_str().unwrap_or_default(),
                    row["recovery"].as_str().unwrap_or_default(),
                )
            }));
        }
        if !self.required_changes.is_empty() {
            lines.push("Required changes".to_owned());
            lines.extend(self.required_changes.iter().map(|row| {
                format!(
                    "{} | {} | {} | {}",
                    row["action"].as_str().unwrap_or_default(),
                    row["file"].as_str().unwrap_or_default(),
                    row["key"].as_str().unwrap_or_default(),
                    row["reason"].as_str().unwrap_or_default(),
                )
            }));
        }
        lines
    }
}

impl EffectiveProperty {
    fn from_report(base: &Path, row: &PropertyReport, registry: &DeclarationRegistry) -> Self {
        let declaration = if matches!(
            row.source.purpose,
            FilePurpose::Node | FilePurpose::Server | FilePurpose::CommandLine
        ) {
            registry.public_declaration(&row.property)
        } else {
            registry.declaration(row.source.purpose, &row.property)
        };
        let sensitive = declaration.is_some_and(|declaration| declaration.sensitive)
            || row.runtime == RuntimeState::Redacted;
        let origin = if row.source.purpose == FilePurpose::CommandLine {
            "command-line"
        } else if row.source.line.is_some() {
            "explicit"
        } else {
            "default"
        };
        let default_value = if sensitive {
            None
        } else {
            row.default
                .fixed
                .clone()
                .or_else(|| row.default.reference.clone())
        };
        let (state, text) = if let Some(applied) = &row.launcher_override {
            ("effective", Some(applied.value.clone()))
        } else if sensitive {
            ("redacted", None)
        } else {
            match &row.runtime {
                RuntimeState::Effective(value) => ("effective", Some(value.clone())),
                RuntimeState::Redacted => unreachable!("The redacted projection is sensitive"),
                RuntimeState::AcceptedNoEffect => ("accepted-no-effect", None),
                RuntimeState::OtherRole => ("other-role", None),
                RuntimeState::Unavailable => ("unavailable", None),
                RuntimeState::Rejected => ("rejected", None),
            }
        };
        let (status, impact) = match row.status {
            PropertyStatus::Supported => ("supported", None),
            PropertyStatus::Mapped => ("mapped", None),
            PropertyStatus::AcceptedNoEffect => (
                "accepted-no-effect",
                declaration.and_then(|declaration| match declaration.policy {
                    super::Policy::AcceptedNoEffect(impact) => Some(impact.as_str()),
                    _ => None,
                }),
            ),
            PropertyStatus::Unsupported(impact) => ("unsupported", Some(impact.as_str())),
            PropertyStatus::ResourceProtection => (
                "resource-protection",
                Some(Impact::ResourceProtection.as_str()),
            ),
            PropertyStatus::Rejected(_) => ("rejected", None),
        };
        let protection = row.protection.as_ref().map(|protection| {
            json!({
                "status": if protection.status == ProtectionStatus::Satisfied { "satisfied" } else { "unavailable" },
                "trino_default": protection.trino_default,
                "requested": protection.requested.filter(|_| !sensitive).map(constraint),
                "actual": protection.actual.filter(|_| !sensitive).map(constraint),
                "percentage": protection.percentage.as_deref().filter(|_| !sensitive),
                "percentage_basis": protection.percentage_basis.filter(|_| !sensitive).map(|basis| json!({
                    "bytes": basis.bytes,
                    "source": basis.source,
                })),
            })
        });
        Self {
            file: role_relative(base, &row.source.path),
            catalog: None,
            key: row.property.clone(),
            line: row.source.line,
            origin: row.launcher_override.as_ref().map_or(origin, |applied| {
                if applied.explicit {
                    "command-line"
                } else {
                    "launcher-default"
                }
            }),
            configured_origin: row.launcher_override.as_ref().map(|_| origin),
            default: EffectiveDefault {
                value: default_value,
                source: match row.default.source {
                    DefaultSource::Trino => "trino",
                    DefaultSource::FixedByOwner => "fixed-by-owner",
                    DefaultSource::DerivedByOwner => "derived-by-owner",
                    DefaultSource::Required => "required",
                    DefaultSource::NotApplicable => "not-applicable",
                    DefaultSource::Unavailable => "unavailable",
                },
            },
            value: EffectiveValue { state, text },
            reference: row.reference.map(|reference| match reference {
                ReferenceUse::Literal => "literal",
                ReferenceUse::Whole => "whole",
                ReferenceUse::Mixed => "mixed",
                ReferenceUse::Unavailable => "unavailable",
            }),
            status,
            impact,
            sensitive,
            legacy_alias: row.legacy_alias,
            description: row.description,
            owner: row
                .protection
                .as_ref()
                .map(|protection| protection.owner)
                .or(declaration.map(|declaration| declaration.owner.name))
                .unwrap_or(SERVER.name),
            recovery: row
                .protection
                .as_ref()
                .map(|protection| protection.recovery)
                .or(declaration
                    .and_then(|declaration| declaration.recovery)
                    .map(|recovery| recovery.0)),
            protection,
        }
    }
}

fn constraint(value: ProtectionConstraint) -> Value {
    use super::resource::{ProtectionMetric, ProtectionMode, ProtectionScope};
    json!({
        "scope": match value.scope {
            ProtectionScope::WholeQuery => "whole-query",
            ProtectionScope::PerNode => "per-node",
        },
        "metric": match value.metric {
            ProtectionMetric::UserMemory => "user-memory",
            ProtectionMetric::TotalMemory => "total-memory",
            ProtectionMetric::UntrackedMemoryReserve => "untracked-memory-reserve",
        },
        "mode": match value.mode {
            ProtectionMode::NonTaskRetryWithoutOvercommit => "non-task-retry-without-overcommit",
            ProtectionMode::TaskRetry => "task-retry",
            ProtectionMode::All => "all",
        },
        "bytes": value.bytes,
    })
}

fn role_relative(base: &Path, file: &Path) -> PathBuf {
    if !file.is_absolute() {
        return file.to_owned();
    }
    let common = base
        .components()
        .zip(file.components())
        .take_while(|(a, b)| a == b)
        .count();
    let mut path: PathBuf = base
        .components()
        .skip(common)
        .filter(|component| *component != PathComponent::RootDir)
        .map(|_| "..")
        .collect();
    for component in file.components().skip(common) {
        path.push(component);
    }
    path
}

pub(crate) fn log_role(role: &RoleConfig, registry: &DeclarationRegistry) {
    let effective = EffectiveRole::prepared(role, registry);
    for line in effective.table_lines() {
        tracing::info!(target: "novarocks::config", "{line}");
    }
    for gap in effective.missing_default_protections {
        tracing::warn!(target: "novarocks::config",
            key = gap["key"].as_str().unwrap_or_default(),
            owner = gap["owner"].as_str().unwrap_or_default(),
            recovery = gap["recovery"].as_str().unwrap_or_default(),
            "Default memory protection is unavailable"
        );
    }
}

pub(crate) fn print_config(args: LaunchArgs) -> Result<bool> {
    use crate::launch::{prepare_launch, print_warnings, role_observations};

    let registry = DeclarationRegistry::trino_484()?;
    let format = args
        .print_config
        .expect("Configuration output was requested");
    let location = LaunchLocation::observe()?;
    crate::launcher::log_action(&args, &location);
    let mut observations = role_observations(&args, &location);
    let result = prepare_launch(args, &location, &mut observations);
    print_warnings(&observations);
    let (document, success) = match result {
        Ok(launch) => (Document::prepared(&launch, registry), true),
        Err(error) => {
            let failure = error.downcast_ref::<Diagnostic>();
            let mut roles = Vec::with_capacity(observations.len());
            for slot in observations {
                let changes = slot
                    .actual
                    .map_or_else(Vec::new, |role| required_changes(&slot, role, registry));
                let mut document = EffectiveRole::new(slot.actual, slot.expected, slot.etc_dir);
                document.required_changes = changes;
                if let Some(failure) = failure.filter(|failure| {
                    failure.source.path.starts_with(&document.etc_dir)
                        || (slot.expected.is_none() && failure.role == slot.actual)
                }) {
                    if !failure.node.is_empty() {
                        document.node = Some(failure.node.clone());
                    }
                    if needs_key_removal(failure)
                        && let Some(key) = failure.source.key.as_deref()
                    {
                        let file = role_relative(&document.etc_dir, &failure.source.path);
                        let exists = document.required_changes.iter().any(|change| {
                            change["key"] == key
                                && change["file"] == file.to_string_lossy().as_ref()
                        });
                        if !exists {
                            document.required_changes.push(json!({
                                "action": "delete-key", "file": file, "catalog": null,
                                "key": key, "line": failure.source.line,
                                "reason": diagnostic_code(failure.kind), "owner": SERVER.name,
                                "recovery": failure.basis,
                            }));
                        }
                    }
                }
                roles.push(document);
            }
            let diagnostic = if let Some(failure) = failure {
                let base = roles
                    .iter()
                    .filter(|role| failure.source.path.starts_with(&role.etc_dir))
                    .max_by_key(|role| role.etc_dir.components().count())
                    .map_or(Path::new(""), |role| &role.etc_dir);
                failure_report(failure, base, registry, format!("{error:#}"))
            } else {
                json!({
                    "role": null, "node": null, "file": null, "key": null, "line": null,
                    "kind": "preparation-error", "message": format!("{error:#}"),
                    "owner": SERVER.name, "recovery": null, "content": null,
                })
            };
            (Document::rejected(roles, diagnostic), false)
        }
    };
    document.print(format)?;
    Ok(success)
}

fn failure_report(
    failure: &Diagnostic,
    base: &Path,
    registry: &DeclarationRegistry,
    message: String,
) -> Value {
    let declaration =
        registry.public_declaration(failure.source.key.as_deref().unwrap_or_default());
    let recovery = failure
        .content
        .as_ref()
        .and_then(|content| {
            let location = content.location();
            if location.is_empty() {
                None
            } else if content.path.is_some()
                && matches!(
                    failure.kind,
                    DiagnosticKind::Unsupported(Impact::ResourceProtection)
                )
            {
                Some(format!("{location}: {}", content.reason))
            } else {
                Some(format!("Correct {location}"))
            }
        })
        .or_else(|| {
            declaration
                .and_then(|declaration| declaration.recovery)
                .map(|recovery| recovery.0)
                .or(failure.basis)
                .map(str::to_owned)
        });
    json!({
        "role": failure.role.map(role_name), "node": failure.role.map(|_| &failure.node),
        "file": role_relative(base, &failure.source.path),
        "key": failure.source.key, "line": failure.source.line,
        "kind": diagnostic_code(failure.kind), "message": message,
        "owner": declaration.map_or(SERVER.name, |declaration| declaration.owner.name),
        "recovery": recovery,
        "content": failure.content.as_ref().map(|content| json!({
            "file": content.file.as_deref().map(|file| role_relative(base, file)),
            "path": content.path, "line": content.line, "column": content.column,
            "reason": content.reason,
        })),
    })
}

fn needs_key_removal(failure: &Diagnostic) -> bool {
    // The key only selects the content. Removing it would not correct the error.
    failure.content.is_none()
        && matches!(
            failure.kind,
            DiagnosticKind::Unsupported(_)
                | DiagnosticKind::UnfulfilledProtection
                | DiagnosticKind::DefunctKey
                | DiagnosticKind::UnsupportedLegacyConversion
        )
}

fn diagnostic_code(kind: DiagnosticKind) -> &'static str {
    use DiagnosticKind::*;
    match kind {
        UnobservedFile => "unobserved-file",
        MissingFile => "missing-file",
        UnreadableFile(_) => "unreadable-file",
        InvalidProperties(_) => "invalid-properties",
        NonUtf8Value => "non-utf8-value",
        InvalidSecrets => "invalid-secrets",
        InvalidNamespace => "invalid-namespace",
        DuplicateNamespace => "duplicate-namespace",
        UnsupportedSecretProvider => "unsupported-secret-provider",
        UndeclaredNamespace => "undeclared-namespace",
        MissingEnvironment => "missing-environment",
        NonUtf8Environment => "non-utf8-environment",
        InvalidPublicSource => "invalid-public-source",
        UnauthorizedPublicReference => "unauthorized-public-reference",
        DuplicateFile => "duplicate-file",
        UnknownKey => "unknown-key",
        UnverifiedCoverage => "unverified-coverage",
        WrongBinding => "wrong-binding",
        DefunctKey => "defunct-key",
        AliasConflict => "alias-conflict",
        UnsupportedLegacyConversion => "unsupported-legacy-conversion",
        Unsupported(_) => "unsupported",
        InvalidValue | InvalidTemplateCandidate(_) => "invalid-value",
        MissingValue => "missing-value",
        UnsupportedPlugin(_) => "unsupported-plugin",
        ConnectorConfiguration => "connector-configuration",
        UnfulfilledProtection => "unfulfilled-protection",
        MissingDefaultProtection => "missing-default-protection",
    }
}

fn required_changes(
    slot: &super::RoleObservation,
    role: ClusterRole,
    registry: &DeclarationRegistry,
) -> Vec<Value> {
    use std::collections::BTreeSet;
    use std::fs;

    use super::declarations::{Domain, KeyKind};
    use super::{DISCOVERY_URI, DefaultPolicy, Policy, properties, roles_include};

    let etc_dir = &slot.etc_dir;
    let Some(observed) = &slot.properties else {
        return Vec::new();
    };
    let mut changes = Vec::new();
    let mut present = BTreeSet::new();
    let mut skipped = BTreeSet::new();
    let mut catalog_directory = etc_dir.join("catalog");
    let mut static_catalogs = true;
    for (file, purpose, entries) in [
        ("node.properties", FilePurpose::Node, &observed.node),
        ("config.properties", FilePurpose::Server, &observed.public),
        (
            "novarocks.properties",
            FilePurpose::Sidecar,
            &observed.sidecar,
        ),
    ] {
        if purpose == FilePurpose::Sidecar {
            if let Some(value) = entries.get("novarocks.catalog.skip-catalogs")
                && let Ok(names) = serde_json::from_slice::<Vec<String>>(&value.value)
            {
                skipped.extend(names);
            }
        } else if purpose == FilePurpose::Server {
            if let Some(value) = entries.get("catalog.disabled-catalogs")
                && let Ok(value) = std::str::from_utf8(&value.value)
            {
                skipped.extend(value.split(',').map(str::trim).map(str::to_owned));
            }
            if let Some(value) = entries.get("catalog.management") {
                static_catalogs = value.value != b"dynamic";
            }
            if let Some(value) = entries.get("catalog.config-dir")
                && let Ok(value) = std::str::from_utf8(&value.value)
                && !value.contains("${")
            {
                let path = Path::new(value);
                if path.is_absolute() {
                    catalog_directory = path.to_path_buf();
                } else if let Ok(relative) = path.strip_prefix("etc") {
                    catalog_directory = etc_dir.join(relative);
                }
            }
        }
        for (spelling, raw) in entries {
            let inventory = registry
                .upstream
                .keys_for(Domain::Node, spelling)
                .chain(registry.upstream.keys_for(Domain::Server, spelling))
                .min_by_key(|key| match key.kind {
                    KeyKind::Canonical => 0,
                    KeyKind::Legacy => 1,
                    KeyKind::Defunct => 2,
                });
            let canonical = inventory
                .and_then(|key| key.canonical.as_deref())
                .unwrap_or(spelling);
            present.insert(canonical.to_owned());
            let declaration = if purpose == FilePurpose::Sidecar {
                registry.declaration(FilePurpose::Sidecar, canonical)
            } else {
                registry.public_declaration(canonical)
            };
            let gap = declaration.and_then(|declaration| match declaration.policy {
                Policy::Resource(request) => super::resource::default_host_gap(role, request),
                _ => None,
            });
            let reason = if gap.is_some() {
                Some("Requested memory protection is unavailable for this role")
            } else if inventory.is_some_and(|entry| {
                entry.kind == KeyKind::Defunct || entry.legacy_setter.is_some()
            }) {
                Some("Retired key or legacy setter without an exact mapping")
            } else if let Some(declaration) = declaration {
                match declaration.policy {
                    Policy::Unsupported(_) => Some(declaration.description),
                    _ if purpose == FilePurpose::Sidecar
                        && !roles_include(declaration.roles, role) =>
                    {
                        Some("Property is not available in this role")
                    }
                    _ => None,
                }
            } else if purpose == FilePurpose::Sidecar {
                Some("Unknown NovaRocks role property")
            } else if let Some(entry) = inventory {
                matches!(
                    super::impact::classify(&entry.binding_class, canonical).0,
                    Policy::Unsupported(_)
                )
                .then_some("This Trino property has no equivalent configured behavior")
            } else {
                Some("Unknown Trino role property")
            };
            if let Some(reason) = reason {
                changes.push(json!({
                    "action": "delete-key",
                    "file": file, "catalog": null, "key": spelling,
                    "line": raw.line, "reason": reason,
                    "owner": if gap.is_some() { novarocks_memory::protection::COMPONENT } else { declaration.map_or(SERVER.name, |entry| entry.owner.name) },
                    "recovery": gap.or_else(|| declaration.and_then(|entry| entry.recovery).map(|recovery| recovery.0)),
                }));
            }
        }
    }
    for declaration in super::declarations::DECLARATIONS.properties {
        let required = declaration.default == DefaultPolicy::Required
            || (declaration.key == DISCOVERY_URI && role == ClusterRole::Worker);
        if !required || !roles_include(declaration.roles, role) || present.contains(declaration.key)
        {
            continue;
        }
        let file = match declaration.purpose {
            FilePurpose::Node => "node.properties",
            FilePurpose::Server => "config.properties",
            FilePurpose::Sidecar => "novarocks.properties",
            _ => continue,
        };
        changes.push(json!({
            "action": "add-key", "file": file, "catalog": null, "key": declaration.key,
            "line": null, "reason": declaration.description, "owner": declaration.owner.name,
            "recovery": declaration.recovery.map(|recovery| recovery.0),
        }));
    }
    if static_catalogs && !slot.catalog_preparation_started {
        for (directory, public) in [
            (catalog_directory, true),
            (etc_dir.join("novarocks/catalog"), false),
        ] {
            let Ok(catalogs) = fs::read_dir(directory) else {
                continue;
            };
            for file in catalogs
                .filter_map(|entry| entry.ok())
                .map(|entry| entry.path())
            {
                let Some(name) = file
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .filter(|_| file.extension().is_some_and(|ext| ext == "properties"))
                else {
                    continue;
                };
                if skipped.contains(name) {
                    continue;
                }
                let Some(properties) = fs::read(&file)
                    .ok()
                    .and_then(|data| properties::read(&data).ok())
                else {
                    continue;
                };
                let Some(connector) = properties.get("connector.name") else {
                    continue;
                };
                let supported = std::str::from_utf8(&connector.value).is_ok_and(|connector| {
                    if public {
                        super::catalog_batch::public_catalog_supported(registry, connector)
                    } else {
                        registry.catalog_owner(connector).is_some()
                    }
                });
                if supported {
                    continue;
                }
                changes.push(json!({
                    "action": "skip-catalog", "file": role_relative(etc_dir, &file), "catalog": name,
                    "key": "novarocks.catalog.skip-catalogs", "line": connector.line,
                    "reason": "No supported connector is registered for this catalog file",
                    "owner": SERVER.name, "recovery": null,
                }));
            }
        }
    }
    changes.sort_by(|left, right| {
        let key = |row: &Value| {
            (
                row["file"].as_str().unwrap_or_default().to_owned(),
                row["key"].as_str().unwrap_or_default().to_owned(),
            )
        };
        key(left).cmp(&key(right))
    });
    changes
}

pub(crate) fn render_support_matrix() -> Result<String> {
    use std::collections::BTreeMap;

    use super::declarations::{DECLARATIONS, Domain, KeyKind};
    use super::{DefaultPolicy, Policy, Roles};

    let registry = DeclarationRegistry::trino_484()?;
    let mut rows: BTreeMap<(&str, &str, &str), MatrixRow> = BTreeMap::new();
    for entry in &registry.upstream.keys {
        let file = match entry.domain {
            Domain::Server => "config.properties",
            Domain::Node => "node.properties",
            Domain::Catalog => "catalog/*.properties",
            Domain::Log => "log.properties",
        };
        // A direct public alias binds to the same declaration as its canonical
        // spelling. A legacy setter may require a different conversion.
        if matches!(entry.domain, Domain::Node | Domain::Server)
            && entry.kind == KeyKind::Legacy
            && entry.legacy_setter.is_none()
            && let Some(key) = entry.canonical.as_deref()
            && let Some(declaration) = registry.public_declaration(key)
            && matches!(declaration.policy, Policy::Supported(_))
        {
            rows.insert(
                (file, &entry.spelling, ""),
                MatrixRow {
                    roles: matrix_roles(declaration.roles),
                    status: policy_status(declaration.policy),
                    impact: "",
                    owner: declaration.owner.name,
                    note: declaration.description,
                },
            );
            continue;
        }
        let policy = if entry.kind == KeyKind::Defunct || entry.legacy_setter.is_some() {
            (
                Policy::Unsupported(Impact::Unclassified),
                "Retired key or legacy setter without an exact mapping",
            )
        } else {
            super::impact::classify(&entry.binding_class, &entry.spelling)
        };
        let roles = match (
            entry
                .profiles
                .iter()
                .any(|profile| profile.contains("coordinator")),
            entry
                .profiles
                .iter()
                .any(|profile| profile.contains("worker")),
        ) {
            (true, false) => Roles::Fe,
            (false, true) => Roles::Be,
            _ => Roles::Both,
        };
        let row = MatrixRow {
            roles: matrix_roles(roles),
            status: policy_status(policy.0),
            impact: policy_impact(policy.0).map(Impact::as_str).unwrap_or(""),
            owner: SERVER.name,
            note: policy.1,
        };
        rows.entry((file, &entry.spelling, ""))
            .and_modify(|previous| {
                if previous.roles != row.roles {
                    previous.roles = matrix_roles(Roles::Both);
                }
            })
            .or_insert(row);
    }
    for declaration in DECLARATIONS.properties {
        let file = match declaration.purpose {
            FilePurpose::Server => "config.properties",
            FilePurpose::Node => "node.properties",
            FilePurpose::Sidecar => "novarocks.properties",
            FilePurpose::Logging => "log.properties",
            FilePurpose::Catalog => "catalog/*.properties",
            FilePurpose::Secrets => "secrets.toml",
            FilePurpose::Plugin => "plugin properties",
            FilePurpose::CommandLine => "command line",
        };
        rows.insert(
            (file, declaration.key, ""),
            MatrixRow {
                roles: matrix_roles(declaration.roles),
                status: if declaration.default == DefaultPolicy::Required {
                    "required"
                } else {
                    policy_status(declaration.policy)
                },
                impact: policy_impact(declaration.policy)
                    .map(Impact::as_str)
                    .unwrap_or(""),
                owner: declaration.owner.name,
                note: declaration
                    .recovery
                    .map_or(declaration.description, |recovery| recovery.0),
            },
        );
    }

    for catalog in registry.catalog_declarations() {
        for declaration in catalog.properties {
            use novarocks_iceberg::catalog_config::declarations::{
                self as iceberg, CatalogPropertySource,
            };
            let is_iceberg = catalog.connector == iceberg::DECLARATIONS.connector;
            let is_hive = catalog.connector == novarocks_hive::CONNECTOR_NAME;
            let roles = if is_iceberg {
                iceberg_matrix_roles(declaration.key)
            } else if is_hive && declaration.key.starts_with("hive.") && declaration.sensitive {
                Roles::Fe
            } else {
                Roles::Both
            };
            let file = if is_iceberg {
                match iceberg::source(declaration.key) {
                    Some(CatalogPropertySource::Extension) => {
                        "novarocks/catalog-extensions/*.properties"
                    }
                    _ => "catalog/*.properties",
                }
            } else if is_hive && novarocks_hive::properties::extension(declaration.key) {
                "novarocks/catalog-extensions/*.properties"
            } else if is_hive {
                "catalog/*.properties"
            } else {
                "novarocks/catalog/*.properties"
            };
            rows.remove(&(file, declaration.key, ""));
            rows.insert(
                (file, declaration.key, catalog.connector),
                MatrixRow {
                    roles: matrix_roles(roles),
                    status: if declaration.default == DefaultPolicy::Required {
                        "required"
                    } else {
                        policy_status(declaration.policy)
                    },
                    impact: policy_impact(declaration.policy)
                        .map(Impact::as_str)
                        .unwrap_or(""),
                    owner: declaration.owner.name,
                    note: declaration
                        .recovery
                        .map_or(declaration.description, |recovery| recovery.0),
                },
            );
        }
    }

    let mut markdown = String::from(concat!(
        "# Deployment configuration support\n\n",
        "| Key | File | Roles | Status | Impact | Component | Recovery or description |\n",
        "|---|---|---|---|---|---|---|\n",
    ));
    use std::fmt::Write as _;
    for ((file, key, _connector), row) in rows {
        writeln!(
            markdown,
            "| `{}` | `{}` | {} | {} | {} | {} | {} |",
            key,
            file,
            row.roles,
            row.status,
            row.impact,
            row.owner,
            row.note.replace('|', "\\|")
        )?;
    }
    Ok(markdown)
}

struct MatrixRow {
    roles: &'static str,
    status: &'static str,
    impact: &'static str,
    owner: &'static str,
    note: &'static str,
}

fn iceberg_matrix_roles(key: &str) -> super::Roles {
    use novarocks_iceberg::catalog_config::{
        IcebergCatalogKind,
        declarations::{Profile, RestSecurity, RoleUse, role_use},
    };

    use super::Roles;

    let mut fe = false;
    let mut be = false;
    for kind in [
        IcebergCatalogKind::Hive,
        IcebergCatalogKind::Glue,
        IcebergCatalogKind::Rest,
    ] {
        for s3_enabled in [false, true] {
            for security in [
                RestSecurity::None,
                RestSecurity::OAuth2,
                RestSecurity::SigV4,
            ] {
                for vended in [false, true] {
                    match role_use(
                        key,
                        Profile {
                            kind,
                            s3_enabled,
                            security,
                            vended,
                        },
                    ) {
                        Some(RoleUse::Consume(Roles::Both) | RoleUse::Frozen) => {
                            return Roles::Both;
                        }
                        Some(RoleUse::Consume(Roles::Fe)) => fe = true,
                        Some(RoleUse::Consume(Roles::Be)) => be = true,
                        _ => {}
                    }
                }
            }
        }
    }
    match (fe, be) {
        (true, false) => Roles::Fe,
        (false, true) => Roles::Be,
        _ => Roles::Both,
    }
}

fn matrix_roles(role: super::Roles) -> &'static str {
    use super::Roles;
    match role {
        Roles::Fe => "coordinator",
        Roles::Be => "worker",
        Roles::Both => "coordinator, worker",
    }
}

fn policy_status(policy: super::Policy) -> &'static str {
    use super::Policy;
    match policy {
        Policy::Supported(_) => "supported",
        Policy::Mapped { .. } => "mapped",
        Policy::Required => "required",
        Policy::AcceptedNoEffect(_) => "accepted-no-effect",
        Policy::Unsupported(_) => "unsupported (delete explicit key)",
        Policy::Resource(_) => "resource-protection (delete if unavailable)",
    }
}

fn policy_impact(policy: super::Policy) -> Option<Impact> {
    use super::Policy;
    match policy {
        Policy::AcceptedNoEffect(impact) | Policy::Unsupported(impact) => Some(impact),
        Policy::Resource(_) => Some(Impact::ResourceProtection),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
