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
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use novarocks_config_value::{parse_boolean, parse_list};
use novarocks_connector_contract::CatalogManagementMode;
use novarocks_types::ClusterRole;

use super::declarations::{
    DeclarationRegistry, PathSelection, PluginActivation, PluginFile, PluginSelector, TrinoRole,
};
use super::prepare::{FileEntries, FileObservation, PluginObservation, Preparation};
use super::properties;
use super::references::References;
use super::report::{
    Diagnostic, DiagnosticKind, EffectiveReport, FilePurpose, Impact, PluginReport, PluginState,
    RuntimeState, Source,
};
use super::role_directory::RoleDirectory;

#[derive(Default)]
pub(super) struct Controls {
    password: bool,
    header: bool,
    certificate: bool,
    dynamic_catalog: bool,
    spooling: bool,
    additional_binding: AdditionalBinding,
    paths: BTreeMap<String, ExplicitPaths>,
}

#[derive(Default)]
enum AdditionalBinding {
    #[default]
    Baseline,
    Password,
    WebForm,
    Unverified,
}

struct ExplicitPaths {
    paths: Vec<PathBuf>,
    source: Source,
    sensitive: bool,
}

impl Controls {
    pub(super) fn read(
        preparation: &Preparation<'_>,
        input: &mut FileEntries<'_, '_, impl FnMut(&str) -> Option<OsString>>,
    ) -> Result<Self, (Source, DiagnosticKind)> {
        let http = input
            .control("http-server.authentication.type")?
            .map(|(value, _)| {
                parse_list(value.for_owner())
                    .into_iter()
                    .map(str::to_ascii_lowercase)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_else(|| vec!["insecure".to_owned()]);
        let http_password = http.iter().any(|value| value == "password");
        let mut ui = None;
        let ui_enabled = preparation.role != ClusterRole::Fe
            || boolean(input, "web-ui.enabled")?.unwrap_or(true);
        if preparation.role == ClusterRole::Fe && ui_enabled {
            ui = input
                .control("web-ui.authentication.type")?
                .map(|(value, _)| value.for_owner().to_ascii_lowercase());
            if ui.is_none() {
                ui = if http_password {
                    Some("form".to_owned())
                } else {
                    http.first().cloned()
                };
            }
        }
        let spooling = boolean(input, "protocol.spooling.enabled")?.unwrap_or(false);
        let https = boolean(input, "http-server.https.enabled")?.unwrap_or(false);
        let additional_binding = if https || spooling || !ui_enabled {
            AdditionalBinding::Unverified
        } else {
            match (http.as_slice(), ui.as_deref()) {
                ([http], None | Some("insecure")) if http == "insecure" => {
                    AdditionalBinding::Baseline
                }
                ([http], None | Some("form")) if http == "password" => AdditionalBinding::Password,
                ([http], Some("form")) if http == "insecure" => AdditionalBinding::WebForm,
                _ => AdditionalBinding::Unverified,
            }
        };
        let mut controls = Self {
            password: http_password || ui.as_deref() == Some("form"),
            header: http.iter().any(|value| value == "header"),
            certificate: http.iter().any(|value| value == "certificate")
                || ui.as_deref() == Some("certificate"),
            dynamic_catalog: input
                .control("catalog.management")?
                .is_some_and(|(value, _)| value.for_owner().eq_ignore_ascii_case("dynamic")),
            spooling,
            additional_binding,
            paths: BTreeMap::new(),
        };
        for rule in &preparation.registry.upstream.plugin_files {
            if !controls.applies(rule, preparation.role) {
                continue;
            }
            let Some(key) = &rule.path_key else { continue };
            let Some((value, origin)) = input.control(key)? else {
                continue;
            };
            let text = value.for_owner();
            let paths = if rule.path_selection == PathSelection::ReplaceSingle {
                if text.is_empty() {
                    return Err((origin.clone(), DiagnosticKind::InvalidValue));
                }
                vec![PathBuf::from(text)]
            } else {
                parse_list(text).into_iter().map(PathBuf::from).collect()
            };
            if paths.is_empty() && rule.activation == PluginActivation::RequiredWhenSelected {
                return Err((origin.clone(), DiagnosticKind::MissingValue));
            }
            controls.paths.insert(
                key.clone(),
                ExplicitPaths {
                    paths,
                    source: origin.clone(),
                    sensitive: value.is_sensitive(),
                },
            );
        }
        Ok(controls)
    }

    pub(super) fn profile(&self, base: &'static str) -> (&'static str, bool) {
        match (&self.additional_binding, base) {
            (AdditionalBinding::Baseline, _) => (base, true),
            (AdditionalBinding::Password, "server-coordinator") => {
                ("server-coordinator-password", true)
            }
            (AdditionalBinding::Password, "server-worker") => ("server-worker-password", true),
            (AdditionalBinding::WebForm, "server-coordinator") => {
                ("server-coordinator-web-form", true)
            }
            _ => (base, false),
        }
    }

    fn applies(&self, rule: &PluginFile, role: ClusterRole) -> bool {
        let trino_role = match role {
            ClusterRole::Fe => TrinoRole::Coordinator,
            ClusterRole::Be => TrinoRole::Worker,
        };
        let selected = match rule.selector {
            None => true,
            Some(PluginSelector::PasswordRequired) => self.password,
            Some(PluginSelector::HeaderRequired) => self.header,
            Some(PluginSelector::CertificateRequired) => self.certificate,
            Some(PluginSelector::DynamicCatalog) => self.dynamic_catalog,
            Some(PluginSelector::SpoolingEnabled) => self.spooling,
        };
        selected && rule.roles.contains(&trino_role)
    }
}

fn boolean(
    input: &mut FileEntries<'_, '_, impl FnMut(&str) -> Option<OsString>>,
    key: &str,
) -> Result<Option<bool>, (Source, DiagnosticKind)> {
    input
        .control(key)?
        .map(|(value, origin)| {
            parse_boolean(value.for_owner())
                .map_err(|_| (origin.clone(), DiagnosticKind::InvalidValue))
        })
        .transpose()
}

pub(super) fn inspect(
    preparation: &mut Preparation<'_>,
    controls: &Controls,
    observations: &[PluginObservation<'_>],
) {
    for rule in &preparation.registry.upstream.plugin_files {
        let default = rule.default_path.as_deref().map(Path::new);
        if !controls.applies(rule, preparation.role) {
            if let Some(path) = default {
                let source = path_source(path);
                record(
                    &mut preparation.report,
                    rule,
                    source,
                    PluginState::NotApplicable,
                );
            }
            continue;
        }
        let selection = rule
            .path_key
            .as_ref()
            .and_then(|key| controls.paths.get(key));
        if let Some(selection) = selection.filter(|entry| {
            !entry.paths.is_empty() || rule.path_selection != PathSelection::ReplaceNonemptyList
        }) {
            if let Some(path) =
                default.filter(|path| !selection.paths.iter().any(|selected| selected == *path))
            {
                record(
                    &mut preparation.report,
                    rule,
                    path_source(path),
                    PluginState::Replaced,
                );
            }
            for path in &selection.paths {
                let private_source = selection.sensitive.then_some(&selection.source);
                inspect_path(preparation, rule, path, true, private_source, observations);
            }
        } else if let Some(path) = default {
            inspect_path(
                preparation,
                rule,
                path,
                rule.activation == PluginActivation::RequiredWhenSelected,
                None,
                observations,
            );
        }
    }
}

fn inspect_path(
    preparation: &mut Preparation<'_>,
    rule: &PluginFile,
    path: &Path,
    required: bool,
    private_source: Option<&Source>,
    observations: &[PluginObservation<'_>],
) {
    let mut found = observations
        .iter()
        .filter(|observation| observation.configured_path == path);
    let observation = found.next();
    let source = private_source
        .cloned()
        .unwrap_or_else(|| path_source(observation.map_or(path, |value| value.path)));
    let (state, kind) = if found.next().is_some() {
        (PluginState::Rejected, Some(DiagnosticKind::DuplicateFile))
    } else {
        match observation.map_or(FileObservation::Unobserved, |value| value.observation) {
            FileObservation::Unobserved => {
                (PluginState::Rejected, Some(DiagnosticKind::UnobservedFile))
            }
            FileObservation::Missing if required => {
                (PluginState::Rejected, Some(DiagnosticKind::MissingFile))
            }
            FileObservation::Missing => (PluginState::Absent, None),
            FileObservation::Unreadable(reason) => (
                PluginState::Rejected,
                Some(DiagnosticKind::UnreadableFile(reason)),
            ),
            FileObservation::Present(_) => match rule.impact {
                Impact::Observability | Impact::Performance => (PluginState::ActiveNoEffect, None),
                impact => (
                    PluginState::Rejected,
                    Some(DiagnosticKind::UnsupportedPlugin(impact)),
                ),
            },
        }
    };
    if let Some(kind) = kind {
        preparation.reject(
            source.clone(),
            kind,
            Some("Selected by the Trino plugin file loader"),
        );
    }
    record(&mut preparation.report, rule, source, state);
}

fn path_source(path: &Path) -> Source {
    Source {
        purpose: FilePurpose::Plugin,
        path: path.to_owned(),
        key: None,
        line: None,
    }
}

fn record(report: &mut EffectiveReport, rule: &PluginFile, source: Source, state: PluginState) {
    report.plugins.push(PluginReport {
        id: rule.id.clone(),
        source,
        state,
        impact: rule.impact,
        owner: rule.owner.clone(),
        loader: rule.source.clone(),
    });
}

/// Observe only the files selected for the already admitted S4 role.
pub(super) fn inspect_role(
    directory: &mut RoleDirectory,
    registry: &DeclarationRegistry,
) -> Result<(), Diagnostic> {
    let role = match directory.role() {
        ClusterRole::Fe => TrinoRole::Coordinator,
        ClusterRole::Be => TrinoRole::Worker,
    };
    let dynamic = directory.catalog_mode() == CatalogManagementMode::DevMemory;
    for rule in &registry.upstream.plugin_files {
        let default = rule
            .default_path
            .as_deref()
            .map(|path| directory.loader_path(path));
        let selected = rule.roles.contains(&role)
            && match rule.selector {
                None => true,
                Some(PluginSelector::DynamicCatalog) => dynamic,
                // An admitted S4 role cannot enable these capabilities.
                Some(
                    PluginSelector::PasswordRequired
                    | PluginSelector::HeaderRequired
                    | PluginSelector::CertificateRequired
                    | PluginSelector::SpoolingEnabled,
                ) => false,
            };
        if !selected {
            if let Some(path) = default {
                record(
                    directory.report_mut(),
                    rule,
                    path_source(&path),
                    PluginState::NotApplicable,
                );
            }
            continue;
        }

        if matches!(rule.selector, Some(PluginSelector::DynamicCatalog)) {
            prepare_memory_store(
                directory,
                rule,
                &default.expect("catalog-store file registration"),
            )?;
            continue;
        }

        let value = rule
            .path_key
            .as_deref()
            .map(|key| directory.take_public(key))
            .transpose()?
            .flatten();
        let mut paths = Vec::new();
        if let Some(value) = &value {
            let raw = value.as_str();
            paths = match rule.path_selection {
                PathSelection::ReplaceSingle if raw.is_empty() => {
                    return Err(directory.error(
                        &value.source,
                        DiagnosticKind::MissingValue,
                        Some("Expected a nonempty plugin path"),
                    ));
                }
                PathSelection::ReplaceSingle => vec![directory.loader_path(raw)],
                _ => parse_list(raw)
                    .into_iter()
                    .map(|path| directory.loader_path(path))
                    .collect(),
            };
            directory.record_value(
                rule.path_key.as_deref().expect("explicit plugin key"),
                value,
                RuntimeState::AcceptedNoEffect,
                "Trino plugin file selection",
            );
        }
        let use_default = value.is_none()
            || (paths.is_empty() && rule.path_selection == PathSelection::ReplaceNonemptyList);
        if use_default {
            if let Some(path) = default {
                inspect_selected_role_plugin(
                    directory,
                    rule,
                    &path,
                    path_source(&path),
                    rule.activation == PluginActivation::RequiredWhenSelected,
                )?;
            }
            continue;
        }
        if let Some(path) = default.filter(|path| !paths.contains(path)) {
            record(
                directory.report_mut(),
                rule,
                path_source(&path),
                PluginState::Replaced,
            );
        }
        let private_source = value
            .as_ref()
            .filter(|value| value.is_sensitive())
            .map(|value| &value.source);
        for path in paths {
            let source = private_source
                .cloned()
                .unwrap_or_else(|| path_source(&path));
            inspect_selected_role_plugin(directory, rule, &path, source, true)?;
        }
    }
    Ok(())
}

fn inspect_selected_role_plugin(
    directory: &mut RoleDirectory,
    rule: &PluginFile,
    path: &Path,
    source: Source,
    required: bool,
) -> Result<(), Diagnostic> {
    let state = match open_role_plugin(path) {
        Ok(None) if required => {
            return Err(directory.error(
                &source,
                DiagnosticKind::MissingFile,
                Some("Selected Trino plugin file"),
            ));
        }
        Ok(None) => PluginState::Absent,
        Ok(Some(_)) if matches!(rule.impact, Impact::Observability | Impact::Performance) => {
            PluginState::ActiveNoEffect
        }
        Ok(Some(_)) => {
            return Err(directory.error(
                &source,
                DiagnosticKind::UnsupportedPlugin(rule.impact),
                Some("Selected Trino plugin file"),
            ));
        }
        Err(error) => {
            return Err(directory.error(
                &source,
                DiagnosticKind::UnreadableFile(error.kind()),
                Some("Selected Trino plugin file"),
            ));
        }
    };
    record(directory.report_mut(), rule, source, state);
    Ok(())
}

fn open_role_plugin(path: &Path) -> io::Result<Option<fs::File>> {
    match fs::metadata(path) {
        Ok(metadata) if metadata.is_file() => fs::File::open(path).map(Some),
        Ok(metadata) => Err(io::Error::from(if metadata.is_dir() {
            io::ErrorKind::IsADirectory
        } else {
            io::ErrorKind::InvalidInput
        })),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn prepare_memory_store(
    directory: &mut RoleDirectory,
    rule: &PluginFile,
    path: &Path,
) -> Result<(), Diagnostic> {
    let origin = path_source(path);
    let unreadable = |error: io::Error| {
        directory.error(
            &origin,
            DiagnosticKind::UnreadableFile(error.kind()),
            Some("Memory catalog store settings"),
        )
    };
    let Some(mut file) = open_role_plugin(path).map_err(unreadable)? else {
        record(directory.report_mut(), rule, origin, PluginState::Absent);
        return Ok(());
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(unreadable)?;
    let settings = properties::read(&bytes).map_err(|error| {
        let mut source = origin.clone();
        source.line = Some(error.line);
        directory.error(
            &source,
            error.kind.into(),
            Some("Memory catalog store settings"),
        )
    })?;
    for (key, property) in settings {
        let mut source = origin.clone();
        source.key = Some(key);
        source.line = Some(property.line);
        let value = std::str::from_utf8(&property.value).map_err(|_| {
            directory.error(
                &source,
                DiagnosticKind::NonUtf8Value,
                Some("Memory catalog store settings"),
            )
        })?;
        let references = References::scan(value);
        let resolution = {
            let (namespaces, mut lookup) = directory.reference_context();
            references.resolve(namespaces, &mut lookup)
        };
        // The memory factory accepts arbitrary resolved settings but consumes none.
        // Do not retain the private map beyond validation.
        resolution.map_err(|error| {
            directory.error(&source, error.into(), Some("Memory catalog store settings"))
        })?;
    }
    record(
        directory.report_mut(),
        rule,
        origin,
        PluginState::ActiveNoEffect,
    );
    Ok(())
}
