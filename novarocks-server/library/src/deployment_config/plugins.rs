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

use crate::deployment_config::public_declaration;

use std::fs;
use std::io::{self, Read};
use std::path::Path;

use novarocks_cluster_types::ClusterRole;
use novarocks_config_value::parse_list;
use novarocks_connector_contract::CatalogManagementMode;

use super::declarations::{
    DeclarationRegistry, PathSelection, PluginActivation, PluginFile, PluginSelector, TrinoRole,
};
use super::properties;
use super::references::References;
use super::report::{
    Diagnostic, DiagnosticKind, EffectiveReport, FilePurpose, Impact, PluginReport, PluginState,
    RuntimeState, Source,
};
use super::role_directory::RoleDirectory;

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
        ClusterRole::Coordinator => TrinoRole::Coordinator,
        ClusterRole::Worker => TrinoRole::Worker,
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
            .map(|key| directory.take_public(public_declaration(key)))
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
