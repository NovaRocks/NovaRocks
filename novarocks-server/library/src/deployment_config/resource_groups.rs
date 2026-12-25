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

//! Check the file resource group manager that a coordinator selects.
//!
//! The groups cannot run yet, so a correct file is still refused. Its content
//! is checked first, so that a deployment learns about mistakes in the file.

use std::fs;
use std::io::Read;

use novarocks_file_resource_groups::FileConfiguration;

use super::properties;
use super::report::{ContentOrigin, Diagnostic, DiagnosticKind, Impact, Source};
use super::role_directory::RoleDirectory;

const MANAGER: &str = "resource-groups.configuration-manager";
const CONFIG_FILE: &str = "resource-groups.config-file";
const FILE: Option<&str> = Some("Resource group manager file");

pub(super) fn inspect(
    directory: &mut RoleDirectory,
    mut file: fs::File,
    origin: &Source,
) -> Result<(), Diagnostic> {
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(|error| {
        directory.error(origin, DiagnosticKind::UnreadableFile(error.kind()), FILE)
    })?;
    let mut settings = properties::read(&bytes).map_err(|error| {
        let source = Source {
            key: error.key,
            line: Some(error.line),
            ..origin.clone()
        };
        directory.error(&source, error.kind.into(), FILE)
    })?;
    let mut take = |key: &str| {
        let raw = settings.remove(key);
        let source = Source {
            key: Some(key.to_owned()),
            line: raw.as_ref().map(|raw| raw.line),
            ..origin.clone()
        };
        (source, raw)
    };
    let missing = |directory: &RoleDirectory, source: &Source| {
        directory.error(
            source,
            DiagnosticKind::MissingValue,
            Some("Required resource group setting"),
        )
    };

    let (source, manager) = take(MANAGER);
    let Some(manager) = manager else {
        return Err(missing(directory, &source));
    };
    // Trino selects the manager before it resolves any reference.
    let manager = directory.resolve_plugin_literal(MANAGER, source, manager)?;
    match manager.as_str() {
        "" => return Err(missing(directory, &manager.source)),
        "file" => {}
        _ => {
            return Err(directory.error(
                &manager.source,
                DiagnosticKind::UnsupportedPlugin(Impact::ResourceProtection),
                Some("Unsupported resource group manager"),
            ));
        }
    }
    let (config_source, config_file) = take(CONFIG_FILE);
    if let Some((key, raw)) = settings.into_iter().next() {
        let source = Source {
            key: Some(key),
            line: Some(raw.line),
            ..origin.clone()
        };
        return Err(directory.error(&source, DiagnosticKind::UnknownKey, FILE));
    }
    let Some(config_file) = config_file else {
        return Err(missing(directory, &config_source));
    };
    let config_file = directory.resolve_plugin(CONFIG_FILE, config_source, config_file)?;
    if config_file.as_str().is_empty() {
        return Err(missing(directory, &config_file.source));
    }
    let path = directory.resolve_loader_path(&config_file);
    let content = path
        .read_optional(directory)?
        .ok_or_else(|| path.error(directory, DiagnosticKind::MissingFile))?;
    FileConfiguration::parse(&content).map_err(|error| {
        directory.content_error(
            &config_file.source,
            DiagnosticKind::InvalidValue,
            Some("Resource group configuration"),
            ContentOrigin {
                file: path.public_path(),
                path: error.path,
                line: error.line,
                column: error.column,
                reason: error.reason,
            },
        )
    })?;
    Err(directory.error(
        origin,
        DiagnosticKind::UnsupportedPlugin(Impact::ResourceProtection),
        Some("Selected Trino plugin file"),
    ))
}
