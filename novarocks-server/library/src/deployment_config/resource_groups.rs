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

//! Prepare the coordinator's file manager and adapt its selections to admission.

use std::fs;
use std::io::Read;
use std::sync::Arc;

use novarocks_file_resource_groups::{
    ContentError, ExpansionError, FileConfiguration, FileSelection, SchedulingPolicy as FilePolicy,
    SoftMemoryLimit,
};
use novarocks_query_admission::{
    ConfigurationManager, ExpansionFailure, GroupSettings, ResourceGroupPath, SchedulingPolicy,
    SelectedGroup, SelectionCriteria,
};

use super::properties;
use super::report::{ContentOrigin, Diagnostic, DiagnosticKind, Impact, Source};
use super::role_directory::RoleDirectory;

const MANAGER: &str = "resource-groups.configuration-manager";
const CONFIG_FILE: &str = "resource-groups.config-file";
const FILE: Option<&str> = Some("Resource group manager file");

pub(super) fn inspect(
    directory: &mut RoleDirectory,
    file: fs::File,
    origin: &Source,
) -> Result<(), Diagnostic> {
    // Until role assembly installs the manager, refuse every well-formed file.
    match load(directory, file, origin) {
        Ok(_)
        | Err(Diagnostic {
            kind: DiagnosticKind::Unsupported(Impact::ResourceProtection),
            content: Some(_),
            ..
        }) => Err(directory.error(
            origin,
            DiagnosticKind::UnsupportedPlugin(Impact::ResourceProtection),
            Some("Selected Trino plugin file"),
        )),
        Err(error) => Err(error),
    }
}

pub(super) fn load(
    directory: &mut RoleDirectory,
    mut file: fs::File,
    origin: &Source,
) -> Result<Arc<dyn ConfigurationManager>, Diagnostic> {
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
    prepare(&content).map_err(|(kind, error)| {
        directory.content_error(
            &config_file.source,
            kind,
            Some("Resource group configuration"),
            ContentOrigin {
                file: path.public_path(),
                path: error.path,
                line: error.line,
                column: error.column,
                reason: error.reason,
            },
        )
    })
}

pub(super) fn prepare(
    bytes: &[u8],
) -> Result<Arc<dyn ConfigurationManager>, (DiagnosticKind, ContentError)> {
    let configuration =
        FileConfiguration::parse(bytes).map_err(|error| (DiagnosticKind::InvalidValue, error))?;
    // Check every template, even if no selector currently targets it. Periods
    // alone have no effect. The default 100% memory limit is not enforced yet.
    for (id, group) in configuration.groups() {
        let (field, feature) = if group.soft_cpu_limit.is_some() {
            ("softCpuLimit", "CPU quotas (RG-06)")
        } else if group.hard_cpu_limit.is_some() {
            ("hardCpuLimit", "CPU quotas (RG-06)")
        } else if group.hard_physical_data_scan_limit.is_some() {
            (
                "hardPhysicalDataScanLimit",
                "physical data scan quotas (RG-06)",
            )
        } else if group.effective_soft_memory_limit() != SoftMemoryLimit::Fraction(1.0) {
            ("softMemoryLimit", "memory limits (RG-07)")
        } else if group.jmx_export == Some(true) {
            ("jmxExport", "group statistics export (RG-07)")
        } else {
            continue;
        };
        return Err((
            DiagnosticKind::Unsupported(Impact::ResourceProtection),
            ContentError {
                path: Some(format!("{}.{field}", configuration.group_path(id))),
                line: None,
                column: None,
                reason: format!("Remove this field from the JSON file or wait for {feature}"),
            },
        ));
    }
    Ok(Arc::new(FileManager(Arc::new(configuration))))
}

struct FileManager(Arc<FileConfiguration>);

impl ConfigurationManager for FileManager {
    fn select(
        &self,
        criteria: SelectionCriteria<'_>,
    ) -> Result<Option<Box<dyn SelectedGroup>>, ExpansionFailure> {
        let selection = self.0.select(criteria).map_err(|error| match error {
            ExpansionError::MissingCapture => ExpansionFailure::MissingCapture,
            ExpansionError::EmptySegment => ExpansionFailure::EmptySegment,
        })?;
        Ok(selection.map(selected_group))
    }
}

struct SelectedFileGroup(FileSelection);

fn selected_group(selection: FileSelection) -> Box<dyn SelectedGroup> {
    Box::new(SelectedFileGroup(selection))
}

impl SelectedGroup for SelectedFileGroup {
    fn path(&self) -> ResourceGroupPath {
        self.0.shared_path()
    }

    fn parent_context(&self) -> Option<Box<dyn SelectedGroup>> {
        self.0.parent_context().map(selected_group)
    }

    fn configure(&self) -> GroupSettings {
        let settings = self.0.configure();
        GroupSettings {
            hard_concurrency_limit: settings.hard_concurrency_limit,
            soft_concurrency_limit: settings.soft_concurrency_limit,
            max_queued: settings.max_queued,
            scheduling_policy: settings.scheduling_policy.map(|policy| match policy {
                FilePolicy::Fair => SchedulingPolicy::Fair,
                FilePolicy::Weighted => SchedulingPolicy::Weighted,
                FilePolicy::WeightedFair => SchedulingPolicy::WeightedFair,
                FilePolicy::QueryPriority => SchedulingPolicy::QueryPriority,
            }),
            scheduling_weight: settings.scheduling_weight,
        }
    }
}

#[cfg(test)]
mod tests;
