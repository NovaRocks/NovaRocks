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
use std::path::Path;
use std::sync::Arc;

use novarocks_file_resource_groups::{
    ContentError, ExpansionError, FileConfiguration, FileSelection, SchedulingPolicy as FilePolicy,
    SoftMemoryLimit,
};
use novarocks_query_admission::{
    AdmissionError, ConfigurationManager, ExpansionFailure, GroupSettings, QuotaSettings,
    ResourceGroupPath, SchedulingPolicy, SelectedGroup, SelectionCriteria,
};

use super::properties;
use super::report::{ContentOrigin, Diagnostic, DiagnosticKind, Impact, Source};
use super::role_directory::RoleDirectory;

const MANAGER: &str = "resource-groups.configuration-manager";
const CONFIG_FILE: &str = "resource-groups.config-file";
const FILE: Option<&str> = Some("Resource group manager file");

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
    prepare_file(&content, path.public_path().map(Arc::from)).map_err(|(kind, error)| {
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

// Design: ADR-0422 (docs/adr/ADR-0422-admit-statements-through-hierarchical-resource-groups.md)
#[cfg(any(test, novarocks_dev_controls))]
pub(super) fn prepare(
    bytes: &[u8],
) -> Result<Arc<dyn ConfigurationManager>, (DiagnosticKind, ContentError)> {
    prepare_file(bytes, None)
}

fn prepare_file(
    bytes: &[u8],
    file: Option<Arc<Path>>,
) -> Result<Arc<dyn ConfigurationManager>, (DiagnosticKind, ContentError)> {
    let configuration =
        FileConfiguration::parse(bytes).map_err(|error| (DiagnosticKind::InvalidValue, error))?;
    // Check every template, even if no selector currently targets it. Periods
    // alone have no effect. The default 100% memory limit is not enforced yet.
    for (id, group) in configuration.groups() {
        let (field, feature) =
            if group.effective_soft_memory_limit() != SoftMemoryLimit::Fraction(1.0) {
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
    Ok(Arc::new(FileManager {
        configuration: Arc::new(configuration),
        file,
    }))
}

struct FileManager {
    configuration: Arc<FileConfiguration>,
    file: Option<Arc<Path>>,
}

impl ConfigurationManager for FileManager {
    fn select(
        &self,
        criteria: SelectionCriteria<'_>,
    ) -> Result<Option<Box<dyn SelectedGroup>>, ExpansionFailure> {
        let selection = self
            .configuration
            .select(criteria)
            .map_err(|error| match error {
                ExpansionError::MissingCapture => ExpansionFailure::MissingCapture,
                ExpansionError::EmptySegment => ExpansionFailure::EmptySegment,
            })?;
        Ok(selection.map(|group| selected_group(group, self.file.clone())))
    }
}

struct SelectedFileGroup {
    binding: FileSelection,
    file: Option<Arc<Path>>,
}

fn selected_group(binding: FileSelection, file: Option<Arc<Path>>) -> Box<dyn SelectedGroup> {
    Box::new(SelectedFileGroup { binding, file })
}

// Design: ADR-0427 (docs/adr/ADR-0427-apply-cpu-and-physical-scan-quotas-at-admission.md)
impl SelectedGroup for SelectedFileGroup {
    fn path(&self) -> ResourceGroupPath {
        self.binding.shared_path()
    }

    fn parent_context(&self) -> Option<Box<dyn SelectedGroup>> {
        self.binding
            .parent_context()
            .map(|group| selected_group(group, self.file.clone()))
    }

    fn configure(&self) -> Result<GroupSettings, AdmissionError> {
        let settings = self.binding.configure();
        let millis =
            |duration: novarocks_config_value::DurationValue, field: &str, global: bool| {
                duration
                    .round_millis()
                    .map_err(|_| AdmissionError::InvalidQuotaDuration {
                        file: self.file.clone(),
                        field: if global {
                            field.to_owned()
                        } else {
                            format!("{}.{field}", self.binding.template_path())
                        },
                    })
            };
        // Period dependencies and unrounded soft/hard ordering were checked
        // at file load. Convert only limits used by this new group.
        let mut quotas = QuotaSettings::default();
        if let Some(hard) = settings.hard_cpu_limit {
            let soft = settings
                .soft_cpu_limit
                .map(|v| millis(v, "softCpuLimit", false))
                .transpose()?;
            quotas = quotas.with_cpu(
                soft,
                millis(hard, "hardCpuLimit", false)?,
                millis(
                    settings
                        .cpu_quota_period
                        .expect("validated CPU quota period"),
                    "cpuQuotaPeriod",
                    true,
                )?,
            );
        }
        if let Some(hard) = settings.hard_physical_data_scan_limit {
            quotas = quotas.with_scan(
                hard,
                millis(
                    settings
                        .physical_data_scan_quota_period
                        .expect("validated physical scan quota period"),
                    "physicalDataScanQuotaPeriod",
                    true,
                )?,
            );
        }
        Ok(GroupSettings {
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
            quotas,
            soft_memory_limit: novarocks_query_admission::SoftMemoryLimit::Disabled,
            jmx_export: false,
        })
    }
}

#[cfg(test)]
mod tests;
