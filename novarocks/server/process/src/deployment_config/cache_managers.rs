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

//! Load only the cache manager files selected by this role.

use std::fs::File;
use std::io::Read;
use std::time::Duration;

use novarocks_config_value::{parse_data_size, parse_duration};
use novarocks_fs::file_system_cache::disk::DiskConfig;

use super::properties;
use super::report::{Diagnostic, DiagnosticKind, FilePurpose, Impact, RuntimeState, Source};
use super::{RoleDirectory, declared};

mod disk;

const NAME: &str = "cache-manager.name";
const SIZE: &str = "fs.memory-cache.max-size";
const CONTENT: &str = "fs.memory-cache.max-content-length";
const TTL: &str = "fs.memory-cache.ttl";
const FILE: Option<&str> = Some("Cache manager properties");

pub(super) fn is_property(key: &str) -> bool {
    matches!(key, NAME | SIZE | CONTENT | TTL) || disk::is_property(key)
}

/// One shared budget per role, independent of the number of catalogs.
#[derive(Clone, Default)]
pub struct PreparedCacheManagers {
    pub memory: PreparedMemoryCache,
    pub disk: Option<DiskConfig>,
}

impl std::fmt::Debug for PreparedCacheManagers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedCacheManagers")
            .field("memory", &self.memory)
            .field("has_disk", &self.disk.is_some())
            .finish()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PreparedMemoryCache {
    explicit_size: Option<u64>,
    pub max_content_length: u64,
    pub ttl: Duration,
}

impl Default for PreparedMemoryCache {
    fn default() -> Self {
        Self {
            explicit_size: None,
            max_content_length: 8 * 1024 * 1024,
            ttl: Duration::from_secs(3600),
        }
    }
}

impl PreparedMemoryCache {
    /// Trino 484 derives the default from the heap bound. Here the role's
    /// process bound supplies the same basis as the local memory manager.
    pub fn max_size(&self, process_bound_bytes: u64) -> u64 {
        self.explicit_size.unwrap_or(process_bound_bytes / 50)
    }
}

#[derive(Default)]
pub(super) struct Loader {
    memory: Option<PreparedMemoryCache>,
    disk: Option<DiskConfig>,
}

impl Loader {
    pub(super) fn load(
        &mut self,
        directory: &mut RoleDirectory,
        mut file: File,
        origin: &Source,
    ) -> Result<(), Diagnostic> {
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).map_err(|error| {
            directory.error(origin, DiagnosticKind::UnreadableFile(error.kind()), FILE)
        })?;
        // For a private path keep the public location of its selecting
        // property, never its resolved path.
        let source = |key: Option<String>, line| Source {
            purpose: FilePurpose::Plugin,
            path: origin.path.clone(),
            key,
            line,
        };
        let mut settings = properties::read(&bytes).map_err(|error| {
            directory.error(
                &source(error.key, Some(error.line)),
                error.kind.into(),
                FILE,
            )
        })?;
        let raw = settings.remove(NAME);
        let name_source = source(
            Some(NAME.to_owned()),
            raw.as_ref().map(|property| property.line),
        );
        let missing = || directory.error(&name_source, DiagnosticKind::MissingValue, FILE);
        let raw = raw
            .filter(|raw| !raw.value.is_empty())
            .ok_or_else(missing)?;
        // The factory name is literal. Only the selected factory's settings
        // are eligible for reference expansion.
        let name = directory.resolve_plugin_literal(NAME, name_source, raw)?;
        match name.as_str() {
            "memory" if self.memory.is_some() => {
                return Err(directory.error(
                    &name.source,
                    DiagnosticKind::InvalidValue,
                    Some("Duplicate memory cache manager"),
                ));
            }
            "alluxio" if self.disk.is_some() => {
                return Err(directory.error(
                    &name.source,
                    DiagnosticKind::InvalidValue,
                    Some("Duplicate alluxio cache manager"),
                ));
            }
            "memory" | "alluxio" => {}
            _ => {
                return Err(directory.error(
                    &name.source,
                    DiagnosticKind::UnsupportedPlugin(Impact::Performance),
                    Some("Unknown cache manager"),
                ));
            }
        }
        directory.record_value(
            NAME,
            &name,
            RuntimeState::Effective(name.as_str().to_owned()),
            declared(FilePurpose::Plugin, NAME).description,
        );
        if name.as_str() == "alluxio" {
            self.disk = Some(disk::prepare(directory, origin, settings)?);
            return Ok(());
        }
        record_defaults(directory, origin, |key| settings.contains_key(key));
        let mut memory = PreparedMemoryCache::default();
        for (key, raw) in settings {
            let field = source(Some(key.clone()), Some(raw.line));
            let value = directory.resolve_plugin(&key, field, raw)?;
            if !matches!(key.as_str(), SIZE | CONTENT | TTL) {
                return Err(directory.error(&value.source, DiagnosticKind::UnknownKey, FILE));
            }
            let declaration = declared(FilePurpose::Plugin, &key);
            let invalid = || {
                directory.error(
                    &value.source,
                    DiagnosticKind::InvalidValue,
                    Some(declaration.description),
                )
            };
            let raw = value.as_str();
            match key.as_str() {
                SIZE => memory.explicit_size = Some(parse_data_size(raw).map_err(|_| invalid())?),
                CONTENT => {
                    memory.max_content_length = parse_data_size(raw).map_err(|_| invalid())?;
                    if memory.max_content_length > 15 * 1024 * 1024 {
                        return Err(invalid());
                    }
                }
                TTL => {
                    let millis = parse_duration(raw)
                        .and_then(|value| value.round_millis())
                        .map_err(|_| invalid())?;
                    memory.ttl = Duration::from_millis(millis);
                }
                _ => unreachable!("known memory cache setting"),
            }
            directory.record_value(
                &key,
                &value,
                RuntimeState::Effective(raw.to_owned()),
                declaration.description,
            );
        }
        self.memory = Some(memory);
        Ok(())
    }

    pub(super) fn finish(self, directory: &mut RoleDirectory) -> PreparedCacheManagers {
        if self.memory.is_none() {
            // A low latency manager is automatic even without a file.
            let origin = directory.source(FilePurpose::Plugin, NAME);
            directory
                .report_mut()
                .record_plugin_default(&origin, NAME, "memory");
            record_defaults(directory, &origin, |_| false);
        }
        PreparedCacheManagers {
            memory: self.memory.unwrap_or_default(),
            disk: self.disk,
        }
    }
}

fn record_defaults(
    directory: &mut RoleDirectory,
    origin: &Source,
    supplied: impl Fn(&str) -> bool,
) {
    for (key, text) in [
        (SIZE, "floor(process memory bound / 50)"),
        (CONTENT, "8MB"),
        (TTL, "1h"),
    ] {
        if !supplied(key) {
            directory
                .report_mut()
                .record_plugin_default(origin, key, text);
        }
    }
}
