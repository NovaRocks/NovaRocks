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

//! Resolve Alluxio's per-directory limits without creating or opening a store.

use std::collections::BTreeMap;
use std::ffi::{CStr, CString};
use std::path::Path;
use std::time::Duration;

use novarocks_config_value::{parse_data_size, parse_duration, parse_list};
use novarocks_fs::file_system_cache::disk::{DiskConfig, DiskDirectory};

use super::super::properties::RawProperty;
use super::super::report::{Diagnostic, DiagnosticKind, FilePurpose, RuntimeState, Source};
use super::super::{RoleDirectory, RoleValue, declared};

const DIRECTORIES: &str = "fs.cache.directories";
const SIZES: &str = "fs.cache.max-sizes";
const PERCENTAGES: &str = "fs.cache.max-disk-usage-percentages";
const PAGE: &str = "fs.cache.page-size";
const TTL: &str = "fs.cache.ttl";

pub(super) fn is_property(key: &str) -> bool {
    matches!(key, DIRECTORIES | SIZES | PERCENTAGES | PAGE | TTL)
}

pub(super) fn prepare(
    directory: &mut RoleDirectory,
    origin: &Source,
    settings: BTreeMap<String, RawProperty>,
) -> Result<DiskConfig, Diagnostic> {
    let mut values = BTreeMap::new();
    for (key, raw) in settings {
        let field = Source {
            purpose: FilePurpose::Plugin,
            path: origin.path.clone(),
            key: Some(key.clone()),
            line: Some(raw.line),
        };
        let value = directory.resolve_plugin(&key, field, raw)?;
        if !is_property(&key) {
            return Err(directory.error(&value.source, DiagnosticKind::UnknownKey, super::FILE));
        }
        values.insert(key, value);
    }
    let config = parse(directory, origin, &values)?;
    for (key, default) in [(PAGE, "1MB"), (TTL, "7d")] {
        if !values.contains_key(key) {
            directory
                .report_mut()
                .record_plugin_default(origin, key, default);
        }
    }
    for (key, value) in &values {
        let mut text = value.as_str().to_owned();
        if matches!(key.as_str(), SIZES | PERCENTAGES)
            && !value.is_sensitive()
            && !(key == PERCENTAGES && values[DIRECTORIES].is_sensitive())
            && !parse_list(&text).is_empty()
        {
            let capacities = config
                .directories
                .iter()
                .map(|dir| format!("{}B", dir.capacity))
                .collect::<Vec<_>>()
                .join(", ");
            text.push_str(&format!(" ({capacities})"));
        }
        directory.record_value(
            key,
            value,
            RuntimeState::Effective(text),
            declared(FilePurpose::Plugin, key).description,
        );
    }
    Ok(config)
}

fn parse(
    directory: &RoleDirectory,
    origin: &Source,
    values: &BTreeMap<String, RoleValue>,
) -> Result<DiskConfig, Diagnostic> {
    let error = |key: &str| {
        let description = Some(declared(FilePurpose::Plugin, key).description);
        match values.get(key) {
            Some(value) => {
                directory.error(&value.source, DiagnosticKind::InvalidValue, description)
            }
            None => directory.error(
                &Source {
                    purpose: FilePurpose::Plugin,
                    path: origin.path.clone(),
                    key: Some(key.to_owned()),
                    line: None,
                },
                DiagnosticKind::MissingValue,
                description,
            ),
        }
    };
    let list = |key: &str| {
        values
            .get(key)
            .map_or_else(Vec::new, |value| parse_list(value.as_str()))
    };
    let paths = list(DIRECTORIES);
    if paths.is_empty() {
        return Err(error(DIRECTORIES));
    }
    let sizes = list(SIZES);
    let percentages = list(PERCENTAGES);
    let (key, limits) = match (sizes.is_empty(), percentages.is_empty()) {
        (true, false) => (PERCENTAGES, percentages),
        (false, true) => (SIZES, sizes),
        (false, false) => return Err(error(PERCENTAGES)),
        (true, true) => return Err(error(SIZES)),
    };
    if paths.len() != limits.len() {
        return Err(error(key));
    }
    let mut directories = Vec::with_capacity(paths.len());
    for (path, limit) in paths.into_iter().zip(limits) {
        let path = Path::new(path);
        let existing = accessible_ancestor(path).ok_or_else(|| error(DIRECTORIES))?;
        let capacity = if key == SIZES {
            parse_data_size(limit).map_err(|_| error(key))?
        } else {
            let percent = limit.parse::<i32>().map_err(|_| error(key))?;
            if !(0..=100).contains(&percent) {
                return Err(error(key));
            }
            let bytes = total_space(&existing).ok_or_else(|| error(DIRECTORIES))?;
            (f64::from(percent) / 100.0 * bytes as f64).round() as u64
        };
        directories.push(DiskDirectory {
            path: path.to_owned(),
            capacity,
        });
    }
    let page_size = match values.get(PAGE) {
        None => 1024 * 1024,
        Some(value) => parse_data_size(value.as_str()).map_err(|_| error(PAGE))?,
    };
    if !(64 * 1024..=15 * 1024 * 1024).contains(&page_size) {
        return Err(error(PAGE));
    }
    let ttl = match values.get(TTL) {
        None => Duration::from_secs(7 * 24 * 3600),
        Some(value) => {
            let duration = parse_duration(value.as_str()).map_err(|_| error(TTL))?;
            Duration::try_from_secs_f64(duration.millis() / 1000.0).map_err(|_| error(TTL))?
        }
    };
    Ok(DiskConfig {
        directories,
        page_size,
        ttl,
    })
}

/// A new directory inherits the filesystem of the nearest existing ancestor.
fn accessible_ancestor(path: &Path) -> Option<CString> {
    if !path.is_absolute() {
        return None;
    }
    for ancestor in path.ancestors() {
        if !ancestor.try_exists().ok()? {
            continue;
        }
        if !ancestor.is_dir() {
            return None;
        }
        let existing = CString::new(ancestor.as_os_str().as_encoded_bytes()).ok()?;
        // SAFETY: The NUL-terminated path remains alive for this call.
        let result = unsafe { libc::access(existing.as_ptr(), libc::R_OK | libc::W_OK) };
        return (result == 0).then_some(existing);
    }
    None
}

fn total_space(existing: &CStr) -> Option<u64> {
    let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: The path is NUL-terminated and info points to writable statvfs storage.
    if unsafe { libc::statvfs(existing.as_ptr(), info.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: A successful statvfs call initialized info.
    let info = unsafe { info.assume_init() };
    u64::try_from(u128::from(info.f_blocks) * u128::from(info.f_frsize)).ok()
}
