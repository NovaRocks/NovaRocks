// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Validate the exact base of one registration round before writing manifests.

use std::sync::Mutex;

use async_trait::async_trait;

use crate::catalog_control::add_files::{commit_error, duplicate_path};
use crate::commit::RegisteredPaths;
use crate::commit::model::OperationIntent;
use crate::commit::staging::{PreparedChange, Preparer, StagedView};

use crate::iceberg::{TableRequirement, TableUpdate, spec::TableMetadata};
use crate::schema_mapping::{self, evolution::PROPERTY};

use super::format_error;

pub(super) struct RegistrationChecks<'a> {
    pub(super) source: &'a TableMetadata,
    pub(super) paths: &'a RegisteredPaths,
    /// The initial execution read verified this value, including an empty ref.
    pub(super) last_verified_main: Mutex<Option<i64>>,
}

#[async_trait]
impl Preparer for RegistrationChecks<'_> {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        _intent: &OperationIntent,
    ) -> crate::iceberg::Result<PreparedChange> {
        let base = view.metadata();
        let artifacts = view.artifacts();
        artifacts.check_active()?;
        if base.uuid() != self.source.uuid() {
            return Err(format_error(commit_error("Target table was replaced")));
        }
        if base.default_partition_spec_id() != self.source.default_partition_spec_id() {
            return Err(format_error(commit_error(
                "Registered files no longer match the default partition spec",
            )));
        }
        // The path cache concerns duplicates only. Schema-only commits do
        // not necessarily change main, and files can bind different leaves.
        let updates = registration_updates(self.source, base, self.paths.columns(), || {
            artifacts.check_active()
        })?;
        let main = base
            .snapshot_for_ref("main")
            .map(|snapshot| snapshot.snapshot_id());
        let cached = *self
            .last_verified_main
            .lock()
            .map_err(|_| format_error(commit_error("Registration snapshot check lock failed")))?;
        if cached != main {
            if !self.paths.is_empty()
                && let Some(sources) = view.target_sources().await?
                && let Some(index) = sources
                    .registered_path_match(
                        |path| self.paths.index(path),
                        artifacts.file_io(),
                        || artifacts.check_active(),
                    )
                    .await?
            {
                return Err(format_error(duplicate_path(
                    self.paths.get(index).expect("matched registration path"),
                )));
            }
            artifacts.check_active()?;
            *self.last_verified_main.lock().map_err(|_| {
                format_error(commit_error("Registration snapshot check lock failed"))
            })? = main;
        }
        Ok(PreparedChange {
            requirements: vec![
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: base.current_schema_id(),
                },
                TableRequirement::DefaultSpecIdMatch {
                    default_spec_id: self.source.default_partition_spec_id(),
                },
            ],
            updates,
        })
    }
}

/// Property edits can be visible at the next load without changing any
/// snapshot or schema requirement. Only update an absent property.
pub(super) fn registration_updates<'a>(
    source: &TableMetadata,
    base: &TableMetadata,
    bindings: impl Iterator<Item = &'a crate::commit::RegisteredColumns>,
    check_active: impl Fn() -> crate::iceberg::Result<()>,
) -> crate::iceberg::Result<Vec<TableUpdate>> {
    let original = source.properties().get(PROPERTY).map(String::as_str);
    let raw = base.properties().get(PROPERTY).map(String::as_str);
    let invalid = |message| format_error(commit_error(message));
    if raw.is_none() && original.is_some() {
        return Err(format_error(commit_error(
            "The Iceberg name mapping was removed during registration",
        )));
    }
    let mut updates = Vec::new();
    let mut effective = None;
    if raw.is_none() {
        // Install from this attempt's schema even for empty and fully
        // identified inputs. A later attempt may find a published mapping.
        let mapping = schema_mapping::name_mapping_from_schema(base.current_schema());
        let value = schema_mapping::encode_name_mapping(&mapping).map_err(invalid)?;
        updates.push(TableUpdate::SetProperties {
            updates: std::collections::HashMap::from([(PROPERTY.to_owned(), value)]),
        });
        effective = Some(mapping);
    }
    let changed = source.current_schema().as_struct() != base.current_schema().as_struct();
    if changed || raw != original {
        for columns in bindings {
            check_active()?;
            if changed {
                crate::commit::append_schema::validate(
                    source.current_schema(),
                    base,
                    Some(&columns.leaf_ids),
                )
                .map_err(invalid)?;
            }
            if let Some(names) = &columns.names {
                let mapping = match &effective {
                    Some(mapping) => mapping,
                    None => effective.insert(
                        schema_mapping::parse_name_mapping(raw.expect("published mapping"))
                            .map_err(invalid)?,
                    ),
                };
                names
                    .validate(mapping, base.current_schema())
                    .map_err(invalid)?;
            }
        }
    }
    Ok(updates)
}
