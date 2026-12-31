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
use uuid::Uuid;

use crate::catalog_control::add_files::{commit_error, duplicate_path};
use crate::commit::RegisteredPaths;
use crate::commit::model::OperationIntent;
use crate::commit::staging::{PreparedChange, Preparer, StagedView};

use crate::iceberg::{TableRequirement, TableUpdate, spec::Schema};
use crate::schema_mapping::{self, evolution::PROPERTY};

use super::format_error;

pub(super) struct RegistrationChecks<'a> {
    pub(super) original_schema: &'a Schema,
    pub(super) original_mapping: Option<&'a str>,
    pub(super) table_uuid: Uuid,
    pub(super) partition_spec_id: i32,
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
        if base.uuid() != self.table_uuid {
            return Err(format_error(commit_error("Target table was replaced")));
        }
        if base.default_partition_spec_id() != self.partition_spec_id {
            return Err(format_error(commit_error(
                "Registered files no longer match the default partition spec",
            )));
        }
        // The path cache concerns duplicates only. Schema-only commits do
        // not necessarily change main, and files can bind different leaves.
        let raw = base.properties().get(PROPERTY).map(String::as_str);
        let invalid = |message| format_error(commit_error(message));
        if raw.is_none() && self.original_mapping.is_some() {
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
        let changed = self.original_schema.as_struct() != base.current_schema().as_struct();
        if changed || raw != self.original_mapping {
            for columns in self.paths.columns() {
                artifacts.check_active()?;
                if changed {
                    crate::commit::append_schema::validate(
                        self.original_schema,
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
                    default_spec_id: self.partition_spec_id,
                },
            ],
            updates,
        })
    }
}
