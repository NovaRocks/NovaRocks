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

//! RewriteFiles validates history and concurrent deletes at the target parent.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use super::history::rewrite_files_history_window;
use super::window::{
    WindowFiles, WindowTrace, delete_candidate, delete_sequence, has_owner, position_target,
    snapshot_ids,
};
use super::{ValidationInputs, Verdict};
use crate::commit::commit_failure::validation_failure;
use crate::commit::conflict::CandidateFile;
use crate::commit::model::{
    ArtifactWriter, CommitOperation, EntryIdentity, FrozenEntry, StartSnapshot,
};
use crate::commit::selected_rewrite::RewritePartitions;
use crate::delete_semantics::TypedPartition;
use crate::iceberg::spec::{
    DataContentType, FormatVersion, ManifestContentType, Operation, StructType, TableMetadata,
};
use crate::iceberg::{Error, ErrorKind, Result};
use crate::read_snapshot::historical_mutation_partition_types;

const POSITION_DELETE_OPERATIONS: &[Operation] = &[Operation::Overwrite, Operation::Delete];
const EQUALITY_DELETE_CHECK: &str = "equality_delete_scope_for_repartitioned_data";
const POSITION_DELETE_CHECK: &str = "position_deletes_for_replaced_data";

/// Borrows the operation's retained facts. A retry may change the parent, but
/// neither the paths nor the starting sequence are read again from that parent.
pub(super) struct RewriteFilesWindowCheck<'a> {
    replaced: &'a [FrozenEntry],
    start: Option<StartSnapshot>,
    output_spec_id: i32,
    repartitioned: Option<&'a RewritePartitions>,
}

impl<'a> RewriteFilesWindowCheck<'a> {
    pub(super) fn new(
        replaced: &'a [FrozenEntry],
        start: Option<StartSnapshot>,
        output_spec_id: i32,
        repartitioned: Option<&'a RewritePartitions>,
    ) -> Self {
        Self {
            replaced,
            start,
            output_spec_id,
            repartitioned,
        }
    }
}

pub(super) async fn validate_rewrite_files(
    check: RewriteFilesWindowCheck<'_>,
    inputs: &ValidationInputs<'_>,
    io: &dyn ArtifactWriter,
) -> Result<Verdict> {
    if inputs.metadata.format_version() == FormatVersion::V1 {
        return Ok(Verdict::Holds);
    }
    io.check_active()?;
    let start = check.start.map(|start| start.snapshot_id);
    let mut trace = WindowTrace::new(
        CommitOperation::Optimize,
        None,
        inputs,
        start,
        io,
        vec!["history"],
    );
    let window = match rewrite_files_history_window(inputs.metadata, start, inputs.parent) {
        Ok(window) => window,
        Err(last_known) => {
            trace.reject("history", None);
            let endpoint = |id: Option<i64>| id.map_or_else(|| "null".into(), |id| id.to_string());
            return Ok(Verdict::ValidationConflict(validation_failure(
                CommitOperation::Optimize,
                format!(
                    "Cannot determine history between starting snapshot {} and the last known ancestor {}",
                    endpoint(start),
                    endpoint(last_known),
                ),
            )));
        }
    };
    trace.window_len = Some(window.snapshots().len());
    trace.checks.push(POSITION_DELETE_CHECK);
    let owners = snapshot_ids(&window, POSITION_DELETE_OPERATIONS);
    let mut replaced = ReplacedData::new(check.replaced);
    let start_sequence = check.start.map_or(0, |start| start.sequence_number);
    let scan = WindowFiles {
        metadata: inputs.metadata,
        io,
        window: &window,
    };
    // A delete can be removed or carried into a different manifest during the
    // window. Its original owner proves addition, the target parent proves life.
    let equality_owners = check.repartitioned.map(|_| {
        trace.checks.push(EQUALITY_DELETE_CHECK);
        window
            .snapshots()
            .iter()
            .map(|s| s.snapshot_id())
            .collect::<BTreeSet<_>>()
    });
    let mut scope = None;
    for snapshot in window.snapshots() {
        let id = snapshot.snapshot_id();
        let positions = owners.contains(&id) && !replaced.paths.is_empty();
        let equality = equality_owners
            .as_ref()
            .filter(|_| Some(id) == inputs.parent);
        if !positions && equality.is_none() {
            continue;
        }
        let mut failed = POSITION_DELETE_CHECK;
        let conflict = scan
            .find_snapshot(
                snapshot,
                |descriptor| {
                    descriptor.content == ManifestContentType::Deletes
                        && ((positions && descriptor.added_snapshot_id == id)
                            || equality
                                .is_some_and(|ids| ids.contains(&descriptor.added_snapshot_id)))
                },
                |entry| {
                    if !entry.raw.is_alive() {
                        return Ok(None);
                    }
                    if entry.raw.data_file().content_type() == DataContentType::EqualityDeletes {
                        let (Some(ids), Some(output)) = (equality, check.repartitioned) else {
                            return Ok(None);
                        };
                        if !has_owner(entry, ids) {
                            return Ok(None);
                        }
                        let scope = match &scope {
                            Some(scope) => scope,
                            None => scope.insert(EqualityScope::new(
                                &check,
                                output,
                                inputs.metadata,
                                io,
                            )?),
                        };
                        let file = delete_candidate(inputs.metadata, entry)?;
                        if scope.changes(&file, delete_sequence(entry)?, start_sequence)? {
                            failed = EQUALITY_DELETE_CHECK;
                            return Ok(Some(file.file.file_path().to_owned()));
                        }
                        return Ok(None);
                    }
                    if !positions
                        || entry.source.descriptor.added_snapshot_id != id
                        || !has_owner(entry, &owners)
                        || delete_sequence(entry)? <= start_sequence
                    {
                        return Ok(None);
                    }
                    let file = delete_candidate(inputs.metadata, entry)?;
                    replaced
                        .matching_path(&file, io)
                        .map(|path| path.map(str::to_owned))
                },
            )
            .await?;
        if let Some(path) = conflict {
            io.check_active()?;
            trace.reject(failed, Some(&path));
            let detail = if failed == EQUALITY_DELETE_CHECK {
                format!(
                    "Cannot commit, rewrite may change the scope of new equality delete: {path}"
                )
            } else {
                format!("Cannot commit, found new position delete for replaced data file: {path}")
            };
            return Ok(Verdict::ValidationConflict(validation_failure(
                CommitOperation::Optimize,
                detail,
            )));
        }
    }
    io.check_active()?;
    trace.complete = true;
    Ok(Verdict::Holds)
}

/// Repartitioning provides no row-level mapping between files. Even if the
/// destination already had an input in this partition, rows from an old spec
/// can newly become eligible for its equality delete.
struct EqualityScope {
    types: BTreeMap<i32, StructType>,
    oldest: HashMap<TypedPartition, i64>,
    outputs: HashSet<TypedPartition>,
    output_spec_id: i32,
}

impl EqualityScope {
    fn new(
        check: &RewriteFilesWindowCheck<'_>,
        output: &RewritePartitions,
        metadata: &TableMetadata,
        io: &dyn ArtifactWriter,
    ) -> Result<Self> {
        let types = historical_mutation_partition_types(metadata, metadata.current_schema())
            .map_err(|error| Error::new(ErrorKind::DataInvalid, error))?;
        let mut scope = Self {
            types,
            oldest: HashMap::new(),
            outputs: HashSet::new(),
            output_spec_id: check.output_spec_id,
        };
        for entry in check.replaced {
            io.check_active()?;
            if !matches!(entry.identity(), EntryIdentity::DataFile { .. }) {
                continue;
            }
            let facts = entry.facts();
            let sequence = facts.data_sequence.ok_or_else(|| {
                Error::new(
                    ErrorKind::DataInvalid,
                    "Replaced Iceberg data file has no resolved sequence",
                )
            })?;
            let key = scope.partition(metadata, facts.partition_spec_id, &facts.partition)?;
            scope
                .oldest
                .entry(key)
                .and_modify(|old| *old = (*old).min(sequence))
                .or_insert(sequence);
        }
        for tuple in &output.tuples {
            io.check_active()?;
            let key = scope.partition(metadata, check.output_spec_id, tuple)?;
            scope.outputs.insert(key);
        }
        Ok(scope)
    }

    fn partition(
        &self,
        metadata: &TableMetadata,
        id: i32,
        tuple: &crate::iceberg::spec::Struct,
    ) -> Result<TypedPartition> {
        let spec = metadata.partition_spec_by_id(id).ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("Unknown rewrite partition spec {id}"),
            )
        })?;
        let ty = self.types.get(&id).ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("Missing rewrite partition type for spec {id}"),
            )
        })?;
        TypedPartition::bind_type(spec, ty, tuple)
            .map_err(|error| Error::new(ErrorKind::DataInvalid, error.message))
    }

    fn changes(
        &self,
        delete: &CandidateFile<'_>,
        sequence: i64,
        output_sequence: i64,
    ) -> Result<bool> {
        let key = self.partition(delete.metadata, delete.spec_id, delete.file.partition())?;
        let applies_after = output_sequence < sequence;
        if key.is_unpartitioned() {
            // All input sequences are at most the frozen starting sequence.
            return Ok(!applies_after && self.oldest.values().any(|old| *old < sequence));
        }
        let applies_before = self.oldest.get(&key).is_some_and(|old| *old < sequence);
        if delete.spec_id != self.output_spec_id {
            return Ok(applies_before);
        }
        Ok(if applies_after {
            self.outputs.contains(&key)
        } else {
            applies_before
        })
    }
}

struct ReplacedData<'a> {
    entries: &'a [FrozenEntry],
    paths: BTreeSet<&'a str>,
    partition_types: Option<BTreeMap<i32, StructType>>,
    by_partition: BTreeMap<i32, HashMap<TypedPartition, &'a str>>,
}

impl<'a> ReplacedData<'a> {
    fn new(entries: &'a [FrozenEntry]) -> Self {
        let paths = entries
            .iter()
            .filter_map(|entry| match entry.identity() {
                EntryIdentity::DataFile { path } => Some(path.as_str()),
                _ => None,
            })
            .collect();
        Self {
            entries,
            paths,
            partition_types: None,
            by_partition: BTreeMap::new(),
        }
    }

    fn matching_path(
        &mut self,
        delete: &CandidateFile<'_>,
        io: &dyn ArtifactWriter,
    ) -> Result<Option<&'a str>> {
        if let Some(target) = position_target(delete.file)? {
            return Ok(self.paths.get(target.as_ref()).copied());
        }

        // A position-delete file without a unique target path may apply to
        // any data file in its exact spec and typed partition.
        let invalid = |message| Error::new(ErrorKind::DataInvalid, message);
        let spec = delete
            .metadata
            .partition_spec_by_id(delete.spec_id)
            .ok_or_else(|| {
                invalid(format!(
                    "Delete file has unknown partition spec {}",
                    delete.spec_id
                ))
            })?;
        let partition_types = &mut self.partition_types;
        let partition_types = match partition_types {
            Some(types) => types,
            None => partition_types.insert(
                historical_mutation_partition_types(
                    delete.metadata,
                    delete.metadata.current_schema(),
                )
                .map_err(invalid)?,
            ),
        };
        let ty = partition_types.get(&delete.spec_id).ok_or_else(|| {
            invalid(format!(
                "Delete file has no retained partition type for spec {}",
                delete.spec_id
            ))
        })?;
        let partition = TypedPartition::bind_type(spec, ty, delete.file.partition())
            .map_err(|error| invalid(error.message))?;
        let replaced = match self.by_partition.entry(delete.spec_id) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(slot) => {
                let mut paths = HashMap::new();
                for entry in self.entries {
                    io.check_active()?;
                    if let EntryIdentity::DataFile { path } = entry.identity()
                        && entry.facts().partition_spec_id == delete.spec_id
                    {
                        let key = TypedPartition::bind_type(spec, ty, &entry.facts().partition)
                            .map_err(|error| invalid(error.message))?;
                        paths.entry(key).or_insert(path.as_str());
                    }
                }
                slot.insert(paths)
            }
        };
        Ok(replaced.get(&partition).copied())
    }
}

#[cfg(test)]
mod tests;
