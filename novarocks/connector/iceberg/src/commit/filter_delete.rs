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

//! Connector-owned metadata deletion evaluated on each attempt's branch head.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use novarocks_connector_api::connector::read_stack::ConnectorMvTargetPartitionSelection;
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorOwnedMetadata};

#[cfg(test)]
use crate::iceberg::expr::Predicate;
use crate::iceberg::spec::TableMetadata;
use crate::iceberg::spec::{DataContentType, ManifestFile};
use crate::iceberg::{Error, ErrorKind, Result};
use crate::manifest::target_query::ManifestReadScope;

use super::conflict::CandidateFile;
use super::delete_condition::IcebergDeleteConditionFact;
use super::manifest_sources::{LocatedEntry, SnapshotSources, duplicate_identity};
use super::model::{CommitOperation, EntryIdentity, OperationIntent};
use super::staging::{PreparedChange, Preparer, StagedView};
use crate::typed_boundary::ExactMvTargetPartitions;
use condition::ConditionJudge;
use sha2::{Digest, Sha256};

mod condition;
mod metrics;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FileVerdict {
    All,
    Partial,
    None,
}

#[cfg(test)]
trait RowFilterJudge: Send + Sync {
    fn manifest_may_match(
        &self,
        filter: &Predicate,
        metadata: &TableMetadata,
        manifest: &ManifestFile,
    ) -> bool;

    fn file_verdict(&self, filter: &Predicate, file: &CandidateFile<'_>) -> FileVerdict;
}

enum Selection {
    AllRows,
    Condition(Arc<IcebergDeleteConditionFact>),
    #[cfg(test)]
    Scripted(Predicate, Arc<dyn RowFilterJudge>),
}

// Design: ADR-0251 (docs/adr/ADR-0251-iceberg-maintenance-commits-by-operation.md)
/// Selection is always derived from B. The operation intent owns the protocol label.
pub(crate) struct FilterDeletePreparer {
    selection: Selection,
}

impl FilterDeletePreparer {
    #[cfg(test)]
    fn new(filter: Predicate, judge: Arc<dyn RowFilterJudge>) -> Self {
        Self {
            selection: Selection::Scripted(filter, judge),
        }
    }

    pub(crate) fn always_true() -> Self {
        Self {
            selection: Selection::AllRows,
        }
    }

    pub(crate) fn for_condition(fact: Arc<IcebergDeleteConditionFact>) -> Self {
        Self {
            selection: Selection::Condition(fact),
        }
    }

    fn manifest_may_match(
        &self,
        _metadata: &crate::iceberg::spec::TableMetadata,
        prepared: Option<&ConditionJudge>,
        manifest: &ManifestFile,
    ) -> Result<bool> {
        #[cfg(test)]
        if let Selection::Scripted(filter, judge) = &self.selection {
            return Ok(judge.manifest_may_match(filter, _metadata, manifest));
        }
        prepared.map_or(Ok(true), |judge| judge.manifest_may_match(manifest))
    }

    fn file_verdict(
        &self,
        prepared: Option<&ConditionJudge>,
        file: &CandidateFile<'_>,
    ) -> Result<FileVerdict> {
        #[cfg(test)]
        if let Selection::Scripted(filter, judge) = &self.selection {
            return Ok(judge.file_verdict(filter, file));
        }
        prepared.map_or(Ok(FileVerdict::All), |judge| judge.file_verdict(file))
    }

    fn filter_description(&self) -> String {
        match &self.selection {
            Selection::AllRows => "true".to_owned(),
            Selection::Condition(fact) => condition::describe(&fact.condition),
            #[cfg(test)]
            Selection::Scripted(filter, _) => filter.to_string(),
        }
    }
}

async fn collect_partition_entries(
    sources: &SnapshotSources<'_>,
    exact: &ExactMvTargetPartitions<'_>,
    io: &crate::iceberg::io::FileIO,
    active: impl Fn() -> Result<()> + Sync,
) -> Result<BTreeMap<EntryIdentity, LocatedEntry>> {
    let mut removals = BTreeMap::new();
    sources
        .fold_indexed(
            io,
            active,
            |_| Ok(true),
            |index, entry| {
                if !entry.raw.is_alive() {
                    return Ok(());
                }
                let file = entry.raw.data_file();
                match exact.matches(
                    entry.source.descriptor.partition_spec_id,
                    file.partition(),
                ) {
                    Some(true) => {
                        insert_removal(&mut removals, LocatedEntry::from_bound(index, &entry)?)
                    }
                    Some(false) => Ok(()),
                    None if file.content_type() != DataContentType::Data => Err(Error::new(
                        ErrorKind::FeatureUnsupported,
                        "MV partition replacement requires a visible scan for deletes outside its exact partition spec",
                    )),
                    None => Err(super::new_manifests::commit_validation_error_for(
                        CommitOperation::RefreshMaterializedView,
                        "Partition replacement cannot prove the complete file partition",
                    )),
                }
            },
        )
        .await?;
    Ok(removals)
}

fn insert_removal(
    removals: &mut BTreeMap<EntryIdentity, LocatedEntry>,
    entry: LocatedEntry,
) -> Result<()> {
    match removals.entry(entry.frozen.identity().clone()) {
        std::collections::btree_map::Entry::Vacant(slot) => {
            slot.insert(entry);
            Ok(())
        }
        std::collections::btree_map::Entry::Occupied(slot) => Err(duplicate_identity(slot.key())),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct PartitionRemovalFacts {
    digest: [u8; 32],
    visible_rows: u64,
}

#[derive(Clone)]
pub(crate) struct PartitionRemovalProof {
    facts: PartitionRemovalFacts,
    backing: Arc<PartitionRemovalBacking>,
}

struct PartitionRemovalBacking {
    selection: ConnectorMvTargetPartitionSelection,
    _receipt: Option<ConnectorOwnedMetadata>,
}

impl std::fmt::Debug for PartitionRemovalProof {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PartitionRemovalProof")
            .field("facts", &self.facts)
            .finish_non_exhaustive()
    }
}

impl PartitionRemovalProof {
    pub(crate) fn visible_rows(&self) -> u64 {
        self.facts.visible_rows
    }

    pub(crate) fn selection(&self) -> &ConnectorMvTargetPartitionSelection {
        &self.backing.selection
    }
}

fn partition_removal_facts(
    removals: &BTreeMap<EntryIdentity, LocatedEntry>,
    active: impl Fn() -> Result<()>,
) -> Result<PartitionRemovalFacts> {
    let invalid = |message| Error::new(ErrorKind::DataInvalid, message);
    let mut rows = 0u64;
    let mut hidden_rows = 0u64;
    let mut masked_targets = std::collections::BTreeSet::new();
    let mut digest = Sha256::new();
    digest.update(b"novarocks.iceberg.mv.partition-removals.v1");
    for (identity, entry) in removals {
        active()?;
        let facts = entry.frozen.facts();
        let encoded = serde_json::to_vec(identity).map_err(|error| {
            Error::new(
                ErrorKind::Unexpected,
                "Cannot encode partition removal identity",
            )
            .with_source(error)
        })?;
        digest.update((encoded.len() as u64).to_be_bytes());
        digest.update(encoded);
        digest.update(facts.record_count.to_be_bytes());
        digest.update(facts.partition_spec_id.to_be_bytes());
        match identity {
            EntryIdentity::DataFile { .. } => {
                rows = rows
                    .checked_add(facts.record_count)
                    .ok_or_else(|| invalid("MV partition physical row count overflow"))?;
            }
            EntryIdentity::DeleteFile { .. } => {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    "MV partition replacement requires a visible scan for non-vector deletes",
                ));
            }
            EntryIdentity::DeletionVector {
                referenced_data_file,
                ..
            } => {
                // An orphan delete does not hide rows in this selection.
                let Some(data) = removals.get(&EntryIdentity::DataFile {
                    path: referenced_data_file.clone(),
                }) else {
                    continue;
                };
                let target = data.frozen.facts();
                if facts.partition_spec_id != target.partition_spec_id
                    || facts.partition != target.partition
                    || facts
                        .data_sequence
                        .zip(target.data_sequence)
                        .is_none_or(|(dv, data)| dv < data)
                    || facts.record_count > target.record_count
                    || !masked_targets.insert(referenced_data_file)
                {
                    return Err(invalid(
                        "MV partition deletion vector does not match its exact data file",
                    ));
                }
                hidden_rows = hidden_rows
                    .checked_add(facts.record_count)
                    .ok_or_else(|| invalid("MV partition hidden row count overflow"))?;
            }
        }
    }
    let visible_rows = rows
        .checked_sub(hidden_rows)
        .ok_or_else(|| invalid("MV partition visible row count underflow"))?;
    Ok(PartitionRemovalFacts {
        digest: digest.finalize().into(),
        visible_rows,
    })
}

async fn partition_entries_with_deletes(
    sources: &SnapshotSources<'_>,
    exact: &ExactMvTargetPartitions<'_>,
    metadata: &Arc<TableMetadata>,
    snapshot_id: i64,
    io: &crate::iceberg::io::FileIO,
    active: impl Fn() -> Result<()> + Sync + Copy,
    context: Option<&novarocks_connector_api::connector::ConnectorRequestContext>,
) -> Result<(
    BTreeMap<EntryIdentity, LocatedEntry>,
    Option<ManifestReadScope>,
)> {
    let mut removals = collect_partition_entries(sources, exact, io, active).await?;
    let mut scope = None;
    if sources.sources().any(|source| {
        source.descriptor.content == crate::iceberg::spec::ManifestContentType::Deletes
    }) {
        let mut base = ManifestReadScope::new(Arc::clone(metadata), snapshot_id)?;
        if let Some(context) = context {
            base = base.with_owned_request(context);
        }
        super::base_removal::include_dangling_on_base(&mut base, &mut removals, io, active).await?;
        scope = Some(base);
    }
    Ok((removals, scope))
}

pub(super) async fn replacement_entries(
    view: &StagedView<'_>,
    sources: &SnapshotSources<'_>,
    intent: &OperationIntent,
) -> Result<(
    BTreeMap<EntryIdentity, LocatedEntry>,
    Option<ManifestReadScope>,
)> {
    let admitted = intent.partition_replace().ok_or_else(|| {
        Error::new(
            ErrorKind::Unexpected,
            "Partition replacement lost its exact selection",
        )
    })?;
    let exact = ExactMvTargetPartitions::check(view.metadata(), admitted)
        .map_err(super::slot_change::document_error)?;
    let active = || view.artifacts().check_active();
    let (removals, scope) = partition_entries_with_deletes(
        sources,
        &exact,
        &view.metadata_ref(),
        admitted.snapshot_id(),
        view.artifacts().file_io(),
        active,
        None,
    )
    .await?;
    if let Some(expected) = intent.partition_removal_proof()
        && (admitted != expected.selection()
            || partition_removal_facts(&removals, active)? != expected.facts)
    {
        return Err(super::new_manifests::commit_validation_error_for(
            CommitOperation::RefreshMaterializedView,
            "MV partition removal differs from the admitted visible row count",
        ));
    }
    Ok((removals, scope))
}

pub(crate) async fn observe_partition_removal(
    metadata: Arc<TableMetadata>,
    selection: &ConnectorMvTargetPartitionSelection,
    io: &crate::iceberg::io::FileIO,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<PartitionRemovalProof> {
    let active = || {
        context
            .check_active()
            .map_err(super::slot_change::document_error)
    };
    active()?;
    let exact = ExactMvTargetPartitions::check(&metadata, selection)
        .map_err(super::slot_change::document_error)?;
    let snapshot = metadata
        .current_snapshot()
        .filter(|snapshot| snapshot.snapshot_id() == selection.snapshot_id())
        .ok_or_else(|| {
            super::new_manifests::commit_validation_error_for(
                CommitOperation::RefreshMaterializedView,
                "MV partition removal lost its original main",
            )
        })?;
    let sources = SnapshotSources::load(&metadata, snapshot, io, active).await?;
    let (removals, _scope) = partition_entries_with_deletes(
        &sources,
        &exact,
        &metadata,
        snapshot.snapshot_id(),
        io,
        active,
        Some(context),
    )
    .await?;
    let facts = partition_removal_facts(&removals, active)?;
    drop(removals);
    let mut receipt = context
        .track_owned_metadata()
        .map_err(super::slot_change::document_error)?;
    if let Some(receipt) = &mut receipt {
        // Both the connector proof and its SPI projection own one clone of the
        // selection's vectors. The strings and bytes share their original backing.
        let fixed_bytes = std::mem::size_of::<PartitionRemovalBacking>()
            + std::mem::size_of::<PartitionRemovalProof>()
            + std::mem::size_of::<ConnectorMvTargetPartitionSelection>()
            + std::mem::size_of::<novarocks_connector_api::connector::ConnectorProcessLocalPayload>(
            )
            + std::mem::size_of::<u64>();
        let bytes = selection
            .keys()
            .iter()
            .try_fold(
                std::mem::size_of_val(selection.partition_fields())
                    + std::mem::size_of_val(selection.keys()),
                |bytes, key| bytes.checked_add(std::mem::size_of_val(key.as_slice())),
            )
            .and_then(|bytes| bytes.checked_mul(2))
            .and_then(|bytes| bytes.checked_add(fixed_bytes))
            .and_then(|bytes| u64::try_from(bytes).ok())
            .and_then(std::num::NonZeroU64::new)
            .ok_or_else(|| {
                super::slot_change::document_error(novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                    "Iceberg MV removal proof backing size is unrepresentable",
                ))
            })?;
        receipt
            .reserve(bytes)
            .await
            .map_err(super::slot_change::document_error)?;
    }
    Ok(PartitionRemovalProof {
        facts,
        backing: Arc::new(PartitionRemovalBacking {
            selection: selection.clone(),
            _receipt: receipt,
        }),
    })
}

#[async_trait]
impl Preparer for FilterDeletePreparer {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        intent: &OperationIntent,
    ) -> Result<PreparedChange> {
        let metadata = view.metadata();
        if !intent.changes().added.is_empty() || !intent.changes().removed.is_empty() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Filtered delete cannot include explicit file changes",
            ));
        }

        let artifacts = view.artifacts();
        let active = || artifacts.check_active();
        active()?;
        let operation = intent.protocol().operation();
        let mut prepared = match &self.selection {
            Selection::Condition(fact) => {
                Some(ConditionJudge::for_base(fact, metadata, operation)?)
            }
            _ => None,
        };
        let sources = view.target_sources().await?;
        let mut removals = BTreeMap::new();
        let mut scope = None;
        if let Some(sources) = &sources {
            if let Some(judge) = &mut prepared {
                judge.prepare_specs(
                    metadata,
                    sources
                        .sources()
                        .map(|source| source.descriptor.partition_spec_id),
                    &active,
                )?;
            }
            sources
                .fold_indexed(
                    artifacts.file_io(),
                    active,
                    |manifest| self.manifest_may_match(metadata, prepared.as_ref(), manifest),
                    |index, entry| {
                        if !entry.raw.is_alive() {
                            return Ok(());
                        }
                        let file = entry.raw.data_file();
                        let candidate = CandidateFile {
                            metadata,
                            spec_id: entry.source.descriptor.partition_spec_id,
                            file,
                        };
                        let verdict = self.file_verdict(prepared.as_ref(), &candidate)?;
                        match verdict {
                            FileVerdict::All => {
                                insert_removal(&mut removals, LocatedEntry::from_bound(index, &entry)?)?;
                            }
                            FileVerdict::Partial if file.content_type() == DataContentType::Data => {
                                return Err(super::new_manifests::commit_validation_error_for(operation, format!(
                                    "Cannot delete file where some, but not all, rows match filter {}: {}",
                                    self.filter_description(),
                                    file.file_path(),
                                )));
                            }
                            FileVerdict::Partial | FileVerdict::None => {}
                        }
                        Ok(())
                    },
                )
                .await?;
            if removals
                .values()
                .any(|entry| entry.content_type == DataContentType::Data)
                && sources.sources().any(|source| {
                    source.descriptor.content == crate::iceberg::spec::ManifestContentType::Deletes
                })
            {
                let parent = metadata
                    .snapshot_for_ref(view.target_ref())
                    .expect("loaded target");
                let mut base = ManifestReadScope::new(view.metadata_ref(), parent.snapshot_id())?;
                super::base_removal::include_dangling_on_base(
                    &mut base,
                    &mut removals,
                    artifacts.file_io(),
                    active,
                )
                .await?;
                scope = Some(base);
            }
        }

        let snapshot_id = view.stage_snapshot_id()?;
        let removed: Vec<_> = removals.values().collect();
        let manifests = super::manifest_transform::filtered_manifests(
            view,
            snapshot_id,
            sources.as_ref(),
            &removed,
            scope.as_ref(),
        )
        .await?;
        super::overwrite::prepare_filtered_delete_snapshot_change(
            view,
            intent,
            snapshot_id,
            manifests,
            &removed,
        )
        .await
    }
}

#[cfg(test)]
mod tests;
