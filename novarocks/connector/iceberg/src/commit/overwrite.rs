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

//! Shared snapshot and manifest assembly.
//!
//! Live data and delete entries retain their original identity and source facts
//! when removed. The current attempt owns new manifests and the exact list's
//! actual row-ID allocation; frozen data files remain operation-owned inputs.

use std::collections::{BTreeMap, HashMap};

#[cfg(test)]
use crate::iceberg::spec::FormatVersion;
use crate::iceberg::spec::{
    DataContentType, ManifestContentType, ManifestFile, Operation, Snapshot, SnapshotReference,
    SnapshotRetention, Summary,
};
use crate::iceberg::{TableRequirement, TableUpdate};
use async_trait::async_trait;

use super::action::merge_snapshot_summary_properties;
use super::helpers::{finalize_snapshot_summary, now_ms};

/// Replace the full contents of an aggregate state table in one snapshot.
/// The original main remains the parent, including when superseding DVs.
pub(crate) struct CompactFullStateOverwrite {
    pub(crate) operation: super::operation::IcebergCommitOperation,
    pub(crate) output: Option<super::model::WriterSchemaSpec>,
}

#[async_trait]
impl super::staging::Preparer for CompactFullStateOverwrite {
    async fn prepare(
        &self,
        view: &super::staging::StagedView<'_>,
        intent: &super::model::OperationIntent,
    ) -> crate::iceberg::Result<super::staging::PreparedChange> {
        if let Some(output) = self.output {
            for requirement in output.requirements() {
                requirement.check(Some(view.metadata()))?;
            }
        }
        prepare_replacement(
            view,
            intent,
            ReplacementFiles::Compact(&self.operation),
            None,
        )
        .await
    }
}

pub(super) enum ReplacementFiles<'a> {
    Compact(&'a super::operation::IcebergCommitOperation),
    #[cfg(test)]
    Intent,
}

#[cfg(test)]
pub(crate) struct ReplacementFixture(pub(crate) Option<(String, String)>);

#[cfg(test)]
#[async_trait]
impl super::staging::Preparer for ReplacementFixture {
    async fn prepare(
        &self,
        view: &super::staging::StagedView<'_>,
        intent: &super::model::OperationIntent,
    ) -> crate::iceberg::Result<super::staging::PreparedChange> {
        prepare_replacement(view, intent, ReplacementFiles::Intent, self.0.clone()).await
    }
}

/// Rebuild all file effects against the same attempt parent and snapshot ID.
pub(super) async fn prepare_replacement(
    view: &super::staging::StagedView<'_>,
    intent: &super::model::OperationIntent,
    files: ReplacementFiles<'_>,
    witness: Option<(String, String)>,
) -> crate::iceberg::Result<super::staging::PreparedChange> {
    let (sources, live) = view.observe_live_sources().await?;
    let removed = live.values().collect::<Vec<_>>();
    let snapshot_id = view.stage_snapshot_id()?;
    let (added, counters) = match files {
        ReplacementFiles::Compact(operation) => {
            let stage = intent.compact_stage().ok_or_else(|| {
                crate::iceberg::Error::new(
                    crate::iceberg::ErrorKind::Unexpected,
                    "MV overwrite is missing its compact write stage",
                )
            })?;
            super::new_manifests::prepare_added_manifests(operation, view, stage, snapshot_id, None)
                .await?
        }
        #[cfg(test)]
        ReplacementFiles::Intent => {
            use super::write_stack::receiving::compact::AddedCounters;
            validate_added_data(intent)?;
            let added = write_added_intent_data(view, intent, snapshot_id).await?;
            let mut counts = AddedCounters::default();
            for entry in &intent.changes().added {
                counts.data.files += 1;
                counts.data.rows += entry.file().record_count();
                counts.data.bytes += entry.file().file_size_in_bytes();
            }
            (added, counts)
        }
    };
    let operation = if removed.is_empty() {
        Operation::Append
    } else if added.is_empty() {
        Operation::Delete
    } else {
        Operation::Overwrite
    };
    let mut summary = snapshot_file_summary_with_mode(&[], &removed, true)?;
    summary.extend(compact_append_summary(counters));
    if let Some((key, value)) = witness
        && (intent.summary().contains_key(&key) || summary.insert(key, value).is_some())
    {
        return Err(crate::iceberg::Error::new(
            crate::iceberg::ErrorKind::DataInvalid,
            "Repartition witness conflicts with an existing snapshot fact",
        ));
    }
    let manifests = super::manifest_transform::ordinary_manifests(
        view,
        snapshot_id,
        sources.as_ref(),
        &removed,
        added,
    )
    .await?
    .into_snapshot_manifests(&mut summary);
    prepare_snapshot_change_with_summary(
        view,
        intent,
        snapshot_id,
        operation,
        manifests,
        summary,
        SnapshotSummaryMode::FullOverwrite(counters),
    )
    .await
}

pub(crate) fn validate_added_data(
    intent: &super::model::OperationIntent,
) -> crate::iceberg::Result<()> {
    for added in &intent.changes().added {
        if added.file().content_type() != DataContentType::Data {
            return Err(crate::iceberg::Error::new(
                crate::iceberg::ErrorKind::DataInvalid,
                "Data-only preparer received a delete entry",
            ));
        }
        if added.data_sequence() != super::model::SeqField::Inherit {
            return Err(crate::iceberg::Error::new(
                crate::iceberg::ErrorKind::DataInvalid,
                "New logical data must inherit its publication sequence",
            ));
        }
    }
    Ok(())
}

/// Added files retain their explicitly frozen spec, never inferred from a tuple.
pub(crate) async fn write_added_intent_data(
    view: &super::staging::StagedView<'_>,
    intent: &super::model::OperationIntent,
    snapshot_id: i64,
) -> crate::iceberg::Result<Vec<ManifestFile>> {
    if intent.changes().added.is_empty() {
        return Ok(Vec::new());
    }
    let metadata = view.metadata();
    let mut groups: BTreeMap<i32, Vec<_>> = BTreeMap::new();
    for added in &intent.changes().added {
        groups
            .entry(added.partition_spec_id())
            .or_default()
            .push(added.clone());
    }
    let mut manifests = Vec::new();
    for (ordinal, (spec_id, files)) in groups.into_iter().enumerate() {
        let spec = metadata.partition_spec_by_id(spec_id).ok_or_else(|| {
            crate::iceberg::Error::new(
                crate::iceberg::ErrorKind::DataInvalid,
                format!("Added data references missing partition spec {spec_id}"),
            )
        })?;
        let partition_type = spec.partition_type(metadata.current_schema().as_ref())?;
        for added in &files {
            if added.file().partition().fields().len() != partition_type.fields().len() {
                return Err(crate::iceberg::Error::new(
                    crate::iceberg::ErrorKind::DataInvalid,
                    "Added data partition tuple does not match its frozen spec",
                ));
            }
            for (value, field) in added.file().partition().iter().zip(partition_type.fields()) {
                if let Some(value) = value {
                    value.clone().try_into_json(field.field_type.as_ref())?;
                }
            }
        }
        let basis = super::model::ManifestReuseBasis::added(
            view.stage_key(),
            super::model::AddedManifestAuthor::IntentData,
            ordinal,
            super::manifest_encoding::encoding_basis(metadata)?,
            files.iter().map(|file| file.file().file_path()),
        );
        if let Some(manifest) = view.artifacts().find_reusable_manifest(&basis)? {
            manifests.push(manifest);
            continue;
        }
        let manifest = super::staging::write_manifest(
            view.artifacts(),
            metadata.format_version(),
            snapshot_id,
            metadata.current_schema().clone(),
            spec.as_ref().clone(),
            ManifestContentType::Data,
            files
                .into_iter()
                .map(super::staging::ManifestEntryWrite::Added),
        )
        .await?;
        view.artifacts()
            .remember_reusable_manifest(basis, manifest.clone())?;
        manifests.push(manifest);
    }
    Ok(manifests)
}

/// Ordinary layout adds the standard manifest counts without altering row/file effects.
pub(crate) async fn prepare_ordinary_snapshot_change(
    view: &super::staging::StagedView<'_>,
    intent: &super::model::OperationIntent,
    snapshot_id: i64,
    operation: Operation,
    manifests: super::manifest_transform::OrdinaryManifests,
    mut properties: HashMap<String, String>,
    truncate_full_table: bool,
) -> crate::iceberg::Result<super::staging::PreparedChange> {
    let manifests = manifests.into_snapshot_manifests(&mut properties);
    prepare_snapshot_change(
        view,
        intent,
        snapshot_id,
        operation,
        manifests,
        properties,
        truncate_full_table,
    )
    .await
}

/// Shared snapshot assembly uses the actual successful manifest-list allocation.
pub(crate) async fn prepare_snapshot_change(
    view: &super::staging::StagedView<'_>,
    intent: &super::model::OperationIntent,
    snapshot_id: i64,
    operation: Operation,
    manifests: Vec<ManifestFile>,
    properties: HashMap<String, String>,
    truncate_full_table: bool,
) -> crate::iceberg::Result<super::staging::PreparedChange> {
    prepare_snapshot_change_with_summary(
        view,
        intent,
        snapshot_id,
        operation,
        manifests,
        properties,
        if truncate_full_table {
            SnapshotSummaryMode::Truncate
        } else {
            SnapshotSummaryMode::Inherit
        },
    )
    .await
}

pub(super) async fn prepare_filtered_delete_snapshot_change(
    view: &super::staging::StagedView<'_>,
    intent: &super::model::OperationIntent,
    snapshot_id: i64,
    manifests: super::manifest_transform::OrdinaryManifests,
    removed: &[&super::manifest_sources::LocatedEntry],
    full_refresh: bool,
) -> crate::iceberg::Result<super::staging::PreparedChange> {
    let mut properties = snapshot_file_summary_with_mode(&[], removed, true)?;
    if (full_refresh || intent.protocol().is_partition_replace())
        && matches!(
            intent.protocol(),
            super::model::CommitProtocol::MvRefresh { .. }
        )
    {
        use super::mv_send::{FULL_REFRESH_STAGE_SUMMARY_KEY, FullRefreshStageWitness};
        properties.insert(
            FULL_REFRESH_STAGE_SUMMARY_KEY.to_owned(),
            FullRefreshStageWitness::prepare(view, snapshot_id)?,
        );
    }
    let manifests = manifests.into_snapshot_manifests(&mut properties);
    prepare_snapshot_change_with_summary(
        view,
        intent,
        snapshot_id,
        Operation::Delete,
        manifests,
        properties,
        if full_refresh {
            SnapshotSummaryMode::FullRefreshDelete
        } else {
            SnapshotSummaryMode::FilteredDelete
        },
    )
    .await
}

pub(super) enum SnapshotSummaryMode {
    Inherit,
    Truncate,
    FilteredDelete,
    FullRefreshDelete,
    FullRefreshAppend,
    FullOverwrite(super::write_stack::receiving::compact::AddedCounters),
}

pub(super) async fn prepare_snapshot_change_with_summary(
    view: &super::staging::StagedView<'_>,
    intent: &super::model::OperationIntent,
    snapshot_id: i64,
    operation: Operation,
    manifests: Vec<ManifestFile>,
    properties: HashMap<String, String>,
    summary_mode: SnapshotSummaryMode,
) -> crate::iceberg::Result<super::staging::PreparedChange> {
    let metadata = view.metadata();
    let parent = metadata
        .snapshot_for_ref(intent.target_ref())
        .map(|s| s.snapshot_id());
    let parent_summary = parent
        .and_then(|id| metadata.snapshot_by_id(id))
        .map(|s| s.summary());
    // Some preparers already know the exact physical data-record total.
    let exact_records = properties.get("total-records").cloned();
    let mut finalized = match summary_mode {
        SnapshotSummaryMode::Inherit => {
            finalize_snapshot_summary(properties, parent_summary, false)
        }
        SnapshotSummaryMode::Truncate | SnapshotSummaryMode::FullRefreshDelete => {
            finalize_snapshot_summary(properties, None, true)
        }
        SnapshotSummaryMode::FilteredDelete => {
            super::helpers::finalize_filtered_delete_summary(properties, parent_summary)
        }
        SnapshotSummaryMode::FullRefreshAppend => {
            finalize_snapshot_summary(properties, None, false)
        }
        SnapshotSummaryMode::FullOverwrite(counters) => {
            let mut totals = finalize_snapshot_summary(properties, None, true);
            totals.insert("total-data-files".into(), counters.data.files.to_string());
            totals.insert("total-records".into(), counters.data.rows.to_string());
            totals.insert("total-files-size".into(), counters.data.bytes.to_string());
            totals
        }
    };
    if let Some(total) = exact_records {
        finalized.insert("total-records".into(), total);
    }
    let intermediate_delete = matches!(summary_mode, SnapshotSummaryMode::FullRefreshDelete)
        || (operation == Operation::Delete && intent.protocol().is_partition_replace());
    let properties = if intermediate_delete {
        finalized
    } else {
        merge_snapshot_summary_properties(finalized, intent.summary())
            .map_err(to_iceberg_unexpected)?
    };
    let list = super::staging::write_manifest_list(
        view.artifacts(),
        metadata,
        snapshot_id,
        parent,
        manifests,
    )
    .await?;
    let snapshot = Snapshot::builder()
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(parent)
        .with_sequence_number(metadata.next_sequence_number())
        .with_timestamp_ms(now_ms().max(metadata.last_updated_ms()))
        .with_manifest_list(list.object.path().to_string())
        .with_schema_id(metadata.current_schema_id())
        .with_summary(Summary {
            operation,
            additional_properties: properties,
        });
    let snapshot = match list.row_range {
        Some((first, count)) => snapshot.with_row_range(first, count).build(),
        None => snapshot.build(),
    };
    let retention = metadata
        .refs()
        .get(intent.target_ref())
        .map(|r| r.retention.clone())
        .unwrap_or(SnapshotRetention::Branch {
            min_snapshots_to_keep: None,
            max_snapshot_age_ms: None,
            max_ref_age_ms: None,
        });
    let mut requirements = Vec::new();
    if intent.protocol().output_spec_requirement().is_none() {
        requirements.extend([
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: metadata.current_schema_id(),
            },
            TableRequirement::DefaultSpecIdMatch {
                default_spec_id: metadata.default_partition_spec_id(),
            },
        ]);
    }
    requirements.push(TableRequirement::RefSnapshotIdMatch {
        r#ref: intent.target_ref().to_string(),
        snapshot_id: parent,
    });
    Ok(super::staging::PreparedChange {
        updates: vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: intent.target_ref().to_string(),
                reference: SnapshotReference {
                    snapshot_id,
                    retention,
                },
            },
        ],
        requirements,
    })
}

/// Removing a data file subtracts all its records, independently of its DVs.
pub(crate) fn set_physical_rows_after_removal(
    view: &super::staging::StagedView<'_>,
    summary: &mut HashMap<String, String>,
) -> crate::iceberg::Result<()> {
    let Some(total) = view
        .metadata()
        .snapshot_for_ref(view.target_ref())
        .and_then(|s| s.summary().additional_properties.get("total-records"))
    else {
        return Ok(());
    };
    let invalid =
        |message| crate::iceberg::Error::new(crate::iceberg::ErrorKind::DataInvalid, message);
    let parent: u64 = total
        .parse()
        .map_err(|_| invalid("Parent total-records is invalid"))?;
    let removed_data: u64 = summary["deleted-records"]
        .parse()
        .expect("checked summary count");
    let added: u64 = summary["added-records"]
        .parse()
        .expect("checked summary count");
    let total = parent
        .checked_sub(removed_data)
        .and_then(|n| n.checked_add(added))
        .ok_or_else(|| invalid("Physical data-record total overflow or underflow"))?;
    summary.insert("total-records".into(), total.to_string());
    Ok(())
}

pub(crate) fn compact_append_summary(
    counts: super::write_stack::receiving::compact::AddedCounters,
) -> HashMap<String, String> {
    HashMap::from([
        ("added-data-files".to_owned(), counts.data.files.to_string()),
        ("added-records".to_owned(), counts.data.rows.to_string()),
        ("added-files-size".to_owned(), counts.data.bytes.to_string()),
    ])
}

/// Snapshot sizes count logical delete blobs rather than shared Puffin containers.
pub(crate) fn snapshot_file_summary(
    added: &[super::model::AddedContent],
    removed: &[&super::manifest_sources::LocatedEntry],
) -> crate::iceberg::Result<HashMap<String, String>> {
    snapshot_file_summary_with_mode(added, removed, false)
}

fn snapshot_file_summary_with_mode(
    added: &[super::model::AddedContent],
    removed: &[&super::manifest_sources::LocatedEntry],
    iceberg_metrics: bool,
) -> crate::iceberg::Result<HashMap<String, String>> {
    use crate::iceberg::spec::DataFileFormat;

    let mut counters = BTreeMap::<&str, u64>::new();
    let additions = added.iter().map(|added| {
        let file = added.file();
        super::row_delta_dv_metadata::logical_file_size(file).map(|size| {
            (
                file.content_type(),
                file.file_format(),
                file.record_count(),
                size,
                true,
            )
        })
    });
    let removals = removed.iter().map(|entry| {
        Ok((
            entry.content_type,
            entry.file_format,
            entry.frozen.facts().record_count,
            entry.logical_size,
            false,
        ))
    });
    for effect in additions.chain(removals) {
        let (content, format, records, size, is_added) = effect?;
        let mut bump = |key, value| -> crate::iceberg::Result<()> {
            if iceberg_metrics && value == 0 {
                return Ok(());
            }
            let total = counters.entry(key).or_default();
            *total = total.checked_add(value).ok_or_else(|| {
                crate::iceberg::Error::new(
                    crate::iceberg::ErrorKind::DataInvalid,
                    "Snapshot summary counter overflow",
                )
            })?;
            Ok(())
        };
        bump(
            if is_added {
                "added-files-size"
            } else {
                "removed-files-size"
            },
            size,
        )?;
        match content {
            DataContentType::Data => {
                bump(
                    if is_added {
                        "added-data-files"
                    } else {
                        "deleted-data-files"
                    },
                    1,
                )?;
                bump(
                    if is_added {
                        "added-records"
                    } else {
                        "deleted-records"
                    },
                    records,
                )?;
            }
            DataContentType::PositionDeletes => {
                bump(
                    if is_added {
                        "added-delete-files"
                    } else {
                        "removed-delete-files"
                    },
                    1,
                )?;
                bump(
                    match (
                        is_added,
                        iceberg_metrics && format == DataFileFormat::Puffin,
                    ) {
                        (true, true) => "added-dvs",
                        (false, true) => "removed-dvs",
                        (true, false) => "added-position-delete-files",
                        (false, false) => "removed-position-delete-files",
                    },
                    1,
                )?;
                bump(
                    if is_added {
                        "added-position-deletes"
                    } else {
                        "removed-position-deletes"
                    },
                    records,
                )?;
            }
            DataContentType::EqualityDeletes => {
                bump(
                    if is_added {
                        "added-delete-files"
                    } else {
                        "removed-delete-files"
                    },
                    1,
                )?;
                bump(
                    if is_added {
                        "added-equality-delete-files"
                    } else {
                        "removed-equality-delete-files"
                    },
                    1,
                )?;
                bump(
                    if is_added {
                        "added-equality-deletes"
                    } else {
                        "removed-equality-deletes"
                    },
                    records,
                )?;
            }
        }
    }
    if !iceberg_metrics {
        for key in [
            "added-data-files",
            "added-records",
            "added-files-size",
            "added-delete-files",
            "deleted-data-files",
            "deleted-records",
            "removed-files-size",
            "removed-delete-files",
            "added-position-delete-files",
            "removed-position-delete-files",
            "added-position-deletes",
            "removed-position-deletes",
            "added-equality-delete-files",
            "removed-equality-delete-files",
            "added-equality-deletes",
            "removed-equality-deletes",
        ] {
            counters.entry(key).or_default();
        }
    }
    Ok(counters
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect())
}

fn to_iceberg_unexpected(s: String) -> crate::iceberg::Error {
    crate::iceberg::Error::new(crate::iceberg::ErrorKind::Unexpected, s)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::commit::attempt::{self, RetryPolicy};
    use crate::commit::model::{
        AddedContent, Dependency, FileChanges, IcebergCleanupReport, OperationIntent,
        OperationIntentParts, OperationToken, PublicationOutcome, RequestShape, StartSnapshot,
        TableTarget,
    };
    use crate::commit::operation::{IcebergCommitOperation, OperationLimits};
    use crate::commit::staging::PreparedChange;
    use crate::iceberg::spec::{
        DataFile, FormatVersion, NestedField, PrimitiveType, Schema, Struct, Type as IcebergType,
    };
    use crate::iceberg::table::Table;
    use crate::iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_connector_types::ConnectorWriteOperationId;
    use novarocks_connector_types::MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES;
    use novarocks_fs::{FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner};
    use novarocks_resource_api::stop::StopSource;

    fn local_test_binding() -> crate::access_binding::IcebergReadBinding {
        let runtime = tokio::runtime::Handle::current();
        crate::access_binding::IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
            Arc::new(TokioFileIoSpawner::new(runtime)),
        )
    }

    struct LocalTableFixture {
        catalog: Arc<dyn Catalog>,
        owner: Arc<dyn crate::catalog::NovaRocksCatalog>,
        binding: crate::access_binding::IcebergReadBinding,
        table_ident: TableIdent,
        _warehouse: crate::testkit::rest_catalog::RestTestCatalog,
    }

    async fn empty_local_table(format_version: FormatVersion) -> LocalTableFixture {
        let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
        let binding = local_test_binding();
        let owner = warehouse.production_owner(binding.clone()).await;
        let catalog: Arc<dyn Catalog> = Arc::new(warehouse.observer_catalog().await);
        let namespace = NamespaceIdent::new("db".to_string());
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                IcebergType::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .expect("build schema");
        crate::catalog::admission_test_support::create_static_fixture_table_with_owner(
            Arc::clone(&owner),
            binding.clone(),
            novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes([0x66; 16]),
            crate::catalog::CatalogNamespaceName::new("db"),
            TableCreation::builder()
                .name("t".to_string())
                .schema(schema)
                .format_version(format_version)
                .build(),
        )
        .await;
        LocalTableFixture {
            catalog,
            owner,
            binding,
            table_ident: TableIdent::new(namespace, "t".to_string()),
            _warehouse: warehouse,
        }
    }

    async fn publish_append(
        fixture: &LocalTableFixture,
        table: &Table,
        target_ref: &str,
        added: Vec<DataFile>,
        summary: BTreeMap<String, String>,
    ) -> i64 {
        let stop = StopSource::new();
        let token = OperationToken::from_write(ConnectorWriteOperationId::from_bytes(
            *uuid::Uuid::now_v7().as_bytes(),
        ));
        let operation = IcebergCommitOperation::new(
            token,
            table.metadata().location(),
            fixture.binding.clone(),
            ConnectorRequestContext::try_new(
                Instant::now() + Duration::from_secs(60),
                stop.view(),
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap(),
            crate::resources::IcebergCatalogRuntime::new(tokio::runtime::Handle::current()),
            OperationLimits::default(),
        )
        .unwrap();
        let intent = OperationIntent::new(OperationIntentParts {
            target: TableTarget {
                ident: fixture.table_ident.clone(),
                uuid: Some(table.metadata().uuid()),
            },
            target_ref: target_ref.to_string(),
            start: table
                .metadata()
                .snapshot_for_ref(target_ref)
                .map(|snapshot| StartSnapshot {
                    snapshot_id: snapshot.snapshot_id(),
                    sequence_number: snapshot.sequence_number(),
                }),
            changes: FileChanges {
                added: added
                    .into_iter()
                    .map(|file| {
                        AddedContent::new_logical_data(
                            file,
                            table.metadata().default_partition_spec_id(),
                        )
                        .unwrap()
                    })
                    .collect(),
                removed: Vec::new(),
            },
            dependencies: vec![Dependency::NoRead],
            protocol: crate::commit::model::CommitProtocol::Legacy,
            shape: RequestShape::SnapshotProducing,
            summary,
            token,
        })
        .unwrap();
        let recovery_preflight: crate::commit::attempt::RecoveryPreflight =
            Arc::new(|request, operation| {
                let facts = crate::commit::recovery::FrozenPublicationFacts::from_request(
                    request, operation,
                )?;
                facts.validate(operation.token())?;
                let encoded = serde_json::to_vec(&facts).map_err(|error| {
                    crate::iceberg::Error::new(
                        crate::iceberg::ErrorKind::Unexpected,
                        "Encode test publication recovery failed",
                    )
                    .with_source(error)
                })?;
                if encoded.len() > MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES {
                    return Err(crate::iceberg::Error::new(
                        crate::iceberg::ErrorKind::DataInvalid,
                        "Test publication recovery exceeds evidence capacity",
                    ));
                }
                Ok(())
            });
        let generation =
            novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes([0x66; 16]);
        fixture
            .owner
            .bind_publication_generation(generation)
            .unwrap();
        let evidence = novarocks_connector_api::connector::ExternalMutationEvidence::try_new(
            2,
            novarocks_connector_types::CatalogConnectorBinding {
                connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
                catalog_name: novarocks_connector_types::CatalogName::parse("overwrite-fixture")
                    .unwrap(),
            },
            generation,
            novarocks_connector_types::ConnectorMutationOperationId::from_bytes(token.to_bytes()),
            "append_fixture",
            bytes::Bytes::from_static(b"{}"),
        )
        .unwrap();
        let journal = crate::commit::attempt::observation::PublicationJournal::new(token);
        let preflight_journal = journal.clone();
        let publisher = journal.observe_prepared(Arc::new(
            crate::commit::attempt::prepared::CatalogPublisher {
                expected_table_uuid: None,
                catalog_operation: crate::catalog::admission::CatalogOperation::Append,
                catalog: Arc::clone(&fixture.owner),
                ident: fixture.table_ident.clone(),
                target_ref: target_ref.to_string(),
                operation: token,
                recovery_preflight: Arc::new(move |request, operation| {
                    recovery_preflight(request, operation)?;
                    preflight_journal.record(evidence.clone(), (), request)
                }),
            },
        ));
        let report = attempt::run(
            &operation,
            &intent,
            &PreparedChange::default(),
            &[&super::super::fast_append::FastAppendPreparer],
            &publisher,
            RetryPolicy::from_properties(table.metadata().properties()).unwrap(),
        )
        .await;
        assert!(
            matches!(report.cleanup, IcebergCleanupReport::Complete { .. }),
            "{:?}",
            report.cleanup
        );
        let PublicationOutcome::Committed(proof) = report.publication else {
            panic!(
                "Canonical append must be known committed: {:?}",
                report.publication
            );
        };
        proof.snapshot_id.expect("append snapshot proof")
    }

    async fn append_synthetic_data(
        fixture: &LocalTableFixture,
        table: &Table,
        target_ref: &str,
        path: String,
    ) -> i64 {
        let file = super::preparer_tests::data(&path, 1, Struct::empty());
        publish_append(fixture, table, target_ref, vec![file], BTreeMap::new()).await
    }

    fn keyed_record_properties() -> (BTreeMap<String, String>, (String, String)) {
        let record = novarocks_connector_api::connector::ConnectorSnapshotRecord {
            owner: "example.application".into(),
            name: "state".into(),
            binding: None,
            payload: bytes::Bytes::from_static(b"opaque-publication"),
        };
        let key = crate::document_storage::keyed::keys::record_key(&record.owner, &record.name);
        let value = crate::document_storage::keyed::record::encode_record(&record).unwrap();
        (BTreeMap::from([(key.clone(), value.clone())]), (key, value))
    }

    async fn live_data_paths(table: &Table, target_ref: &str) -> BTreeSet<String> {
        let Some(snapshot) = table.metadata().snapshot_for_ref(target_ref) else {
            return BTreeSet::new();
        };
        let list = crate::manifest::load_manifest_list(snapshot, table.file_io(), table.metadata())
            .await
            .unwrap();
        let mut paths = BTreeSet::new();
        for descriptor in list.entries() {
            if descriptor.content != ManifestContentType::Data {
                continue;
            }
            let manifest = crate::manifest::load_manifest(descriptor, table.file_io())
                .await
                .unwrap();
            paths.extend(
                manifest
                    .entries()
                    .iter()
                    .filter(|entry| entry.is_alive())
                    .filter(|entry| entry.data_file().content_type() == DataContentType::Data)
                    .map(|entry| entry.data_file().file_path().to_string()),
            );
        }
        paths
    }

    #[test]
    fn empty_compact_append_preserves_explicit_zero_addition_counts() {
        use crate::commit::write_stack::receiving::compact::AddedCounters;

        let summary = compact_append_summary(AddedCounters::default());
        for key in ["added-data-files", "added-records", "added-files-size"] {
            assert_eq!(summary.get(key).map(String::as_str), Some("0"), "{key}");
        }
    }

    #[tokio::test]
    async fn empty_append_publishes_one_snapshot_with_exact_keyed_record() {
        let fixture = empty_local_table(FormatVersion::V2).await;
        let table = fixture
            .catalog
            .load_table(&fixture.table_ident)
            .await
            .unwrap();
        let before_count = table.metadata().snapshots().len();
        let (snapshot_properties, expected_record) = keyed_record_properties();
        let snapshot_id =
            publish_append(&fixture, &table, "main", Vec::new(), snapshot_properties).await;
        let reloaded = fixture
            .catalog
            .load_table(&fixture.table_ident)
            .await
            .unwrap();
        assert_eq!(reloaded.metadata().current_snapshot_id(), Some(snapshot_id));
        assert_eq!(reloaded.metadata().snapshots().len(), before_count + 1);
        assert_eq!(
            reloaded
                .metadata()
                .current_snapshot()
                .unwrap()
                .summary()
                .additional_properties
                .get(&expected_record.0),
            Some(&expected_record.1)
        );
        let current = reloaded.metadata().current_snapshot().unwrap();
        assert_eq!(
            current.summary().additional_properties["added-data-files"],
            "0"
        );
        assert_eq!(
            current.summary().additional_properties["added-records"],
            "0"
        );
    }

    #[tokio::test]
    async fn empty_append_preserves_populated_live_data_and_exact_keyed_record() {
        let fixture = empty_local_table(FormatVersion::V2).await;
        let table = fixture
            .catalog
            .load_table(&fixture.table_ident)
            .await
            .unwrap();
        let existing_path = format!("{}/data/existing.parquet", table.metadata().location());
        append_synthetic_data(&fixture, &table, "main", existing_path.clone()).await;
        let populated = fixture
            .catalog
            .load_table(&fixture.table_ident)
            .await
            .unwrap();
        let base_snapshot_id = populated.metadata().current_snapshot_id().unwrap();
        let before_paths = live_data_paths(&populated, "main").await;
        assert_eq!(before_paths, BTreeSet::from([existing_path]));
        let (snapshot_properties, expected_record) = keyed_record_properties();
        let snapshot_id = publish_append(
            &fixture,
            &populated,
            "main",
            Vec::new(),
            snapshot_properties,
        )
        .await;
        let published = fixture
            .catalog
            .load_table(&fixture.table_ident)
            .await
            .unwrap();
        assert_ne!(snapshot_id, base_snapshot_id);
        assert_eq!(
            published.metadata().current_snapshot_id(),
            Some(snapshot_id)
        );
        assert_eq!(live_data_paths(&published, "main").await, before_paths);
        let snapshot = published.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.parent_snapshot_id(), Some(base_snapshot_id));
        assert_eq!(
            snapshot.summary().additional_properties["added-records"],
            "0"
        );
        assert_eq!(
            snapshot.summary().additional_properties["added-data-files"],
            "0"
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get(&expected_record.0),
            Some(&expected_record.1)
        );
    }

    #[tokio::test]
    async fn v06_ordinary_non_main_branch_append_remains_supported() {
        let fixture = empty_local_table(FormatVersion::V3).await;
        let table = fixture
            .catalog
            .load_table(&fixture.table_ident)
            .await
            .unwrap();
        let first_path = format!("{}/data/main.parquet", table.metadata().location());
        let seed = append_synthetic_data(&fixture, &table, "main", first_path.clone()).await;
        let seeded = fixture
            .catalog
            .load_table(&fixture.table_ident)
            .await
            .unwrap();
        let plan = super::super::ref_action::RefActionPlan {
            catalog: "iceberg".to_string(),
            namespace: "db".to_string(),
            table: "t".to_string(),
            action: super::super::ref_action::RefAction::CreateBranch {
                name: "dev".to_string(),
                snapshot_id: seed,
                replace: false,
                if_not_exists: false,
            },
        };
        let outcome = crate::catalog::admission_test_support::publish_ref_change(
            Arc::clone(&fixture.owner),
            &seeded,
            plan.prepare(&seeded).unwrap(),
        )
        .await;
        assert!(
            matches!(
                outcome,
                novarocks_connector_api::connector::ExternalMutationOutcome::KnownCommitted { .. }
            ),
            "{outcome:?}"
        );
        let branched = fixture
            .catalog
            .load_table(&fixture.table_ident)
            .await
            .unwrap();
        let main_before = branched.metadata().current_snapshot_id();
        let dev_before = branched.metadata().refs()["dev"].snapshot_id;
        let branch_path = format!("{}/data/dev.parquet", branched.metadata().location());
        let snapshot_id =
            append_synthetic_data(&fixture, &branched, "dev", branch_path.clone()).await;
        let reloaded = fixture
            .catalog
            .load_table(&fixture.table_ident)
            .await
            .unwrap();
        assert_eq!(reloaded.metadata().current_snapshot_id(), main_before);
        assert_ne!(snapshot_id, dev_before);
        assert_eq!(reloaded.metadata().refs()["dev"].snapshot_id, snapshot_id);
        assert_eq!(
            reloaded
                .metadata()
                .snapshot_for_ref("dev")
                .unwrap()
                .parent_snapshot_id(),
            Some(dev_before)
        );
        assert_eq!(
            live_data_paths(&reloaded, "main").await,
            BTreeSet::from([first_path.clone()])
        );
        assert_eq!(
            live_data_paths(&reloaded, "dev").await,
            BTreeSet::from([first_path, branch_path])
        );
    }
}

#[cfg(test)]
pub(crate) mod preparer_tests {
    use super::*;
    use crate::commit::model::{
        AddedContent, Dependency, FileChanges, FrozenRequest, OperationIntent,
        OperationIntentParts, OperationToken, RequestShape, TableTarget,
    };
    use crate::commit::operation::{IcebergCommitAttempt, IcebergCommitOperation, OperationLimits};
    use crate::commit::staging::{PreparedChange, Preparer, StagingBase, StagingEngine};
    use crate::iceberg::spec::{
        DataFile, DataFileBuilder, DataFileFormat, Manifest, ManifestStatus, NestedField,
        PartitionSpec, PrimitiveType, Schema, SortOrder, Struct, TableMetadata,
        TableMetadataBuilder, Type,
    };
    use crate::iceberg::{NamespaceIdent, TableIdent};
    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_connector_types::ConnectorWriteOperationId;
    use novarocks_resource_api::stop::StopSource;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    pub(crate) struct Fixture {
        pub directory: tempfile::TempDir,
        pub operation: IcebergCommitOperation,
        _stop: StopSource,
        binding: crate::access_binding::IcebergReadBinding,
        catalog_runtime: crate::resources::IcebergCatalogRuntime,
        limits: OperationLimits,
    }
    impl Fixture {
        pub(crate) fn new() -> Self {
            Self::new_with_limits(OperationLimits::default())
        }

        pub(crate) fn new_with_limits(limits: OperationLimits) -> Self {
            Self::new_with_limits_and_activity(limits, None)
        }
        pub(crate) fn new_observed(activity: Arc<crate::activity::GenerationActivity>) -> Self {
            Self::new_with_limits_and_activity(OperationLimits::default(), Some(activity))
        }
        fn new_with_limits_and_activity(
            limits: OperationLimits,
            activity: Option<Arc<crate::activity::GenerationActivity>>,
        ) -> Self {
            let directory = tempfile::tempdir().unwrap();
            let location = format!("file://{}", directory.path().display());
            let runtime = tokio::runtime::Handle::current();
            let binding = crate::access_binding::IcebergReadBinding::new(
                None,
                novarocks_fs::FsAccessResolver::new(),
                Arc::new(novarocks_fs::TokioFileIoRuntime::new(runtime.clone())),
                novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
                Arc::new(novarocks_fs::TokioFileIoSpawner::new(runtime.clone())),
            );
            let catalog_runtime = match activity {
                Some(activity) => {
                    crate::resources::IcebergMetadataResources::new(binding.clone(), runtime)
                        .with_activity(activity)
                        .catalog_runtime()
                        .clone()
                }
                None => crate::resources::IcebergCatalogRuntime::new(runtime),
            };
            let stop = StopSource::new();
            let operation = IcebergCommitOperation::new(
                OperationToken::from_write(ConnectorWriteOperationId::from_bytes([7; 16])),
                location,
                binding.clone(),
                ConnectorRequestContext::try_new(
                    Instant::now() + Duration::from_secs(60),
                    stop.view(),
                    novarocks_connector_types::testkit::statement_operation_identity(),
                )
                .unwrap(),
                catalog_runtime.clone(),
                limits,
            )
            .unwrap();
            Self {
                directory,
                operation,
                _stop: stop,
                binding,
                catalog_runtime,
                limits,
            }
        }
        pub(crate) fn cancel(&self) {
            self._stop.request_stop();
        }

        pub(crate) fn metadata(&self, version: FormatVersion) -> TableMetadata {
            let schema = Schema::builder()
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .unwrap();
            TableMetadataBuilder::new(
                schema,
                PartitionSpec::unpartition_spec(),
                SortOrder::unsorted_order(),
                format!("file://{}", self.directory.path().display()),
                version,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata
        }
        pub(crate) fn intent(
            &self,
            metadata: &TableMetadata,
            target_ref: &str,
            added: Vec<AddedContent>,
        ) -> OperationIntent {
            OperationIntent::new(OperationIntentParts {
                target: TableTarget {
                    ident: TableIdent::new(NamespaceIdent::new("db".into()), "t".into()),
                    uuid: Some(metadata.uuid()),
                },
                target_ref: target_ref.into(),
                start: metadata.snapshot_for_ref(target_ref).map(|s| {
                    crate::commit::model::StartSnapshot {
                        snapshot_id: s.snapshot_id(),
                        sequence_number: s.sequence_number(),
                    }
                }),
                changes: FileChanges {
                    added,
                    removed: Vec::new(),
                },
                dependencies: vec![Dependency::NoRead],
                protocol: crate::commit::model::CommitProtocol::Legacy,
                shape: RequestShape::SnapshotProducing,
                summary: BTreeMap::new(),
                token: self.operation.token(),
            })
            .unwrap()
        }
        pub(crate) async fn stage(
            &self,
            metadata: TableMetadata,
            intent: &OperationIntent,
            preparer: &dyn Preparer,
        ) -> (TableMetadata, FrozenRequest) {
            self.stage_all(metadata, intent, &[preparer]).await
        }

        async fn stage_full_refresh(
            &self,
            metadata: TableMetadata,
            intent: &OperationIntent,
        ) -> (TableMetadata, FrozenRequest) {
            self.stage_all(
                metadata,
                intent,
                &[
                    &crate::commit::filter_delete::FilterDeletePreparer::for_full_refresh(),
                    &crate::commit::fast_append::FullRefreshAppendFixture(None),
                ],
            )
            .await
        }

        async fn stage_all(
            &self,
            metadata: TableMetadata,
            intent: &OperationIntent,
            preparers: &[&dyn Preparer],
        ) -> (TableMetadata, FrozenRequest) {
            // Each seed is a separate logical publication, rather than a retry
            // of this fixture's operation. Its fresh token also keeps output paths unique.
            let operation = IcebergCommitOperation::new(
                OperationToken::from_write(
                    novarocks_connector_types::testkit::connector_write_operation_id(),
                ),
                format!("file://{}", self.directory.path().display()),
                self.binding.clone(),
                self.operation.request_context().clone(),
                self.catalog_runtime.clone(),
                self.limits,
            )
            .unwrap();
            let intent = OperationIntent::new(OperationIntentParts {
                target: intent.target().clone(),
                target_ref: intent.target_ref().to_owned(),
                start: intent.start(),
                changes: intent.changes().clone(),
                dependencies: intent.dependencies().to_vec(),
                protocol: intent.protocol().clone(),
                shape: intent.shape(),
                summary: intent.summary().clone(),
                token: operation.token(),
            })
            .unwrap()
            .with_snapshot_loading(intent.snapshot_loading());
            let attempt = operation.begin_attempt().unwrap();
            let mut engine = StagingEngine::begin(
                StagingBase::Existing {
                    metadata,
                    metadata_location: format!(
                        "file://{}/base.metadata.json",
                        self.directory.path().display()
                    ),
                },
                &intent,
                &attempt,
            )
            .unwrap();
            for preparer in preparers {
                engine.stage(*preparer).await.unwrap();
            }
            let after = engine.metadata().clone();
            (after, engine.freeze().unwrap())
        }
    }
    pub(crate) fn data(path: &str, count: u64, partition: Struct) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.into())
            .file_format(DataFileFormat::Parquet)
            .record_count(count)
            .file_size_in_bytes(count * 10)
            .partition(partition)
            .build()
            .unwrap()
    }
    fn dv(path: &str, data: &str, offset: i64, length: i64) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(path.into())
            .file_format(DataFileFormat::Puffin)
            .record_count(1)
            .file_size_in_bytes(1000)
            .partition(Struct::empty())
            .referenced_data_file(Some(data.into()))
            .content_offset(Some(offset))
            .content_size_in_bytes(Some(length))
            .build()
            .unwrap()
    }
    pub(crate) async fn raw_entries(
        metadata: &TableMetadata,
        target_ref: &str,
        attempt: &IcebergCommitAttempt,
    ) -> Vec<crate::iceberg::spec::ManifestEntry> {
        let snapshot = metadata.snapshot_for_ref(target_ref).unwrap();
        raw_snapshot_entries(metadata, snapshot, attempt).await
    }

    pub(crate) async fn raw_snapshot_entries(
        metadata: &TableMetadata,
        snapshot: &Snapshot,
        attempt: &IcebergCommitAttempt,
    ) -> Vec<crate::iceberg::spec::ManifestEntry> {
        use crate::commit::model::ArtifactWriter;
        let list = crate::manifest::load_manifest_list(snapshot, attempt.file_io(), metadata)
            .await
            .unwrap();
        let mut entries = Vec::new();
        for manifest in list.entries() {
            let bytes = attempt
                .file_io()
                .new_input(&manifest.manifest_path)
                .unwrap()
                .read()
                .await
                .unwrap();
            entries.extend(
                Manifest::parse_avro(&bytes)
                    .unwrap()
                    .entries()
                    .iter()
                    .map(|e| e.as_ref().clone()),
            );
        }
        entries
    }
    struct Seed(Vec<AddedContent>);
    #[async_trait::async_trait]
    impl Preparer for Seed {
        async fn prepare(
            &self,
            view: &super::super::staging::StagedView<'_>,
            intent: &OperationIntent,
        ) -> crate::iceberg::Result<PreparedChange> {
            let id = view.stage_snapshot_id()?;
            let mut manifests = Vec::new();
            for content in [ManifestContentType::Data, ManifestContentType::Deletes] {
                let entries: Vec<_> = self
                    .0
                    .iter()
                    .filter(|a| {
                        (a.file().content_type() == DataContentType::Data)
                            == (content == ManifestContentType::Data)
                    })
                    .cloned()
                    .map(super::super::staging::ManifestEntryWrite::Added)
                    .collect();
                if entries.is_empty() {
                    continue;
                }
                manifests.push(
                    super::super::staging::write_manifest(
                        view.artifacts(),
                        view.metadata().format_version(),
                        id,
                        view.metadata().current_schema().clone(),
                        view.metadata().default_partition_spec().as_ref().clone(),
                        content,
                        entries,
                    )
                    .await?,
                );
            }
            prepare_snapshot_change(
                view,
                intent,
                id,
                Operation::Append,
                manifests,
                snapshot_file_summary(&self.0, &[])?,
                false,
            )
            .await
        }
    }

    #[tokio::test]
    async fn aggregate_state_replacement_stages_one_snapshot_and_the_same_latest_record() {
        use crate::document_storage::keyed::{keys, view, write};
        use crate::iceberg::TableRequirement;
        use bytes::Bytes;
        use novarocks_connector_api::connector::{
            AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_LATEST_SLOT,
            AGGREGATE_STATE_RECORD_NAME, ConnectorDocumentVersion, ConnectorSlotName,
            ConnectorSnapshotRecord, KeyedPublication,
        };
        use novarocks_connector_types::ConnectorDocumentFormat;
        let fixture = Fixture::new();
        let base = fixture.metadata(FormatVersion::V3);
        let old_path = "s3://b/old-state.parquet";
        let seed_intent = fixture.intent(
            &base,
            "main",
            vec![AddedContent::new_logical_data(data(old_path, 3, Struct::empty()), 0).unwrap()],
        );
        let (base, _) = fixture
            .stage(
                base,
                &seed_intent,
                &crate::commit::fast_append::FastAppendPreparer,
            )
            .await;
        let old = base.current_snapshot().cloned().unwrap();
        let layout = ConnectorDocumentVersion::try_new(
            AGGREGATE_STATE_DOCUMENT_OWNER,
            "layout",
            ConnectorDocumentFormat::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, "layout", 1).unwrap(),
            vec![],
            Bytes::from_static(b"new-layout"),
        )
        .unwrap();
        let state = ConnectorSnapshotRecord {
            owner: AGGREGATE_STATE_DOCUMENT_OWNER.into(),
            name: AGGREGATE_STATE_RECORD_NAME.into(),
            binding: Some(layout.identity()),
            payload: Bytes::from_static(b"new-state-record"),
        };
        let publication = KeyedPublication {
            records: vec![state.clone()],
            roots: BTreeMap::from([(AGGREGATE_STATE_DOCUMENT_OWNER.into(), layout.identity())]),
            versions: vec![layout],
        };
        let intent = OperationIntent::new(OperationIntentParts {
            target: seed_intent.target().clone(),
            target_ref: "main".into(),
            start: Some(crate::commit::model::StartSnapshot {
                snapshot_id: old.snapshot_id(),
                sequence_number: old.sequence_number(),
            }),
            changes: FileChanges::default(),
            dependencies: Vec::new(),
            protocol: crate::commit::model::CommitProtocol::MvRefresh {
                mode: crate::commit::model::MvRefreshMode::AggregateState,
                admitted: Default::default(),
                writer: crate::commit::model::WriterSchemaSpec {
                    schema_id: base.current_schema_id(),
                    default_spec_id: base.default_partition_spec_id(),
                },
            },
            shape: RequestShape::SnapshotProducing,
            summary: BTreeMap::from([(
                keys::record_key(&state.owner, &state.name),
                crate::document_storage::keyed::record::encode_record(&state).unwrap(),
            )]),
            token: fixture.operation.token(),
        })
        .unwrap()
        .with_compact_stage(0)
        .unwrap();
        crate::commit::new_manifests::tests::install_appends(&fixture, &base, 1);
        let attempt = fixture.operation.begin_attempt().unwrap();
        let uuid = base.uuid();
        let mut engine = StagingEngine::begin(
            StagingBase::Existing {
                metadata: base,
                metadata_location: "file://base-state.metadata.json".into(),
            },
            &intent,
            &attempt,
        )
        .unwrap();
        engine
            .stage(&CompactFullStateOverwrite {
                operation: fixture.operation.clone(),
                output: None,
            })
            .await
            .unwrap();
        let new = engine.metadata().current_snapshot().cloned().unwrap();
        assert_eq!(new.parent_snapshot_id(), Some(old.snapshot_id()));
        assert_eq!(new.summary().operation, Operation::Overwrite);
        let entries = raw_entries(engine.metadata(), "main", &attempt).await;
        assert!(entries.iter().any(|entry| {
            entry.status() == ManifestStatus::Deleted && entry.file_path() == old_path
        }));
        assert_eq!(
            entries
                .iter()
                .filter(|entry| entry.status() == ManifestStatus::Added)
                .count(),
            1
        );
        let update =
            write::aggregate_state_updates(engine.metadata(), Some(&old), &publication).unwrap();
        engine
            .stage_change(PreparedChange {
                requirements: vec![],
                updates: update.updates,
            })
            .unwrap();
        let properties = view::parse_properties(engine.metadata().properties()).unwrap();
        let name =
            ConnectorSlotName::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_LATEST_SLOT)
                .unwrap();
        let latest = properties.slots.get(&name).unwrap();
        assert_eq!(latest.writer, Some(new.snapshot_id()));
        assert_eq!(&latest.value.content[32..], state.payload.as_ref());
        let request = engine.freeze().unwrap();
        assert!(
            request
                .requirements()
                .contains(&TableRequirement::UuidMatch { uuid })
        );
        assert!(
            request
                .requirements()
                .contains(&TableRequirement::RefSnapshotIdMatch {
                    r#ref: "main".to_owned(),
                    snapshot_id: Some(old.snapshot_id()),
                })
        );
        assert_eq!(
            request
                .updates()
                .iter()
                .filter(|update| { matches!(update, TableUpdate::AddSnapshot { .. }) })
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn append_preparer_inherits_sequences_and_assigns_historical_v2_rows() {
        let fixture = Fixture::new();
        let base = fixture.metadata(FormatVersion::V2);
        let intent = fixture.intent(
            &base,
            "main",
            vec![
                AddedContent::new_logical_data(data("s3://b/old.parquet", 3, Struct::empty()), 0)
                    .unwrap(),
            ],
        );
        let (base, _) = fixture
            .stage(
                base,
                &intent,
                &super::super::fast_append::FastAppendPreparer,
            )
            .await;
        let base = base
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V3)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let intent = fixture.intent(
            &base,
            "main",
            vec![
                AddedContent::new_logical_data(data("s3://b/new.parquet", 2, Struct::empty()), 0)
                    .unwrap(),
            ],
        );
        let (after, request) = fixture
            .stage(
                base,
                &intent,
                &super::super::fast_append::FastAppendPreparer,
            )
            .await;
        let snapshot = after.current_snapshot().unwrap();
        assert_eq!(snapshot.row_range(), Some((0, 5)));
        assert_eq!(after.next_row_id(), 5);
        assert_eq!(snapshot.summary().operation, Operation::Append);
        let attempt = fixture.operation.begin_attempt().unwrap();
        let entries = raw_entries(&after, "main", &attempt).await;
        let new = entries
            .iter()
            .find(|e| e.data_file().file_path() == "s3://b/new.parquet")
            .unwrap();
        assert_eq!(new.sequence_number, None);
        assert_eq!(new.file_sequence_number, None);
        assert_eq!(
            request
                .requirements()
                .iter()
                .filter(|r| matches!(r, TableRequirement::RefSnapshotIdMatch { .. }))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn full_refresh_deletes_every_logical_delete_blob_and_uses_actual_sizes() {
        let fixture = Fixture::new();
        let base = fixture.metadata(FormatVersion::V3);
        let seed = vec![
            AddedContent::new_logical_data(data("s3://b/a.parquet", 3, Struct::empty()), 0)
                .unwrap(),
            AddedContent::new_logical_data(data("s3://b/b.parquet", 2, Struct::empty()), 0)
                .unwrap(),
            AddedContent::new_logical_data(dv("s3://b/shared.puffin", "s3://b/a.parquet", 4, 7), 0)
                .unwrap(),
            AddedContent::new_logical_data(
                dv("s3://b/shared.puffin", "s3://b/b.parquet", 11, 11),
                0,
            )
            .unwrap(),
        ];
        let intent = fixture.intent(&base, "main", Vec::new());
        let (base, _) = fixture.stage(base, &intent, &Seed(seed)).await;
        let start = base.current_snapshot_id().unwrap();
        let intent = fixture.intent(
            &base,
            "main",
            vec![
                AddedContent::new_logical_data(data("s3://b/new.parquet", 2, Struct::empty()), 0)
                    .unwrap(),
            ],
        );
        let (after, _) = fixture.stage_full_refresh(base, &intent).await;
        let snapshot = after.current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Append);
        assert_eq!(snapshot.row_range(), Some((5, 2)));
        let deletion = after
            .snapshot_by_id(snapshot.parent_snapshot_id().unwrap())
            .unwrap();
        assert_eq!(deletion.summary().operation, Operation::Delete);
        assert_eq!(deletion.parent_snapshot_id(), Some(start));
        assert_eq!(
            deletion.summary().additional_properties["removed-files-size"],
            "68"
        );
        assert_eq!(
            deletion.summary().additional_properties["removed-delete-files"],
            "2"
        );
        let entries = raw_snapshot_entries(
            &after,
            deletion,
            &fixture.operation.begin_attempt().unwrap(),
        )
        .await;
        let deleted: Vec<_> = entries
            .iter()
            .filter(|e| e.status == ManifestStatus::Deleted)
            .collect();
        assert_eq!(deleted.len(), 4);
        assert!(
            deleted
                .iter()
                .all(|e| e.snapshot_id == Some(deletion.snapshot_id())
                    && e.sequence_number == Some(1)
                    && e.file_sequence_number == Some(1))
        );
        let data = deleted
            .iter()
            .find(|e| e.data_file().file_path() == "s3://b/a.parquet")
            .unwrap();
        assert_eq!(data.data_file().first_row_id(), Some(0));
        assert_ne!(start, snapshot.snapshot_id());
    }

    #[tokio::test]
    async fn full_refresh_always_publishes_delete_then_append() {
        let fixture = Fixture::new();
        let base = fixture.metadata(FormatVersion::V3);
        let intent = fixture.intent(
            &base,
            "main",
            vec![
                AddedContent::new_logical_data(data("s3://b/a.parquet", 3, Struct::empty()), 0)
                    .unwrap(),
            ],
        );
        let (base, _) = fixture.stage_full_refresh(base, &intent).await;
        assert_eq!(
            base.current_snapshot().unwrap().summary().operation,
            Operation::Append
        );
        let intent = fixture.intent(&base, "main", Vec::new());
        let (after, _) = fixture.stage_full_refresh(base, &intent).await;
        let appended = after.current_snapshot().unwrap();
        assert_eq!(appended.summary().operation, Operation::Append);
        let deleted = after
            .snapshot_by_id(appended.parent_snapshot_id().unwrap())
            .unwrap();
        assert_eq!(deleted.summary().operation, Operation::Delete);
        assert_eq!(
            deleted.summary().additional_properties["total-records"],
            "0"
        );
        assert_eq!(
            appended.summary().additional_properties["total-records"],
            "0"
        );
        assert_eq!(appended.row_range(), Some((3, 0)));
    }

    #[tokio::test]
    async fn truncate_preparer_reads_the_target_ref_and_preserves_main() {
        let fixture = Fixture::new();
        let base = fixture.metadata(FormatVersion::V3);
        let intent = fixture.intent(
            &base,
            "main",
            vec![
                AddedContent::new_logical_data(data("s3://b/a.parquet", 3, Struct::empty()), 0)
                    .unwrap(),
            ],
        );
        let (base, _) = fixture
            .stage(
                base,
                &intent,
                &super::super::fast_append::FastAppendPreparer,
            )
            .await;
        let branch_id = base.current_snapshot_id().unwrap();
        let base = base
            .into_builder(None)
            .set_ref(
                "audit",
                SnapshotReference::new(
                    branch_id,
                    SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                ),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let intent = fixture.intent(
            &base,
            "main",
            vec![
                AddedContent::new_logical_data(
                    data("s3://b/main-only.parquet", 5, Struct::empty()),
                    0,
                )
                .unwrap(),
            ],
        );
        let (base, _) = fixture
            .stage(
                base,
                &intent,
                &super::super::fast_append::FastAppendPreparer,
            )
            .await;
        let main = base.current_snapshot_id();
        let intent = fixture.intent(&base, "audit", Vec::new());
        let (after, request) = fixture
            .stage(base, &intent, &super::super::truncate::TruncatePreparer)
            .await;
        assert_eq!(after.current_snapshot_id(), main);
        let branch = after.snapshot_for_ref("audit").unwrap();
        assert_eq!(branch.parent_snapshot_id(), Some(branch_id));
        assert_eq!(
            branch.summary().additional_properties["deleted-records"],
            "3"
        );
        assert_eq!(branch.summary().additional_properties["total-records"], "0");
        assert_eq!(branch.row_range(), Some((8, 0)));
        assert!(
            request
                .requirements()
                .contains(&TableRequirement::RefSnapshotIdMatch {
                    r#ref: "audit".into(),
                    snapshot_id: Some(branch_id)
                })
        );
        let entries =
            raw_entries(&after, "audit", &fixture.operation.begin_attempt().unwrap()).await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].status, ManifestStatus::Deleted);
        assert_eq!(entries[0].data_file().file_path(), "s3://b/a.parquet");
    }

    #[tokio::test]
    async fn full_refresh_can_replace_historical_unassigned_data() {
        let fixture = Fixture::new();
        let base = fixture.metadata(FormatVersion::V2);
        let intent = fixture.intent(
            &base,
            "main",
            vec![
                AddedContent::new_logical_data(
                    data("s3://b/historic.parquet", 3, Struct::empty()),
                    0,
                )
                .unwrap(),
            ],
        );
        let (base, _) = fixture
            .stage(
                base,
                &intent,
                &super::super::fast_append::FastAppendPreparer,
            )
            .await;
        let base = base
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V3)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let intent = fixture.intent(
            &base,
            "main",
            vec![
                AddedContent::new_logical_data(
                    data("s3://b/replacement.parquet", 2, Struct::empty()),
                    0,
                )
                .unwrap(),
            ],
        );
        let (after, _) = fixture.stage_full_refresh(base, &intent).await;
        assert_eq!(after.current_snapshot().unwrap().row_range(), Some((0, 2)));
        assert_eq!(after.next_row_id(), 2);
        let appended = after.current_snapshot().unwrap();
        let deleted = after
            .snapshot_by_id(appended.parent_snapshot_id().unwrap())
            .unwrap();
        let entries =
            raw_snapshot_entries(&after, deleted, &fixture.operation.begin_attempt().unwrap())
                .await;
        let old = entries
            .iter()
            .find(|e| e.data_file().file_path() == "s3://b/historic.parquet")
            .unwrap();
        assert_eq!(old.status, ManifestStatus::Deleted);
        assert_eq!(old.data_file().first_row_id(), None);
        assert_eq!(old.sequence_number, Some(1));
        assert_eq!(old.file_sequence_number, Some(1));
    }

    #[tokio::test]
    async fn ordinary_manifest_counts_exclude_intermediates_and_preserve_file_effects() {
        use crate::commit::fast_append::FastAppendPreparer;
        use crate::commit::model::ArtifactWriter;
        use crate::iceberg::spec::{Literal, Transform};

        let fixture = Fixture::new();
        let attempt = fixture.operation.begin_attempt().unwrap();
        let base = fixture.metadata(FormatVersion::V3);
        let old_spec_id = base.default_partition_spec_id();
        let old = AddedContent::new_logical_data(
            data("s3://b/historical.parquet", 3, Struct::empty()),
            old_spec_id,
        )
        .unwrap();
        let intent = fixture.intent(&base, "main", vec![old]);
        let (base, _) = fixture.stage(base, &intent, &FastAppendPreparer).await;
        let current_spec = PartitionSpec::builder(base.current_schema().clone())
            .add_partition_field("id", "partition_id", Transform::Identity)
            .unwrap()
            .build()
            .unwrap()
            .into_unbound();
        let mut base = base
            .into_builder(None)
            .add_partition_spec(current_spec)
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
            .set_properties(HashMap::from([(
                "commit.manifest-merge.enabled".into(),
                "false".into(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let current_spec_id = base.default_partition_spec_id();
        let added = |path, records, partition| {
            AddedContent::new_logical_data(
                data(
                    path,
                    records,
                    Struct::from_iter([Some(Literal::long(partition))]),
                ),
                current_spec_id,
            )
            .unwrap()
        };
        for file in [
            added("s3://b/a.parquet", 2, 1_i64),
            added("s3://b/b.parquet", 5, 2_i64),
        ] {
            let intent = fixture.intent(&base, "main", vec![file]);
            (base, _) = fixture.stage(base, &intent, &FastAppendPreparer).await;
        }
        let before = crate::manifest::load_manifest_list(
            base.current_snapshot().unwrap(),
            attempt.file_io(),
            &base,
        )
        .await
        .unwrap();
        assert_eq!(before.entries().len(), 3);
        let historical = before
            .entries()
            .iter()
            .find(|descriptor| descriptor.partition_spec_id == old_spec_id)
            .unwrap();
        let base = base
            .into_builder(None)
            .set_properties(HashMap::from([
                ("commit.manifest-merge.enabled".into(), "true".into()),
                ("commit.manifest.min-count-to-merge".into(), "2".into()),
            ]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let intent = fixture.intent(&base, "main", vec![added("s3://b/c.parquet", 7, 3)]);
        let (after_append, _) = fixture.stage(base, &intent, &FastAppendPreparer).await;
        let snapshot = after_append.current_snapshot().unwrap();
        let after = crate::manifest::load_manifest_list(snapshot, attempt.file_io(), &after_append)
            .await
            .unwrap();
        assert_eq!(after.entries().len(), 2);
        assert!(after.entries().contains(historical));
        let merged = after
            .entries()
            .iter()
            .find(|descriptor| descriptor.partition_spec_id == current_spec_id)
            .unwrap();
        assert_eq!(merged.added_snapshot_id, snapshot.snapshot_id());
        assert!(
            before
                .entries()
                .iter()
                .all(|old| old.manifest_path != merged.manifest_path)
        );
        for (property, expected) in [
            ("manifests-created", "1"),
            ("manifests-kept", "1"),
            ("manifests-replaced", "2"),
            ("added-data-files", "1"),
            ("added-records", "7"),
            ("deleted-data-files", "0"),
            ("total-records", "17"),
        ] {
            assert_eq!(
                snapshot.summary().additional_properties[property],
                expected,
                "{property}"
            );
        }

        let intent = fixture.intent(
            &after_append,
            "main",
            vec![added("s3://b/replacement.parquet", 11, 4)],
        );
        let (after_overwrite, _) = fixture.stage_full_refresh(after_append, &intent).await;
        let snapshot = after_overwrite.current_snapshot().unwrap();
        let deleted = after_overwrite
            .snapshot_by_id(snapshot.parent_snapshot_id().unwrap())
            .unwrap();
        let removed =
            crate::manifest::load_manifest_list(deleted, attempt.file_io(), &after_overwrite)
                .await
                .unwrap();
        let appended =
            crate::manifest::load_manifest_list(snapshot, attempt.file_io(), &after_overwrite)
                .await
                .unwrap();
        assert_eq!(removed.entries().len(), 2);
        assert_eq!(appended.entries().len(), 1);
        assert_eq!(
            appended.entries()[0].added_snapshot_id,
            snapshot.snapshot_id()
        );
        assert!(removed.entries().iter().all(|descriptor| {
            descriptor.added_snapshot_id == deleted.snapshot_id()
                && after
                    .entries()
                    .iter()
                    .all(|old| old.manifest_path != descriptor.manifest_path)
        }));
        for (property, expected) in [
            ("manifests-created", "2"),
            ("manifests-kept", "0"),
            ("manifests-replaced", "2"),
            ("deleted-data-files", "4"),
            ("deleted-records", "17"),
            ("total-records", "0"),
        ] {
            assert_eq!(
                deleted.summary().additional_properties[property],
                expected,
                "{property}"
            );
        }
        for (property, expected) in [
            ("manifests-created", "1"),
            ("added-data-files", "1"),
            ("added-records", "11"),
            ("deleted-data-files", "0"),
            ("total-records", "11"),
        ] {
            assert_eq!(
                snapshot.summary().additional_properties[property],
                expected,
                "{property}"
            );
        }
        let aged_off = removed
            .entries()
            .iter()
            .find(|manifest| manifest.partition_spec_id == old_spec_id)
            .unwrap();
        assert!(!aged_off.has_added_files() && !aged_off.has_existing_files());
        let base = after_overwrite
            .into_builder(None)
            .set_properties(HashMap::from([(
                "commit.manifest-merge.enabled".into(),
                "false".into(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let intent = fixture.intent(&base, "main", vec![added("s3://b/d.parquet", 13, 5)]);
        let (after_age_off, _) = fixture.stage(base, &intent, &FastAppendPreparer).await;
        let snapshot = after_age_off.current_snapshot().unwrap();
        let final_list =
            crate::manifest::load_manifest_list(snapshot, attempt.file_io(), &after_age_off)
                .await
                .unwrap();
        assert_eq!(final_list.entries().len(), 2);
        assert!(!final_list.entries().contains(aged_off));
        for (property, expected) in [
            ("manifests-created", "1"),
            ("manifests-kept", "1"),
            ("manifests-replaced", "0"),
            ("added-data-files", "1"),
            ("added-records", "13"),
            ("total-records", "24"),
        ] {
            assert_eq!(
                snapshot.summary().additional_properties[property],
                expected,
                "{property}"
            );
        }
    }

    #[tokio::test]
    async fn append_preparer_refuses_partition_values_that_disagree_with_frozen_spec() {
        let fixture = Fixture::new();
        let base = fixture.metadata(FormatVersion::V3);
        let tuple = [Some(crate::iceberg::spec::Literal::long(1))]
            .into_iter()
            .collect();
        let intent = fixture.intent(
            &base,
            "main",
            vec![
                AddedContent::new_logical_data(data("s3://b/wrong-partition.parquet", 1, tuple), 0)
                    .unwrap(),
            ],
        );
        let attempt = fixture.operation.begin_attempt().unwrap();
        let mut engine = StagingEngine::begin(
            StagingBase::Existing {
                metadata: base,
                metadata_location: "s3://b/base.metadata.json".into(),
            },
            &intent,
            &attempt,
        )
        .unwrap();
        let error = engine
            .stage(&super::super::fast_append::FastAppendPreparer)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), crate::iceberg::ErrorKind::DataInvalid);
        assert!(engine.updates().is_empty());
    }

    impl Fixture {
        pub(crate) async fn metadata_with_data_and_delete_manifests(&self) -> TableMetadata {
            let base = self.metadata(FormatVersion::V3);
            let seed = vec![
                AddedContent::new_logical_data(data("s3://b/data.parquet", 3, Struct::empty()), 0)
                    .unwrap(),
                AddedContent::new_logical_data(
                    dv("s3://b/deletes.puffin", "s3://b/data.parquet", 4, 7),
                    0,
                )
                .unwrap(),
            ];
            let intent = self.intent(&base, "main", Vec::new());
            self.stage(base, &intent, &Seed(seed)).await.0
        }
    }
    #[tokio::test]
    async fn zero_file_publication_uses_append_with_and_without_an_empty_parent() {
        let fixture = Fixture::new();
        let mut base = fixture.metadata(FormatVersion::V2);
        for _ in 0..2 {
            let intent = OperationIntent::new(OperationIntentParts {
                target: TableTarget {
                    ident: TableIdent::from_strs(["db", "t"]).unwrap(),
                    uuid: Some(base.uuid()),
                },
                target_ref: "main".into(),
                start: base
                    .current_snapshot()
                    .map(|s| crate::commit::model::StartSnapshot {
                        snapshot_id: s.snapshot_id(),
                        sequence_number: s.sequence_number(),
                    }),
                changes: FileChanges::default(),
                dependencies: vec![Dependency::RefUnchanged],
                protocol: crate::commit::model::CommitProtocol::Legacy,
                shape: RequestShape::SnapshotProducing,
                summary: BTreeMap::from([(
                    "novarocks.doc.v2.record.novarocks.test~publication".into(),
                    "2.-.YQ".into(),
                )]),
                token: fixture.operation.token(),
            })
            .unwrap();
            let (next, request) = fixture.stage_full_refresh(base, &intent).await;
            assert_eq!(
                next.current_snapshot().unwrap().summary().operation,
                Operation::Append
            );
            assert_eq!(request.artifacts().references().len(), 2);
            base = next;
        }
    }
}
