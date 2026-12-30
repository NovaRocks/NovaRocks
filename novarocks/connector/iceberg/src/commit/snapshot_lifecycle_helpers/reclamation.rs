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

//! Foreground reclamation after one exact Applied expiration. This executor
//! never publishes metadata, changes a journal verdict, or queues detached work.

mod reachability;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, LakePublicationDisposition};

use super::retention::{RetentionPlan, require_gc};
use crate::catalog::object_deletion::{
    ObjectDeletion, delete_batch_size, original_storage_failure,
};
use crate::catalog::transaction::{CommitProof, MetadataPredecessorObservation};
use crate::catalog::{CatalogCommitBase, CatalogTableName};
use crate::iceberg::io::FileIO;
use crate::iceberg::spec::{FormatVersion, TableMetadata};
use crate::metadata_context::IcebergMetadataContext;
use reachability::{ExpiredFiles, FileRoots, ReadJobs, ReadProgress};
pub(crate) use reachability::{FormatHint, ObjectKey};

const MARKER: &str = "novarocks.connector.maintenance.v2";

#[derive(Clone, Copy, Debug)]
enum Category {
    Content,
    Manifest,
    ManifestList,
    Statistics,
}

#[derive(Clone, Default, Debug)]
pub(crate) struct FileCounts {
    content: usize,
    manifests: usize,
    manifest_lists: usize,
    statistics: usize,
}
impl FileCounts {
    fn add(&mut self, category: Category, count: usize) {
        *match category {
            Category::Content => &mut self.content,
            Category::Manifest => &mut self.manifests,
            Category::ManifestList => &mut self.manifest_lists,
            Category::Statistics => &mut self.statistics,
        } += count;
    }

    pub(crate) fn total(&self) -> usize {
        self.content + self.manifests + self.manifest_lists + self.statistics
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ReclamationReport {
    candidates: FileCounts,
    pub(crate) deleted: FileCounts,
    pub(crate) failed: FileCounts,
    unprocessed: usize,
    delete_calls: usize,
    list_reads: usize,
    manifest_reads: usize,
    live_manifests_skipped: usize,
    elapsed: Duration,
    lost_refs: Vec<String>,
    failure: Option<ConnectorError>,
    phase: &'static str,
    first_failure_at: Option<FailureLocation>,
    #[cfg(test)]
    read_deadline: Option<Instant>,
    #[cfg(test)]
    delete_deadline: Option<Instant>,
}

#[derive(Clone, Copy, Debug)]
struct FailureLocation {
    phase: &'static str,
    category: Option<Category>,
    batch: Option<usize>,
}
impl ReclamationReport {
    fn fail_at(
        &mut self,
        phase: &'static str,
        category: Option<Category>,
        batch: Option<usize>,
        error: ConnectorError,
    ) {
        if self.failure.is_none() {
            self.first_failure_at = Some(FailureLocation {
                phase,
                category,
                batch,
            });
            self.failure = Some(error);
        }
    }

    fn pending(&self) -> usize {
        self.candidates.total() - self.deleted.total() - self.failed.total()
    }

    pub(crate) fn diagnostic_failure(&self) -> Option<ConnectorError> {
        self.failure.as_ref().map(|failure| failure.clone().map_message(|message| format!(
            "{message}; stage={}, category={:?}, batch={:?}; reclamation candidates={}, deleted={}, failed={}, pending={}, unprocessed={}, list_reads={}, manifest_reads={}; lost_refs=[{}]",
            self.first_failure_at.map_or("reclamation", |at| at.phase),
            self.first_failure_at.and_then(|at| at.category),
            self.first_failure_at.and_then(|at| at.batch),
            self.candidates.total(), self.deleted.total(), self.failed.total(), self.pending(), self.unprocessed,
            self.list_reads, self.manifest_reads, self.lost_refs.join("; ")
        )))
    }
}

pub(crate) async fn reclaim(
    owner: &IcebergMetadataContext,
    target: CatalogTableName,
    retention: &RetentionPlan,
    marker: &str,
    proof: &CommitProof,
    original: &ConnectorRequestContext,
) -> ReclamationReport {
    let started = Instant::now();
    let mut report = ReclamationReport::default();
    if let Err(error) = reclaim_round(
        owner,
        target,
        retention,
        marker,
        proof,
        original,
        &mut report,
    )
    .await
    {
        report.fail_at(report.phase, None, None, error);
    }
    report.elapsed = started.elapsed();
    tracing::info!(
        list_reads = report.list_reads, manifest_reads = report.manifest_reads,
        live_manifests_skipped = report.live_manifests_skipped,
        candidates = ?report.candidates, deleted = ?report.deleted, failed = ?report.failed,
        pending = report.pending(), unprocessed = report.unprocessed,
        delete_calls = report.delete_calls, elapsed_ms = report.elapsed.as_millis(),
        lost_refs = ?report.lost_refs, failure = ?report.failure, first_failure_at = ?report.first_failure_at,
        "Iceberg expiration reclamation exited"
    );
    report
}

async fn reclaim_round(
    owner: &IcebergMetadataContext,
    target: CatalogTableName,
    retention: &RetentionPlan,
    marker: &str,
    proof: &CommitProof,
    original: &ConnectorRequestContext,
    report: &mut ReclamationReport,
) -> Result<(), ConnectorError> {
    report.phase = "current metadata";
    if proof.effect != novarocks_connector_api::connector::ExternalMutationEffect::Applied {
        return Err(corrupt("Reclamation requires exact Applied publication"));
    }
    let context = original.clone().after_external_effect();
    context.check_active()?;
    let binding = owner
        .resources()
        .planning_binding()
        .for_request(context.clone());
    let catalog = owner.novarocks_catalog();
    #[cfg(test)]
    {
        report.read_deadline = Some(context.deadline());
    }
    let base = catalog
        .load_complete_metadata_for_read(target, binding.clone())
        .await?;
    let uuid = proof
        .table_uuid
        .as_deref()
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
        .ok_or_else(|| corrupt("Applied expiration proof has no exact table UUID"))?;
    if base.metadata.uuid() != uuid {
        return Err(corrupt("Reclamation table UUID changed"));
    }
    require_gc(&base.metadata).map_err(iceberg_error)?;
    let io = crate::fs_io::build_file_io_for_location(base.metadata.location(), binding.clone());
    let mut live = FileRoots::from_metadata(&base.metadata);
    if base.glue.is_none() {
        report.phase = "predecessor audit";
        let (lost, diagnostics) =
            audit_predecessor(&base, marker, proof, &retention.removed_refs, &io).await?;
        report.lost_refs = diagnostics;
        live.snapshots.extend(lost.snapshots);
        live.statistics.extend(lost.statistics);
    }
    // Glue requires the version of the exact table used to compute retention.
    // Applied proves the conditional replacement. Its predecessor can already
    // have left the metadata log, but every current root still protects files.
    report.phase = "reachability";
    let jobs = ReadJobs::new(
        owner.resources().catalog_runtime(),
        owner.scan_manifest_jobs(),
        &context,
        &io,
    );
    let mut progress = ReadProgress::default();
    let result = jobs
        .expired_files(
            live,
            retention
                .removed_snapshots
                .iter()
                .map(|s| {
                    (
                        s.snapshot_id(),
                        s.manifest_list().to_owned(),
                        retention.format_version,
                    )
                })
                .collect::<Vec<_>>(),
            retention.removed_statistics.clone(),
            &mut progress,
        )
        .await;
    report.list_reads = progress.list_reads;
    report.manifest_reads = progress.manifest_reads;
    report.live_manifests_skipped = progress.live_manifests_skipped;
    report.unprocessed = progress.unprocessed;
    if let Some((stage, error)) = progress.first_failure {
        report.fail_at(stage, None, None, error);
    }
    let files = result?;
    let admission = catalog.listing_admission();
    let deletion = ObjectDeletion {
        context: &context,
        binding: &binding,
        admission: &admission,
    };
    report.phase = "deletion";
    delete_files(&deletion, files, report).await?;
    if !report.lost_refs.is_empty() {
        report.fail_at(
            "lost refs",
            None,
            None,
            corrupt(format!(
                "Expiration Applied with unexpectedly lost refs (files protected): {}",
                report.lost_refs.join("; ")
            )),
        );
    }
    Ok(())
}

async fn delete_files(
    deletion: &ObjectDeletion<'_>,
    files: ExpiredFiles,
    report: &mut ReclamationReport,
) -> Result<(), ConnectorError> {
    let categories = [
        (Category::Content, files.content),
        (Category::Manifest, files.manifests),
        (Category::ManifestList, files.manifest_lists),
        (Category::Statistics, files.statistics),
    ];
    for (category, paths) in &categories {
        report.candidates.add(*category, paths.len());
    }
    let context = deletion.context;
    context.check_active()?;
    let mut publication = None;
    for (category, paths) in categories {
        if paths.is_empty() {
            continue;
        }
        let grouped = deletion.binding.group_by_access(paths);
        for (_, error) in grouped.unresolved {
            report.failed.add(category, 1);
            report.fail_at("grouping", Some(category), None, error);
        }
        for group in grouped.groups {
            context.check_active()?;
            let access = match crate::fs_io::resolve_request_access_for_locations(
                &group,
                deletion.binding,
                context,
            )
            .await
            {
                Ok(access) => access,
                Err(error) => {
                    context.check_active()?;
                    report.failed.add(category, group.len());
                    report.fail_at("binding", Some(category), None, error);
                    continue;
                }
            };
            let batch_size = delete_batch_size(&access);
            let operator = access.operator();
            let paths = access.handle().operator_relative_paths();
            for (batch, originals) in paths.chunks(batch_size).zip(group.chunks(batch_size)) {
                context.check_active()?;
                let operation = match &publication {
                    Some(operation) => operation,
                    None => publication.insert(context.open_publication()?),
                };
                let ordinal = report.delete_calls + 1;
                #[cfg(test)]
                {
                    report.delete_deadline = Some(context.deadline());
                }
                deletion
                    .send(
                        operation,
                        &originals[0],
                        || context.check_active(),
                        async { delete_batch(&operator, batch).await.map_err(object_error) },
                        |result| {
                            report.delete_calls = ordinal;
                            match result {
                                Ok(()) => {
                                    report.deleted.add(category, batch.len());
                                    operation.observe(
                                        Some(LakePublicationDisposition::KnownCommitted),
                                        true,
                                        false,
                                    );
                                }
                                Err(error) => {
                                    report.failed.add(category, batch.len());
                                    report.fail_at(
                                        "deletion",
                                        Some(category),
                                        Some(ordinal),
                                        error,
                                    );
                                    operation.observe(
                                        Some(LakePublicationDisposition::CommitUnknown),
                                        false,
                                        false,
                                    );
                                }
                            }
                            Ok(())
                        },
                    )
                    .await
                    .inspect_err(|error| {
                        report.fail_at("deletion", Some(category), Some(ordinal), error.clone());
                    })?;
            }
        }
    }
    Ok(())
}

async fn delete_batch(
    operator: &crate::opendal::Operator,
    paths: &[&str],
) -> crate::opendal::Result<()> {
    if let [path] = paths {
        return operator.delete(path).await;
    }
    let mut deleter = operator.deleter().await?;
    for path in paths {
        deleter.delete(*path).await?;
    }
    deleter.close().await
}

/// Locate the introduction of the marker by following actual metadata
/// predecessors. Carry the lost roots into the one shared reachability pass.
async fn audit_predecessor(
    base: &CatalogCommitBase,
    expected_marker: &str,
    proof: &CommitProof,
    requested_removals: &BTreeSet<String>,
    io: &FileIO,
) -> Result<(FileRoots, Vec<String>), ConnectorError> {
    let uuid = base.metadata.uuid();
    let mut current = AuditCursor::from_metadata(&base.metadata);
    let mut location = base.metadata_location.clone();
    let mut seen = BTreeSet::new();
    loop {
        if !seen.insert(location.clone()) {
            return Err(predecessor("metadata chain contains a cycle"));
        }
        let previous = current
            .previous
            .clone()
            .or_else(|| {
                if proof.metadata_location.as_deref() == Some(location.as_str())
                    && let MetadataPredecessorObservation::Candidate {
                        location,
                        timestamp_ms,
                    } = &proof.metadata_predecessor
                {
                    return Some(crate::iceberg::spec::MetadataLog {
                        metadata_file: location.clone(),
                        timestamp_ms: *timestamp_ms,
                    });
                }
                None
            })
            .ok_or_else(|| {
                predecessor(
                    "actual commit or predecessor is absent from the available metadata chain",
                )
            })?;
        let bytes = io
            .new_input(&previous.metadata_file)
            .map_err(predecessor_read_error)?
            .read()
            .await
            .map_err(predecessor_read_error)?;
        let before: AuditDocument = {
            let document = crate::metadata_json::metadata_bytes(&bytes)
                .map_err(|e| predecessor(e.to_string()))?;
            serde_json::from_slice(&document).map_err(|e| predecessor(e.to_string()))?
        };
        let before = before.checked()?;
        drop(bytes);
        if before.cursor.uuid != uuid
            || before.cursor.updated_ms != previous.timestamp_ms
            || before.cursor.updated_ms > current.updated_ms
        {
            return Err(predecessor(
                "metadata predecessor identity or timestamp contradicts its link",
            ));
        }
        if current.marker.as_deref() == Some(expected_marker)
            && before.cursor.marker.as_deref() != Some(expected_marker)
        {
            let mut protection = FileRoots::default();
            let mut lost = Vec::new();
            for (name, reference) in &before.cursor.refs {
                if !current.refs.contains_key(name) && !requested_removals.contains(name) {
                    let list = before
                        .snapshots
                        .get(&reference.snapshot_id)
                        .ok_or_else(|| predecessor("lost ref points to an unavailable snapshot"))?;
                    protection
                        .snapshots
                        .insert(reference.snapshot_id, (list.clone(), before.cursor.version));
                    if let Some(paths) = before.statistics.get(&reference.snapshot_id) {
                        protection.statistics.extend(paths.iter().cloned());
                    }
                    lost.push(format!(
                        "{name}: snapshot={}, manifest-list={list}",
                        reference.snapshot_id
                    ));
                }
            }
            return Ok((protection, lost));
        }
        // Each predecessor is reduced to the exact next cursor. Unrelated
        // properties, snapshot bodies, schemas, specs and history are dropped.
        current = before.cursor;
        location = previous.metadata_file;
    }
}

#[derive(Clone)]
struct AuditCursor {
    uuid: uuid::Uuid,
    updated_ms: i64,
    version: FormatVersion,
    marker: Option<String>,
    refs: HashMap<String, crate::iceberg::spec::SnapshotReference>,
    previous: Option<crate::iceberg::spec::MetadataLog>,
}
impl AuditCursor {
    fn from_metadata(metadata: &TableMetadata) -> Self {
        Self {
            uuid: metadata.uuid(),
            updated_ms: metadata.last_updated_ms(),
            version: metadata.format_version(),
            marker: metadata.properties().get(MARKER).cloned(),
            refs: metadata.refs().clone(),
            previous: metadata.metadata_log().last().cloned(),
        }
    }
}
#[derive(serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
struct AuditDocument {
    #[serde(rename = "table-uuid")]
    uuid: uuid::Uuid,
    last_updated_ms: i64,
    format_version: FormatVersion,
    #[serde(default, deserialize_with = "read_marker")]
    properties: Option<String>,
    #[serde(default, deserialize_with = "read_refs")]
    refs: Option<HashMap<String, crate::iceberg::spec::SnapshotReference>>,
    #[serde(default)]
    current_snapshot_id: Option<i64>,
    #[serde(default)]
    snapshots: Vec<AuditSnapshot>,
    #[serde(default)]
    statistics: Vec<AuditStatistics>,
    #[serde(default)]
    partition_statistics: Vec<AuditStatistics>,
    #[serde(default, deserialize_with = "read_last_log")]
    metadata_log: Option<crate::iceberg::spec::MetadataLog>,
}
#[derive(serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
struct AuditSnapshot {
    snapshot_id: i64,
    manifest_list: String,
}
#[derive(serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
struct AuditStatistics {
    snapshot_id: i64,
    statistics_path: String,
}
struct CheckedAuditDocument {
    cursor: AuditCursor,
    snapshots: BTreeMap<i64, String>,
    statistics: BTreeMap<i64, BTreeSet<String>>,
}
impl AuditDocument {
    fn checked(self) -> Result<CheckedAuditDocument, ConnectorError> {
        let mut snapshots = BTreeMap::new();
        for snapshot in self.snapshots {
            if snapshot.manifest_list.is_empty()
                || snapshots
                    .insert(snapshot.snapshot_id, snapshot.manifest_list)
                    .is_some()
            {
                return Err(predecessor(
                    "historical snapshot roots are empty or duplicate",
                ));
            }
        }
        let refs = self.refs.unwrap_or_else(|| {
            // Iceberg v1/v2 omit refs to express implicit main. This is the
            // standard metadata rule used by the vendor decoder as well.
            self.current_snapshot_id
                .filter(|id| *id != -1)
                .map(|id| {
                    HashMap::from([(
                        "main".into(),
                        crate::iceberg::spec::SnapshotReference::new(
                            id,
                            crate::iceberg::spec::SnapshotRetention::branch(None, None, None),
                        ),
                    )])
                })
                .unwrap_or_default()
        });
        if refs
            .values()
            .any(|reference| !snapshots.contains_key(&reference.snapshot_id))
        {
            return Err(predecessor(
                "historical ref points to an unavailable snapshot root",
            ));
        }
        if self.metadata_log.as_ref().is_some_and(|entry| {
            entry.metadata_file.is_empty() || entry.timestamp_ms > self.last_updated_ms
        }) {
            return Err(predecessor("historical predecessor link is invalid"));
        }
        let mut statistics: BTreeMap<i64, BTreeSet<String>> = BTreeMap::new();
        for file in self.statistics.into_iter().chain(self.partition_statistics) {
            if file.statistics_path.is_empty() {
                return Err(predecessor("historical statistics path is empty"));
            }
            statistics
                .entry(file.snapshot_id)
                .or_default()
                .insert(file.statistics_path);
        }
        Ok(CheckedAuditDocument {
            statistics,
            cursor: AuditCursor {
                uuid: self.uuid,
                updated_ms: self.last_updated_ms,
                version: self.format_version,
                marker: self.properties,
                refs,
                previous: self.metadata_log,
            },
            snapshots,
        })
    }
}
fn read_marker<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error> {
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Option<String>;
        fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a metadata property map")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> std::result::Result<Self::Value, M::Error> {
            let mut marker = None;
            while let Some(key) = map.next_key::<String>()? {
                if key == MARKER {
                    if marker.is_some() {
                        return Err(serde::de::Error::custom("duplicate maintenance marker"));
                    }
                    marker = Some(map.next_value::<String>()?);
                } else {
                    map.next_value::<serde::de::IgnoredAny>()?;
                }
            }
            Ok(marker)
        }
    }
    deserializer.deserialize_any(Visitor)
}
fn read_refs<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<HashMap<String, crate::iceberg::spec::SnapshotReference>>, D::Error>
{
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Option<HashMap<String, crate::iceberg::spec::SnapshotReference>>;
        fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a snapshot reference map")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> std::result::Result<Self::Value, M::Error> {
            let mut refs = HashMap::new();
            while let Some((key, value)) =
                map.next_entry::<String, crate::iceberg::spec::SnapshotReference>()?
            {
                if key.is_empty() || refs.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom("empty or duplicate snapshot ref"));
                }
            }
            Ok(Some(refs))
        }
    }
    deserializer.deserialize_any(Visitor)
}
fn read_last_log<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<crate::iceberg::spec::MetadataLog>, D::Error> {
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Option<crate::iceberg::spec::MetadataLog>;
        fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a metadata history sequence")
        }
        fn visit_seq<S: serde::de::SeqAccess<'de>>(
            self,
            mut seq: S,
        ) -> std::result::Result<Self::Value, S::Error> {
            let mut last: Option<crate::iceberg::spec::MetadataLog> = None;
            while let Some(entry) = seq.next_element::<crate::iceberg::spec::MetadataLog>()? {
                if entry.metadata_file.is_empty()
                    || last
                        .as_ref()
                        .is_some_and(|last| last.timestamp_ms > entry.timestamp_ms)
                {
                    return Err(serde::de::Error::custom(
                        "metadata history is empty or nonchronological",
                    ));
                }
                last = Some(entry);
            }
            Ok(last)
        }
    }
    deserializer.deserialize_any(Visitor)
}

fn predecessor(message: impl std::fmt::Display) -> ConnectorError {
    corrupt(format!(
        "predecessor_unavailable: {message}; expiration Applied, no files deleted"
    ))
}
fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message.into())
}
fn iceberg_error(error: crate::iceberg::Error) -> ConnectorError {
    use novarocks_connector_api::connector::ConnectorMutationFailureKind as Failure;
    let failure = crate::commit::attempt::before_send_failure(&error);
    let kind = match failure.kind() {
        Failure::Interrupted => ConnectorErrorKind::Interrupted,
        Failure::Cancelled => ConnectorErrorKind::Cancelled,
        Failure::DeadlineExceeded => ConnectorErrorKind::DeadlineExceeded,
        Failure::PermissionDenied | Failure::Unauthenticated => {
            ConnectorErrorKind::PermissionDenied
        }
        Failure::NotFound => ConnectorErrorKind::NotFound,
        Failure::Unsupported => ConnectorErrorKind::Unsupported,
        Failure::ResourceExhausted => ConnectorErrorKind::ResourceExhausted,
        Failure::CorruptData => ConnectorErrorKind::CorruptData,
        Failure::InvalidRequest
        | Failure::Conflict
        | Failure::AlreadyExists
        | Failure::NamespaceNotEmpty => ConnectorErrorKind::InvalidRequest,
        Failure::Internal => ConnectorErrorKind::Internal,
        Failure::Unavailable => ConnectorErrorKind::Unavailable,
    };
    ConnectorError::from_domain(kind, failure).map_message(|_| error.to_string())
}
fn predecessor_read_error(error: crate::iceberg::Error) -> ConnectorError {
    let error = iceberg_error(error);
    let kind = match error.kind() {
        ConnectorErrorKind::Cancelled
        | ConnectorErrorKind::DeadlineExceeded
        | ConnectorErrorKind::PermissionDenied => error.kind(),
        _ => ConnectorErrorKind::CorruptData,
    };
    ConnectorError::new(
        kind,
        format!("predecessor_unavailable: {error}; expiration Applied, no files deleted"),
    )
}
fn object_error(error: crate::opendal::Error) -> ConnectorError {
    if let Some(original) = original_storage_failure(&error) {
        return original;
    }
    let kind = match error.kind() {
        crate::opendal::ErrorKind::NotFound => ConnectorErrorKind::NotFound,
        crate::opendal::ErrorKind::PermissionDenied => ConnectorErrorKind::PermissionDenied,
        crate::opendal::ErrorKind::Unsupported => ConnectorErrorKind::Unsupported,
        _ => ConnectorErrorKind::Unavailable,
    };
    ConnectorError::new(kind, error.to_string())
}
