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

//! One governed file-event cursor for an exact Iceberg snapshot window.

use std::collections::BTreeMap;
use std::mem::size_of;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::future::BoxFuture;
use novarocks_connector_api::connector::read_stack::adapter::TypedConnectorSplitSource;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadSplitPreparation, ConnectorSplitBatch, DynamicFilterSnapshot, SplitSourceProfile,
};
use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorPayloadRetentionGuard, ConnectorRequestContext,
};
use novarocks_connector_types::ConnectorReadChangeWindow;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

use crate::catalog_control::statistics::scoped_cpu::scoped_snapshot::raw_read_failure;
use crate::delete_semantics::TypedPartition;
use crate::iceberg::io::FileIO;
use crate::iceberg::spec::{
    DataContentType, DataFile, Manifest, ManifestContentType, ManifestEntry, ManifestFile,
    ManifestStatus, Operation, SnapshotRef,
};
use crate::iceberg::table::Table;
use crate::manifest::binding::EntrySequences;
use crate::manifest::source::ManifestSource;
use crate::typed_boundary::IcebergTypedBoundary;

use super::change_window::{
    TableChangesChangeType, TableChangesFunctionHandle, TableChangesReadIdentity,
    TableChangesSplit, TableChangesSplitParams,
};
use super::column_handle::{IcebergColumnHandle, corrupt, invalid, unsupported};
use super::runtime::IcebergReadSplit;
use super::split::{
    IcebergFileFormat, IcebergSplitDeletes, IcebergSplitWeightParameters, iceberg_split_weight,
};
use super::split_enumerator::{
    FileRangeCursor, IcebergSplitEnumeratorOptions, READ_SPLIT_TARGET_SIZE_PROPERTY,
    resolve_target_split_size,
};
use super::table_changes_relation::{table_changes_snapshots, validate_table_changes_observation};

type Retention = ConnectorPayloadRetentionGuard;
type ReadBytes = (Bytes, Retention);
type ManifestRead = BoxFuture<'static, Result<ReadBytes, ConnectorError>>;

#[derive(Debug, Clone, Copy)]
struct EventCommit {
    snapshot_id: i64,
    timestamp_millis: i64,
    ordinal: i64,
}

struct CommittedManifest {
    descriptor: ManifestFile,
    source: SnapshotRef,
    _retention: Retention,
}

impl CommittedManifest {
    fn binding(&self) -> ManifestSource<'_> {
        ManifestSource::committed(
            self.source.snapshot_id(),
            self.source.manifest_list(),
            &self.descriptor,
        )
    }
}

struct ManifestCursor {
    raw: Manifest,
    source: CommittedManifest,
    next_entry: usize,
    schema_json: Arc<str>,
    spec_json: Arc<str>,
    interpretation_retention: Retention,
    _raw_retention: Retention,
}

struct EventFile {
    change_type: TableChangesChangeType,
    commit: EventCommit,
    file_size: i64,
    record_count: i64,
    partition_data_json: String,
    ranges: FileRangeCursor,
    _retention: Retention,
}

pub(crate) struct TableChangesSplitSource {
    handle: TableChangesReadIdentity,
    table: Table,
    context: ConnectorRequestContext,
    runtime: tokio::runtime::Handle,
    bytes: Retention,
    options: IcebergSplitEnumeratorOptions,
    weight: IcebergSplitWeightParameters,
    commits: Vec<EventCommit>,
    _commit_retention: Retention,
    manifests: std::collections::btree_map::IntoValues<String, CommittedManifest>,
    reading: Option<(CommittedManifest, ManifestRead)>,
    loaded: Option<ManifestCursor>,
    file: Option<EventFile>,
    profile: SplitSourceProfile,
    closed: bool,
    exhausted: bool,
}

impl TableChangesSplitSource {
    pub(crate) async fn open(
        table: Table,
        handle: &TableChangesFunctionHandle,
        context: ConnectorRequestContext,
        options: IcebergSplitEnumeratorOptions,
        preparation: ConnectorReadSplitPreparation,
        boundary: &IcebergTypedBoundary,
    ) -> Result<Self, ConnectorError> {
        context.check_active()?;
        let metadata = table.metadata();
        let identity = handle.read_identity();
        validate_table_changes_observation(metadata, identity)?;
        let bytes = preparation
            .original()
            .payload_byte_author()
            .ok_or_else(|| {
                invalid("Iceberg table_changes requires its original metadata byte author")
            })?
            .clone();
        let window =
            ConnectorReadChangeWindow::new(handle.start_snapshot_id(), handle.end_snapshot_id());
        let snapshots = || table_changes_snapshots(metadata, window);
        let mut participating = 0usize;
        for snapshot in snapshots()? {
            context.check_active()?;
            if snapshot?.summary().operation != Operation::Replace {
                participating = participating.checked_add(1).ok_or_else(backing_overflow)?;
            }
        }
        let commit_retention = reserve_array::<EventCommit>(&bytes, participating)?;
        let mut commits = Vec::with_capacity(participating);
        for snapshot in snapshots()? {
            let snapshot = snapshot?;
            if snapshot.summary().operation == Operation::Replace {
                continue;
            }
            let ordinal = i32::try_from(participating - commits.len() - 1)
                .map_err(|_| unsupported("Iceberg table_changes ordinal exceeds SQL INTEGER"))?;
            commits.push(EventCommit {
                snapshot_id: snapshot.snapshot_id(),
                timestamp_millis: snapshot.timestamp_ms(),
                ordinal: i64::from(ordinal),
            });
        }
        commits.sort_unstable_by_key(|commit| commit.snapshot_id);
        let mut manifests = BTreeMap::new();
        for snapshot in snapshots()? {
            let snapshot = snapshot?;
            if snapshot.summary().operation == Operation::Replace {
                continue;
            }
            context.check_active()?;
            let (content, raw_retention) = read_immutable(
                table.file_io(),
                snapshot.manifest_list(),
                None,
                bytes.clone(),
            )
            .await?;
            let list = crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal::decode_event_manifest_list(
                boundary.binding().catalog_binding(),
                boundary.incarnation(),
                preparation.cpu(),
                content.clone(),
                metadata.format_version(),
            ).await?;
            // The SDK decodes a whole manifest list, including its temporary
            // Avro representation. The content debit precedes the read; charge
            // the observed SDK backing before transferring any entries.
            let _decoded_retention =
                bytes.reserve_owned_bytes(descriptor_bytes(list.entries().iter())?)?;
            drop((content, raw_retention));
            include_manifest_list(
                &mut manifests,
                list.consume_entries(),
                snapshot,
                &commits,
                &bytes,
                || context.check_active(),
            )?;
        }
        let target = resolve_target_split_size(
            metadata
                .properties()
                .get(READ_SPLIT_TARGET_SIZE_PROPERTY)
                .map(String::as_str),
            &options,
        )?;
        let weight =
            IcebergSplitWeightParameters::try_new(target, options.minimum_assigned_split_weight)?;
        Ok(Self {
            handle: identity,
            table,
            context,
            runtime: tokio::runtime::Handle::current(),
            bytes,
            options,
            weight,
            commits,
            _commit_retention: commit_retention,
            manifests: manifests.into_values(),
            reading: None,
            loaded: None,
            file: None,
            profile: SplitSourceProfile::default(),
            closed: false,
            exhausted: false,
        })
    }

    fn load_manifest(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        if self.reading.is_none() {
            let Some(manifest) = self.manifests.next() else {
                self.exhausted = true;
                return Poll::Ready(Ok(()));
            };
            let expected = u64::try_from(manifest.descriptor.manifest_length)
                .map_err(|_| corrupt("Iceberg event manifest has a negative length"))?;
            let io = self.table.file_io().clone();
            let path = manifest.descriptor.manifest_path.clone();
            let bytes = self.bytes.clone();
            self.reading = Some((
                manifest,
                Box::pin(async move { read_immutable(&io, &path, Some(expected), bytes).await }),
            ));
        }
        let decoded = {
            let _runtime = self.runtime.enter();
            std::task::ready!(self.reading.as_mut().unwrap().1.as_mut().poll(cx))
        };
        let (source, completed) = self.reading.take().unwrap();
        drop(completed);
        let (content, input_retention) = decoded?;
        self.context.check_active()?;
        let raw = crate::manifest::parse_manifest_checked(&content).map_err(raw_read_failure)?;
        // The SDK 0.11 decoder owns its Avro temporaries internally. Keep the
        // raw input's debit while sizing and admitting the retained result.
        let raw_size = crate::manifest::target_query::raw_manifest_bytes(&raw, &source.descriptor);
        let raw_retention = self
            .bytes
            .reserve_owned_bytes(usize::try_from(raw_size).map_err(|_| backing_overflow())?)?;
        drop((content, input_retention));
        source
            .binding()
            .check_header(raw.metadata())
            .map_err(raw_read_failure)?;
        let header = raw.metadata();
        let (schema_json, spec_json, interpretation_retention) =
            freeze_interpretation(&self.bytes, header.schema(), header.partition_spec())?;
        self.loaded = Some(ManifestCursor {
            raw,
            source,
            next_entry: 0,
            schema_json,
            spec_json,
            interpretation_retention,
            _raw_retention: raw_retention,
        });
        Poll::Ready(Ok(()))
    }

    fn poll_events(
        &mut self,
        cx: &mut Context<'_>,
        max_size: usize,
    ) -> Poll<Result<ConnectorSplitBatch<IcebergReadSplit>, ConnectorError>> {
        if max_size == 0 {
            return Poll::Ready(Err(invalid("connector split batch size must be positive")));
        }
        if self.closed {
            return Poll::Ready(Ok(ConnectorSplitBatch::finished()));
        }
        let mut splits = Vec::new();
        let mut visited_manifest = self.loaded.is_some();
        while splits.len() < max_size && !self.exhausted {
            self.context.check_active()?;
            if self.loaded.is_none() {
                if visited_manifest {
                    break;
                }
                std::task::ready!(self.load_manifest(cx))?;
                visited_manifest = true;
                continue;
            }
            let manifest = self.loaded.as_mut().unwrap();
            let Some(entry) = manifest.raw.entries().get(manifest.next_entry) else {
                self.loaded = None;
                continue;
            };
            if self.file.is_none() {
                let Some((change_type, commit)) =
                    file_event(entry, &manifest.source.descriptor, &self.commits)?
                else {
                    manifest.next_entry += 1;
                    continue;
                };
                self.profile.files_considered = self.profile.files_considered.saturating_add(1);
                self.file = Some(EventFile::new(
                    entry.data_file(),
                    manifest,
                    change_type,
                    commit,
                    &self.bytes,
                )?);
                self.profile.files_expanded = self.profile.files_expanded.saturating_add(1);
            }
            let file = self.file.as_mut().unwrap();
            let split = file.next_split(
                self.handle,
                entry.data_file(),
                manifest,
                self.weight,
                self.options.merge_adjacent_split_offsets,
                &self.bytes,
            )?;
            self.profile.splits_emitted = self.profile.splits_emitted.saturating_add(1);
            splits.push(IcebergReadSplit::TableChanges(split));
            if file.ranges.is_finished() {
                self.file = None;
                manifest.next_entry += 1;
            }
        }
        Poll::Ready(Ok(ConnectorSplitBatch::new(splits, self.exhausted)))
    }
}

impl TypedConnectorSplitSource<IcebergTypedBoundary> for TableChangesSplitSource {
    fn profile_snapshot(&self) -> SplitSourceProfile {
        self.profile
    }

    fn next_batch(
        &mut self,
        _max_size: usize,
        _dynamic_filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
    ) -> Result<ConnectorSplitBatch<IcebergReadSplit>, ConnectorError> {
        Err(invalid(
            "Iceberg table_changes needs a governed polling split coordinator",
        ))
    }

    fn poll_next_batch(
        &mut self,
        cx: &mut Context<'_>,
        max_size: usize,
        _dynamic_filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
    ) -> Poll<Result<ConnectorSplitBatch<IcebergReadSplit>, ConnectorError>> {
        self.poll_events(cx, max_size)
    }

    fn is_finished(&self) -> bool {
        self.closed || self.exhausted
    }

    fn close(&mut self) -> Result<(), ConnectorError> {
        futures::executor::block_on(std::future::poll_fn(|cx| self.poll_close(cx)))
    }

    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.closed = true;
        if let Some((_, read)) = self.reading.as_mut() {
            let _runtime = self.runtime.enter();
            // Drive the same initiated I/O until its exact result and
            // body are released. Closing never decodes or delivers it.
            drop(std::task::ready!(read.as_mut().poll(cx)));
            self.reading = None;
        }
        self.file = None;
        self.loaded = None;
        Poll::Ready(Ok(()))
    }
}

impl EventFile {
    fn new(
        file: &DataFile,
        manifest: &ManifestCursor,
        change_type: TableChangesChangeType,
        commit: EventCommit,
        bytes: &Retention,
    ) -> Result<Self, ConnectorError> {
        let file_size = i64::try_from(file.file_size_in_bytes())
            .map_err(|_| corrupt("Iceberg event data file exceeds the byte-offset domain"))?;
        let record_count = i64::try_from(file.record_count())
            .map_err(|_| corrupt("Iceberg event data file exceeds the row-count domain"))?;
        if file.key_metadata().is_some() {
            return Err(unsupported(
                "Iceberg table_changes cannot read encrypted data files",
            ));
        }
        if file.file_format() != crate::iceberg::spec::DataFileFormat::Parquet {
            return Err(unsupported(
                "Iceberg table_changes supports only Parquet data files",
            ));
        }
        let header = manifest.raw.metadata();
        let partition_data_json =
            TypedPartition::bind(header.partition_spec(), header.schema(), file.partition())
                .map_err(|e| corrupt(e.to_string()))?
                .to_json_string();
        let retention = bytes.reserve_owned_bytes(partition_data_json.capacity())?;
        Ok(Self {
            change_type,
            commit,
            file_size,
            record_count,
            partition_data_json,
            ranges: FileRangeCursor::new(file.split_offsets().unwrap_or_default(), file_size),
            _retention: retention,
        })
    }

    fn next_split(
        &mut self,
        identity: TableChangesReadIdentity,
        file: &DataFile,
        manifest: &ManifestCursor,
        weight: IcebergSplitWeightParameters,
        merge_adjacent: bool,
        bytes: &Retention,
    ) -> Result<TableChangesSplit, ConnectorError> {
        let (start, length) = self
            .ranges
            .next(
                file.split_offsets().unwrap_or_default(),
                self.file_size,
                i64::try_from(weight.target_split_size).unwrap_or(i64::MAX),
                merge_adjacent,
            )
            .expect("file event only retained while it has another range");
        let variable = file
            .file_path()
            .len()
            .checked_add(self.partition_data_json.len())
            .ok_or_else(backing_overflow)?;
        // String handoff overlaps the new Arc backing inside the split
        // constructor. The outbound receipt survives until its last alias.
        let _copy = bytes.reserve_owned_bytes(variable)?;
        let retention = bytes
            .reserve_owned_bytes(
                variable
                    .checked_add(size_of::<TableChangesSplit>())
                    .ok_or_else(backing_overflow)?,
            )?
            .with_lifetime_retention(manifest.interpretation_retention.clone());
        let split = TableChangesSplit::try_new(TableChangesSplitParams {
            read_identity: identity,
            change_type: self.change_type,
            snapshot_id: self.commit.snapshot_id,
            snapshot_timestamp_millis: self.commit.timestamp_millis,
            change_ordinal: self.commit.ordinal,
            path: file.file_path().to_owned(),
            start,
            length,
            file_size: self.file_size,
            file_record_count: self.record_count,
            file_format: IcebergFileFormat::Parquet,
            partition_spec_id: manifest.source.descriptor.partition_spec_id,
            partition_data_json: self.partition_data_json.clone(),
            manifest_schema_json: manifest.schema_json.clone(),
            manifest_partition_spec_json: manifest.spec_json.clone(),
            decryption_data: None,
            split_weight: iceberg_split_weight(length, &IcebergSplitDeletes::default(), weight)?,
        })?;
        Ok(split.with_retention(retention))
    }
}

fn commit_for(commits: &[EventCommit], snapshot_id: i64) -> Option<EventCommit> {
    commits
        .binary_search_by_key(&snapshot_id, |commit| commit.snapshot_id)
        .ok()
        .map(|i| commits[i])
}

fn file_event(
    entry: &ManifestEntry,
    descriptor: &ManifestFile,
    commits: &[EventCommit],
) -> Result<Option<(TableChangesChangeType, EventCommit)>, ConnectorError> {
    let change_type = match entry.status {
        ManifestStatus::Existing => return Ok(None),
        ManifestStatus::Added => TableChangesChangeType::AddedFile,
        ManifestStatus::Deleted => TableChangesChangeType::DeletedFile,
    };
    let effective = EntrySequences::resolve(entry, descriptor, false);
    let snapshot_id = effective
        .snapshot_id
        .expect("committed entries have an effective snapshot ID");
    let Some(commit) = commit_for(commits, snapshot_id) else {
        return Ok(None);
    };
    if entry.data_file().content_type() != DataContentType::Data {
        return Err(corrupt(
            "Iceberg event data manifest contains a non-data file",
        ));
    }
    Ok(Some((change_type, commit)))
}

fn include_manifest_list(
    manifests: &mut BTreeMap<String, CommittedManifest>,
    descriptors: impl IntoIterator<Item = ManifestFile>,
    snapshot: &SnapshotRef,
    commits: &[EventCommit],
    bytes: &Retention,
    check_active: impl Fn() -> Result<(), ConnectorError>,
) -> Result<(), ConnectorError> {
    for descriptor in descriptors {
        check_active()?;
        if descriptor.content == ManifestContentType::Deletes {
            return Err(unsupported(
                "Iceberg table_changes does not support delete manifests in the requested window",
            ));
        }
        if commit_for(commits, descriptor.added_snapshot_id).is_some() {
            record_manifest(manifests, descriptor, snapshot, bytes)?;
        }
    }
    Ok(())
}

fn record_manifest(
    manifests: &mut BTreeMap<String, CommittedManifest>,
    descriptor: ManifestFile,
    snapshot: &SnapshotRef,
    bytes: &Retention,
) -> Result<(), ConnectorError> {
    let current = manifests.get_mut(&descriptor.manifest_path);
    if let Some(current) = current.as_deref() {
        let a = &current.descriptor;
        if a.manifest_length != descriptor.manifest_length
            || a.partition_spec_id != descriptor.partition_spec_id
            || a.content != descriptor.content
            || a.sequence_number != descriptor.sequence_number
            || a.added_snapshot_id != descriptor.added_snapshot_id
            || a.first_row_id
                .zip(descriptor.first_row_id)
                .is_some_and(|(a, b)| a != b)
        {
            return Err(corrupt(
                "Iceberg manifest path has conflicting committed descriptors",
            ));
        }
        // Reused v2 manifests acquire row lineage in a later v3 list.
        if a.first_row_id.is_some() || descriptor.first_row_id.is_none() {
            return Ok(());
        }
    }
    let descriptor_size = descriptor_bytes(std::iter::once(&descriptor))?;
    let retained = descriptor_size
        .checked_add(size_of::<CommittedManifest>() - size_of::<ManifestFile>())
        .and_then(|value| value.checked_add(descriptor.manifest_path.len() + size_of::<String>()))
        .ok_or_else(backing_overflow)?;
    let retention = bytes.reserve_owned_bytes(retained)?;
    let source = CommittedManifest {
        source: snapshot.clone(),
        descriptor,
        _retention: retention,
    };
    match current {
        Some(entry) => *entry = source,
        None => {
            manifests.insert(source.descriptor.manifest_path.clone(), source);
        }
    }
    Ok(())
}

async fn read_immutable(
    file_io: &FileIO,
    path: &str,
    expected_size: Option<u64>,
    bytes: Retention,
) -> Result<ReadBytes, ConnectorError> {
    let input = file_io.new_input(path).map_err(raw_read_failure)?;
    let observed = match expected_size {
        Some(size) => size,
        None => input.metadata().await.map_err(raw_read_failure)?.size,
    };
    let size = usize::try_from(observed).map_err(|_| backing_overflow())?;
    let receipt = bytes.reserve_owned_bytes(size)?;
    let payload = input.read().await.map_err(raw_read_failure)?;
    if payload.len() != size {
        return Err(corrupt(
            "Immutable Iceberg event manifest size changed during read",
        ));
    }
    Ok((payload, receipt))
}

fn descriptor_bytes<'a>(
    files: impl Iterator<Item = &'a ManifestFile>,
) -> Result<usize, ConnectorError> {
    let bytes = crate::manifest::target_query::descriptor_bytes(files).map_err(raw_read_failure)?;
    usize::try_from(bytes).map_err(|_| backing_overflow())
}

fn reserve_array<T>(bytes: &Retention, len: usize) -> Result<Retention, ConnectorError> {
    bytes.reserve_owned_bytes(
        len.checked_mul(size_of::<T>())
            .ok_or_else(backing_overflow)?,
    )
}

fn backing_overflow() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "Iceberg event split backing byte count overflow",
    )
}

fn freeze_interpretation(
    bytes: &Retention,
    schema: &crate::iceberg::spec::Schema,
    spec: &crate::iceberg::spec::PartitionSpec,
) -> Result<(Arc<str>, Arc<str>, Retention), ConnectorError> {
    // A manifest can carry a schema distinct from the retained table schemas.
    crate::schema_capability::check_defaults(schema)?;
    let schema = serde_json::to_string(schema).map_err(|e| corrupt(e.to_string()))?;
    let spec = serde_json::to_string(spec).map_err(|e| corrupt(e.to_string()))?;
    let size = schema
        .len()
        .checked_add(spec.len())
        .ok_or_else(backing_overflow)?;
    let retention = bytes.reserve_owned_bytes(size)?;
    Ok((Arc::from(schema), Arc::from(spec), retention))
}

#[cfg(test)]
#[path = "table_changes_split_source/tests.rs"]
mod tests;
