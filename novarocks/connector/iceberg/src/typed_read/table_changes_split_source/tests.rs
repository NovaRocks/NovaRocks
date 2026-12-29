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

use super::*;
use crate::iceberg::spec::{DataFileBuilder, DataFileFormat, Summary};
use novarocks_connector_api::connector::ConnectorPayloadByteBudget;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Clone, Default)]
struct Accounting(Arc<AtomicUsize>);

struct Allocation(Arc<AtomicUsize>, usize);
impl Drop for Allocation {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::AcqRel);
    }
}
impl ConnectorPayloadByteBudget for Accounting {
    fn reserve_bytes(&self, bytes: usize) -> Result<Retention, ConnectorError> {
        self.0.fetch_add(bytes, Ordering::AcqRel);
        Ok(Retention::new(Allocation(Arc::clone(&self.0), bytes)))
    }
}

fn descriptor() -> ManifestFile {
    ManifestFile {
        manifest_path: "s3://event/manifest.avro".into(),
        manifest_length: 100,
        partition_spec_id: 0,
        content: ManifestContentType::Data,
        sequence_number: 6,
        min_sequence_number: 4,
        added_snapshot_id: 11,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(1),
        added_rows_count: Some(5),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(5),
        partitions: None,
        key_metadata: None,
        first_row_id: None,
    }
}

fn snapshot(id: i64) -> SnapshotRef {
    Arc::new(
        crate::iceberg::spec::Snapshot::builder()
            .with_snapshot_id(id)
            .with_sequence_number(id)
            .with_timestamp_ms(id * 1000)
            .with_manifest_list(format!("s3://event/list-{id}.avro"))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: Default::default(),
            })
            .build(),
    )
}

fn entry(status: ManifestStatus, snapshot_id: Option<i64>) -> ManifestEntry {
    let mut entry = ManifestEntry::builder()
        .status(status)
        .data_file(
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path("s3://event/same-data.parquet".into())
                .file_format(DataFileFormat::Parquet)
                .record_count(5)
                .file_size_in_bytes(100)
                .build()
                .unwrap(),
        )
        .build();
    entry.snapshot_id = snapshot_id;
    entry
}

#[test]
fn entry_events_inherit_their_commit_and_keep_same_file_as_two_events() {
    let mut commits = [
        EventCommit {
            snapshot_id: 11,
            timestamp_millis: 1000,
            ordinal: 0,
        },
        EventCommit {
            snapshot_id: 9,
            timestamp_millis: 3000,
            ordinal: 2,
        },
    ];
    commits.sort_by_key(|commit| commit.snapshot_id);
    let descriptor = descriptor();
    let (kind, commit) = file_event(&entry(ManifestStatus::Added, None), &descriptor, &commits)
        .unwrap()
        .unwrap();
    assert_eq!(kind, TableChangesChangeType::AddedFile);
    assert_eq!(
        (commit.snapshot_id, commit.ordinal, commit.timestamp_millis),
        (11, 0, 1000)
    );
    let (kind, commit) = file_event(
        &entry(ManifestStatus::Deleted, Some(9)),
        &descriptor,
        &commits,
    )
    .unwrap()
    .unwrap();
    assert_eq!(kind, TableChangesChangeType::DeletedFile);
    assert_eq!(
        (commit.snapshot_id, commit.ordinal, commit.timestamp_millis),
        (9, 2, 3000)
    );
    assert!(
        file_event(
            &entry(ManifestStatus::Existing, None),
            &descriptor,
            &commits
        )
        .unwrap()
        .is_none()
    );
    assert!(
        file_event(
            &entry(ManifestStatus::Deleted, Some(12)),
            &descriptor,
            &commits
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn reused_manifest_upgrades_its_first_row_id_without_duplicate_ownership() {
    let owner = Arc::new(Accounting::default());
    let bytes = Retention::from_byte_budget(owner.clone());
    let v2 = descriptor();
    let mut v3 = v2.clone();
    v3.first_row_id = Some(42);
    let mut manifests = BTreeMap::new();
    record_manifest(&mut manifests, v2.clone(), &snapshot(11), &bytes).unwrap();
    let used = owner.0.load(Ordering::Acquire);
    assert!(used > 0);
    record_manifest(&mut manifests, v3, &snapshot(12), &bytes).unwrap();
    record_manifest(&mut manifests, v2, &snapshot(11), &bytes).unwrap();
    let original = manifests.values().next().unwrap();
    assert_eq!(
        (
            manifests.len(),
            original.source.snapshot_id(),
            original.descriptor.first_row_id
        ),
        (1, 12, Some(42))
    );
    assert_eq!(owner.0.load(Ordering::Acquire), used);
    drop(manifests);
    assert_eq!(owner.0.load(Ordering::Acquire), 0);
}

#[test]
fn range_cursor_materializes_only_the_requested_prefix() {
    let mut cursor = FileRangeCursor::new(&[], 10_000_000);
    assert_eq!(cursor.next(&[], 10_000_000, 10, false), Some((0, 10)));
    assert!(matches!(cursor, FileRangeCursor::Bytes(10)));
    assert_eq!(cursor.next(&[], 10_000_000, 10, false), Some((10, 10)));
    let offsets = [4, 10, 14, 31];
    let mut cursor = FileRangeCursor::new(&offsets, 40);
    assert_eq!(cursor.next(&offsets, 40, 12, true), Some((4, 10)));
    assert_eq!(cursor.next(&offsets, 40, 12, true), Some((14, 17)));
    assert_eq!(cursor.next(&offsets, 40, 12, true), Some((31, 9)));
    assert!(cursor.is_finished());
}

#[test]
fn inherited_delete_manifest_with_no_live_files_still_rejects_the_window() {
    let owner = Arc::new(Accounting::default());
    let bytes = Retention::from_byte_budget(owner);
    let refs = [EventCommit {
        snapshot_id: 11,
        timestamp_millis: 9000,
        ordinal: 0,
    }];
    let mut manifests = BTreeMap::new();
    include_manifest_list(
        &mut manifests,
        [descriptor()],
        &snapshot(11),
        &refs,
        &bytes,
        || Ok(()),
    )
    .unwrap();
    assert_eq!(manifests.len(), 1);
    let mut inherited = descriptor();
    inherited.manifest_path = "s3://event/inherited-deletes.avro".into();
    inherited.content = ManifestContentType::Deletes;
    inherited.added_snapshot_id = 5;
    inherited.added_files_count = Some(0);
    inherited.existing_files_count = Some(0);
    let rejected = include_manifest_list(
        &mut manifests,
        [inherited],
        &snapshot(12),
        &refs,
        &bytes,
        || Ok(()),
    )
    .expect_err("delete descriptors reject during preflight, before a cursor is installed");
    assert_eq!(rejected.kind(), ConnectorErrorKind::Unsupported);
}

#[test]
fn external_manifest_defaults_are_checked_before_event_split_encoding() {
    use crate::iceberg::spec::{Literal, NestedField, PartitionSpec, PrimitiveType, Schema, Type};
    let bytes = Retention::from_byte_budget(Arc::new(Accounting::default()));
    let ts = NestedField::optional(1, "ts", Type::Primitive(PrimitiveType::TimestamptzNs))
        .with_initial_default(Literal::long(-1));
    let schema = Schema::builder()
        .with_fields([Arc::new(ts)])
        .build()
        .unwrap();
    let Err(error) = freeze_interpretation(&bytes, &schema, &PartitionSpec::unpartition_spec())
    else {
        panic!("expected unsupported negative zoned default")
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
}

#[test]
fn delivered_split_keeps_manifest_interpretation_until_the_last_alias() {
    use crate::iceberg::spec::{FormatVersion, ManifestMetadata, PartitionSpec, Schema};
    let owner = Arc::new(Accounting::default());
    let bytes = Retention::from_byte_budget(owner.clone());
    let mut manifests = BTreeMap::new();
    record_manifest(&mut manifests, descriptor(), &snapshot(11), &bytes).unwrap();
    let schema = Arc::new(Schema::builder().build().unwrap());
    let spec = PartitionSpec::unpartition_spec();
    let (schema_json, spec_json, interpretation_retention) =
        freeze_interpretation(&bytes, &schema, &spec).unwrap();
    let raw = Manifest::new(
        ManifestMetadata::builder()
            .schema(schema)
            .schema_id(0)
            .partition_spec(spec)
            .format_version(FormatVersion::V2)
            .content(ManifestContentType::Data)
            .build(),
        vec![entry(ManifestStatus::Added, None)],
    );
    let manifest = ManifestCursor {
        raw,
        source: manifests.into_values().next().unwrap(),
        next_entry: 0,
        schema_json,
        spec_json,
        interpretation_retention,
        _raw_retention: bytes.reserve_owned_bytes(1024).unwrap(),
    };
    let data = manifest.raw.entries()[0].data_file();
    let commit = EventCommit {
        snapshot_id: 11,
        timestamp_millis: 5000,
        ordinal: 0,
    };
    let mut file = EventFile::new(
        data,
        &manifest,
        TableChangesChangeType::AddedFile,
        commit,
        &bytes,
    )
    .unwrap();
    let identity =
        TableChangesReadIdentity::try_new(uuid::Uuid::from_u128(1), [0; 32], 7, 11).unwrap();
    let first = file
        .next_split(
            identity,
            data,
            &manifest,
            IcebergSplitWeightParameters::try_new(10, 0.1).unwrap(),
            false,
            &bytes,
        )
        .unwrap();
    assert_eq!((first.start(), first.length()), (0, 10));
    assert!(!file.ranges.is_finished());
    let held = first.clone();
    drop((file, manifest, first));
    assert!(owner.0.load(Ordering::Acquire) > 0);
    drop(held);
    assert_eq!(owner.0.load(Ordering::Acquire), 0);
}
