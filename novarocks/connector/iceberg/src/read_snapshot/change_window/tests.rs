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

//! Two V3 snapshots backed by real Avro lists and manifests. Observe the
//! objects opened by the window, including failed reads and duplicate reads.

use super::*;
use crate::iceberg::spec::{
    ManifestListWriter, ManifestWriterBuilder, Operation, Summary, UNASSIGNED_SEQUENCE_NUMBER,
};
use crate::read_snapshot::manifest_jobs::tests::{data, jobs, manifest_path, probed, request};
use crate::read_snapshot::tests::{file, table};
use bytes::Bytes;
use novarocks_resource_api::stop::StopSource;

const FROM_LIST: &str = "memory:///list.avro";
const TO_LIST: &str = "memory:///to-list.avro";

async fn original(paths: &[&str]) -> Table {
    table(
        paths
            .iter()
            .map(|path| vec![(data(path), UNASSIGNED_SEQUENCE_NUMBER)])
            .collect(),
        None,
        false,
    )
    .await
}

async fn descriptors(base: &Table) -> Vec<ManifestFile> {
    crate::manifest::load_manifest_list(
        base.metadata().snapshot_by_id(77).unwrap(),
        base.file_io(),
        base.metadata(),
    )
    .await
    .unwrap()
    .entries()
    .to_vec()
}

fn writer(base: &Table, index: usize) -> ManifestWriterBuilder {
    ManifestWriterBuilder::new(
        base.file_io().new_output(manifest_path(index)).unwrap(),
        Some(78),
        base.metadata().current_schema().clone(),
        base.metadata().default_partition_spec().as_ref().clone(),
    )
}

fn equality(path: &str) -> DataFile {
    file(path, DataContentType::EqualityDeletes, Struct::empty())
        .equality_ids(Some(vec![1]))
        .build()
        .unwrap()
}

async fn added(base: &Table, index: usize, file: DataFile) -> ManifestFile {
    let builder = writer(base, index);
    let mut manifest = if file.content_type() == DataContentType::Data {
        builder.build_v3_data()
    } else {
        builder.build_v3_deletes()
    };
    manifest.add_file(file, UNASSIGNED_SEQUENCE_NUMBER).unwrap();
    manifest.write_manifest_file().await.unwrap()
}

async fn successor(base: &Table, operation: Operation, manifests: Vec<ManifestFile>) -> Table {
    let metadata = base.metadata();
    let first = metadata.next_row_id();
    let mut list = ManifestListWriter::v3(
        base.file_io()
            .new_output(TO_LIST)
            .unwrap()
            .writer()
            .await
            .unwrap(),
        78,
        Some(77),
        8,
        Some(first),
    );
    list.add_manifests(manifests.into_iter()).unwrap();
    let rows = list.next_row_id().unwrap() - first;
    list.close().await.unwrap();
    let snapshot = Snapshot::builder()
        .with_snapshot_id(78)
        .with_parent_snapshot_id(Some(77))
        .with_sequence_number(8)
        .with_timestamp_ms(metadata.last_updated_ms() + 1)
        .with_manifest_list(TO_LIST.to_owned())
        .with_summary(Summary {
            operation,
            additional_properties: Default::default(),
        })
        .with_schema_id(metadata.current_schema_id())
        .with_row_range(first, rows)
        .build();
    let metadata = metadata
        .clone()
        .into_builder(None)
        .add_snapshot(snapshot)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    Table::builder()
        .runtime(crate::iceberg::Runtime::try_current().unwrap())
        .file_io(base.file_io().clone())
        .metadata(metadata)
        .identifier(base.identifier().clone())
        .disable_cache()
        .build()
        .unwrap()
}

async fn observe(table: &Table) -> Result<[Vec<IcebergReadFile>; 2], ConnectorError> {
    let stop = StopSource::new();
    let context = request(&stop);
    let jobs = jobs(4);
    let read = WindowRead {
        table,
        source: ObservationSource::request(Some(&context), Some(&jobs)),
        original: None,
    };
    let domains = [read_domain_at(table, 77)?, read_domain_at(table, 78)?];
    tokio::time::timeout_at(context.deadline().into(), read.observe(domains, false))
        .await
        .expect("window did not finish within the request deadline")
        .map(|endpoints| {
            endpoints.map(|endpoint| endpoint.files.into_iter().map(|f| f.read_file).collect())
        })
        .map_err(ReadFailure::into_connector)
}

fn reads(indices: &[usize]) -> Vec<String> {
    let mut paths = vec![FROM_LIST.to_owned(), TO_LIST.to_owned()];
    paths.extend(indices.iter().copied().map(manifest_path));
    paths
}

/// Compare discoveries on the same physical inputs before injecting faults.
/// The independent snapshot walks see every body, including stable manifests.
async fn assert_matches_full_endpoints(table: &Table) {
    use crate::change_planning::{FileChange, analyze_change_window};
    let original = [
        build_read_snapshot_at(table, 77).await.unwrap().files,
        build_read_snapshot_at(table, 78).await.unwrap().files,
    ];
    let selected = observe(table).await.unwrap();
    let stop = StopSource::new();
    let context = request(&stop);
    let signature = |file: &IcebergReadFile| {
        let applications = file
            .logical_delete_set()
            .members()
            .map(|member| member.application().clone())
            .collect::<Vec<_>>();
        (
            file.path.clone(),
            file.size,
            file.record_count,
            file.data_sequence_number,
            file.first_row_id,
            file.manifest.split_offsets.clone(),
            applications,
        )
    };
    let compare = |pair: &[Vec<IcebergReadFile>; 2]| {
        let mut changes = Vec::new();
        let facts = analyze_change_window(
            table.metadata(),
            table.metadata().current_schema(),
            &pair[0],
            &pair[1],
            |f| f,
            &context,
            |decision| {
                changes.push(match decision {
                    FileChange::Added(to) => (None, Some(signature(to))),
                    FileChange::Removed(from) => (Some(signature(from)), None),
                    FileChange::Visibility { from, to } => {
                        (Some(signature(from)), Some(signature(to)))
                    }
                });
                Ok(())
            },
        )
        .unwrap();
        (facts, changes)
    };
    assert_eq!(compare(&selected), compare(&original));
}

#[tokio::test]
async fn sparse_append_skips_unreadable_common_bodies() {
    let base = original(&["a", "b", "c", "d"]).await;
    let mut next = descriptors(&base).await;
    next.insert(0, added(&base, 4, data("new")).await);
    let table = successor(&base, Operation::Append, next).await;
    assert_matches_full_endpoints(&table).await;
    for manifest in 0..4 {
        table
            .file_io()
            .new_output(manifest_path(manifest))
            .unwrap()
            .write(Bytes::from_static(b"broken Avro"))
            .await
            .unwrap();
    }
    let (table, probe) = probed(&table);
    let [before, after] = observe(&table).await.unwrap();
    assert!(before.is_empty());
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].path, "new");
    assert_eq!(after[0].first_row_id, Some(40));
    assert_eq!(after[0].data_sequence_number, Some(8));
    assert_eq!(probe.reads(), reads(&[4]));
}

#[tokio::test]
async fn same_path_with_changed_sequence_or_first_row_id_keeps_both_bindings() {
    let base = original(&["a"]).await;
    let mut sequence = descriptors(&base).await.pop().unwrap();
    let mut row = sequence.clone();
    sequence.sequence_number = 8;
    sequence.min_sequence_number = 8;
    // Let the second list assign the next row range to the same physical entries.
    row.first_row_id = None;
    for (descriptor, expected_sequence, expected_first) in [(sequence, 8, 0), (row, 7, 10)] {
        let table = successor(&base, Operation::Overwrite, vec![descriptor]).await;
        let (table, probe) = probed(&table);
        let [before, after] = observe(&table).await.unwrap();
        for (files, number, first) in [(&before, 7, 0), (&after, expected_sequence, expected_first)]
        {
            assert_eq!(files.len(), 1);
            assert_eq!(files[0].path, "a");
            assert_eq!(files[0].data_sequence_number, Some(number));
            assert_eq!(files[0].first_row_id, Some(first));
        }
        assert_eq!(probe.reads(), reads(&[0, 0]));
    }
}

#[tokio::test]
async fn merged_manifest_preserves_existing_files_and_row_identity_on_both_sides() {
    let base = original(&["a", "b"]).await;
    let mut merged = writer(&base, 2).build_v3_data();
    for (path, first) in [("a", 0), ("b", 10)] {
        let existing = file(path, DataContentType::Data, Struct::empty())
            .first_row_id(Some(first))
            .build()
            .unwrap();
        merged.add_existing_file(existing, 77, 7, Some(7)).unwrap();
    }
    let mut descriptor = merged.write_manifest_file().await.unwrap();
    descriptor.first_row_id = Some(0);
    let table = successor(&base, Operation::Replace, vec![descriptor]).await;
    assert_matches_full_endpoints(&table).await;
    let (table, probe) = probed(&table);
    for files in observe(&table).await.unwrap() {
        let facts = files
            .iter()
            .map(|f| (f.path.as_str(), f.first_row_id, f.data_sequence_number))
            .collect::<Vec<_>>();
        assert_eq!(facts, [("a", Some(0), Some(7)), ("b", Some(10), Some(7))]);
        assert!(files.iter().all(|f| f.added_snapshot_id == Some(77)));
    }
    assert_eq!(probe.reads(), reads(&[0, 1, 2]));
}

#[tokio::test]
async fn equality_delete_reuses_common_bodies_with_endpoint_specific_order_and_deletes() {
    let base = original(&["a", "b"]).await;
    let mut next = descriptors(&base).await;
    next.reverse();
    next.push(added(&base, 2, equality("removed.parquet")).await);
    let table = successor(&base, Operation::Delete, next).await;
    assert_matches_full_endpoints(&table).await;
    let (table, probe) = probed(&table);
    let trace = ReadTrace::default();
    let [before, after] = trace.observe(observe(&table)).await.unwrap();
    for (files, paths, snapshot, count) in
        [(&before, ["a", "b"], 77, 0), (&after, ["b", "a"], 78, 1)]
    {
        assert_eq!(files.len(), paths.len());
        for (file, path) in files.iter().zip(paths) {
            assert_eq!(file.path, path);
            assert_eq!(file.read_domain().endpoint().snapshot_id(), snapshot);
            assert_eq!(file.logical_delete_set().member_count(), count);
            assert_eq!(file.added_snapshot_id, Some(77));
            for member in file.logical_delete_set().members() {
                assert_eq!(member.added_snapshot_id(), Some(78));
            }
        }
    }
    assert_eq!(probe.reads(), reads(&[2, 0, 1]));
    let decoded = trace
        .events()
        .into_iter()
        .filter_map(|(kind, path)| (kind == "decoded").then_some(path))
        .collect::<Vec<_>>();
    assert_eq!(
        decoded,
        [manifest_path(2), manifest_path(0), manifest_path(1)]
    );
}

async fn assert_first_error(table: &Table, first: &str, later: &str, expected: &[&str]) {
    let (table, probe) = probed(table);
    probe.fail_path(later);
    probe.fail_path(first);
    let error = observe(&table).await.unwrap_err();
    assert!(
        error.message().contains(&format!("{first} is gone")),
        "{error:?}"
    );
    assert_eq!(probe.reads(), expected);
}

#[tokio::test]
async fn errors_follow_phase_then_endpoint_before_opening_later_objects() {
    // In both lists the data body precedes its delete body on disk.
    let base = table(
        vec![vec![(data("old"), 5)], vec![(equality("old.eq"), 6)]],
        None,
        false,
    )
    .await;
    let next = vec![
        added(&base, 2, data("new")).await,
        added(&base, 3, equality("new.eq")).await,
    ];
    let table = successor(&base, Operation::Overwrite, next).await;
    let [from_data, from_delete, to_data, to_delete] = [0, 1, 2, 3].map(manifest_path);

    // A fault at the To list or its delete body wins over From-only data.
    assert_first_error(&table, TO_LIST, &from_data, &[FROM_LIST, TO_LIST]).await;
    let deletes = [FROM_LIST, TO_LIST, &from_delete, &to_delete];
    assert_first_error(&table, &to_delete, &from_data, &deletes).await;

    // Within a phase, a From failure prevents any further To I/O.
    assert_first_error(&table, FROM_LIST, TO_LIST, &[FROM_LIST]).await;
    assert_first_error(&table, &from_delete, &to_delete, &deletes[..3]).await;
    assert_first_error(
        &table,
        &from_data,
        &to_data,
        &[FROM_LIST, TO_LIST, &from_delete, &to_delete, &from_data],
    )
    .await;
}

#[tokio::test]
async fn earlier_delete_applicability_error_wins_over_a_later_unreadable_manifest() {
    use crate::read_snapshot::tests::dv;
    let base = table(
        vec![
            vec![(data("a"), 5)],
            vec![(data("b"), 5)],
            vec![(dv("puffin", "a", 4, 2), 4)],
        ],
        None,
        false,
    )
    .await;
    let next = vec![added(&base, 3, data("new")).await];
    let table = successor(&base, Operation::Overwrite, next).await;
    let (table, probe) = probed(&table);
    probe.fail(1);
    let error = observe(&table).await.unwrap_err();
    assert!(
        error.message().contains("older than exact target a"),
        "{error:?}"
    );
    assert!(!probe.reads().contains(&manifest_path(3)));
}

#[tokio::test]
async fn concurrent_data_failures_in_reverse_order_report_the_first_list_position() {
    let base = original(&["a", "b", "c", "d"]).await;
    let next = vec![added(&base, 4, data("new")).await];
    let table = successor(&base, Operation::Overwrite, next).await;
    let (table, probe) = probed(&table);
    probe.hold(0..4);
    probe.fail(1);
    probe.fail(3);
    let operation = observe(&table);
    tokio::pin!(operation);
    tokio::select! {
        result = &mut operation => panic!("returned with reads outstanding: {result:?}"),
        () = async {
            probe.until(|p| p.active() == 4).await;
            for index in (1..4).rev() {
                probe.release(index);
                probe.until(|p| p.active() == index).await;
            }
        } => {}
    }
    probe.release(0);
    let error = operation.await.unwrap_err();
    assert!(
        error.message().contains("manifest-1.avro is gone"),
        "{error:?}"
    );
    assert_eq!(probe.active(), 0);
    let mut visits = probe.reads();
    visits[2..].sort();
    assert_eq!(visits, reads(&[0, 1, 2, 3]));
}
