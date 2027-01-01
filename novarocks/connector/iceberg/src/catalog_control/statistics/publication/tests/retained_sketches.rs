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

//! ANALYZE of some columns keeps the sketches of the others. White-box, because
//! the attempt's metadata, its file reads and the injected conflict are only
//! observable below the published statement.

use super::*;
use crate::fixtures::statistics::{
    FileOpens, SketchSpec, linear, local_file_io, local_path, observing_opens, registered_blob,
    registration, schema, table_metadata, theta, write_statistics,
};
use crate::iceberg::puffin::{Blob, PuffinReader};
use crate::iceberg::spec::{BlobMetadata, StatisticsFile};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const ID: i32 = 1;
const K: i32 = 2;
const V: i32 = 3;
const W: i32 = 4;
const ADDED: i32 = 5;

/// Four INTEGER columns, `snapshots` appends, and the files `store` writes.
fn rig(snapshots: i64, store: impl AsyncFnOnce(&Path) -> Vec<StatisticsFile>) -> Rig {
    rig_with_schemas(&[integers()], linear(snapshots), store)
}

fn rig_with_schemas(
    schemas: &[Schema],
    snapshots: Vec<crate::fixtures::statistics::SnapshotSpec>,
    store: impl AsyncFnOnce(&Path) -> Vec<StatisticsFile>,
) -> Rig {
    Rig::with_table(async |directory, location| {
        let files = store(directory).await;
        table_metadata(&location, schemas, &snapshots, files)
    })
}

fn integers() -> Schema {
    schema(&[
        (ID, "id", PrimitiveType::Int),
        (K, "k", PrimitiveType::Int),
        (V, "v", PrimitiveType::Int),
        (W, "w", PrimitiveType::Int),
    ])
}

async fn store(
    directory: &Path,
    name: &str,
    snapshot: i64,
    sketches: Vec<SketchSpec>,
) -> StatisticsFile {
    let path = local_path(directory, name);
    write_statistics(&local_file_io(directory), &path, snapshot, sketches).await
}

/// The sketches ANALYZE computed for these columns.
fn computed(columns: &[i32]) -> Vec<StatisticsArtifactDraft> {
    let drafts: Vec<_> = columns
        .iter()
        .map(|column| {
            StatisticsArtifactDraft::try_new(
                vec![*column],
                APACHE_DATASKETCHES_THETA_V1,
                theta(0..5),
                BTreeMap::new(),
            )
            .unwrap()
        })
        .collect();
    let expected: Vec<_> = drafts
        .iter()
        .map(|draft| draft.identity().clone())
        .collect();
    validate_artifacts(&expected, drafts).unwrap()
}

/// What a statistics file holds and what the table registers for it, by column.
#[derive(Debug)]
struct Published {
    file: BTreeMap<i32, Blob>,
    registered: BTreeMap<i32, BlobMetadata>,
}

impl Published {
    fn columns(&self) -> Vec<i32> {
        assert!(self.file.keys().eq(self.registered.keys()));
        self.file.keys().copied().collect()
    }
}

fn read(rig: &Rig, statistics: &StatisticsFile) -> Published {
    rig._runtime.block_on(async {
        let input = local_file_io(rig.directory.path())
            .new_input(&statistics.statistics_path)
            .unwrap();
        let reader = PuffinReader::new(input).await.unwrap();
        let mut file = BTreeMap::new();
        for metadata in reader.file_metadata().await.unwrap().blobs() {
            let blob = reader.blob(metadata).await.unwrap();
            assert!(file.insert(blob.fields()[0], blob).is_none());
        }
        let registered: BTreeMap<_, _> = statistics
            .blob_metadata
            .iter()
            .map(|blob| (blob.fields[0], blob.clone()))
            .collect();
        assert_eq!(registered.len(), statistics.blob_metadata.len());
        Published { file, registered }
    })
}

/// Publishes the computed columns and reads back what the measured snapshot has.
fn analyze(rig: &Rig, columns: &[i32]) -> Published {
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::Commit);
    let outcome = rig.run(
        publisher.clone(),
        Arc::new(rig.draft_preparer(computed(columns))),
    );
    assert!(
        matches!(outcome, ExternalMutationOutcome::KnownCommitted { .. }),
        "{outcome:?}"
    );
    let metadata = publisher.metadata.lock().unwrap();
    let statistics = metadata.statistics_for_snapshot(rig.projection.snapshot_id);
    read(rig, statistics.unwrap())
}

/// Prepares one attempt without sending it, and reports the files it opened.
fn prepare(rig: &Rig, columns: &[i32]) -> FileOpens {
    let preparer = rig.draft_preparer(computed(columns));
    let attempt = rig.operation.begin_attempt().unwrap();
    let (prepared, opens) = rig._runtime.block_on(observing_opens(
        preparer.prepare_artifacts(&rig.metadata, &attempt),
    ));
    prepared.unwrap();
    opens
}

#[test]
fn zero_row_snapshot_publishes_the_required_empty_sketch() {
    use crate::fixtures::statistics::SnapshotSpec;
    let rig = rig_with_schemas(
        &[integers()],
        vec![SnapshotSpec::append(1, None).with_total_records(0)],
        async |_| Vec::new(),
    );
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::Commit);
    let body = theta([]);
    let draft = StatisticsArtifactDraft::try_new(
        vec![ID],
        APACHE_DATASKETCHES_THETA_V1,
        body.clone(),
        BTreeMap::new(),
    )
    .unwrap();
    let expected = [draft.identity().clone()];
    assert!(validate_artifacts(&expected, Vec::new()).is_err());
    let drafts = validate_artifacts(&expected, vec![draft]).unwrap();
    let outcome = rig.run(publisher.clone(), Arc::new(rig.draft_preparer(drafts)));
    assert!(
        matches!(outcome, ExternalMutationOutcome::KnownCommitted { .. }),
        "{outcome:?}"
    );
    let metadata = publisher.metadata.lock().unwrap();
    let published = read(&rig, metadata.statistics_for_snapshot(1).unwrap());
    assert_eq!(published.columns(), [ID]);
    assert_eq!(published.file[&ID].data(), body.as_ref());
    assert_eq!(published.registered[&ID].snapshot_id, 1);
    assert_eq!(
        published.registered[&ID].properties[crate::stats_loader::NDV_PROPERTY],
        "0"
    );
}

#[test]
fn a_column_measured_on_the_same_snapshot_is_kept_unchanged() {
    let rig = rig(2, async |directory| {
        let id = SketchSpec::column(ID, 0..100).measured_on(1);
        vec![
            store(
                directory,
                "old.puffin",
                2,
                vec![id, SketchSpec::column(K, 0..3)],
            )
            .await,
        ]
    });
    let old = read(&rig, rig.metadata.statistics_for_snapshot(2).unwrap());
    let new = analyze(&rig, &[K]);
    assert_eq!(new.columns(), [ID, K]);
    assert_eq!(new.file[&ID], old.file[&ID]);
    assert_eq!(new.registered[&ID], old.registered[&ID]);
    assert_eq!(new.file[&ID].snapshot_id(), 1);
    assert_eq!(new.file[&K].data(), &theta(0..5)[..]);
    assert_eq!(new.registered[&K].snapshot_id, 2);
}

#[test]
fn the_file_and_the_registration_keep_their_own_properties() {
    let rig = rig(1, async |directory| {
        let id = SketchSpec::column(ID, 0..100).with_property("writer-note", "kept");
        let mut file = store(directory, "old.puffin", 1, vec![id]).await;
        file.blob_metadata[0].properties.remove("writer-note");
        vec![file]
    });
    let new = analyze(&rig, &[K]);
    assert_eq!(new.file[&ID].properties()["writer-note"], "kept");
    assert!(!new.registered[&ID].properties.contains_key("writer-note"));
}

#[test]
fn columns_measured_on_different_older_snapshots_are_all_kept() {
    let rig = rig(3, async |directory| {
        let id = vec![SketchSpec::column(ID, 0..100)];
        let k = vec![SketchSpec::column(K, 0..3)];
        vec![
            store(directory, "first.puffin", 1, id).await,
            store(directory, "second.puffin", 2, k).await,
        ]
    });
    let new = analyze(&rig, &[V]);
    assert_eq!(new.columns(), [ID, K, V]);
    let measured = new.registered.values().map(|blob| blob.snapshot_id);
    assert_eq!(measured.collect::<Vec<_>>(), [1, 2, 3]);
}

#[test]
fn a_file_with_several_kept_columns_is_opened_once() {
    let rig = rig(2, async |directory| {
        let both = vec![SketchSpec::column(ID, 0..100), SketchSpec::column(K, 0..3)];
        vec![store(directory, "old.puffin", 1, both).await]
    });
    let opens = prepare(&rig, &[V]);
    assert_eq!(opens.of(&local_path(rig.directory.path(), "old.puffin")), 1);
}

#[test]
fn a_dropped_column_is_not_kept_and_a_retyped_one_is() {
    let evolved = schema(&[
        (ID, "id", PrimitiveType::Int),
        (V, "v", PrimitiveType::Long),
        (W, "w", PrimitiveType::Int),
    ]);
    let mut snapshots = linear(2);
    let latest = snapshots.pop().unwrap().with_schema(1);
    snapshots.push(latest);
    let rig = rig_with_schemas(&[integers(), evolved], snapshots, async |directory| {
        let all = [ID, K, V, W].map(|column| SketchSpec::column(column, 0..100));
        vec![store(directory, "old.puffin", 1, all.into()).await]
    });
    let old = read(&rig, rig.metadata.statistics_for_snapshot(1).unwrap());
    let new = analyze(&rig, &[ID]);
    assert_eq!(new.columns(), [ID, V, W]);
    assert_eq!(new.file[&V], old.file[&V]);

    // The older snapshot still offers the dropped column.
    let found = reusable_sketches(
        &rig.metadata,
        1,
        &BTreeSet::from([K, V]),
        SketchScope::History,
    );
    assert_eq!(found.into_keys().collect::<Vec<_>>(), [K, V]);
}

/// A schema change creates no snapshot, so the measured snapshot can lack a
/// column the table has and still have one the table dropped.
#[test]
fn columns_of_the_measured_snapshot_and_of_the_table_are_both_kept() {
    let evolved = schema(&[
        (ID, "id", PrimitiveType::Int),
        (V, "v", PrimitiveType::Int),
        (W, "w", PrimitiveType::Int),
        (ADDED, "added", PrimitiveType::Int),
    ]);
    let schemas = [integers(), evolved];
    let rig = rig_with_schemas(&schemas, linear(1), async |directory| {
        let kept = [ID, K, ADDED].map(|column| SketchSpec::column(column, 0..100));
        vec![store(directory, "old.puffin", 1, kept.into()).await]
    });
    assert_eq!(analyze(&rig, &[ID]).columns(), [ID, K, ADDED]);
}

#[test]
fn a_sketch_without_an_ndv_is_kept_without_one() {
    let rig = rig(1, async |directory| {
        let id = SketchSpec::column(ID, 0..100).without_ndv();
        vec![store(directory, "old.puffin", 1, vec![id]).await]
    });
    let new = analyze(&rig, &[K]);
    assert!(new.file[&ID].properties().is_empty());
    assert!(new.registered[&ID].properties.is_empty());
}

#[test]
fn computing_every_column_does_not_read_the_old_file() {
    let rig = rig(1, async |_| {
        vec![registration(1, &[(ID, Some("9")), (K, Some("9"))])]
    });
    let old = &rig
        .metadata
        .statistics_for_snapshot(1)
        .unwrap()
        .statistics_path;
    assert_eq!(prepare(&rig, &[ID, K, V, W]).of(old), 0);
    assert_eq!(analyze(&rig, &[ID, K, V, W]).columns(), [ID, K, V, W]);
}

#[test]
fn an_unreadable_old_file_fails_before_the_commit_is_sent() {
    let missing = async |directory: &Path| {
        let file = store(
            directory,
            "old.puffin",
            1,
            vec![SketchSpec::column(ID, 0..9)],
        )
        .await;
        std::fs::remove_file(directory.join("old.puffin")).unwrap();
        vec![file]
    };
    let corrupt = async |directory: &Path| {
        let broken = SketchSpec::column(ID, 0..9).with_body(b"not a sketch");
        vec![store(directory, "old.puffin", 1, vec![broken]).await]
    };
    let incomplete = async |directory: &Path| {
        let id = vec![SketchSpec::column(ID, 0..9)];
        let mut file = store(directory, "old.puffin", 1, id).await;
        file.blob_metadata.push(registered_blob(1, W, Some("9")));
        vec![file]
    };
    for (case, rig) in [
        ("missing file", rig(1, missing)),
        ("corrupt sketch", rig(1, corrupt)),
        ("column absent from the file", rig(1, incomplete)),
    ] {
        let publisher = rig.publisher(rig.metadata.clone(), Behavior::Commit);
        let outcome = rig.run(
            publisher.clone(),
            Arc::new(rig.draft_preparer(computed(&[K]))),
        );
        let ExternalMutationOutcome::KnownUncommitted { failure, .. } = outcome else {
            panic!("{case}: {outcome:?}");
        };
        let old = local_path(rig.directory.path(), "old.puffin");
        assert!(failure.message().contains(&old), "{case}: {failure:?}");
        assert_eq!(publisher.sends.load(Ordering::SeqCst), 0, "{case}");
        assert!(rig.operation.artifacts().unwrap().is_empty(), "{case}");
        assert_eq!(*publisher.metadata.lock().unwrap(), rig.metadata, "{case}");
    }
}

#[test]
fn a_retry_keeps_the_column_another_analyze_registered_meanwhile() {
    let rig = rig(1, async |directory| {
        vec![
            store(
                directory,
                "old.puffin",
                1,
                vec![SketchSpec::column(ID, 0..9)],
            )
            .await,
        ]
    });
    let other = rig._runtime.block_on(store(
        rig.directory.path(),
        "other.puffin",
        1,
        vec![SketchSpec::column(ID, 0..9), SketchSpec::column(V, 0..7)],
    ));
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::ConflictWithAnalyze(other));
    let outcome = rig.run(
        publisher.clone(),
        Arc::new(rig.draft_preparer(computed(&[K]))),
    );
    assert!(
        matches!(outcome, ExternalMutationOutcome::KnownCommitted { .. }),
        "{outcome:?}"
    );
    let paths = publisher.paths.lock().unwrap();
    assert_eq!(paths.len(), 2);
    assert!(!exists(&paths[0]));
    let metadata = publisher.metadata.lock().unwrap();
    let statistics = metadata.statistics_for_snapshot(1).unwrap();
    assert_eq!(statistics.statistics_path, paths[1]);
    assert_eq!(read(&rig, statistics).columns(), [ID, K, V]);
}
