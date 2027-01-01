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
//! Which manifests a predicate or a dynamic filter keeps unread.

use super::*;

fn filtered(table: &Table, jobs: &ManifestJobs) -> Opening {
    Opening {
        dynamic_filter_columns: BTreeSet::from([region(table)]),
        ..Opening::with_jobs(jobs)
    }
}

#[tokio::test]
async fn a_dynamic_filter_known_at_the_start_skips_manifests() {
    let (table, probe) = regions(&["a", "b", "c"]).await;
    let jobs = jobs(3);
    let stop = StopSource::new();
    let mut source = filtered(&table, &jobs).open(&table, &request(&stop));
    // A filter need not be complete to rule out what it already excludes.
    let filter = Filter::new(region_is(&table, &["b"]), false);
    assert_eq!(drain(&mut source, &filter).await, ["b"]);
    assert_eq!(probe.started(), 1);
    let profile = source.profile_snapshot();
    assert_eq!(profile.manifests_selected, 1);
    assert_eq!(profile.manifests_pruned_static, 0);
    assert_eq!(profile.manifests_pruned_dynamic, 2);
    close(&mut source).await;
}

#[tokio::test]
async fn a_filter_that_proves_nothing_about_a_manifest_keeps_it() {
    let (table, probe) = regions(&["a", "b"]).await;
    let jobs = jobs(2);
    let stop = StopSource::new();

    // The table is not partitioned by this column.
    let id = IcebergColumnHandle::base_column_of(table.metadata().current_schema(), 1).unwrap();
    let on_id = TupleDomain::with_column_domains(BTreeMap::from([(
        id,
        Domain::single_value(ConnectorValue::BigInt(1)).unwrap(),
    )]))
    .unwrap();
    let mut source = filtered(&table, &jobs).open(&table, &request(&stop));
    assert_eq!(
        drain(&mut source, &Filter::new(on_id, true)).await,
        ["a", "b"]
    );
    assert_eq!(probe.started(), 2);
    close(&mut source).await;

    // Without a summary only the file itself shows its region.
    let snapshot = table.metadata().snapshot_by_id(77).unwrap();
    let mut entries =
        crate::manifest::load_manifest_list(snapshot, table.file_io(), table.metadata())
            .await
            .unwrap()
            .entries()
            .to_vec();
    for entry in &mut entries {
        entry.partitions = None;
    }
    write_descriptor_references(&table, entries).await;
    let mut source = filtered(&table, &jobs).open(&table, &request(&stop));
    let filter = Filter::new(region_is(&table, &["b"]), true);
    assert_eq!(drain(&mut source, &filter).await, ["b"]);
    assert_eq!(probe.started(), 4);
    let profile = source.profile_snapshot();
    assert_eq!(profile.manifests_pruned_dynamic, 0);
    assert_eq!((profile.files_considered, profile.files_pruned), (2, 1));
    close(&mut source).await;
}

#[tokio::test]
async fn a_filter_that_arrives_later_prunes_files_only() {
    let (table, probe) = regions(&["a", "b"]).await;
    probe.hold(0..2);
    let jobs = jobs(2);
    let stop = StopSource::new();
    let mut source = filtered(&table, &jobs).open(&table, &request(&stop));
    while probe.started() < 2 {
        assert!(poll(&mut source, &Filter::all_complete()).is_pending());
        settle().await;
    }
    probe.release(0);
    probe.release(1);
    let filter = Filter::new(region_is(&table, &["b"]), true);
    assert_eq!(drain(&mut source, &filter).await, ["b"]);
    let profile = source.profile_snapshot();
    assert_eq!(profile.manifests_selected, 2);
    assert_eq!(profile.manifests_pruned_dynamic, 0);
    assert_eq!((profile.files_considered, profile.files_pruned), (2, 1));
    close(&mut source).await;
}

#[tokio::test]
async fn the_first_filter_also_tests_the_partition_of_each_file() {
    use crate::iceberg::spec::{Datum, Literal, PrimitiveLiteral, Struct, Transform};
    let transform = Transform::Bucket(8);
    let function = crate::iceberg::transform::create_transform_function(&transform).unwrap();
    let bucket = |region: &str| {
        let value = function
            .transform_literal(&Datum::string(region))
            .unwrap()
            .unwrap();
        let PrimitiveLiteral::Int(bucket) = value.literal() else {
            panic!("a bucket is an int")
        };
        *bucket
    };
    let other = ('b'..='z')
        .map(String::from)
        .find(|other| bucket(other) != bucket("a"))
        .unwrap();
    // One manifest covers both buckets, so only the files differ.
    let files = ["a", other.as_str()]
        .map(|region| {
            let partition = Struct::from_iter([Some(Literal::int(bucket(region)))]);
            let file = file(region, DataContentType::Data, partition).build();
            (file.unwrap(), 5)
        })
        .to_vec();
    let schema = regions(&["a"])
        .await
        .0
        .metadata()
        .current_schema()
        .as_ref()
        .clone();
    let table = crate::read_snapshot::tests::table_with_schema_and_delete_spec(
        vec![files],
        None,
        true,
        false,
        schema,
        transform,
    )
    .await;
    let jobs = jobs(2);
    let stop = StopSource::new();
    let filter = Filter::new(region_is(&table, &["a"]), true);

    let mut source = filtered(&table, &jobs).open(&table, &request(&stop));
    assert_eq!(drain(&mut source, &filter).await, ["a"]);
    let profile = source.profile_snapshot();
    assert_eq!((profile.files_considered, profile.files_pruned), (2, 1));
    close(&mut source).await;

    // Files carry no region statistics that a later filter could use.
    let mut source = filtered(&table, &jobs).open(&table, &request(&stop));
    assert!(poll(&mut source, &Filter::all_complete()).is_pending());
    let mut expected = vec!["a".to_owned(), other.clone()];
    expected.sort();
    assert_eq!(drain(&mut source, &filter).await, expected);
    close(&mut source).await;
}

#[tokio::test]
async fn the_static_predicate_skips_manifests_only_where_the_read_allows_it() {
    let jobs = jobs(3);
    for (prunes_statically, read, pruned) in [(true, 1, 2), (false, 3, 0)] {
        let (table, probe) = regions(&["a", "b", "c"]).await;
        let stop = StopSource::new();
        let mut source = Opening {
            predicate: region_is(&table, &["c"]),
            prunes_statically,
            ..Opening::with_jobs(&jobs)
        }
        .open(&table, &request(&stop));
        assert_eq!(
            drain(&mut source, &Filter::all_complete()).await,
            ["c"],
            "the files are the same either way"
        );
        assert_eq!(probe.started(), read);
        assert_eq!(source.profile_snapshot().manifests_pruned_static, pruned);
        close(&mut source).await;
    }
}

#[tokio::test]
async fn no_predicate_skips_a_delete_manifest() {
    let deleted = |region: &str| -> DataFile {
        file(region, DataContentType::Data, pruning_partition(region))
            .build()
            .unwrap()
    };
    let position = file(
        "position.parquet",
        DataContentType::PositionDeletes,
        pruning_partition("a"),
    )
    .record_count(1)
    .referenced_data_file(Some("a".to_owned()))
    .build()
    .unwrap();
    let (table, probe) = probed(
        &table(
            vec![
                vec![(deleted("a"), 5)],
                vec![(position, 6)],
                vec![(deleted("b"), 5)],
            ],
            None,
            true,
        )
        .await,
    );
    let jobs = jobs(3);
    let stop = StopSource::new();
    let mut source = Opening {
        predicate: region_is(&table, &["b"]),
        prunes_statically: true,
        ..filtered(&table, &jobs)
    }
    .open(&table, &request(&stop));
    let filter = Filter::new(region_is(&table, &["b"]), true);
    assert_eq!(drain(&mut source, &filter).await, ["b"]);
    assert_eq!(probe.started(), 2, "one delete and one data manifest");
    close(&mut source).await;
}
