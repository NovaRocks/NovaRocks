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
use novarocks_connector_api::connector::ConnectorMvStorageLocations;

fn location(path: &str) -> ConnectorStorageLocation {
    ConnectorStorageLocation(path.into())
}

fn locations(root: &str) -> ConnectorMvStorageLocations {
    ConnectorMvStorageLocations {
        root: location(root),
        data: None,
        metadata: None,
    }
}

#[test]
fn ddl_and_cleanup_compare_directory_components_in_one_storage_namespace() {
    let result = locations("s3://bucket/warehouse/a/");
    for path in [
        "s3://bucket/warehouse/a",
        "s3a://bucket/warehouse//a/child",
        "s3://bucket/warehouse",
    ] {
        assert!(validate_mv_storage_locations(&result, Some(&locations(path)), None).is_err());
    }
    for path in [
        "s3://bucket/warehouse/ab/",
        "s3://bucket/warehouse/sibling",
        "s3://another/warehouse/a",
        "hdfs://bucket/warehouse/a",
    ] {
        validate_mv_storage_locations(&result, Some(&locations(path)), None).unwrap();
    }
    let hdfs = locations("hdfs://reader@cluster:9000/db");
    let nested = locations("hdfs://writer@cluster:9000/db/table");
    assert!(validate_mv_storage_locations(&hdfs, Some(&nested), None).is_err());
    assert!(
        validate_mv_storage_locations(
            &locations("file:///db"),
            Some(&locations("/db/table")),
            None
        )
        .is_err()
    );
    let state = locations("s3://bucket/warehouse/state");
    for root in [&result, &state] {
        let view = location(&format!("{}/metadata/v1.json", root.root.0));
        assert!(validate_mv_storage_locations(&result, Some(&state), Some(&view)).is_err());
    }
    let view = location("s3://bucket/warehouse/ab/metadata/v1.json");
    validate_mv_storage_locations(&result, None, Some(&view)).unwrap();
    let mut changed = result.clone();
    changed.data = Some(location("s3://bucket/warehouse/state/external"));
    assert!(validate_mv_storage_locations(&changed, Some(&state), None).is_err());
    changed.data = None;
    validate_mv_storage_locations(&changed, Some(&state), None).unwrap();
    changed.metadata = Some(location("s3://bucket/warehouse/state/metadata"));
    assert!(validate_mv_storage_locations(&state, Some(&changed), None).is_err());
    let invalid = location("unknown://bucket/path?sig=confidential");
    let error = validate_mv_storage_locations(&result, None, Some(&invalid)).unwrap_err();
    assert!(!format!("{error:?}").contains("confidential"));
}

async fn assert_preflight_failure(
    fixture: &Fixture,
    table: &Table,
    peer: Option<&Table>,
    view: &ConnectorStorageLocation,
) -> (ConnectorError, Vec<crate::fs_io::TestStorageRequest>) {
    fixture.write("bait", b"old", EARLY);
    let peer = peer.map(|table| (table, object_id(table)));
    let mv = MvCleanup {
        view_metadata: view,
        peer: peer.as_ref().map(|(table, id)| (*table, id)),
    };
    let requests = Arc::new(Mutex::new(Vec::new()));
    let error = crate::fs_io::TEST_STORAGE_REQUESTS
        .scope(requests.clone(), async {
            fixture
                .scan()
                .execute(table, &object_id(table), CUTOFF, Some(mv))
                .await
        })
        .await
        .unwrap_err();
    let requests = requests.lock().unwrap().clone();
    assert!(
        requests
            .iter()
            .all(|r| !matches!(r.operation, "orphan_list" | "orphan_delete_batch"))
    );
    assert_eq!(fixture.deletions.publication_fact(), (None, false));
    assert!(fixture.exists("bait"));
    (error, requests)
}

#[tokio::test]
async fn view_metadata_is_protected_even_without_a_peer_or_current_snapshot() {
    let fixture = Fixture::new();
    let empty = fixture.table(fixture.base(true), "metadata/current.json");
    let active = table_with_empty_manifest_list(&fixture).await;
    let view = location(&fixture.path("metadata/view.json"));
    fixture.write("metadata/view.json", b"v", EARLY);
    for table in [&empty, &active] {
        let (error, _) = assert_preflight_failure(&fixture, table, None, &view).await;
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }
    assert!(fixture.exists("metadata/view.json"));
}

/// Snapshot 1 refers to a path outside the current write directory. Snapshot
/// 2 retains the history but has no live files of its own.
async fn history(fixture: &Fixture, path: String, deletes: bool) -> Table {
    let base = fixture.base(true);
    let writer = ManifestWriterBuilder::new(
        fixture
            .io()
            .new_output(fixture.path("metadata/old.avro"))
            .unwrap(),
        Some(1),
        base.current_schema().clone(),
        base.default_partition_spec().as_ref().clone(),
    );
    let (mut writer, content) = if deletes {
        (writer.build_v2_deletes(), DataContentType::EqualityDeletes)
    } else {
        (writer.build_v2_data(), DataContentType::Data)
    };
    writer.add_file(data_file(path, content), 1).unwrap();
    let old = "metadata/snap-1.avro";
    let current = "metadata/snap-2.avro";
    fixture
        .manifest_list(old, 1, vec![writer.write_manifest_file().await.unwrap()])
        .await;
    fixture.manifest_list(current, 2, vec![]).await;
    let metadata = base
        .into_builder(None)
        .add_snapshot(snapshot(1, fixture.path(old)))
        .unwrap()
        .add_snapshot(snapshot(2, fixture.path(current)))
        .unwrap()
        .set_ref("main", reference(2))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    fixture.table(metadata, "metadata/current.json")
}

#[tokio::test]
async fn historical_data_and_delete_files_are_checked_in_both_directions_before_listing() {
    let result = Fixture::new();
    let view = location("s3://warehouse/mv/v1.json");
    let empty = result.table(result.base(true), "metadata/initial.json");
    let active = table_with_empty_manifest_list(&result).await;
    result.write("external/live.parquet", b"x", EARLY);
    for deletes in [false, true] {
        let state = Fixture::new();
        state.write("bait", b"x", EARLY);
        let retained = history(&state, result.path("external/live.parquet"), deletes).await;
        for (fixture, table, peer) in [
            (&result, &empty, &retained),
            (&result, &active, &retained),
            (&state, &retained, &active),
        ] {
            let (error, _) = assert_preflight_failure(fixture, table, Some(peer), &view).await;
            assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        }
        assert!(result.exists("external/live.parquet") && state.exists("bait"));
    }
}

#[tokio::test]
async fn metadata_logs_manifests_and_statistics_cannot_cross_the_peer_root() {
    let result = Fixture::new();
    let state = Fixture::new();
    let view = location("s3://warehouse/mv/v1.json");
    let active = table_with_empty_manifest_list(&result).await;
    let base = table_with_empty_manifest_list(&state).await;
    let crossing = result.path("retained");
    let metadata = base.metadata();
    let previous = metadata
        .clone()
        .into_builder(Some(crossing.clone()))
        .set_properties(std::collections::HashMap::from([(
            "a".to_string(),
            "b".to_string(),
        )]))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let statistics = metadata
        .clone()
        .into_builder(None)
        .set_statistics(StatisticsFile {
            snapshot_id: 1,
            statistics_path: crossing.clone(),
            file_size_in_bytes: 1,
            file_footer_size_in_bytes: 1,
            key_metadata: None,
            blob_metadata: vec![],
        })
        .build()
        .unwrap()
        .metadata;
    let partition = metadata
        .clone()
        .into_builder(None)
        .set_partition_statistics(PartitionStatisticsFile {
            snapshot_id: 1,
            statistics_path: crossing.clone(),
            file_size_in_bytes: 1,
        })
        .build()
        .unwrap()
        .metadata;
    let list = metadata
        .clone()
        .into_builder(None)
        .add_snapshot(snapshot(2, crossing.clone()))
        .unwrap()
        .set_ref("main", reference(2))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    for table in [
        state.table(metadata.clone(), &crossing),
        state.table(previous, "metadata/current.json"),
        state.table(statistics, "metadata/current.json"),
        state.table(partition, "metadata/current.json"),
        state.table(list, "metadata/current.json"),
    ] {
        let (error, _) = assert_preflight_failure(&result, &active, Some(&table), &view).await;
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }

    let mut writer = ManifestWriterBuilder::new(
        result.io().new_output(crossing).unwrap(),
        Some(2),
        metadata.current_schema().clone(),
        metadata.default_partition_spec().as_ref().clone(),
    )
    .build_v2_data();
    writer
        .add_file(data_file(state.path("data/live"), DataContentType::Data), 2)
        .unwrap();
    let list = "metadata/snap-2.avro";
    state
        .manifest_list(list, 2, vec![writer.write_manifest_file().await.unwrap()])
        .await;
    let peer = state.table(
        metadata
            .clone()
            .into_builder(None)
            .add_snapshot(snapshot(2, state.path(list)))
            .unwrap()
            .set_ref("main", reference(2))
            .unwrap()
            .build()
            .unwrap()
            .metadata,
        "metadata/current.json",
    );
    let (error, _) = assert_preflight_failure(&result, &active, Some(&peer), &view).await;
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
}

#[tokio::test]
async fn missing_manifest_after_peer_preflight_leaves_both_tables_untouched() {
    let result = Fixture::new();
    let state = Fixture::new();
    let peer = table_with_empty_manifest_list(&state).await;
    state.write("bait", b"x", EARLY);
    let table = history(&result, result.path("data/live"), false).await;
    std::fs::remove_file(result.table_root.join("metadata/old.avro")).unwrap();
    let view = location("s3://warehouse/mv/v1.json");
    let (error, requests) = assert_preflight_failure(&result, &table, Some(&peer), &view).await;
    assert_eq!(error.failure_fact().reason(), ICEBERG_INVALID_METADATA);
    assert!(
        requests
            .iter()
            .any(|r| r.operation == "read" && r.path == state.path("metadata/snap-1.avro"))
    );
    assert!(state.exists("bait"));
}

#[tokio::test]
async fn peer_preflight_is_not_counted_and_each_step_checks_current_locations() {
    let result = Fixture::new();
    let state = Fixture::new();
    let view = location("s3://warehouse/mv/v1.json");
    let table = table_with_empty_manifest_list(&result).await;
    let peer = history(&state, state.path("data/live"), false).await;
    let id = object_id(&peer);
    result.write("bait", b"x", EARLY);
    result.write("equal", b"x", CUTOFF);
    let metrics = result
        .scan()
        .execute(
            &table,
            &object_id(&table),
            CUTOFF,
            Some(MvCleanup {
                view_metadata: &view,
                peer: Some((&peer, &id)),
            }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!((metrics.processed_manifests, metrics.active_files), (0, 2));
    assert_eq!((metrics.deleted_files, metrics.deleted_bytes), (1, 1));
    assert!(!result.exists("bait") && result.exists("equal"));

    let changed = peer
        .metadata()
        .clone()
        .into_builder(None)
        .set_properties(std::collections::HashMap::from([(
            "write.data.path".into(),
            result.path("external"),
        )]))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let changed = state.table(changed, "metadata/new.json");
    assert_eq!(id, object_id(&changed));
    let (error, _) = assert_preflight_failure(&state, &changed, Some(&table), &view).await;
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(result.deletions.counts(), (1, 1));
}

#[tokio::test]
async fn only_the_table_with_a_snapshot_lists_and_deletes_candidates() {
    let result = Fixture::new();
    let state = Fixture::new();
    let view = location("s3://warehouse/mv/v1.json");
    let empty = result.table(result.base(true), "metadata/initial.json");
    let active = table_with_empty_manifest_list(&state).await;
    result.write("old", b"r", EARLY);
    state.write("old", b"state", EARLY);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let output = crate::fs_io::TEST_STORAGE_REQUESTS
        .scope(requests.clone(), async {
            result
                .scan()
                .execute(
                    &empty,
                    &object_id(&empty),
                    CUTOFF,
                    Some(MvCleanup {
                        view_metadata: &view,
                        peer: Some((&active, &object_id(&active))),
                    }),
                )
                .await
        })
        .await
        .unwrap();
    assert!(output.is_none());
    assert!(
        requests
            .lock()
            .unwrap()
            .iter()
            .all(|r| r.operation != "orphan_list")
    );
    let metrics = state
        .scan()
        .execute(
            &active,
            &object_id(&active),
            CUTOFF,
            Some(MvCleanup {
                view_metadata: &view,
                peer: Some((&empty, &object_id(&empty))),
            }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!((metrics.deleted_files, metrics.deleted_bytes), (1, 5));
    assert!(result.exists("old") && !state.exists("old"));
}

#[tokio::test]
async fn a_replaced_peer_refuses_cleanup_and_a_later_cut_preserves_confirmed_deletes() {
    let mut result = Fixture::new();
    let state = Fixture::new();
    let gate = Arc::new(crate::catalog::publication_send::test_authority::Gate::default());
    result.context = result
        .context
        .with_statement_publication(Some(gate.clone()));
    let view = location("s3://warehouse/mv/v1.json");
    let table = table_with_empty_manifest_list(&result).await;
    let peer = table_with_empty_manifest_list(&state).await;
    result.write("a", b"x", EARLY);
    result.write("b", b"x", EARLY);
    let error = result
        .scan()
        .execute(
            &table,
            &object_id(&table),
            CUTOFF,
            Some(MvCleanup {
                view_metadata: &view,
                peer: Some((&peer, &object_id(&table))),
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.table_object_binding_failure(),
        Some(novarocks_connector_types::ConnectorTableObjectBindingFailure::Replaced)
    );
    assert_eq!(gate.counts(), (0, 0));
    gate.close_after_confirmation();
    let error = result
        .scan()
        .execute(
            &table,
            &object_id(&table),
            CUTOFF,
            Some(MvCleanup {
                view_metadata: &view,
                peer: Some((&peer, &object_id(&peer))),
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Cancelled);
    assert_eq!(gate.counts(), (1, 1));
    assert_eq!(result.deletions.counts(), (1, 1));
    assert_eq!(
        result.deletions.publication_fact(),
        (Some(LakePublicationDisposition::KnownCommitted), true)
    );
    assert_ne!(result.exists("a"), result.exists("b"));
}
