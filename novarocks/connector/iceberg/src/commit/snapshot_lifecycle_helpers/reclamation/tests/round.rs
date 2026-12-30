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

use super::super::*;
use super::metadata;
use crate::access_binding::IcebergReadBinding;
use crate::catalog::publication_send::test_authority::Gate;
use crate::iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, ManifestListWriter, ManifestWriterBuilder,
    Operation, Snapshot, SnapshotReference, SnapshotRetention, Struct, Summary,
};
use crate::rest_protocol::test_server::{Reply, Script, TestServer};
use bytes::Bytes;
use novarocks_resource_api::stop::StopSource;
use std::sync::Arc;

struct Fixture {
    dir: tempfile::TempDir,
    server: TestServer,
    owner: IcebergMetadataContext,
    retention: RetentionPlan,
    proof: CommitProof,
    stop: StopSource,
    original: ConnectorRequestContext,
    gate: Gate,
}

#[derive(Clone, Copy)]
enum Current {
    Normal,
    Disabled,
    Replaced,
    Unavailable,
    MissingList,
    MissingManifest,
    LateTag,
    Reregistered,
}

impl Fixture {
    async fn new(current: Current) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = url::Url::from_directory_path(std::fs::canonicalize(dir.path()).unwrap())
            .unwrap()
            .to_string();
        let handle = tokio::runtime::Handle::current();
        let binding = IcebergReadBinding::new(
            None,
            novarocks_fs::FsAccessResolver::new(),
            Arc::new(novarocks_fs::TokioFileIoRuntime::new(handle.clone())),
            novarocks_fs::TokioRefreshExecutor::shared(handle.clone()),
            Arc::new(novarocks_fs::TokioFileIoSpawner::new(handle.clone())),
        );
        let original_io = FileIO::new_with_fs();
        // Retired manifests use the production writer's close metadata. Keep
        // the original SDK FileIO for the read/delete and missing-path oracles.
        let writer_io = crate::fs_io::build_file_io_for_location(&root, binding.clone());
        let mut base = metadata();
        let mut json = serde_json::to_value(base).unwrap();
        json["location"] = serde_json::json!(root.trim_end_matches('/'));
        base = serde_json::from_value(json).unwrap();
        let data = (0..4)
            .map(|i| format!("{root}data-{i}.parquet"))
            .collect::<Vec<_>>();
        let mut manifests = Vec::new();
        let group = 0;
        {
            let mut writer = ManifestWriterBuilder::new(
                writer_io
                    .new_output(format!("{root}retired-{group}.avro"))
                    .unwrap(),
                Some(1),
                base.current_schema().clone(),
                base.default_partition_spec().as_ref().clone(),
            )
            .build_v2_data();
            for path in &data {
                original_io
                    .new_output(path)
                    .unwrap()
                    .write(Bytes::from_static(b"x"))
                    .await
                    .unwrap();
                writer
                    .add_existing_file(
                        DataFileBuilder::default()
                            .content(DataContentType::Data)
                            .file_path(path.clone())
                            .file_format(DataFileFormat::Parquet)
                            .partition(Struct::empty())
                            .partition_spec_id(0)
                            .record_count(1)
                            .file_size_in_bytes(1)
                            .build()
                            .unwrap(),
                        1,
                        1,
                        Some(1),
                    )
                    .unwrap();
            }
            let manifest = writer.write_manifest_file().await.unwrap();
            let path = dir.path().join(format!("retired-{group}.avro"));
            let stored = std::fs::metadata(&path).unwrap().len();
            let actual = std::fs::read(&path).unwrap();
            assert!(
                stored > 0,
                "Retired manifest must contain actual Avro bytes"
            );
            assert_eq!(u64::try_from(manifest.manifest_length).unwrap(), stored);
            assert_eq!(stored, u64::try_from(actual.len()).unwrap());
            manifests.push(manifest);
        }
        let retired_list = format!("{root}retired-list.avro");
        let mut list = ManifestListWriter::v2(
            original_io
                .new_output(&retired_list)
                .unwrap()
                .writer()
                .await
                .unwrap(),
            1,
            None,
            1,
        );
        let mut missing = manifests[0].clone();
        list.add_manifests(manifests.into_iter()).unwrap();
        list.close().await.unwrap();
        let live_list = format!("{root}live-list.avro");
        let mut live = ManifestListWriter::v2(
            original_io
                .new_output(&live_list)
                .unwrap()
                .writer()
                .await
                .unwrap(),
            2,
            Some(1),
            2,
        );
        if matches!(current, Current::MissingManifest) {
            missing.manifest_path = format!("{root}missing.avro");
            missing.added_snapshot_id = 2;
            live.add_manifests(std::iter::once(missing)).unwrap();
        }
        live.close().await.unwrap();
        let snap = |id, parent, path: String| {
            Snapshot::builder()
                .with_snapshot_id(id)
                .with_parent_snapshot_id(parent)
                .with_sequence_number(id)
                .with_timestamp_ms(id * 1000)
                .with_manifest_list(path)
                .with_schema_id(0)
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .build()
        };
        let before = base
            .into_builder(None)
            .add_snapshot(snap(1, None, retired_list.clone()))
            .unwrap()
            .add_snapshot(snap(2, Some(1), live_list))
            .unwrap()
            .set_ref(
                "main",
                SnapshotReference::new(2, SnapshotRetention::branch(None, None, None)),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let retention =
            RetentionPlan::compute_execute(&before, 10000, 9000, 1, Default::default()).unwrap();
        assert_eq!(
            retention
                .removed_snapshots
                .iter()
                .map(Snapshot::snapshot_id)
                .collect::<Vec<_>>(),
            vec![1]
        );
        let before_path = format!("{root}before.json");
        let mut predecessor = serde_json::to_value(&before).unwrap();
        if matches!(current, Current::LateTag) {
            predecessor["refs"]["late_tag"] = serde_json::json!({"snapshot-id":1,"type":"tag"});
            predecessor["statistics"] = serde_json::json!([{"snapshot-id": 1, "statistics-path":format!("{root}tag.puffin")}]);
        }
        let mut body = serde_json::to_vec(&predecessor).unwrap();
        if matches!(current, Current::LateTag) {
            use std::io::Write;
            let mut gzip =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            gzip.write_all(&body).unwrap();
            body = gzip.finish().unwrap();
        }
        original_io
            .new_output(&before_path)
            .unwrap()
            .write(body.into())
            .await
            .unwrap();
        let actual = before
            .clone()
            .into_builder(Some(before_path.clone()))
            .remove_snapshots(&[1])
            .set_properties(HashMap::from([(
                MARKER.to_owned(),
                "exact-operation".to_owned(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let actual_path = format!("{root}actual.json");
        original_io
            .new_output(&actual_path)
            .unwrap()
            .write(serde_json::to_vec(&actual).unwrap().into())
            .await
            .unwrap();
        let mut response = serde_json::json!({"metadata-location":actual_path,"metadata":actual});
        match current {
            Current::Disabled => {
                response["metadata"]["properties"]["gc.enabled"] = serde_json::json!("false")
            }
            Current::Replaced => {
                response["metadata"]["table-uuid"] =
                    serde_json::json!("00000000-0000-4000-8000-000000000003")
            }
            Current::MissingList => {
                std::fs::remove_file(dir.path().join("live-list.avro")).unwrap()
            }
            Current::Reregistered => {
                response["metadata"]["snapshots"] = predecessor["snapshots"].clone();
            }
            _ => {}
        }
        let server = TestServer::start(
            Script::new()
                .on("GET", "/v1/config", Reply::config(&[], &[], None))
                .on_fn("GET", "/v1/namespaces/db/tables/t", move |_, _| {
                    if matches!(current, Current::Unavailable) {
                        Reply::status(403)
                    } else {
                        Reply::json(200, &response)
                    }
                }),
        );
        let configuration = crate::catalog_config::parse_catalog_configuration(
            "gc",
            &[
                ("iceberg.catalog.type".into(), "rest".into()),
                ("iceberg.catalog.uri".into(), server.url()),
                ("iceberg.catalog.warehouse".into(), root.clone()),
            ],
        )
        .unwrap();
        let owner = IcebergMetadataContext::try_new(
            crate::catalog_control::IcebergCatalogControlState::new(configuration),
            crate::resources::IcebergMetadataResources::new(binding, handle),
        )
        .unwrap();
        let mut proof = CommitProof::applied(None).with_table_uuid(actual.uuid().to_string());
        proof.metadata_location = Some(Arc::from(actual_path));
        proof.metadata_predecessor = MetadataPredecessorObservation::Candidate {
            location: before_path,
            timestamp_ms: before.last_updated_ms(),
        };
        let stop = StopSource::new();
        let original = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(3600),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let gate = Gate::default();
        let original = original.with_statement_publication(Some(Arc::new(gate.clone())));
        Self {
            dir,
            server,
            owner,
            retention,
            proof,
            stop,
            original,
            gate,
        }
    }
    async fn run(&self) -> ReclamationReport {
        reclaim(
            &self.owner,
            CatalogTableName::new("db", "t"),
            &self.retention,
            "exact-operation",
            &self.proof,
            &self.original,
        )
        .await
    }
    fn retired_files(&self) -> usize {
        [
            "data-0.parquet",
            "data-1.parquet",
            "data-2.parquet",
            "data-3.parquet",
            "retired-0.avro",
            "retired-list.avro",
        ]
        .iter()
        .filter(|p| self.dir.path().join(p).exists())
        .count()
    }
}

#[tokio::test]
async fn one_current_load_protects_reregistered_history_and_never_opens_empty_publication() {
    let f = Fixture::new(Current::Reregistered).await;
    let report = f.run().await;
    assert!(report.failure.is_none(), "{report:?}");
    assert_eq!(f.server.count("GET", "/v1/namespaces/db/tables/t"), 1);
    assert_eq!(f.retired_files(), 6);
    assert_eq!(f.gate.counts(), (0, 0));
}

#[tokio::test]
async fn original_deadline_covers_read_and_deletion_of_exclusive_files() {
    let f = Fixture::new(Current::Normal).await;
    let report = f.run().await;
    assert!(report.failure.is_none(), "{report:?}");
    assert_eq!(f.server.count("GET", "/v1/namespaces/db/tables/t"), 1);
    assert_eq!(report.list_reads, 2);
    assert_eq!(report.manifest_reads, 1);
    assert_eq!(f.retired_files(), 0);
    assert!(f.dir.path().join("live-list.avro").exists());
    assert_eq!(f.gate.counts(), (1, 6));
    assert_eq!(report.deleted.total(), 6);
    assert_eq!(report.read_deadline, Some(f.original.deadline()));
    assert_eq!(report.delete_deadline, Some(f.original.deadline()));
}

#[tokio::test]
async fn missing_rest_predecessor_withholds_all_deletes() {
    let f = Fixture::new(Current::Normal).await;
    std::fs::remove_file(f.dir.path().join("before.json")).unwrap();
    let report = f.run().await;
    assert!(report.failure.is_some());
    assert_eq!(f.retired_files(), 6);
    assert_eq!(f.gate.counts(), (0, 0));
}

#[tokio::test]
async fn invalid_current_metadata_or_missing_live_list_prevents_all_deletes() {
    for current in [
        Current::Disabled,
        Current::Replaced,
        Current::Unavailable,
        Current::MissingList,
    ] {
        let f = Fixture::new(current).await;
        let report = f.run().await;
        assert!(report.failure.is_some(), "{report:?}");
        assert_eq!(f.server.count("GET", "/v1/namespaces/db/tables/t"), 1);
        assert_eq!(f.gate.counts(), (0, 0));
        assert_eq!(f.retired_files(), 6);
    }
}

#[tokio::test]
async fn missing_live_manifest_withholds_content_but_reclaims_exclusive_metadata() {
    let f = Fixture::new(Current::MissingManifest).await;
    let report = f.run().await;
    assert!(report.failure.is_some(), "{report:?}");
    assert_eq!(report.unprocessed, 4);
    assert_eq!(report.deleted.total(), 2);
    assert_eq!(f.retired_files(), 4);
    for i in 0..4 {
        assert!(f.dir.path().join(format!("data-{i}.parquet")).exists());
    }
    assert_eq!(f.gate.counts(), (1, 2));
}

#[tokio::test]
async fn a_lost_tag_in_a_gzip_predecessor_protects_its_files_while_unrelated_statistics_are_deleted()
 {
    let mut f = Fixture::new(Current::LateTag).await;
    // The table root is canonical, and a temporary directory can be a symlink.
    let root = std::fs::canonicalize(f.dir.path()).unwrap();
    for name in ["tag.puffin", "other.puffin"] {
        let path = root.join(name);
        std::fs::write(&path, b"unused").unwrap();
        let uri = url::Url::from_file_path(&path).unwrap().to_string();
        f.retention
            .removed_statistics
            .insert(uri, FormatHint::Puffin);
    }
    let report = f.run().await;
    assert!(
        report
            .diagnostic_failure()
            .unwrap()
            .to_string()
            .contains("late_tag"),
        "{report:?}"
    );
    assert_eq!(f.retired_files(), 6);
    assert!(f.dir.path().join("tag.puffin").exists());
    assert!(!f.dir.path().join("other.puffin").exists());
    assert_eq!(report.deleted.statistics, 1);
    assert_eq!(f.gate.counts(), (1, 1));
}

#[tokio::test]
async fn cancelled_statement_never_opens_a_delete() {
    let f = Fixture::new(Current::Normal).await;
    f.stop.request_stop();
    assert_eq!(
        f.run().await.failure.unwrap().kind(),
        ConnectorErrorKind::Cancelled
    );
    assert_eq!(f.gate.counts(), (0, 0));
    assert_eq!(f.retired_files(), 6);
}
#[test]
fn early_failure_preserves_lost_ref_locations_and_actual_progress() {
    let report = ReclamationReport {
        candidates: FileCounts {
            content: 5,
            ..Default::default()
        },
        deleted: FileCounts {
            content: 1,
            ..Default::default()
        },
        lost_refs: vec!["lost: snapshot=9, manifest-list=memory://gc/recover.avro".into()],
        failure: Some(ConnectorError::new(
            ConnectorErrorKind::DeadlineExceeded,
            "later object timed out",
        )),
        ..Default::default()
    };
    let diagnostic = report.diagnostic_failure().unwrap();
    assert_eq!(diagnostic.kind(), ConnectorErrorKind::DeadlineExceeded);
    let text = diagnostic.to_string();
    assert!(text.contains("later object timed out"));
    assert!(text.contains("snapshot=9"));
    assert!(text.contains("memory://gc/recover.avro"));
    assert!(text.contains("deleted=1"));
    assert!(text.contains("pending=4"));
}
