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

mod fixtures;
mod reachability;

use super::*;
use crate::iceberg::spec::{
    ManifestListWriter, NestedField, Operation, PartitionSpec, PrimitiveType, Schema, SortOrder,
    Summary, TableMetadataBuilder, Type,
};
use std::sync::Arc;
use std::time::Duration;

pub(super) fn metadata() -> TableMetadata {
    let metadata = TableMetadataBuilder::new(
        Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap(),
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        "memory://gc/table".into(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let mut historical = serde_json::to_value(metadata).unwrap();
    historical["last-updated-ms"] = serde_json::json!(0);
    serde_json::from_value(historical).unwrap()
}
async fn snapshot(io: &FileIO, id: i64, path: &str) -> Snapshot {
    let output = io.new_output(path).unwrap().writer().await.unwrap();
    ManifestListWriter::v2(output, id, None, id)
        .close()
        .await
        .unwrap();
    Snapshot::builder()
        .with_snapshot_id(id)
        .with_sequence_number(id)
        .with_timestamp_ms(id * 1000)
        .with_manifest_list(path.to_owned())
        .with_schema_id(0)
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .build()
}
#[tokio::test]
async fn complete_roots_include_unreferenced_history_and_cache_survives_rollback() {
    let io = FileIO::new_with_memory();
    let first = snapshot(&io, 1, "memory://gc/old.avro").await;
    let second = snapshot(&io, 2, "memory://gc/new.avro").await;
    let mut metadata = metadata()
        .into_builder(None)
        .add_snapshot(first.clone())
        .unwrap()
        .add_snapshot(second.clone())
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    assert!(metadata.refs().is_empty());
    let mut cache = ScanCache::default();
    let roots = cache.metadata(&metadata, &io).await.unwrap();
    assert_eq!(
        roots.paths,
        BTreeSet::from([
            first.manifest_list().to_owned(),
            second.manifest_list().to_owned()
        ])
    );
    assert_eq!(cache.list_reads, 2);
    // Reappearing old roots are covered by exact identity, never ID order.
    let complete = metadata.clone();
    metadata = metadata
        .into_builder(None)
        .remove_snapshots(&[2])
        .build()
        .unwrap()
        .metadata;
    cache.metadata(&metadata, &io).await.unwrap();
    assert_eq!(cache.list_reads, 2);
    metadata = complete;
    cache.metadata(&metadata, &io).await.unwrap();
    assert_eq!(cache.list_reads, 2);
    assert_eq!(cache.roots.len(), 2);
}
#[tokio::test]
async fn partial_or_failed_root_never_registers_completed_coverage() {
    let io = FileIO::new_with_memory();
    let good = snapshot(&io, 1, "memory://gc/valid.avro").await;
    let missing = Snapshot::builder()
        .with_snapshot_id(2)
        .with_sequence_number(2)
        .with_timestamp_ms(2000)
        .with_manifest_list("memory://gc/missing.avro")
        .with_schema_id(0)
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .build();
    let mut cache = ScanCache::default();
    cache.snapshot(&good, FormatVersion::V2, &io).await.unwrap();
    assert!(
        cache
            .snapshot(&missing, FormatVersion::V2, &io)
            .await
            .is_err()
    );
    assert_eq!(cache.roots.len(), 1);
    assert!(!cache.lists.contains_key(missing.manifest_list()));
}
#[test]
fn unmatched_304_cannot_create_or_refresh_a_complete_view() {
    let mut view = None;
    assert!(
        accept_complete_load(&mut view, CatalogMetadataLoad::NotModified, Instant::now()).is_err()
    );
    accept_complete_load(
        &mut view,
        CatalogMetadataLoad::Complete {
            base: Box::new(CatalogCommitBase {
                metadata: metadata(),
                metadata_location: "memory://gc/v1.json".into(),
            }),
            validator: None,
        },
        Instant::now(),
    )
    .unwrap();
    let original = view.as_ref().unwrap().requested;
    assert!(
        accept_complete_load(&mut view, CatalogMetadataLoad::NotModified, Instant::now()).is_err()
    );
    assert_eq!(view.as_ref().unwrap().requested, original);
}
async fn audit_fixture(io: &FileIO) -> (FreshView, CommitProof, String, String) {
    let before_path = "memory://gc/before.json";
    let actual_path = "memory://gc/actual.json";
    let latest_path = "memory://gc/later.json";
    let root = snapshot(io, 1, "memory://gc/lost-root.avro").await;
    let before = metadata()
        .into_builder(None)
        .add_snapshot(root)
        .unwrap()
        .set_ref(
            "lost",
            crate::iceberg::spec::SnapshotReference::new(
                1,
                crate::iceberg::spec::SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                },
            ),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let mut before_json = serde_json::to_value(&before).unwrap();
    before_json["statistics"] = serde_json::json!([{"snapshot-id":1,"statistics-path":"memory://gc/lost-stats.puffin","file-size-in-bytes":200,"file-footer-size-in-bytes":100,"blob-metadata":[]}]);
    before_json["partition-statistics"] = serde_json::json!([{"snapshot-id":1,"statistics-path":"memory://gc/lost-partition.parquet","file-size-in-bytes":200}]);
    io.new_output(before_path)
        .unwrap()
        .write(serde_json::to_vec(&before_json).unwrap().into())
        .await
        .unwrap();
    let actual = before
        .clone()
        .into_builder(Some(before_path.into()))
        .remove_snapshots(&[1])
        .set_properties(HashMap::from([(MARKER.into(), "exact-operation".into())]))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    io.new_output(actual_path)
        .unwrap()
        .write(serde_json::to_vec(&actual).unwrap().into())
        .await
        .unwrap();
    let latest = actual
        .clone()
        .into_builder(Some(actual_path.into()))
        .set_properties(HashMap::from([("later-property".into(), "later".into())]))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let mut proof = CommitProof::applied(None).with_table_uuid(latest.uuid().to_string());
    proof.metadata_location = Some(Arc::from(latest_path));
    proof.metadata_predecessor = MetadataPredecessorObservation::Candidate {
        location: actual_path.into(),
        timestamp_ms: actual.last_updated_ms(),
    };
    (
        FreshView {
            base: CatalogCommitBase {
                metadata: latest,
                metadata_location: latest_path.into(),
            },
            validator: None,
            requested: Instant::now(),
        },
        proof,
        before_path.into(),
        "memory://gc/lost-root.avro".into(),
    )
}
#[tokio::test]
async fn later_marker_response_walks_to_actual_introduction_and_protects_lost_ref_files() {
    let io = FileIO::new_with_memory();
    let (view, proof, _, root) = audit_fixture(&io).await;
    let mut cache = ScanCache::default();
    let (protected, lost) = audit_predecessor(
        &view,
        "exact-operation",
        &proof,
        &BTreeSet::new(),
        &io,
        &mut cache,
    )
    .await
    .unwrap();
    assert_eq!(
        protected.paths,
        BTreeSet::from([
            root.clone(),
            "memory://gc/lost-stats.puffin".into(),
            "memory://gc/lost-partition.parquet".into()
        ])
    );
    assert_eq!(
        lost,
        vec![format!("lost: snapshot=1, manifest-list={root}")]
    );
    assert_eq!(cache.list_reads, 1);
    // An explicit removal is not a lost ref and needs no protection scan.
    let (protected, lost) = audit_predecessor(
        &view,
        "exact-operation",
        &proof,
        &BTreeSet::from(["lost".into()]),
        &io,
        &mut cache,
    )
    .await
    .unwrap();
    assert!(protected.paths.is_empty());
    assert!(lost.is_empty());
    assert_eq!(cache.list_reads, 1);
}
#[tokio::test]
async fn exact_response_hint_survives_later_log_truncation_but_missing_actual_predecessor_fails_closed()
 {
    let io = FileIO::new_with_memory();
    let (mut view, proof, before, root) = audit_fixture(&io).await;
    let mut document = serde_json::to_value(&view.base.metadata).unwrap();
    document["metadata-log"] = serde_json::json!([]);
    view.base.metadata = serde_json::from_value(document).unwrap();
    let (protected, _) = audit_predecessor(
        &view,
        "exact-operation",
        &proof,
        &BTreeSet::new(),
        &io,
        &mut ScanCache::default(),
    )
    .await
    .unwrap();
    assert!(protected.paths.contains(&root));
    io.delete(&before).await.unwrap();
    let error = audit_predecessor(
        &view,
        "exact-operation",
        &proof,
        &BTreeSet::new(),
        &io,
        &mut ScanCache::default(),
    )
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains("predecessor_unavailable"));
}
#[test]
fn minimal_history_parser_keeps_only_last_link_and_rejects_duplicate_roots() {
    let uuid = uuid::Uuid::new_v4();
    let mut document = serde_json::json!({"table-uuid":uuid,"format-version":2,"last-updated-ms":3,"metadata-log":[{"metadata-file":"one","timestamp-ms":1},{"metadata-file":"two","timestamp-ms":2}],"snapshots":[],"refs":{},"schemas":"ignored large unrelated body","properties":{"irrelevant":{"large":"ignored"},MARKER:"exact"}});
    let parsed: AuditDocument = serde_json::from_value(document.clone()).unwrap();
    let checked = parsed.checked().unwrap();
    assert_eq!(checked.cursor.previous.unwrap().metadata_file, "two");
    assert_eq!(checked.cursor.marker.as_deref(), Some("exact"));
    document["snapshots"] = serde_json::json!([{"snapshot-id":7,"manifest-list":"one"},{"snapshot-id":7,"manifest-list":"two"}]);
    assert!(
        serde_json::from_value::<AuditDocument>(document)
            .unwrap()
            .checked()
            .is_err()
    );
}
#[tokio::test]
async fn owned_delete_ack_is_recorded_before_stop_wrapper_returns_and_no_work_detaches() {
    use crate::catalog::listing_admission::ListingAdmission;
    let stop = novarocks_resource_api::stop::StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(5),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let (exited_tx, mut exited_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut report = ReclamationReport {
            candidates: 2,
            pending: 2,
            ..Default::default()
        };
        let result = ListingAdmission::default()
            .run_wait_for_exit(&context, async {
                started_tx.send(()).unwrap();
                release_rx.await.unwrap();
                record_delete_result(&mut report, Ok(()));
                Ok(())
            })
            .await;
        exited_tx.send(()).unwrap();
        (result, report)
    });
    started_rx.await.unwrap();
    stop.request_stop();
    tokio::task::yield_now().await;
    assert!(matches!(
        exited_rx.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    release_tx.send(()).unwrap();
    let (result, report) = task.await.unwrap();
    assert_eq!(result.unwrap_err().kind(), ConnectorErrorKind::Cancelled);
    assert_eq!(report.deleted, 1);
    assert_eq!(report.pending, 1);
    assert_eq!(report.failed, 0);
}
#[test]
fn early_failure_preserves_lost_ref_locations_and_actual_progress() {
    let report = ReclamationReport {
        candidates: 7,
        deleted: 1,
        pending: 4,
        protected: 2,
        audit_complete: true,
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
#[test]
fn reclamation_and_predecessor_read_preserve_typed_stop_deadline_and_permission() {
    for kind in [
        ConnectorErrorKind::Cancelled,
        ConnectorErrorKind::DeadlineExceeded,
        ConnectorErrorKind::PermissionDenied,
    ] {
        let make = || {
            crate::iceberg::Error::new(crate::iceberg::ErrorKind::Unexpected, "file read failed")
                .with_source(ConnectorError::new(kind, "typed source"))
        };
        assert_eq!(iceberg_error(make()).kind(), kind);
        let predecessor = predecessor_read_error(make());
        assert_eq!(predecessor.kind(), kind);
        assert!(predecessor.to_string().contains("predecessor_unavailable"));
    }
    assert_eq!(
        object_error(crate::opendal::Error::new(
            crate::opendal::ErrorKind::PermissionDenied,
            "denied"
        ))
        .kind(),
        ConnectorErrorKind::PermissionDenied
    );
}
#[test]
fn candidate_and_live_dv_associations_protect_the_whole_puffin_monotonically() {
    let candidates = Reachability {
        dv: BTreeMap::from([(
            "shared.puffin".into(),
            BTreeSet::from(["live.parquet".into(), "dead.parquet".into()]),
        )]),
        ..Default::default()
    };
    let mut live = Reachability {
        data: BTreeSet::from(["live.parquet".into()]),
        ..Default::default()
    };
    protect_half_references(&candidates, &mut live);
    assert!(live.paths.contains("shared.puffin"));
    live.data.clear();
    protect_half_references(&candidates, &mut live);
    assert!(live.paths.contains("shared.puffin"));
}
#[test]
fn exact_object_identity_includes_version_etag_size_and_mtime() {
    let original = ExactObject {
        version: Some("v1".into()),
        etag: Some("one".into()),
        size: 42,
        mtime_ms: 1000,
    };
    let mut replaced = original.clone();
    replaced.version = Some("v2".into());
    assert_ne!(original, replaced);
    let mut replaced = original.clone();
    replaced.etag = Some("two".into());
    assert_ne!(original, replaced);
    let mut replaced = original.clone();
    replaced.size += 1;
    assert_ne!(original, replaced);
    let mut replaced = original.clone();
    replaced.mtime_ms += 1;
    assert_ne!(original, replaced);
}
#[test]
fn delete_freshness_uses_request_start_and_includes_wait_and_scan_time() {
    let started = Instant::now();
    let window = Duration::from_secs(60);
    assert!(!refresh_due(started, started + window, window));
    assert!(refresh_due(
        started,
        started + window + Duration::from_nanos(1),
        window
    ));
}
