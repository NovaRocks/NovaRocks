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
use crate::iceberg::spec::Snapshot;
use crate::iceberg::spec::{
    ManifestListWriter, NestedField, Operation, PartitionSpec, PrimitiveType, Schema, SortOrder,
    Summary, TableMetadataBuilder, Type,
};
use std::sync::Arc;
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
async fn audit_fixture(io: &FileIO) -> (CatalogCommitBase, CommitProof, String, String) {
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
        CatalogCommitBase {
            glue: None,
            metadata: latest,
            metadata_location: latest_path.into(),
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
    let (protected, lost) =
        audit_predecessor(&view, "exact-operation", &proof, &BTreeSet::new(), &io)
            .await
            .unwrap();
    assert_eq!(
        protected.statistics,
        BTreeSet::from([
            "memory://gc/lost-stats.puffin".into(),
            "memory://gc/lost-partition.parquet".into()
        ])
    );
    assert_eq!(
        lost,
        vec![format!("lost: snapshot=1, manifest-list={root}")]
    );
    assert_eq!(protected.snapshots[&1].0, root);
    // An explicit removal is not a lost ref and needs no protection scan.
    let (protected, lost) = audit_predecessor(
        &view,
        "exact-operation",
        &proof,
        &BTreeSet::from(["lost".into()]),
        &io,
    )
    .await
    .unwrap();
    assert!(protected.statistics.is_empty());
    assert!(lost.is_empty());
    assert!(protected.snapshots.is_empty());
}
#[tokio::test]
async fn exact_response_hint_survives_later_log_truncation_but_missing_actual_predecessor_fails_closed()
 {
    let io = FileIO::new_with_memory();
    let (mut view, proof, before, root) = audit_fixture(&io).await;
    let mut document = serde_json::to_value(&view.metadata).unwrap();
    document["metadata-log"] = serde_json::json!([]);
    view.metadata = serde_json::from_value(document).unwrap();
    let (protected, _) = audit_predecessor(&view, "exact-operation", &proof, &BTreeSet::new(), &io)
        .await
        .unwrap();
    assert!(protected.snapshots[&1].0 == root);
    io.delete(&before).await.unwrap();
    let error = audit_predecessor(&view, "exact-operation", &proof, &BTreeSet::new(), &io)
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
