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

use super::super::model::{FileChanges, OperationIntentParts, StartSnapshot, TableTarget};
use super::super::overwrite::preparer_tests::Fixture;
use super::*;
use crate::iceberg::spec::FormatVersion;
use crate::iceberg::{NamespaceIdent, TableIdent};
use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorDocumentVersion, ConnectorSlotName, ConnectorSlotValue, ConnectorSnapshotRecord,
    DocumentIdentity,
};
use novarocks_connector_types::ConnectorDocumentFormat;
use std::collections::BTreeMap;
fn intent(fixture: &Fixture, metadata: &TableMetadata) -> OperationIntent {
    intent_with_summary(fixture, metadata, BTreeMap::new())
}
fn intent_with_summary(
    fixture: &Fixture,
    metadata: &TableMetadata,
    summary: BTreeMap<String, String>,
) -> OperationIntent {
    OperationIntent::new(OperationIntentParts {
        target: TableTarget {
            ident: TableIdent::new(NamespaceIdent::new("db".into()), "t".into()),
            uuid: Some(metadata.uuid()),
        },
        target_ref: "main".into(),
        start: metadata.current_snapshot().map(|s| StartSnapshot {
            snapshot_id: s.snapshot_id(),
            sequence_number: s.sequence_number(),
        }),
        changes: FileChanges::default(),
        dependencies: Vec::new(),
        protocol: CommitProtocol::MvAlterProperties {
            slots: Default::default(),
        },
        shape: RequestShape::SnapshotProducing,
        summary,
        token: fixture.operation.token(),
    })
    .unwrap()
}
fn change() -> SlotChangePreparer {
    SlotChangePreparer {
        change: KeyedSlotChange {
            slots: BTreeMap::from([(
                ConnectorSlotName::try_new("novarocks.mv", "configuration").unwrap(),
                ConnectorSlotValue {
                    format: ConnectorDocumentFormat::try_new("novarocks.mv", "configuration", 1)
                        .unwrap(),
                    content: Bytes::from_static(b"same"),
                },
            )]),
        },
    }
}
#[tokio::test]
async fn slot_summary_cannot_introduce_an_unowned_document_record() {
    let fixture = Fixture::new();
    let base = fixture.metadata(FormatVersion::V3);
    let forged = intent_with_summary(
        &fixture,
        &base,
        BTreeMap::from([(
            "novarocks.doc.v2.record.novarocks.mv~publication".into(),
            "2.-.eA".into(),
        )]),
    );
    let attempt = fixture.operation.begin_attempt().unwrap();
    let mut engine = super::super::staging::StagingEngine::begin(
        super::super::staging::StagingBase::Existing {
            metadata: base,
            metadata_location: "file:///exact-base.json".into(),
        },
        &forged,
        &attempt,
    )
    .unwrap();
    assert!(engine.stage(&change()).await.is_err());
    assert!(engine.updates().is_empty());
    assert!(fixture.operation.artifacts().unwrap().is_empty());
}

#[tokio::test]
async fn first_slot_snapshot_is_empty_append_and_same_value_still_advances_main() {
    let fixture = Fixture::new();
    let base = fixture.metadata(FormatVersion::V3);
    let (first, request) = fixture
        .stage(base.clone(), &intent(&fixture, &base), &change())
        .await;
    let parent = first.current_snapshot().unwrap();
    assert_eq!(parent.summary().operation, Operation::Append);
    assert!(request.requirements().contains(
        &crate::iceberg::TableRequirement::RefSnapshotIdMatch {
            r#ref: "main".into(),
            snapshot_id: None
        }
    ));
    assert_eq!(
        parent
            .summary()
            .additional_properties
            .get("total-data-files")
            .map(String::as_str),
        Some("0")
    );
    let (second, request) = fixture
        .stage(first.clone(), &intent(&fixture, &first), &change())
        .await;
    let current = second.current_snapshot().unwrap();
    assert_ne!(current.snapshot_id(), parent.snapshot_id());
    assert_eq!(current.parent_snapshot_id(), Some(parent.snapshot_id()));
    assert_eq!(current.summary().operation, Operation::Replace);
    assert_ne!(current.manifest_list(), parent.manifest_list());
    let snapshot_updates = request
        .updates()
        .iter()
        .filter(|u| matches!(u, TableUpdate::AddSnapshot { .. }))
        .count();
    assert_eq!(snapshot_updates, 1);
    assert!(request.updates().iter().all(|u| matches!(
        u,
        TableUpdate::AddSnapshot { .. }
            | TableUpdate::SetSnapshotRef { .. }
            | TableUpdate::SetProperties { .. }
    )));
    let parsed = view::parse_properties(second.properties()).unwrap();
    let name = ConnectorSlotName::try_new("novarocks.mv", "configuration").unwrap();
    assert_eq!(parsed.slots[&name].writer, Some(current.snapshot_id()));
    assert_eq!(parsed.slots[&name].value, change().change.slots[&name]);
}
#[tokio::test]
async fn slot_change_carries_the_first_non_replace_publication_and_stops_at_reset() {
    let fixture = Fixture::new();
    let base = fixture.metadata(FormatVersion::V3);
    let (first, _) = fixture
        .stage(base.clone(), &intent(&fixture, &base), &change())
        .await;
    let (replacement, _) = fixture
        .stage(first.clone(), &intent(&fixture, &first), &change())
        .await;
    let version = ConnectorDocumentVersion::try_new(
        "novarocks.mv",
        "binding",
        ConnectorDocumentFormat::try_new("novarocks.mv", "binding", 1).unwrap(),
        vec![],
        Bytes::from_static(b"stable"),
    )
    .unwrap();
    let record = ConnectorSnapshotRecord {
        owner: "novarocks.mv".into(),
        name: "publication".into(),
        binding: Some(version.identity()),
        payload: Bytes::from_static(b"publication"),
    };
    let record_key = keys::record_key(&record.owner, &record.name);
    let frame = record::encode_record(&record).unwrap();
    let mut json = serde_json::to_value(&replacement).unwrap();
    json["properties"][keys::version_key(version.identity())] =
        envelope::encode_version(&version).unwrap().into();
    json["properties"][keys::root_key("novarocks.mv")] =
        DocumentIdentity::from_bytes([9; 32]).to_hex().into();
    let standard = r#"{"view-uuid":"00000000-0000-0000-0000-0000000000ff","view-version-id":1,"refresh-start-timestamp-ms":1,"source-states":[]}"#;
    for snapshot in json["snapshots"].as_array_mut().unwrap() {
        if snapshot["snapshot-id"].as_i64() == first.current_snapshot_id() {
            snapshot["summary"][&record_key] = frame.clone().into();
            snapshot["summary"][refresh_state::SUMMARY_KEY] = standard.into();
        }
        if snapshot["snapshot-id"].as_i64() == replacement.current_snapshot_id() {
            snapshot["summary"][&record_key] = "broken".into();
            snapshot["summary"][refresh_state::SUMMARY_KEY] = "broken".into();
            snapshot["summary"]
                .as_object_mut()
                .unwrap()
                .remove(SLOT_CHANGE_SNAPSHOT_SUMMARY_KEY);
        }
    }
    let bound: TableMetadata = serde_json::from_value(json.clone()).unwrap();
    let parent = first.current_snapshot_id().unwrap();
    let head = bound.current_snapshot_id().unwrap();
    assert_eq!(
        result_publication_path(&bound, || Ok(()))
            .unwrap()
            .protected(),
        BTreeSet::from([head, parent])
    );
    let mut missing = json.clone();
    missing["snapshots"]
        .as_array_mut()
        .unwrap()
        .retain(|snapshot| snapshot["snapshot-id"].as_i64() != Some(parent));
    missing["snapshot-log"]
        .as_array_mut()
        .unwrap()
        .retain(|snapshot| snapshot["snapshot-id"].as_i64() != Some(parent));
    let missing: TableMetadata = serde_json::from_value(missing).unwrap();
    assert!(
        result_publication_path(&missing, || Ok(()))
            .unwrap()
            .protected()
            .is_empty()
    );
    assert!(result_publication_path(&bound, || Err(invalid_publication("stopped"))).is_err());
    let changed = ConnectorDocumentVersion::try_new(
        "novarocks.mv",
        "binding",
        version.format().clone(),
        vec![],
        Bytes::from_static(b"changed"),
    )
    .unwrap();
    json["properties"][keys::version_key(changed.identity())] =
        envelope::encode_version(&changed).unwrap().into();
    json["properties"][keys::root_key("novarocks.mv")] = changed.identity().to_hex().into();
    let newer: TableMetadata = serde_json::from_value(json).unwrap();
    let carried = carry_for_rewrite(&newer, || Ok(()), true).unwrap();
    assert!(!carried.summary.contains_key(&record_key));
    for binding in [changed.identity(), version.identity()] {
        assert!(carried.properties.contains_key(&keys::version_key(binding)));
    }
    assert!(
        !carried
            .properties
            .contains_key(&keys::root_key("novarocks.mv"))
    );
    let (after, request) = fixture
        .stage(bound.clone(), &intent(&fixture, &bound), &change())
        .await;
    let summary = &after
        .current_snapshot()
        .unwrap()
        .summary()
        .additional_properties;
    assert!(!summary.contains_key(&record_key));
    assert!(!summary.contains_key(refresh_state::SUMMARY_KEY));
    assert_eq!(
        result_publication_carrier(&after, || Ok(()))
            .unwrap()
            .unwrap()
            .snapshot,
        parent
    );
    assert_eq!(
        after.properties()[&keys::root_key("novarocks.mv")],
        version.identity().to_hex()
    );
    let rewrites = request
        .updates()
        .iter()
        .find_map(|u| match u {
            TableUpdate::SetProperties { updates } => Some(updates),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        rewrites[&keys::version_key(version.identity())],
        envelope::encode_version(&version).unwrap()
    );

    let mut json = serde_json::to_value(&after).unwrap();
    let reset = ConnectorSnapshotRecord {
        name: novarocks_connector_api::connector::MV_STORAGE_RESET_RECORD_NAME.into(),
        payload: Bytes::new(),
        ..record
    };
    for snapshot in json["snapshots"].as_array_mut().unwrap() {
        if snapshot["snapshot-id"].as_i64() == after.current_snapshot_id() {
            let summary = snapshot["summary"].as_object_mut().unwrap();
            summary.insert("operation".into(), "delete".into());
            summary.remove(&record_key);
            summary.remove(refresh_state::SUMMARY_KEY);
            summary.insert(
                keys::record_key(&reset.owner, &reset.name),
                record::encode_record(&reset).unwrap().into(),
            );
        }
    }
    let after_reset: TableMetadata = serde_json::from_value(json).unwrap();
    assert_eq!(
        result_publication_path(&after_reset, || Ok(()))
            .unwrap()
            .protected(),
        BTreeSet::from([after_reset.current_snapshot_id().unwrap()])
    );
    assert!(
        result_publication_carrier(&after_reset, || Ok(()))
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn slot_change_reuses_nonempty_data_and_delete_manifests_with_one_new_list() {
    use crate::commit::model::ArtifactWriter;
    use crate::iceberg::spec::ManifestContentType;

    let fixture = Fixture::new();
    let base = fixture.metadata_with_data_and_delete_manifests().await;
    let reader = fixture.operation.begin_attempt().unwrap();
    let parent = base.current_snapshot().unwrap();
    let before = crate::manifest::load_manifest_list(parent, reader.file_io(), &base)
        .await
        .unwrap();
    assert_eq!(before.entries().len(), 2);
    assert!(
        before
            .entries()
            .iter()
            .any(|m| m.content == ManifestContentType::Data)
    );
    assert!(
        before
            .entries()
            .iter()
            .any(|m| m.content == ManifestContentType::Deletes)
    );

    let (after, request) = fixture
        .stage(base.clone(), &intent(&fixture, &base), &change())
        .await;
    let current = after.current_snapshot().unwrap();
    let carried = crate::manifest::load_manifest_list(current, reader.file_io(), &after)
        .await
        .unwrap();
    // ManifestFile equality includes path, content, file/row counters, sequence,
    // original added snapshot and first-row-ID fields. No manifest is rewritten.
    assert_eq!(carried.entries(), before.entries());
    assert_eq!(current.summary().operation, Operation::Replace);
    assert_eq!(current.parent_snapshot_id(), Some(parent.snapshot_id()));
    assert_eq!(current.row_range(), Some((base.next_row_id(), 0)));
    assert_ne!(current.manifest_list(), parent.manifest_list());
    assert_eq!(request.artifacts().references().len(), 1);
    assert_eq!(
        request
            .artifacts()
            .references()
            .iter()
            .next()
            .unwrap()
            .path(),
        current.manifest_list()
    );
    assert!(
        std::path::Path::new(current.manifest_list().strip_prefix("file://").unwrap()).exists()
    );
    for field in ["total-data-files", "total-delete-files", "total-records"] {
        assert_eq!(
            current.summary().additional_properties[field],
            parent.summary().additional_properties[field]
        );
    }
}
