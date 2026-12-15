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

use std::collections::BTreeSet;

use super::*;
use crate::document_storage::keyed::{envelope, keys, record, retention, view, write};
use crate::iceberg::TableUpdate;
use crate::iceberg::spec::{PartitionSpec, Schema, SortOrder, Summary, TableMetadataBuilder};
use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorDocumentVersion, ConnectorRequestContext, ConnectorStopOwner,
    KeyedDocumentObservationRequest, KeyedPublication, aggregate_state_create_documents,
};
use novarocks_connector_types::ConnectorCommittedVersion;
use novarocks_connector_types::{
    CatalogHandle, CatalogVersion, ConnectorDocumentFormat, ConnectorProviderBinding,
    ConnectorTableIdentity,
};

fn storage() -> ConnectorTableObjectId {
    ConnectorTableObjectId::try_new(Bytes::from_static(b"00000000-0000-0000-0000-000000000003"))
        .unwrap()
}

fn layout(body: &'static [u8]) -> ConnectorDocumentVersion {
    ConnectorDocumentVersion::try_new(
        AGGREGATE_STATE_DOCUMENT_OWNER,
        "layout",
        ConnectorDocumentFormat::try_new(AGGREGATE_STATE_DOCUMENT_OWNER, "layout", 1).unwrap(),
        vec![],
        Bytes::from_static(body),
    )
    .unwrap()
}

fn documents(layout: &ConnectorDocumentVersion, payload: &'static [u8]) -> KeyedPublication {
    KeyedPublication {
        records: vec![ConnectorSnapshotRecord {
            owner: AGGREGATE_STATE_DOCUMENT_OWNER.into(),
            name: AGGREGATE_STATE_RECORD_NAME.into(),
            binding: Some(layout.identity()),
            payload: Bytes::from_static(payload),
        }],
        versions: vec![layout.clone()],
        roots: BTreeMap::from([(AGGREGATE_STATE_DOCUMENT_OWNER.into(), layout.identity())]),
        ..Default::default()
    }
}

fn initial() -> TableMetadata {
    TableMetadataBuilder::new(
        Schema::builder().build().unwrap(),
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        "memory://warehouse/state".into(),
        FormatVersion::V3,
        write::create_properties(&aggregate_state_create_documents(&storage()).unwrap()).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

fn apply(metadata: TableMetadata, updates: Vec<TableUpdate>) -> TableMetadata {
    let mut builder = metadata.into_builder(None);
    for update in updates {
        builder = update.apply(builder).unwrap();
    }
    builder.build().unwrap().metadata
}

fn advance(
    metadata: TableMetadata,
    id: i64,
    operation: Operation,
    state: Option<&KeyedPublication>,
) -> TableMetadata {
    use crate::commit::write_stack::control::ICEBERG_WRITE_SESSION_MARKER_PROPERTY;
    use crate::iceberg::spec::{SnapshotReference, SnapshotRetention};
    let parent = metadata.current_snapshot().cloned();
    let mut summary: std::collections::HashMap<_, _> = state
        .into_iter()
        .flat_map(|state| &state.records)
        .map(|record| {
            (
                keys::record_key(&record.owner, &record.name),
                record::encode_record(record).unwrap(),
            )
        })
        .collect();
    if state.is_some() {
        summary.insert("engine-name".into(), "novarocks".into());
        summary.insert(
            ICEBERG_WRITE_SESSION_MARKER_PROPERTY.into(),
            uuid::Uuid::now_v7().to_string(),
        );
    }
    let snapshot = Snapshot::builder()
        .with_snapshot_id(id)
        .with_parent_snapshot_id(parent.as_ref().map(|snapshot| snapshot.snapshot_id()))
        .with_sequence_number(metadata.next_sequence_number())
        .with_timestamp_ms(metadata.last_updated_ms() + 1)
        .with_manifest_list(format!("memory://warehouse/snap-{id}.avro"))
        .with_schema_id(metadata.current_schema_id())
        .with_row_range(metadata.next_row_id(), 0)
        .with_summary(Summary {
            operation,
            additional_properties: summary,
        })
        .build();
    let staged = apply(
        metadata,
        vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: "main".into(),
                reference: SnapshotReference::new(
                    id,
                    SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                ),
            },
        ],
    );
    if let Some(state) = state {
        let updates = write::aggregate_state_updates(&staged, parent.as_deref(), state)
            .unwrap()
            .updates;
        return apply(staged, updates);
    }
    staged
}

fn request(metadata: &TableMetadata) -> KeyedDocumentObservationRequest {
    let binding = ConnectorProviderBinding::try_new(
        novarocks_connector_types::ConnectorProviderId::parse("iceberg")
            .expect("valid static provider identity"),
        "test",
        [1; 16],
        "test",
    )
    .unwrap();
    KeyedDocumentObservationRequest {
        owner: binding.binding_key().clone(),
        catalog_handle: CatalogHandle::new(
            binding.binding_key().instance_id.clone(),
            CatalogVersion::from_bytes([2; 32]),
        ),
        target: ConnectorTableIdentity {
            instance_id: binding.binding_key().instance_id.clone(),
            namespace: "ns".into(),
            table: "__novarocks_mv_state_test".into(),
        },
        object_id: ConnectorTableObjectId::try_new(Bytes::from(metadata.uuid().to_string()))
            .unwrap(),
        context: ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(60),
            ConnectorStopOwner::default().view(),
            1024,
            4096,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap(),
    }
}

fn version(metadata: &TableMetadata) -> ConnectorCommittedVersion {
    ConnectorCommittedVersion::try_new(
        Bytes::from_static(b"metadata-version"),
        metadata.current_snapshot_id(),
    )
    .unwrap()
}

fn observed(
    metadata: &TableMetadata,
    owner: &ConnectorTableObjectId,
    published: Option<i64>,
) -> Result<ConnectorAggregateStateObservation, KeyedDocumentReadError> {
    let request = request(metadata);
    let view = view::project_view(metadata, &request, version(metadata))?;
    observe(metadata, view, owner, published, &request.context)
}

#[test]
fn state_layout_and_latest_record_stay_readable_after_rewrite_and_expiry() {
    let old = layout(b"old");
    let new = layout(b"new");
    let state1 = documents(&old, b"publish-1");
    let state2 = documents(&new, b"publish-2");
    let metadata = initial();
    assert_eq!(
        observed(&metadata, &storage(), None).unwrap().head,
        ConnectorAggregateStateHead::Empty,
    );
    let metadata = advance(metadata, 5, Operation::Append, Some(&state1));
    let metadata = advance(metadata, 6, Operation::Overwrite, Some(&state2));
    let expected = ConnectorAggregateStateSnapshot {
        snapshot_id: 6,
        record: state2.records[0].clone(),
    };
    assert_eq!(
        observed(&metadata, &storage(), Some(5)).unwrap().history,
        ConnectorAggregateStateHistory::Changes(vec![expected.clone()]),
    );

    let replaced = advance(metadata, 7, Operation::Replace, None);
    let full = view::project_full_view(&replaced, &request(&replaced), version(&replaced)).unwrap();
    assert_eq!(
        retention::deletable_versions(&full, &BTreeSet::from([5, 6])).unwrap(),
        BTreeSet::from([old.identity()])
    );
    let expired = apply(
        replaced,
        vec![
            TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![5, 6],
            },
            TableUpdate::RemoveProperties {
                removals: vec![keys::version_key(old.identity())],
            },
        ],
    );

    let recovered = observed(&expired, &storage(), Some(5)).unwrap();
    assert_eq!(recovered.current.current_snapshot, Some(7));
    assert_eq!(
        recovered.head,
        ConnectorAggregateStateHead::Proven(expected)
    );
    assert_eq!(
        recovered.history,
        ConnectorAggregateStateHistory::Incomplete
    );
    assert_eq!(recovered.current.versions.get(&new.identity()), Some(&new));

    let without_latest = apply(
        expired,
        vec![TableUpdate::RemoveProperties {
            removals: vec![keys::slot_key(&latest_name().unwrap())],
        }],
    );
    assert_eq!(
        observed(&without_latest, &storage(), Some(5)).unwrap().head,
        ConnectorAggregateStateHead::Unproven,
    );
}

#[test]
fn state_lineage_distinguishes_missing_replace_edge_from_foreign_mutation() {
    let state = documents(&layout(b"layout"), b"state-v1");
    let original = advance(initial(), 5, Operation::Append, Some(&state));
    let compacted = advance(original.clone(), 6, Operation::Replace, None);
    assert_eq!(
        observed(&compacted, &storage(), Some(5)).unwrap().history,
        ConnectorAggregateStateHistory::Unchanged,
    );
    let expired_base = apply(
        compacted.clone(),
        vec![TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![5],
        }],
    );
    assert_eq!(
        observed(&expired_base, &storage(), Some(5))
            .unwrap()
            .history,
        ConnectorAggregateStateHistory::Unchanged,
    );
    let compacted_again = advance(compacted, 7, Operation::Replace, None);
    let missing_edge = apply(
        compacted_again,
        vec![TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![6],
        }],
    );
    assert_eq!(
        observed(&missing_edge, &storage(), Some(5)).unwrap().head,
        ConnectorAggregateStateHead::Unproven,
    );
    let foreign = advance(original.clone(), 6, Operation::Overwrite, None);
    assert!(
        observed(&foreign, &storage(), Some(5))
            .unwrap_err()
            .to_string()
            .contains("outside its managed state history")
    );
    let wrong_owner =
        ConnectorTableObjectId::try_new(Bytes::from_static(b"another table")).unwrap();
    assert!(
        observed(&original, &wrong_owner, Some(5))
            .unwrap_err()
            .to_string()
            .contains("does not belong")
    );
}

#[test]
fn latest_layout_is_a_retention_seed_even_without_the_named_root() {
    let state = documents(&layout(b"layout"), b"state-v1");
    let original = advance(initial(), 5, Operation::Append, Some(&state));
    let compacted = advance(original, 6, Operation::Replace, None);
    let latest = compacted
        .properties()
        .get(&keys::slot_key(&latest_name().unwrap()))
        .expect("latest property");
    let (_, slot) = envelope::decode_slot(&keys::slot_key(&latest_name().unwrap()), latest)
        .expect("exact provider latest slot");
    assert_eq!(slot.writer, Some(5));
    let removed_root = apply(
        compacted,
        vec![TableUpdate::RemoveProperties {
            removals: vec![keys::root_key(AGGREGATE_STATE_DOCUMENT_OWNER)],
        }],
    );
    let full = view::project_full_view(
        &removed_root,
        &request(&removed_root),
        version(&removed_root),
    )
    .unwrap();
    assert!(
        retention::deletable_versions(&full, &BTreeSet::from([5]))
            .unwrap()
            .is_empty()
    );
}
