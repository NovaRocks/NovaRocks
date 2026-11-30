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
use crate::catalog::admission_test_support::{publish_catalog_fixture, publish_frozen};
use crate::catalog::catalog_request::CatalogPublicationRequest;
use crate::commit::model::{
    AttemptArtifacts, AttemptToken, BaseIdentity, FrozenRequestParts, OperationToken, RequestShape,
};
use crate::document_storage::{keyed, observation};
use crate::iceberg::spec::{SnapshotReference, SnapshotRetention, TableMetadata};
use crate::iceberg::table::Table;
use novarocks_spi::connector::{
    AGGREGATE_STATE_DOCUMENT_OWNER as STATE_OWNER, AGGREGATE_STATE_LAYOUT_NAME,
    AGGREGATE_STATE_RECORD_NAME, ConnectorAggregateStateHead, ConnectorAggregateStateHistory,
    ConnectorAggregateStateSnapshot, ConnectorDocumentStorage, ConnectorDocumentVersion,
    ConnectorSnapshotRecord, FullKeyedDocumentView, KeyedDocumentObservationRequest, KeyedExpiry,
    KeyedMutation, KeyedPublication, aggregate_state_create_documents, aggregate_state_table_name,
};
use std::collections::BTreeSet;

const NS: &str = "aggregate_retention";

#[test]
fn aggregate_state_keyed_expiry_retains_ref_layouts_and_leaves_s_publication_in_place() {
    let (executor, _warehouse, provider) = document_provider();
    create_namespace(&provider, NS);
    let result = table(&provider, "result_storage", HashMap::new());
    let s_object = observation::table_object_id(result.metadata()).unwrap();
    let private_name = aggregate_state_table_name(ConnectorMutationOperationId::new());
    let state = table(
        &provider,
        &private_name,
        keyed::write::create_properties(&aggregate_state_create_documents(&s_object).unwrap())
            .unwrap(),
    );
    let document_lease = document_storage_lease(&provider);
    let s_request = observation_request(&document_lease, &result);
    let t_request = observation_request(&document_lease, &state);

    let branch_layout = layout(b"layout at the protected branch");
    let tag_layout = layout(b"layout at the protected tag");
    let orphan_layout = layout(b"layout reachable only from snapshot 7");
    let latest_layout = layout(b"layout at the latest state write");
    let original_record = publish_state(&provider, &t_request.target, 5, &branch_layout);
    publish_state(&provider, &t_request.target, 6, &tag_layout);
    publish_state(&provider, &t_request.target, 7, &orphan_layout);
    let latest_record = publish_state(&provider, &t_request.target, 8, &latest_layout);
    let branch = SnapshotRetention::Branch {
        min_snapshots_to_keep: None,
        max_snapshot_age_ms: None,
        max_ref_age_ms: None,
    };
    let tag = SnapshotRetention::Tag {
        max_ref_age_ms: None,
    };
    let replace_parent = load(&provider, &t_request.target);
    let mut updates = snapshot_updates(replace_parent.metadata(), 9, Operation::Replace, None);
    updates.extend([
        TableUpdate::SetSnapshotRef {
            ref_name: "protected_branch".into(),
            reference: SnapshotReference::new(5, branch),
        },
        TableUpdate::SetSnapshotRef {
            ref_name: "protected_tag".into(),
            reference: SnapshotReference::new(6, tag),
        },
    ]);
    publish_fixture_change(
        &provider,
        &replace_parent,
        RequestShape::SnapshotProducing,
        updates,
    );
    let head = load(&provider, &t_request.target);
    let updates = snapshot_updates(head.metadata(), 10, Operation::Replace, None);
    publish_fixture_change(&provider, &head, RequestShape::SnapshotProducing, updates);

    // Both storages have the exact layout bytes at this point. P on S owns
    // its own binding closure, even when none of T's snapshots owns it.
    let original_p = publish_result(&provider, &result, 105, &branch_layout, b"result at T5");
    let original_s = document_lease
        .observe_full_keyed_documents(s_request.clone())
        .unwrap();
    assert_eq!(
        original_s.current.current_records,
        std::slice::from_ref(&original_p)
    );

    let original = document_lease
        .observe_full_keyed_documents(t_request.clone())
        .unwrap();
    assert_eq!(original.refs["protected_branch"], 5);
    assert_eq!(original.refs["protected_tag"], 6);
    assert_eq!(original.snapshots.len(), 6);
    assert!(original.diagnostics.is_empty());
    assert!(original.snapshots.iter().all(|snapshot| {
        snapshot
            .records
            .iter()
            .all(|record| record.owner == STATE_OWNER)
    }));
    assert_eq!(
        original
            .snapshots
            .iter()
            .find(|snapshot| snapshot.snapshot_id == 5)
            .unwrap()
            .records,
        [original_record]
    );
    for (id, name) in [(5, "protected_branch"), (6, "protected_tag")] {
        let (before, result) = expire(&provider, &document_lease, &t_request, [id]);
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(error.message().contains(name), "{error:?}");
        let after = document_lease
            .observe_full_keyed_documents(t_request.clone())
            .unwrap();
        assert_eq!(
            after.current.metadata_version,
            before.current.metadata_version
        );
    }

    let (_, outcome) = expire(&provider, &document_lease, &t_request, [7, 8]);
    assert!(matches!(
        outcome.unwrap(),
        ExternalMutationOutcome::KnownCommitted { .. }
    ));
    let retained = document_lease
        .observe_full_keyed_documents(t_request.clone())
        .unwrap();
    assert_eq!(retained.refs, original.refs);
    assert_eq!(retained.current.object_id, t_request.object_id);
    assert_eq!(snapshot_ids(&retained), [5, 6, 9, 10]);
    assert_eq!(retained.current.slots, original.current.slots);
    assert_eq!(retained.current.roots, original.current.roots);
    assert!(
        !retained
            .current
            .versions
            .contains_key(&orphan_layout.identity())
    );
    for expected in [&branch_layout, &tag_layout, &latest_layout] {
        assert_eq!(
            retained.current.versions.get(&expected.identity()),
            Some(expected)
        );
    }
    assert_eq!(retained.current.versions.len(), 3);
    let observed = executor
        .block_on(document_lease.observe_aggregate_state(t_request.clone(), &s_object, Some(5)))
        .unwrap();
    assert_eq!(observed.history, ConnectorAggregateStateHistory::Incomplete);
    assert_eq!(
        observed.head,
        ConnectorAggregateStateHead::Proven(ConnectorAggregateStateSnapshot {
            snapshot_id: 8,
            record: latest_record,
        })
    );

    let head = load(&provider, &t_request.target);
    let release = ["protected_branch", "protected_tag"]
        .into_iter()
        .map(|name| TableUpdate::RemoveSnapshotRef {
            ref_name: name.into(),
        })
        .collect();
    publish_fixture_change(&provider, &head, RequestShape::RefRetention, release);
    let (_, outcome) = expire(&provider, &document_lease, &t_request, [5, 6, 9]);
    assert!(matches!(
        outcome.unwrap(),
        ExternalMutationOutcome::KnownCommitted { .. }
    ));
    let final_state = document_lease
        .observe_full_keyed_documents(t_request.clone())
        .unwrap();
    assert_eq!(snapshot_ids(&final_state), [10]);
    assert_eq!(
        final_state.current.versions,
        BTreeMap::from([(latest_layout.identity(), latest_layout.clone())])
    );
    assert_eq!(final_state.current.slots, original.current.slots);
    assert_eq!(final_state.current.roots, original.current.roots);
    let observed = executor
        .block_on(document_lease.observe_aggregate_state(t_request.clone(), &s_object, Some(5)))
        .unwrap();
    assert_eq!(observed.history, ConnectorAggregateStateHistory::Incomplete);
    assert_eq!(observed.head, ConnectorAggregateStateHead::Unproven);

    let unchanged_s = document_lease
        .observe_full_keyed_documents(s_request.clone())
        .unwrap();
    assert_eq!(unchanged_s.current, original_s.current);
    assert_eq!(unchanged_s.snapshots, original_s.snapshots);
    assert_eq!(
        unchanged_s.current.versions.get(&branch_layout.identity()),
        Some(&branch_layout)
    );

    let result = load(&provider, &s_request.target);
    let newer_p = publish_result(&provider, &result, 106, &latest_layout, b"new result");
    let (result_before_expiry, outcome) = expire(&provider, &document_lease, &s_request, [105]);
    assert!(matches!(
        outcome.unwrap(),
        ExternalMutationOutcome::KnownCommitted { .. }
    ));
    assert_eq!(
        result_before_expiry.snapshots[0].records,
        std::slice::from_ref(&original_p)
    );
    assert!(
        result_before_expiry
            .current
            .versions
            .contains_key(&branch_layout.identity())
    );
    let final_result = document_lease
        .observe_full_keyed_documents(s_request)
        .unwrap();
    assert_eq!(snapshot_ids(&final_result), [106]);
    assert!(
        !final_result
            .current
            .versions
            .contains_key(&branch_layout.identity())
    );
    assert!(
        !final_result
            .current
            .versions
            .contains_key(&original_p.binding.unwrap())
    );
    assert_eq!(final_result.current.versions.len(), 2);
    assert_eq!(final_result.current.current_records, [newer_p]);
    let unchanged_t = document_lease
        .observe_full_keyed_documents(t_request)
        .unwrap();
    assert_eq!(unchanged_t.current, final_state.current);
    assert_eq!(unchanged_t.snapshots, final_state.snapshots);
}

fn publish_result(
    provider: &IcebergMetadata,
    result: &Table,
    snapshot: i64,
    layout: &ConnectorDocumentVersion,
    publication: &'static [u8],
) -> ConnectorSnapshotRecord {
    let owner = keyed::view::MV_DOCUMENT_OWNER;
    let binding = ConnectorDocumentVersion::try_new(
        owner,
        "binding",
        ConnectorDocumentFormat::try_new(owner, "binding", 3).unwrap(),
        vec![("aggregate-state-layout".into(), layout.identity())],
        Bytes::from_static(b"S owns this publication binding"),
    )
    .unwrap();
    let record = ConnectorSnapshotRecord {
        owner: owner.into(),
        name: "publication".into(),
        binding: Some(binding.identity()),
        payload: Bytes::from_static(publication),
    };
    let mut updates = snapshot_updates(
        result.metadata(),
        snapshot,
        Operation::Append,
        Some(&record),
    );
    updates.push(TableUpdate::SetProperties {
        updates: [layout, &binding]
            .into_iter()
            .map(|version| {
                (
                    keyed::keys::version_key(version.identity()),
                    keyed::envelope::encode_version(version).unwrap(),
                )
            })
            .collect(),
    });
    publish_fixture_change(provider, result, RequestShape::SnapshotProducing, updates);
    record
}

fn layout(body: &'static [u8]) -> ConnectorDocumentVersion {
    ConnectorDocumentVersion::try_new(
        STATE_OWNER,
        AGGREGATE_STATE_LAYOUT_NAME,
        ConnectorDocumentFormat::try_new(STATE_OWNER, AGGREGATE_STATE_LAYOUT_NAME, 1).unwrap(),
        Vec::new(),
        Bytes::from_static(body),
    )
    .unwrap()
}

fn table(provider: &IcebergMetadata, name: &str, properties: HashMap<String, String>) -> Table {
    let creation = crate::iceberg::TableCreation::builder()
        .name(name.into())
        .schema(schema())
        .format_version(FormatVersion::V3)
        .properties(properties)
        .build();
    let outcome = provider
        .runtime()
        .resources()
        .catalog_runtime()
        .block_on(publish_catalog_fixture(
            provider.runtime(),
            provider.incarnation(),
            CatalogPublicationRequest::CreateTable {
                namespace: crate::catalog::CatalogNamespaceName::new(NS),
                creation,
                no_op_if_exists: false,
            },
        ))
        .unwrap();
    assert!(
        matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
        "{outcome:?}"
    );
    load(
        provider,
        &ConnectorTableIdentity {
            instance_id: provider.descriptor().instance_id.clone(),
            namespace: NS.into(),
            table: name.into(),
        },
    )
}

fn load(provider: &IcebergMetadata, target: &ConnectorTableIdentity) -> Table {
    provider
        .runtime()
        .load_table(&target.namespace, &target.table)
        .unwrap()
        .table
}

fn observation_request(
    lease: &ConnectorDocumentStorage,
    table: &Table,
) -> KeyedDocumentObservationRequest {
    KeyedDocumentObservationRequest {
        owner: lease.owner().clone(),
        catalog_handle: lease.catalog_handle().clone(),
        target: ConnectorTableIdentity {
            instance_id: lease.owner().instance_id.clone(),
            namespace: NS.into(),
            table: table.identifier().name().into(),
        },
        object_id: observation::table_object_id(table.metadata()).unwrap(),
        context: context(),
    }
}

fn publish_state(
    provider: &IcebergMetadata,
    target: &ConnectorTableIdentity,
    id: i64,
    layout: &ConnectorDocumentVersion,
) -> ConnectorSnapshotRecord {
    let loaded = load(provider, target);
    let record = ConnectorSnapshotRecord {
        owner: STATE_OWNER.into(),
        name: AGGREGATE_STATE_RECORD_NAME.into(),
        binding: Some(layout.identity()),
        payload: Bytes::from(format!("state update {id}")),
    };
    let mut updates = snapshot_updates(loaded.metadata(), id, Operation::Overwrite, Some(&record));
    let staged = updates
        .iter()
        .cloned()
        .fold(
            loaded.metadata().clone().into_builder(None),
            |builder, update| update.apply(builder).unwrap(),
        )
        .build()
        .unwrap()
        .metadata;
    let parent = loaded.metadata().current_snapshot().map(AsRef::as_ref);
    updates.extend(
        keyed::write::aggregate_state_updates(
            &staged,
            parent,
            &KeyedPublication {
                records: vec![record.clone()],
                versions: vec![layout.clone()],
                roots: BTreeMap::from([(STATE_OWNER.into(), layout.identity())]),
                ..Default::default()
            },
        )
        .unwrap()
        .updates,
    );
    publish_fixture_change(provider, &loaded, RequestShape::SnapshotProducing, updates);
    record
}

fn snapshot_updates(
    base: &TableMetadata,
    id: i64,
    operation: Operation,
    record: Option<&ConnectorSnapshotRecord>,
) -> Vec<TableUpdate> {
    let mut summary = HashMap::new();
    if let Some(record) = record {
        summary.insert(
            keyed::keys::record_key(&record.owner, &record.name),
            keyed::record::encode_record(record).unwrap(),
        );
        summary.insert("engine-name".into(), "novarocks".into());
        summary.insert(
            crate::commit::write_stack::control::ICEBERG_WRITE_SESSION_MARKER_PROPERTY.into(),
            uuid::Uuid::now_v7().to_string(),
        );
    }
    let snapshot = Snapshot::builder()
        .with_snapshot_id(id)
        .with_parent_snapshot_id(base.current_snapshot_id())
        .with_sequence_number(base.next_sequence_number())
        .with_timestamp_ms(base.last_updated_ms() + 1)
        .with_manifest_list(format!("{}/metadata/empty-{id}.avro", base.location()))
        .with_schema_id(base.current_schema_id())
        .with_row_range(base.next_row_id(), 0)
        .with_summary(Summary {
            operation,
            additional_properties: summary,
        })
        .build();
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
    ]
}

fn publish_fixture_change(
    provider: &IcebergMetadata,
    table: &Table,
    shape: RequestShape,
    updates: Vec<TableUpdate>,
) {
    let base = table.metadata();
    let parent = base.current_snapshot_id();
    let mut requirements = vec![crate::iceberg::TableRequirement::UuidMatch { uuid: base.uuid() }];
    let refs: BTreeSet<_> = updates
        .iter()
        .filter_map(|update| match update {
            TableUpdate::SetSnapshotRef { ref_name, .. }
            | TableUpdate::RemoveSnapshotRef { ref_name } => Some(ref_name),
            _ => None,
        })
        .collect();
    requirements.extend(refs.into_iter().map(|name| {
        crate::iceberg::TableRequirement::RefSnapshotIdMatch {
            r#ref: name.clone(),
            snapshot_id: base.refs().get(name).map(|reference| reference.snapshot_id),
        }
    }));
    let request = crate::commit::model::FrozenRequest::new(FrozenRequestParts {
        shape,
        target: table.identifier().clone(),
        target_ref: "main".into(),
        base: BaseIdentity::Existing {
            uuid: base.uuid(),
            parent,
            metadata_location: table.metadata_location().unwrap().into(),
        },
        requirements,
        updates,
        artifacts: AttemptArtifacts::empty(AttemptToken::new(
            OperationToken::from_mutation(ConnectorMutationOperationId::new()),
            0,
        )),
    })
    .unwrap();
    let result = provider
        .runtime()
        .resources()
        .catalog_runtime()
        .block_on(publish_frozen(
            Arc::clone(provider.runtime().novarocks_catalog()),
            provider.descriptor().clone(),
            provider.incarnation(),
            request,
            CatalogOperation::UpdateDocuments,
            context(),
            None,
        ))
        .unwrap();
    assert!(
        matches!(result, CatalogOutcome::KnownCommitted { .. }),
        "{result:?}"
    );
    provider
        .runtime()
        .control_state()
        .invalidate_table_cache(NS, table.identifier().name());
}

fn expire<const N: usize>(
    provider: &IcebergMetadata,
    lease: &ConnectorDocumentStorage,
    target: &KeyedDocumentObservationRequest,
    snapshots: [i64; N],
) -> (
    FullKeyedDocumentView,
    Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError>,
) {
    let full = lease.observe_full_keyed_documents(target.clone()).unwrap();
    let request = keyed_channel_request(
        provider,
        &target.target,
        KeyedMutation::Expiry(KeyedExpiry {
            observation: full.token.clone(),
            remove_snapshots: BTreeSet::from(snapshots),
        }),
    );
    let result = provider.execute(request);
    (full, result)
}

fn snapshot_ids(full: &FullKeyedDocumentView) -> Vec<i64> {
    full.snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .collect()
}
