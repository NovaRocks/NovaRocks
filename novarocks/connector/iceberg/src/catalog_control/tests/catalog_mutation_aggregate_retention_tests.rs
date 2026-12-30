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
use novarocks_connector_api::connector::{
    AGGREGATE_STATE_DOCUMENT_OWNER as STATE_OWNER, AGGREGATE_STATE_LAYOUT_NAME,
    AGGREGATE_STATE_RECORD_NAME, ConnectorAggregateStateHead, ConnectorAggregateStateHistory,
    ConnectorAggregateStateSnapshot, ConnectorDocumentStorage, ConnectorDocumentVersion,
    ConnectorSnapshotRecord, FullKeyedDocumentView, KeyedDocumentObservationRequest, KeyedExpiry,
    KeyedMutation, KeyedPublication, aggregate_state_create_documents, aggregate_state_table_name,
};
use novarocks_connector_types::ConnectorDocumentFormat;
use std::collections::BTreeSet;

const NS: &str = "aggregate_retention";

#[test]
fn mv_storage_reset_changes_layout_and_root_without_losing_previous_publication() {
    for (replace, previous, supplied, max) in [
        (true, Some("false"), Some("true"), None),
        (true, Some("false"), None, Some("19")),
        (true, Some("true"), Some("false"), Some("29")),
        (true, Some("false"), None, None),
        (true, None, None, None),
        (false, Some("false"), None, None),
        (false, None, None, None),
    ] {
        exercise_result_storage_reset(replace, previous, supplied, max);
    }
}

fn exercise_result_storage_reset(
    replace: bool,
    previous: Option<&str>,
    supplied: Option<&str>,
    max: Option<&str>,
) {
    use novarocks_connector_api::connector::{
        CommitConclusion, CommitProof, ConnectorMvStorageResetBase,
        ConnectorMvStorageResetDefinition, ConnectorStagedMvStorageProperties, KeyedCreate,
        KeyedMutationIntent, KeyedMvStorageReset, MV_RESULT_DOCUMENT_OWNER as OWNER,
        MV_STORAGE_RESET_RECORD_NAME, mv_storage_table_name,
    };
    use novarocks_connector_types::DdlPropertyValue;

    let (_executor, _warehouse, connector) = document_connector();
    create_namespace(&connector, NS);
    let document = |name, references, payload| {
        ConnectorDocumentVersion::try_new(
            OWNER,
            name,
            ConnectorDocumentFormat::try_new(OWNER, name, 4).unwrap(),
            references,
            Bytes::from_static(payload),
        )
        .unwrap()
    };
    let old_mapping = document("storage-mapping", vec![], b"old physical mapping");
    let old_layout = document("interpretation", vec![], b"old interpretation");
    let original = document(
        "binding",
        vec![
            ("storage-mapping".into(), old_mapping.identity()),
            ("interpretation".into(), old_layout.identity()),
        ],
        b"original binding",
    );
    let next = document(
        "binding",
        vec![],
        b"replacement binding with original reset id",
    );
    let documents = |version: &ConnectorDocumentVersion| KeyedCreate {
        versions: vec![version.clone()],
        roots: BTreeMap::from([(OWNER.into(), version.identity())]),
        ..Default::default()
    };
    let mut old_documents = documents(&original);
    old_documents
        .versions
        .extend([old_mapping.clone(), old_layout.clone()]);
    let mut properties = keyed::write::create_properties(&old_documents).unwrap();
    let cleanup = "write.metadata.delete-after-commit.enabled";
    let limit = "write.metadata.previous-versions-max";
    if let Some(value) = previous {
        properties.insert(cleanup.into(), value.into());
        properties.insert(limit.into(), "11".into());
    }
    properties.insert(
        "history.expire.max-snapshot-age-ms".into(),
        "7200000".into(),
    );
    let result = table(
        &connector,
        &mv_storage_table_name(
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
        ),
        properties,
    );
    let old_p = ConnectorSnapshotRecord {
        owner: OWNER.into(),
        name: "publication".into(),
        binding: Some(original.identity()),
        payload: Bytes::from_static(b"old publication"),
    };
    publish_fixture_change(
        &connector,
        &result,
        RequestShape::SnapshotProducing,
        snapshot_updates(result.metadata(), 836, Operation::Append, Some(&old_p)),
    );

    let lease = document_storage_lease(&connector);
    let observed = observation_request(&lease, &result);
    let table = load(&connector, &observed.target);
    let operation_id = novarocks_connector_types::testkit::connector_mutation_operation_id();
    let resolve = |snapshot, parent, binding| {
        let record = ConnectorSnapshotRecord {
            owner: OWNER.into(),
            name: MV_STORAGE_RESET_RECORD_NAME.into(),
            binding: Some(binding),
            payload: Bytes::new(),
        };
        let target = IcebergMutationEvidenceTarget::KeyedStorageReset {
            namespace: observed.target.namespace.to_string(),
            table: observed.target.table.to_string(),
            table_uuid: result.metadata().uuid().to_string(),
            operation_id: operation_id.to_bytes(),
            asserted_parent: parent,
            preselected_snapshot: snapshot,
            record_envelope: keyed::record::encode_record(&record).unwrap(),
        };
        let evidence = evidence(&connector, operation_id, "keyed-documents", target).unwrap();
        let proof = lease
            .decode_mv_storage_reset_evidence(observed.clone(), evidence)
            .unwrap();
        lease.resolve_keyed_commit(observed.clone(), proof).unwrap()
    };
    let unobserved = novarocks_connector_api::connector::DocumentIdentity::from_bytes([7; 32]);
    assert_eq!(
        resolve(837, Some(836), unobserved),
        CommitConclusion::StillUnknown
    );
    let admission = lease
        .admit_management(
            ConnectorDocumentManagementAdmissionRequest::try_new(
                observed.owner.clone(),
                observed.catalog_handle.clone(),
                operation_id,
                observed.target.clone(),
                Some(observed.object_id.clone()),
                ConnectorDocumentManagementOperation::Publication,
                context(),
            )
            .unwrap(),
        )
        .unwrap();
    let base = ConnectorMvStorageResetBase {
        admission: admission.clone(),
        metadata: observation::committed_version(&table).unwrap(),
        root: original.identity(),
    };
    let mut properties: Vec<(Arc<str>, DdlPropertyValue)> = vec![
        ("format".into(), DdlPropertyValue::Varchar("PARQUET".into())),
        ("format_version".into(), DdlPropertyValue::Integer(3)),
        (
            "partitioning".into(),
            DdlPropertyValue::ArrayVarchar(vec![Some("region".into())]),
        ),
    ];
    if let Some(value) = supplied {
        properties.push((
            "delete_after_commit_enabled".into(),
            DdlPropertyValue::Boolean(value.parse().unwrap()),
        ));
    }
    if let Some(value) = max {
        properties.push((
            "max_previous_versions".into(),
            DdlPropertyValue::Integer(value.parse().unwrap()),
        ));
    }
    let definition = ConnectorMvStorageResetDefinition {
        replace_properties: replace,
        columns: vec![ConnectorColumnDefinition {
            comment: None,
            name: "region".into(),
            data_type: ConnectorDataType::BigInt,
            nullable: false,
            default: None,
        }],
        storage: Arc::new(ConnectorStagedMvStorageProperties::new(
            vec!["region".into()],
            None,
            properties.into(),
            Default::default(),
        )),
        sort_columns: Some(vec![Some("region".into())]),
    };
    let preview = crate::catalog_control::staged_create::prepare_mv_storage_reset(
        &base,
        table.metadata(),
        table.metadata_location(),
        &definition,
        &context(),
    )
    .unwrap();
    let spec = preview.partitioning().spec_id();
    let request = ConnectorCatalogMutationRequest {
        operation_id,
        target: observed.owner.clone(),
        context: context(),
        operation: ConnectorCatalogMutationOperation::KeyedDocuments {
            intent: KeyedMutationIntent {
                admission,
                expected_metadata: base.metadata,
                expected_snapshot: Some(836),
                mutation: KeyedMutation::StorageReset(Box::new(KeyedMvStorageReset {
                    layout: preview,
                    documents: documents(&next),
                })),
            },
        },
    };
    let outcome = connector.execute(request.clone()).unwrap();
    assert!(
        matches!(outcome, ExternalMutationOutcome::KnownCommitted { .. }),
        "{outcome:?}"
    );
    let after = load(&connector, &observed.target);
    let metadata = after.metadata();
    assert_eq!(metadata.uuid(), table.metadata().uuid());
    assert_eq!(metadata.location(), table.metadata().location());
    assert_eq!(metadata.default_partition_spec_id(), spec);
    assert_eq!(
        metadata.current_schema().as_struct().fields()[0].name,
        "region"
    );
    assert_eq!(metadata.default_sort_order().fields.len(), 1);
    assert_eq!(
        metadata.properties().get(cleanup).map(String::as_str),
        supplied.or(previous)
    );
    assert_eq!(
        metadata.properties().get(limit).map(String::as_str),
        max.or(previous.map(|_| "11"))
    );
    assert_eq!(
        metadata.properties()["history.expire.max-snapshot-age-ms"],
        "7200000"
    );
    let head = metadata.current_snapshot().unwrap();
    assert_eq!(head.parent_snapshot_id(), Some(836));
    let manifest_list = connector
        .runtime()
        .resources()
        .catalog_runtime()
        .block_on(crate::manifest::load_manifest_list(
            head,
            after.file_io(),
            metadata,
        ))
        .unwrap()
        .unwrap();
    assert!(manifest_list.entries().is_empty());
    let full = lease
        .observe_full_keyed_documents(observed.clone())
        .unwrap();
    assert_eq!(full.current.roots[OWNER].identity, next.identity());
    assert_eq!(full.current.current_records.len(), 1);
    assert_eq!(
        full.current.current_records[0].name,
        MV_STORAGE_RESET_RECORD_NAME
    );
    assert_eq!(full.current.versions[&original.identity()], original);
    assert_eq!(full.current.versions[&old_layout.identity()], old_layout);
    assert_eq!(full.current.versions[&old_mapping.identity()], old_mapping);
    assert_eq!(
        full.snapshots
            .iter()
            .find(|s| s.snapshot_id == 836)
            .unwrap()
            .records,
        [old_p]
    );
    let stale = connector.execute(request).unwrap();
    assert!(
        matches!(stale, ExternalMutationOutcome::KnownUncommitted { .. }),
        "{stale:?}"
    );
    assert_eq!(
        resolve(head.snapshot_id(), Some(836), next.identity()),
        CommitConclusion::Committed(CommitProof::Snapshot)
    );
    assert_eq!(
        resolve(837, Some(836), unobserved),
        CommitConclusion::NotCommitted(CommitProof::NegativeProof)
    );
    assert_eq!(
        resolve(837, Some(835), unobserved),
        CommitConclusion::InvalidatedUndetermined
    );
}

#[test]
fn aggregate_state_keyed_expiry_retains_ref_layouts_and_leaves_s_publication_in_place() {
    let (executor, _warehouse, connector) = document_connector();
    create_namespace(&connector, NS);
    let result = table(&connector, "result_storage", HashMap::new());
    let s_object = observation::table_object_id(result.metadata()).unwrap();
    let private_name = aggregate_state_table_name(
        novarocks_connector_types::testkit::connector_mutation_operation_id(),
    );
    let mut state_properties =
        keyed::write::create_properties(&aggregate_state_create_documents(&s_object).unwrap())
            .unwrap();
    let cleanup = "write.metadata.delete-after-commit.enabled";
    let limit = "write.metadata.previous-versions-max";
    state_properties.insert(cleanup.into(), "false".into());
    state_properties.insert(limit.into(), "17".into());
    let state = table(&connector, &private_name, state_properties);
    let mut change = crate::commit::staging::PreparedChange::default();
    let preview = crate::catalog_control::staged_create::enable_state_metadata_cleanup(
        &mut change,
        state.metadata().clone(),
    )
    .unwrap();
    assert_eq!(preview.properties()[cleanup], "true");
    assert_eq!(preview.properties()[limit], "17");
    let mut replay = state.metadata().clone().into_builder(None);
    for update in change.updates {
        replay = update.apply(replay).unwrap();
    }
    assert_eq!(
        replay.build().unwrap().metadata.properties(),
        preview.properties()
    );
    let document_lease = document_storage_lease(&connector);
    let s_request = observation_request(&document_lease, &result);
    let t_request = observation_request(&document_lease, &state);

    assert_eq!(
        load(&connector, &t_request.target).metadata().properties()[cleanup],
        "false"
    );
    let branch_layout = layout(b"layout at the protected branch");
    let tag_layout = layout(b"layout at the protected tag");
    let orphan_layout = layout(b"layout reachable only from snapshot 7");
    let latest_layout = layout(b"layout at the latest state write");
    let original_record = publish_state(&connector, &t_request.target, 5, &branch_layout);
    publish_state(&connector, &t_request.target, 6, &tag_layout);
    publish_state(&connector, &t_request.target, 7, &orphan_layout);
    let latest_record = publish_state(&connector, &t_request.target, 8, &latest_layout);
    assert_eq!(
        load(&connector, &t_request.target).metadata().properties()[cleanup],
        "false"
    );
    let branch = SnapshotRetention::Branch {
        min_snapshots_to_keep: None,
        max_snapshot_age_ms: None,
        max_ref_age_ms: None,
    };
    let tag = SnapshotRetention::Tag {
        max_ref_age_ms: None,
    };
    let replace_parent = load(&connector, &t_request.target);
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
        &connector,
        &replace_parent,
        RequestShape::SnapshotProducing,
        updates,
    );
    let head = load(&connector, &t_request.target);
    let updates = snapshot_updates(head.metadata(), 10, Operation::Replace, None);
    publish_fixture_change(&connector, &head, RequestShape::SnapshotProducing, updates);

    // Both storages have the exact layout bytes at this point. P on S owns
    // its own binding closure, even when none of T's snapshots owns it.
    let original_p = publish_result(&connector, &result, 105, &branch_layout, b"result at T5");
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
        let (before, result) = expire(&connector, &document_lease, &t_request, [id]);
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

    let (_, outcome) = expire(&connector, &document_lease, &t_request, [7, 8]);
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

    let head = load(&connector, &t_request.target);
    let release = ["protected_branch", "protected_tag"]
        .into_iter()
        .map(|name| TableUpdate::RemoveSnapshotRef {
            ref_name: name.into(),
        })
        .collect();
    publish_fixture_change(&connector, &head, RequestShape::RefRetention, release);
    let (_, outcome) = expire(&connector, &document_lease, &t_request, [5, 6, 9]);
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

    let result = load(&connector, &s_request.target);
    let newer_p = publish_result(&connector, &result, 106, &latest_layout, b"new result");
    let (result_before_expiry, outcome) = expire(&connector, &document_lease, &s_request, [105]);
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
    connector: &IcebergMetadata,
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
    publish_fixture_change(connector, result, RequestShape::SnapshotProducing, updates);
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

fn table(connector: &IcebergMetadata, name: &str, properties: HashMap<String, String>) -> Table {
    let creation = crate::iceberg::TableCreation::builder()
        .name(name.into())
        .schema(schema())
        .format_version(FormatVersion::V3)
        .properties(properties)
        .build();
    let outcome = connector
        .runtime()
        .resources()
        .catalog_runtime()
        .block_on(publish_catalog_fixture(
            connector.runtime(),
            connector.incarnation(),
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
        connector,
        &ConnectorTableIdentity {
            catalog_name: connector.descriptor().catalog_name.clone(),
            namespace: NS.into(),
            table: name.into(),
        },
    )
}

fn load(connector: &IcebergMetadata, target: &ConnectorTableIdentity) -> Table {
    connector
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
            catalog_name: lease.owner().catalog_name.clone(),
            namespace: NS.into(),
            table: table.identifier().name().into(),
        },
        object_id: observation::table_object_id(table.metadata()).unwrap(),
        context: context(),
    }
}

fn publish_state(
    connector: &IcebergMetadata,
    target: &ConnectorTableIdentity,
    id: i64,
    layout: &ConnectorDocumentVersion,
) -> ConnectorSnapshotRecord {
    let loaded = load(connector, target);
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
            },
        )
        .unwrap()
        .updates,
    );
    publish_fixture_change(connector, &loaded, RequestShape::SnapshotProducing, updates);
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
    connector: &IcebergMetadata,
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
            OperationToken::from_mutation(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
            ),
            0,
        )),
    })
    .unwrap();
    let result = connector
        .runtime()
        .resources()
        .catalog_runtime()
        .block_on(publish_frozen(
            Arc::clone(connector.runtime().novarocks_catalog()),
            connector.descriptor().clone(),
            connector.incarnation(),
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
    connector
        .runtime()
        .control_state()
        .invalidate_table_cache(NS, table.identifier().name());
}

fn expire<const N: usize>(
    connector: &IcebergMetadata,
    lease: &ConnectorDocumentStorage,
    target: &KeyedDocumentObservationRequest,
    snapshots: [i64; N],
) -> (
    FullKeyedDocumentView,
    Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError>,
) {
    let full = lease.observe_full_keyed_documents(target.clone()).unwrap();
    let request = keyed_channel_request(
        connector,
        &target.target,
        KeyedMutation::Expiry(Box::new(KeyedExpiry {
            observation: full.token.clone(),
            remove_snapshots: BTreeSet::from(snapshots),
        })),
    );
    let result = connector.execute(request);
    (full, result)
}

fn snapshot_ids(full: &FullKeyedDocumentView) -> Vec<i64> {
    full.snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .collect()
}
