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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::preparer_tests::{Fixture, Seed, data, dv, raw_entries, raw_snapshot_entries};
use super::*;
use crate::commit::attempt::{self, RetryPolicy};
use crate::commit::model::{
    AddedContent, Dependency, FileChanges, IcebergCleanupReport, OperationIntent,
    OperationIntentParts, OperationToken, PublicationOutcome, RequestShape, StartSnapshot,
    TableTarget,
};
use crate::commit::operation::{IcebergCommitOperation, OperationLimits};
use crate::commit::staging::PreparedChange;
use crate::iceberg::spec::ManifestStatus;
use crate::iceberg::spec::{
    DataFile, FormatVersion, NestedField, PrimitiveType, Schema, Struct, Type as IcebergType,
};
use crate::iceberg::table::Table;
use crate::iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::ConnectorWriteOperationId;
use novarocks_connector_types::MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES;
use novarocks_fs::{FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner};
use novarocks_resource_api::stop::StopSource;

fn local_test_binding() -> crate::access_binding::IcebergReadBinding {
    let runtime = tokio::runtime::Handle::current();
    crate::access_binding::IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(runtime.clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
        Arc::new(TokioFileIoSpawner::new(runtime)),
    )
}

struct LocalTableFixture {
    catalog: Arc<dyn Catalog>,
    owner: Arc<dyn crate::catalog::NovaRocksCatalog>,
    binding: crate::access_binding::IcebergReadBinding,
    table_ident: TableIdent,
    _warehouse: crate::testkit::rest_catalog::RestTestCatalog,
}

async fn empty_local_table(format_version: FormatVersion) -> LocalTableFixture {
    let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
    let binding = local_test_binding();
    let owner = warehouse.production_owner(binding.clone()).await;
    let catalog: Arc<dyn Catalog> = Arc::new(warehouse.observer_catalog().await);
    let namespace = NamespaceIdent::new("db".to_string());
    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "id",
            IcebergType::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .expect("build schema");
    crate::catalog::admission_test_support::create_static_fixture_table_with_owner(
        Arc::clone(&owner),
        binding.clone(),
        novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes([0x66; 16]),
        crate::catalog::CatalogNamespaceName::new("db"),
        TableCreation::builder()
            .name("t".to_string())
            .schema(schema)
            .format_version(format_version)
            .build(),
    )
    .await;
    LocalTableFixture {
        catalog,
        owner,
        binding,
        table_ident: TableIdent::new(namespace, "t".to_string()),
        _warehouse: warehouse,
    }
}

async fn publish_append(
    fixture: &LocalTableFixture,
    table: &Table,
    target_ref: &str,
    added: Vec<DataFile>,
    summary: BTreeMap<String, String>,
) -> i64 {
    let stop = StopSource::new();
    let token = OperationToken::from_write(ConnectorWriteOperationId::from_bytes(
        *uuid::Uuid::now_v7().as_bytes(),
    ));
    let operation = IcebergCommitOperation::new(
        token,
        table.metadata().location(),
        fixture.binding.clone(),
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(60),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap(),
        crate::resources::IcebergCatalogRuntime::new(tokio::runtime::Handle::current()),
        OperationLimits::default(),
    )
    .unwrap();
    let intent = OperationIntent::new(OperationIntentParts {
        target: TableTarget {
            ident: fixture.table_ident.clone(),
            uuid: Some(table.metadata().uuid()),
        },
        target_ref: target_ref.to_string(),
        start: table
            .metadata()
            .snapshot_for_ref(target_ref)
            .map(|snapshot| StartSnapshot {
                snapshot_id: snapshot.snapshot_id(),
                sequence_number: snapshot.sequence_number(),
            }),
        changes: FileChanges {
            added: added
                .into_iter()
                .map(|file| {
                    AddedContent::new_logical_data(
                        file,
                        table.metadata().default_partition_spec_id(),
                    )
                    .unwrap()
                })
                .collect(),
            removed: Vec::new(),
        },
        dependencies: vec![Dependency::NoRead],
        protocol: crate::commit::model::CommitProtocol::Legacy,
        shape: RequestShape::SnapshotProducing,
        summary,
        token,
    })
    .unwrap();
    let recovery_preflight: crate::commit::attempt::RecoveryPreflight =
        Arc::new(|request, operation| {
            let facts =
                crate::commit::recovery::FrozenPublicationFacts::from_request(request, operation)?;
            facts.validate(operation.token())?;
            let encoded = serde_json::to_vec(&facts).map_err(|error| {
                crate::iceberg::Error::new(
                    crate::iceberg::ErrorKind::Unexpected,
                    "Encode test publication recovery failed",
                )
                .with_source(error)
            })?;
            if encoded.len() > MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES {
                return Err(crate::iceberg::Error::new(
                    crate::iceberg::ErrorKind::DataInvalid,
                    "Test publication recovery exceeds evidence capacity",
                ));
            }
            Ok(())
        });
    let generation = novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes([0x66; 16]);
    fixture
        .owner
        .bind_publication_generation(generation)
        .unwrap();
    let evidence = novarocks_connector_api::connector::ExternalMutationEvidence::try_new(
        2,
        novarocks_connector_types::CatalogConnectorBinding {
            connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
            catalog_name: novarocks_connector_types::CatalogName::parse("overwrite-fixture")
                .unwrap(),
        },
        generation,
        novarocks_connector_types::ConnectorMutationOperationId::from_bytes(token.to_bytes()),
        "append_fixture",
        bytes::Bytes::from_static(b"{}"),
    )
    .unwrap();
    let journal = crate::commit::attempt::observation::PublicationJournal::new(token);
    let preflight_journal = journal.clone();
    let publisher = journal.observe_prepared(Arc::new(
        crate::commit::attempt::prepared::CatalogPublisher {
            expected_table_uuid: None,
            catalog_operation: crate::catalog::admission::CatalogOperation::Append,
            catalog: Arc::clone(&fixture.owner),
            ident: fixture.table_ident.clone(),
            target_ref: target_ref.to_string(),
            operation: token,
            recovery_preflight: Arc::new(move |request, operation| {
                recovery_preflight(request, operation)?;
                preflight_journal.record(evidence.clone(), (), request)
            }),
        },
    ));
    let report = attempt::run(
        &operation,
        &intent,
        &PreparedChange::default(),
        &[&super::super::fast_append::FastAppendPreparer],
        &publisher,
        RetryPolicy::from_properties(table.metadata().properties()).unwrap(),
    )
    .await;
    assert!(
        matches!(report.cleanup, IcebergCleanupReport::Complete { .. }),
        "{:?}",
        report.cleanup
    );
    let PublicationOutcome::Committed(proof) = report.publication else {
        panic!(
            "Canonical append must be known committed: {:?}",
            report.publication
        );
    };
    proof.snapshot_id.expect("append snapshot proof")
}

async fn append_synthetic_data(
    fixture: &LocalTableFixture,
    table: &Table,
    target_ref: &str,
    path: String,
) -> i64 {
    let file = super::preparer_tests::data(&path, 1, Struct::empty());
    publish_append(fixture, table, target_ref, vec![file], BTreeMap::new()).await
}

fn keyed_record_properties() -> (BTreeMap<String, String>, (String, String)) {
    let record = novarocks_connector_api::connector::ConnectorSnapshotRecord {
        owner: "example.application".into(),
        name: "state".into(),
        binding: None,
        payload: bytes::Bytes::from_static(b"opaque-publication"),
    };
    let key = crate::document_storage::keyed::keys::record_key(&record.owner, &record.name);
    let value = crate::document_storage::keyed::record::encode_record(&record).unwrap();
    (BTreeMap::from([(key.clone(), value.clone())]), (key, value))
}

async fn live_data_paths(table: &Table, target_ref: &str) -> BTreeSet<String> {
    let Some(snapshot) = table.metadata().snapshot_for_ref(target_ref) else {
        return BTreeSet::new();
    };
    let list = crate::manifest::load_manifest_list(snapshot, table.file_io(), table.metadata())
        .await
        .unwrap();
    let mut paths = BTreeSet::new();
    for descriptor in list.entries() {
        if descriptor.content != ManifestContentType::Data {
            continue;
        }
        let manifest = crate::manifest::load_manifest(descriptor, table.file_io())
            .await
            .unwrap();
        paths.extend(
            manifest
                .entries()
                .iter()
                .filter(|entry| entry.is_alive())
                .filter(|entry| entry.data_file().content_type() == DataContentType::Data)
                .map(|entry| entry.data_file().file_path().to_string()),
        );
    }
    paths
}

#[test]
fn empty_compact_append_preserves_explicit_zero_addition_counts() {
    use crate::commit::write_stack::receiving::compact::AddedCounters;

    let summary = compact_append_summary(AddedCounters::default());
    for key in ["added-data-files", "added-records", "added-files-size"] {
        assert_eq!(summary.get(key).map(String::as_str), Some("0"), "{key}");
    }
}

#[tokio::test]
async fn empty_append_publishes_one_snapshot_with_exact_keyed_record() {
    let fixture = empty_local_table(FormatVersion::V2).await;
    let table = fixture
        .catalog
        .load_table(&fixture.table_ident)
        .await
        .unwrap();
    let before_count = table.metadata().snapshots().len();
    let (snapshot_properties, expected_record) = keyed_record_properties();
    let snapshot_id =
        publish_append(&fixture, &table, "main", Vec::new(), snapshot_properties).await;
    let reloaded = fixture
        .catalog
        .load_table(&fixture.table_ident)
        .await
        .unwrap();
    assert_eq!(reloaded.metadata().current_snapshot_id(), Some(snapshot_id));
    assert_eq!(reloaded.metadata().snapshots().len(), before_count + 1);
    assert_eq!(
        reloaded
            .metadata()
            .current_snapshot()
            .unwrap()
            .summary()
            .additional_properties
            .get(&expected_record.0),
        Some(&expected_record.1)
    );
    let current = reloaded.metadata().current_snapshot().unwrap();
    assert_eq!(
        current.summary().additional_properties["added-data-files"],
        "0"
    );
    assert_eq!(
        current.summary().additional_properties["added-records"],
        "0"
    );
}

#[tokio::test]
async fn empty_append_preserves_populated_live_data_and_exact_keyed_record() {
    let fixture = empty_local_table(FormatVersion::V2).await;
    let table = fixture
        .catalog
        .load_table(&fixture.table_ident)
        .await
        .unwrap();
    let existing_path = format!("{}/data/existing.parquet", table.metadata().location());
    append_synthetic_data(&fixture, &table, "main", existing_path.clone()).await;
    let populated = fixture
        .catalog
        .load_table(&fixture.table_ident)
        .await
        .unwrap();
    let base_snapshot_id = populated.metadata().current_snapshot_id().unwrap();
    let before_paths = live_data_paths(&populated, "main").await;
    assert_eq!(before_paths, BTreeSet::from([existing_path]));
    let (snapshot_properties, expected_record) = keyed_record_properties();
    let snapshot_id = publish_append(
        &fixture,
        &populated,
        "main",
        Vec::new(),
        snapshot_properties,
    )
    .await;
    let published = fixture
        .catalog
        .load_table(&fixture.table_ident)
        .await
        .unwrap();
    assert_ne!(snapshot_id, base_snapshot_id);
    assert_eq!(
        published.metadata().current_snapshot_id(),
        Some(snapshot_id)
    );
    assert_eq!(live_data_paths(&published, "main").await, before_paths);
    let snapshot = published.metadata().current_snapshot().unwrap();
    assert_eq!(snapshot.parent_snapshot_id(), Some(base_snapshot_id));
    assert_eq!(
        snapshot.summary().additional_properties["added-records"],
        "0"
    );
    assert_eq!(
        snapshot.summary().additional_properties["added-data-files"],
        "0"
    );
    assert_eq!(
        snapshot
            .summary()
            .additional_properties
            .get(&expected_record.0),
        Some(&expected_record.1)
    );
}

#[tokio::test]
async fn v06_ordinary_non_main_branch_append_remains_supported() {
    let fixture = empty_local_table(FormatVersion::V3).await;
    let table = fixture
        .catalog
        .load_table(&fixture.table_ident)
        .await
        .unwrap();
    let first_path = format!("{}/data/main.parquet", table.metadata().location());
    let seed = append_synthetic_data(&fixture, &table, "main", first_path.clone()).await;
    let seeded = fixture
        .catalog
        .load_table(&fixture.table_ident)
        .await
        .unwrap();
    let plan = super::super::ref_action::RefActionPlan {
        catalog: "iceberg".to_string(),
        namespace: "db".to_string(),
        table: "t".to_string(),
        action: super::super::ref_action::RefAction::CreateBranch {
            name: "dev".to_string(),
            snapshot_id: seed,
            replace: false,
            if_not_exists: false,
        },
    };
    let outcome = crate::catalog::admission_test_support::publish_ref_change(
        Arc::clone(&fixture.owner),
        &seeded,
        plan.prepare(&seeded).unwrap(),
    )
    .await;
    assert!(
        matches!(
            outcome,
            novarocks_connector_api::connector::ExternalMutationOutcome::KnownCommitted { .. }
        ),
        "{outcome:?}"
    );
    let branched = fixture
        .catalog
        .load_table(&fixture.table_ident)
        .await
        .unwrap();
    let main_before = branched.metadata().current_snapshot_id();
    let dev_before = branched.metadata().refs()["dev"].snapshot_id;
    let branch_path = format!("{}/data/dev.parquet", branched.metadata().location());
    let snapshot_id = append_synthetic_data(&fixture, &branched, "dev", branch_path.clone()).await;
    let reloaded = fixture
        .catalog
        .load_table(&fixture.table_ident)
        .await
        .unwrap();
    assert_eq!(reloaded.metadata().current_snapshot_id(), main_before);
    assert_ne!(snapshot_id, dev_before);
    assert_eq!(reloaded.metadata().refs()["dev"].snapshot_id, snapshot_id);
    assert_eq!(
        reloaded
            .metadata()
            .snapshot_for_ref("dev")
            .unwrap()
            .parent_snapshot_id(),
        Some(dev_before)
    );
    assert_eq!(
        live_data_paths(&reloaded, "main").await,
        BTreeSet::from([first_path.clone()])
    );
    assert_eq!(
        live_data_paths(&reloaded, "dev").await,
        BTreeSet::from([first_path, branch_path])
    );
}

#[tokio::test]
async fn full_refresh_deletes_every_logical_delete_blob_and_uses_actual_sizes() {
    let fixture = Fixture::new();
    let base = fixture.metadata(FormatVersion::V3);
    let seed = vec![
        AddedContent::new_logical_data(data("s3://b/a.parquet", 3, Struct::empty()), 0).unwrap(),
        AddedContent::new_logical_data(data("s3://b/b.parquet", 2, Struct::empty()), 0).unwrap(),
        AddedContent::new_logical_data(dv("s3://b/shared.puffin", "s3://b/a.parquet", 4, 7), 0)
            .unwrap(),
        AddedContent::new_logical_data(dv("s3://b/shared.puffin", "s3://b/b.parquet", 11, 11), 0)
            .unwrap(),
    ];
    let intent = fixture.intent(&base, "main", Vec::new());
    let (base, _) = fixture.stage(base, &intent, &Seed(seed)).await;
    let start = base.current_snapshot_id().unwrap();
    let intent = fixture.intent(
        &base,
        "main",
        vec![
            AddedContent::new_logical_data(data("s3://b/new.parquet", 2, Struct::empty()), 0)
                .unwrap(),
        ],
    );
    let (after, _) = fixture.stage_full_refresh(base, &intent).await;
    let snapshot = after.current_snapshot().unwrap();
    assert_eq!(snapshot.summary().operation, Operation::Overwrite);
    assert_eq!(snapshot.row_range(), Some((5, 2)));
    assert_eq!(snapshot.parent_snapshot_id(), Some(start));
    for (key, expected) in [
        ("total-records", "2"),
        ("total-delete-files", "0"),
        ("total-data-files", "1"),
        ("total-position-deletes", "0"),
    ] {
        assert_eq!(snapshot.summary().additional_properties[key], expected);
    }
    assert_eq!(
        snapshot.summary().additional_properties["removed-files-size"],
        "68"
    );
    assert_eq!(
        snapshot.summary().additional_properties["removed-delete-files"],
        "2"
    );
    let entries = raw_snapshot_entries(
        &after,
        snapshot,
        &fixture.operation.begin_attempt().unwrap(),
    )
    .await;
    let deleted: Vec<_> = entries
        .iter()
        .filter(|e| e.status == ManifestStatus::Deleted)
        .collect();
    assert_eq!(deleted.len(), 4);
    assert!(
        deleted
            .iter()
            .all(|e| e.snapshot_id == Some(snapshot.snapshot_id())
                && e.sequence_number == Some(1)
                && e.file_sequence_number == Some(1))
    );
    let data = deleted
        .iter()
        .find(|e| e.data_file().file_path() == "s3://b/a.parquet")
        .unwrap();
    assert_eq!(data.data_file().first_row_id(), Some(0));
    assert_ne!(start, snapshot.snapshot_id());
}

#[tokio::test]
async fn full_refresh_selects_append_then_delete_from_actual_file_changes() {
    let fixture = Fixture::new();
    let base = fixture.metadata(FormatVersion::V3);
    let intent = fixture.intent(
        &base,
        "main",
        vec![
            AddedContent::new_logical_data(data("s3://b/a.parquet", 3, Struct::empty()), 0)
                .unwrap(),
        ],
    );
    let (base, _) = fixture.stage_full_refresh(base, &intent).await;
    assert_eq!(
        base.current_snapshot().unwrap().summary().operation,
        Operation::Append
    );
    let start = base.current_snapshot_id();
    let intent = fixture.intent(&base, "main", Vec::new());
    let (after, _) = fixture.stage_full_refresh(base, &intent).await;
    let snapshot = after.current_snapshot().unwrap();
    assert_eq!(after.snapshots().len(), 2);
    assert_eq!(snapshot.parent_snapshot_id(), start);
    assert_eq!(snapshot.summary().operation, Operation::Delete);
    assert_eq!(
        snapshot.summary().additional_properties["total-records"],
        "0"
    );
    assert_eq!(snapshot.row_range(), Some((3, 0)));
}

#[tokio::test]
async fn full_refresh_can_replace_historical_unassigned_data() {
    let fixture = Fixture::new();
    let base = fixture.metadata(FormatVersion::V2);
    let intent = fixture.intent(
        &base,
        "main",
        vec![
            AddedContent::new_logical_data(data("s3://b/historic.parquet", 3, Struct::empty()), 0)
                .unwrap(),
        ],
    );
    let (base, _) = fixture
        .stage(
            base,
            &intent,
            &super::super::fast_append::FastAppendPreparer,
        )
        .await;
    let base = base
        .into_builder(None)
        .upgrade_format_version(FormatVersion::V3)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let intent = fixture.intent(
        &base,
        "main",
        vec![
            AddedContent::new_logical_data(
                data("s3://b/replacement.parquet", 2, Struct::empty()),
                0,
            )
            .unwrap(),
        ],
    );
    let (after, _) = fixture.stage_full_refresh(base, &intent).await;
    assert_eq!(after.current_snapshot().unwrap().row_range(), Some((0, 2)));
    assert_eq!(after.next_row_id(), 2);
    let entries = raw_entries(&after, "main", &fixture.operation.begin_attempt().unwrap()).await;
    let old = entries
        .iter()
        .find(|e| e.data_file().file_path() == "s3://b/historic.parquet")
        .unwrap();
    assert_eq!(old.status, ManifestStatus::Deleted);
    assert_eq!(old.data_file().first_row_id(), None);
    assert_eq!(old.sequence_number, Some(1));
    assert_eq!(old.file_sequence_number, Some(1));
}

#[tokio::test]
async fn zero_file_publication_uses_append_with_and_without_an_empty_parent() {
    let fixture = Fixture::new();
    let mut base = fixture.metadata(FormatVersion::V2);
    for _ in 0..2 {
        let intent = OperationIntent::new(OperationIntentParts {
            target: TableTarget {
                ident: TableIdent::from_strs(["db", "t"]).unwrap(),
                uuid: Some(base.uuid()),
            },
            target_ref: "main".into(),
            start: base
                .current_snapshot()
                .map(|s| crate::commit::model::StartSnapshot {
                    snapshot_id: s.snapshot_id(),
                    sequence_number: s.sequence_number(),
                }),
            changes: FileChanges::default(),
            dependencies: vec![Dependency::RefUnchanged],
            protocol: crate::commit::model::CommitProtocol::Legacy,
            shape: RequestShape::SnapshotProducing,
            summary: BTreeMap::from([(
                "novarocks.doc.v2.record.novarocks.test~publication".into(),
                "2.-.YQ".into(),
            )]),
            token: fixture.operation.token(),
        })
        .unwrap();
        let (next, request) = fixture.stage_full_refresh(base, &intent).await;
        assert_eq!(
            next.current_snapshot().unwrap().summary().operation,
            Operation::Append
        );
        assert_eq!(request.artifacts().references().len(), 1);
        assert_eq!(
            next.current_snapshot()
                .unwrap()
                .summary()
                .additional_properties["novarocks.doc.v2.record.novarocks.test~publication"],
            "2.-.YQ"
        );
        base = next;
    }
}
