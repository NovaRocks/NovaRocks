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

//! White-box tests: they observe which columns a session asks to compute and what
//! a commit attempt publishes, before either reaches a plan or a catalog.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::datatypes::Field;
use async_trait::async_trait;
use novarocks_connector_api::connector::write_stack::ConnectorManagedPublicationShape;
use novarocks_connector_api::connector::{
    ConnectorManagedPublicationEmptyInputDisposition, ConnectorManagedPublicationTechnique,
    ConnectorWriteAdmissionPurpose, ExternalMutationEffect, StatisticsArtifactDraft,
    StatisticsArtifactIdentity,
};
use novarocks_connector_types::{
    ConnectorWriteFieldBinding, ConnectorWriteFieldToken, ConnectorWriteInputShape,
};
use novarocks_iceberg_functions::estimate_compact_theta;
use novarocks_scalar_types::FunctionValueType;

use crate::catalog::error::CatalogOutcome;
use crate::catalog::transaction::CommitProof;
use crate::commit::CommitOpKind;
use crate::commit::attempt::{self, Publisher, RetryPolicy};
use crate::commit::fast_append::FastAppendPreparer;
use crate::commit::model::{
    AddedContent, CommitProtocol, FileChanges, FrozenRequest, MvRefreshMode, OperationIntent,
    OperationIntentParts, PublicationOutcome, RequestShape, StartSnapshot, TableTarget,
    WriterSchemaSpec,
};
use crate::commit::operation::{IcebergCommitAttempt, IcebergCommitOperation};
use crate::commit::overwrite::preparer_tests::{Fixture, data};
use crate::commit::staging::{PreparedChange, StagingBase};
use crate::commit::write_stack::control::incremental_statistics::artifacts_for_staged_metadata;
use crate::commit::write_stack::control::{WriteStatisticsPreparer, session_plan_from_targets};
use crate::commit::write_stack::domain::{
    IcebergWriteFlavor, IcebergWriteSessionId, IcebergWriteTableFacts,
};
use crate::commit::write_stack::flavor::{
    plan_document_publication_branches, plan_ordinary_branches,
};
use crate::commit::write_stack::planning::{IcebergBranchSessionPlanInput, plan_branch_session};
use crate::commit::write_stack::test_support::{
    document_publication_facts_with_shape, session_material, table_facts,
};
use crate::commit::write_stack::tests::{adapter, request_context};
use crate::fixtures::statistics::{
    SketchSpec, SnapshotSpec, linear, local_file_io, local_path, observing_opens, registered_blob,
    registration, schema, table_metadata, theta, with_only_snapshots, write_statistics,
};
use crate::iceberg::TableUpdate;
use crate::iceberg::puffin::APACHE_DATASKETCHES_THETA_V1;
use crate::iceberg::spec::{
    Operation, PrimitiveType, Schema, StatisticsFile, Struct, TableMetadata,
};
use crate::statistics_ancestry::SketchScope;

const LOCATION: &str = "file:///incremental-statistics";

fn columns(columns: &[(i32, &str)]) -> Schema {
    let columns: Vec<_> = columns
        .iter()
        .map(|(id, name)| (*id, *name, PrimitiveType::Int))
        .collect();
    schema(&columns)
}

fn id_and_k() -> Schema {
    columns(&[(1, "id"), (2, "k")])
}

fn table(schemas: &[Schema], len: i64, statistics: Vec<StatisticsFile>) -> TableMetadata {
    table_metadata(LOCATION, schemas, &linear(len), statistics)
}

#[derive(Clone, Copy)]
enum Write {
    Insert,
    /// A refresh of the data table, or of the private aggregate-state table,
    /// whose rows arrive as change events.
    Refresh(
        ConnectorManagedPublicationTechnique,
        ConnectorManagedPublicationShape,
    ),
}

const DATA_REFRESH: Write = Write::Refresh(
    ConnectorManagedPublicationTechnique::Incremental,
    ConnectorManagedPublicationShape::Data,
);
const STATE_REFRESH: Write = Write::Refresh(
    ConnectorManagedPublicationTechnique::Incremental,
    ConnectorManagedPublicationShape::InsertOnlyChangeStream,
);
const FULL_REFRESH: Write = Write::Refresh(
    ConnectorManagedPublicationTechnique::Full,
    ConnectorManagedPublicationShape::Data,
);

/// The fields a session planned on the table's current snapshot computes.
fn computed(metadata: &TableMetadata, write: Write) -> BTreeSet<i32> {
    let like = table_facts();
    let facts = IcebergWriteTableFacts::try_new(
        like.table_uuid().to_string(),
        like.namespace().to_string(),
        like.table_name().to_string(),
        "s3://b/wh/db/t".to_string(),
        "s3://b/wh/db/t/data".to_string(),
        "main".to_string(),
        metadata.current_snapshot_id(),
        metadata.last_sequence_number(),
        metadata.current_schema_id(),
        metadata.default_partition_spec_id(),
        2,
    )
    .unwrap();
    let fields = metadata.current_schema().as_struct().fields().iter();
    let input = ConnectorWriteInputShape::Data {
        fields: fields
            .map(|field| {
                let carrier = crate::iceberg::arrow::type_to_arrow_type(&field.field_type).unwrap();
                ConnectorWriteFieldBinding::try_new_typed(
                    ConnectorWriteFieldToken::from_bytes([field.id as u8; 32]),
                    Field::new(&field.name, carrier.clone(), true),
                    FunctionValueType::new(carrier, true),
                )
                .unwrap()
            })
            .collect(),
    };
    let mut material = session_material(input);
    material.table = facts.clone();
    let flavor = match write {
        Write::Insert => plan_ordinary_branches(IcebergWriteFlavor::Append, &material),
        Write::Refresh(technique, shape) => plan_document_publication_branches(
            &material,
            document_publication_facts_with_shape(
                technique,
                ConnectorManagedPublicationEmptyInputDisposition::CommitEmptyWrite,
                shape,
            ),
        ),
    }
    .unwrap();
    let (handle, targets) = plan_branch_session(
        IcebergWriteSessionId::new(),
        IcebergBranchSessionPlanInput {
            flavor: flavor.flavor,
            purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
            table: facts,
            base_version_digest: None,
            document_publication: flavor.document_publication,
            staged_metadata: None,
            rewrite_inputs: flavor.rewrite_inputs,
            repartition: None,
            writer_table: None,
            branches: flavor.branches,
        },
    )
    .unwrap();
    let plan = session_plan_from_targets(
        &adapter("unit", 1),
        handle,
        targets,
        Some(metadata),
        true,
        Some(&request_context()),
    )
    .unwrap();
    plan.targets()
        .iter()
        .flat_map(|target| target.statistics().requirements())
        .map(|requirement| requirement.artifact().input_fields()[0])
        .collect()
}

#[test]
fn only_columns_with_a_reusable_sketch_are_computed() {
    let widened = schema(&[
        (1, "id", PrimitiveType::Int),
        (2, "k", PrimitiveType::Int),
        (3, "widened", PrimitiveType::Long),
        (4, "added", PrimitiveType::Int),
    ]);
    let original = columns(&[(1, "id"), (2, "k"), (3, "widened")]);
    let metadata = table_metadata(
        LOCATION,
        &[original, widened],
        &[
            SnapshotSpec::append(1, None),
            SnapshotSpec::append(2, Some(1)).with_schema(1),
        ],
        vec![registration(1, &[(1, Some("4")), (3, Some("4"))])],
    );
    assert_eq!(
        computed(&metadata, Write::Insert),
        BTreeSet::from([1, 3]),
        "k was never analyzed and one column is new"
    );
    let unanalyzed = table(&[id_and_k()], 1, Vec::new());
    assert!(computed(&unanalyzed, Write::Insert).is_empty());
}

#[test]
fn every_column_is_computed_when_no_earlier_rows_remain() {
    let all = BTreeSet::from([1, 2]);
    let unwritten = table_metadata(LOCATION, &[id_and_k()], &[], Vec::new());
    assert_eq!(computed(&unwritten, Write::Insert), all);

    let snapshots = [
        SnapshotSpec::append(1, None).with_total_records(9),
        SnapshotSpec::append(2, Some(1))
            .with_operation(Operation::Delete)
            .with_total_records(0),
    ];
    let emptied = table_metadata(LOCATION, &[id_and_k()], &snapshots, Vec::new());
    assert_eq!(computed(&emptied, Write::Insert), all);
    assert_eq!(computed(&emptied, DATA_REFRESH), all);

    let populated = table(&[id_and_k()], 1, Vec::new());
    assert_eq!(computed(&populated, FULL_REFRESH), all);
}

#[test]
fn missing_record_count_does_not_imply_an_empty_snapshot() {
    let metadata = table_metadata(
        LOCATION,
        &[id_and_k()],
        &[SnapshotSpec::append(1, None)],
        Vec::new(),
    );
    assert!(
        !metadata
            .current_snapshot()
            .unwrap()
            .summary()
            .additional_properties
            .contains_key("total-records")
    );
    assert!(computed(&metadata, Write::Insert).is_empty());
}

#[test]
fn only_normalized_s3_tables_roots_skip_write_statistics() {
    use crate::catalog_control::statistics::is_s3_tables_location;
    assert!(!is_s3_tables_location("s3://x--table-s3/"));
    for (location, skip) in [
        ("s3://x--table-s3", true),
        ("s3://x--table-s3/", true),
        ("s3://x--table-s3/path", false),
        ("s3://bucket/path--table-s3", false),
        ("s3a://x--table-s3", false),
        ("s3://ordinary", false),
    ] {
        let metadata = table_metadata(location, &[id_and_k()], &[], Vec::new());
        assert_eq!(
            is_s3_tables_location(metadata.location()),
            skip,
            "{location}"
        );
        assert_eq!(
            computed(&metadata, Write::Insert).is_empty(),
            skip,
            "{location}"
        );
    }
}

#[test]
fn a_refresh_looks_at_its_base_snapshot_alone() {
    let metadata = table(
        &[id_and_k()],
        2,
        vec![registration(1, &[(1, Some("4")), (2, Some("4"))])],
    );
    assert_eq!(
        computed(&metadata, Write::Insert),
        BTreeSet::from([1, 2]),
        "an INSERT sees the same history"
    );
    for refresh in [DATA_REFRESH, STATE_REFRESH] {
        assert!(computed(&metadata, refresh).is_empty());
    }
    let current = table(
        &[id_and_k()],
        2,
        vec![
            registration(1, &[(1, Some("4"))]),
            registration(2, &[(2, Some("4"))]),
        ],
    );
    for refresh in [DATA_REFRESH, STATE_REFRESH] {
        assert_eq!(computed(&current, refresh), BTreeSet::from([2]));
    }
}

fn draft(field: i32, values: impl IntoIterator<Item = i32>) -> StatisticsArtifactDraft {
    StatisticsArtifactDraft::from_identity(
        StatisticsArtifactIdentity::try_new(vec![field], APACHE_DATASKETCHES_THETA_V1).unwrap(),
        theta(values),
        Default::default(),
    )
    .unwrap()
}

/// Each published column with the NDV its body holds. The property must agree.
fn published(artifacts: &[StatisticsArtifactDraft]) -> BTreeMap<i32, f64> {
    artifacts
        .iter()
        .map(|artifact| {
            let ndv = estimate_compact_theta(artifact.body()).unwrap();
            assert_eq!(
                artifact.properties()[crate::stats_loader::NDV_PROPERTY],
                (ndv as u64).to_string()
            );
            (artifact.identity().input_fields()[0], ndv)
        })
        .collect()
}

#[tokio::test]
async fn sketches_from_different_snapshots_merge_into_one_new_set() {
    let directory = tempfile::tempdir().unwrap();
    let io = local_file_io(directory.path());
    let older = local_path(directory.path(), "older.puffin");
    let newer = local_path(directory.path(), "newer.puffin");
    let statistics = vec![
        write_statistics(
            &io,
            &older,
            1,
            vec![SketchSpec::column(1, 0..50), SketchSpec::column(2, 0..4)],
        )
        .await,
        write_statistics(&io, &newer, 2, vec![SketchSpec::column(1, 0..100)]).await,
    ];
    // Snapshot 3 is a DELETE without statistics; snapshot 4 is the staged INSERT.
    let mut snapshots = linear(4);
    snapshots[2] = SnapshotSpec::append(3, Some(2)).with_operation(Operation::Delete);
    let metadata = table_metadata(LOCATION, &[id_and_k()], &snapshots, statistics);
    let current = vec![draft(1, 90..110), draft(2, 3..9)];

    let (merged, opens) = observing_opens(artifacts_for_staged_metadata(
        &metadata,
        &io,
        "main",
        CommitOpKind::FastAppend,
        SketchScope::History,
        current,
    ))
    .await;
    // id: 0..100 with 90..110; k: 0..4 with 3..9.
    assert_eq!(
        published(&merged.unwrap()),
        BTreeMap::from([(1, 110.0), (2, 9.0)])
    );
    assert_eq!((opens.of(&older), opens.of(&newer)), (1, 1));
}

#[tokio::test]
async fn columns_sharing_a_file_open_it_once() {
    let directory = tempfile::tempdir().unwrap();
    let io = local_file_io(directory.path());
    let path = local_path(directory.path(), "shared.puffin");
    let sketches = vec![SketchSpec::column(1, 0..5), SketchSpec::column(2, 0..3)];
    let file = write_statistics(&io, &path, 1, sketches).await;
    let metadata = table(&[id_and_k()], 2, vec![file]);
    let (merged, opens) = observing_opens(artifacts_for_staged_metadata(
        &metadata,
        &io,
        "main",
        CommitOpKind::FastAppend,
        SketchScope::History,
        vec![draft(1, 5..7), draft(2, 0..3)],
    ))
    .await;
    assert_eq!(
        published(&merged.unwrap()),
        BTreeMap::from([(1, 7.0), (2, 3.0)])
    );
    assert_eq!(opens.of(&path), 1);
}

/// Publishing the new rows' sketch alone would describe them as the whole table.
#[tokio::test]
async fn a_column_without_a_reusable_sketch_is_not_published() {
    let metadata = table(&[id_and_k()], 2, Vec::new());
    let io = crate::iceberg::io::FileIO::new_with_memory();
    let merged = artifacts_for_staged_metadata(
        &metadata,
        &io,
        "main",
        CommitOpKind::FastAppend,
        SketchScope::History,
        vec![draft(1, 0..5), draft(2, 0..5)],
    )
    .await
    .unwrap();
    assert!(merged.is_empty());
}

/// ANALYZE can measure a column that its snapshot was written without, and a
/// later ALTER can widen a measured column. Both continue from that sketch.
#[tokio::test]
async fn columns_changed_after_their_snapshot_are_merged() {
    let directory = tempfile::tempdir().unwrap();
    let io = local_file_io(directory.path());
    let path = local_path(directory.path(), "analyzed.puffin");
    let sketches = vec![SketchSpec::column(1, 0..5), SketchSpec::column(3, [7])];
    let file = write_statistics(&io, &path, 1, sketches).await;
    let evolved = schema(&[
        (1, "id", PrimitiveType::Long),
        (2, "k", PrimitiveType::Int),
        (3, "added", PrimitiveType::Int),
    ]);
    let metadata = table_metadata(
        LOCATION,
        &[id_and_k(), evolved],
        &[
            SnapshotSpec::append(1, None),
            SnapshotSpec::append(2, Some(1)).with_schema(1),
        ],
        vec![file],
    );
    let merged = artifacts_for_staged_metadata(
        &metadata,
        &io,
        "main",
        CommitOpKind::FastAppend,
        SketchScope::History,
        vec![draft(1, 5..7), draft(2, 0..2), draft(3, 7..9)],
    )
    .await
    .unwrap();
    assert_eq!(published(&merged), BTreeMap::from([(1, 7.0), (3, 2.0)]));
}

/// A registration can outlive its snapshot in the loaded metadata. Planning and
/// commit then agree that the column has no sketch, and nothing is opened.
#[tokio::test]
async fn a_registration_without_its_snapshot_is_no_sketch() {
    let full = table(
        &[id_and_k()],
        3,
        vec![registration(1, &[(1, Some("4")), (2, Some("4"))])],
    );
    assert!(computed(&with_only_snapshots(&full, &[3]), Write::Insert).is_empty());
    let io = crate::iceberg::io::FileIO::new_with_memory();
    let merged = artifacts_for_staged_metadata(
        &with_only_snapshots(&full, &[2, 3]),
        &io,
        "main",
        CommitOpKind::FastAppend,
        SketchScope::History,
        vec![draft(1, 0..5), draft(2, 0..5)],
    )
    .await
    .unwrap();
    assert!(merged.is_empty());
}

/// Counts requests that reached the catalog and keeps the last one's updates.
struct Catalog<'a> {
    fixture: &'a Fixture,
    metadata: TableMetadata,
    sends: AtomicUsize,
    registered: std::sync::Mutex<Option<StatisticsFile>>,
}

#[async_trait]
impl Publisher for Catalog<'_> {
    async fn load_target(&self, _: &IcebergCommitAttempt) -> crate::iceberg::Result<StagingBase> {
        Ok(StagingBase::Existing {
            metadata: self.metadata.clone(),
            metadata_location: local_path(self.fixture.directory.path(), "base.metadata.json"),
        })
    }

    fn preflight_recovery(
        &self,
        _: &FrozenRequest,
        _: &IcebergCommitOperation,
    ) -> crate::iceberg::Result<()> {
        Ok(())
    }

    async fn send_once(&self, request: FrozenRequest) -> CatalogOutcome<CommitProof> {
        self.sends.fetch_add(1, Ordering::SeqCst);
        *self.registered.lock().unwrap() =
            request.updates().iter().find_map(|update| match update {
                TableUpdate::SetStatistics { statistics } => Some(statistics.clone()),
                _ => None,
            });
        CatalogOutcome::committed(
            CommitProof::applied(request.ref_snapshot_after(request.target_ref())),
            ExternalMutationEffect::Applied,
        )
    }
}

fn intent(
    fixture: &Fixture,
    metadata: &TableMetadata,
    protocol: CommitProtocol,
) -> OperationIntent {
    let path = local_path(fixture.directory.path(), "new.parquet");
    let added = AddedContent::new_logical_data(data(&path, 3, Struct::empty()), 0).unwrap();
    let start = metadata.current_snapshot().map(|snapshot| StartSnapshot {
        snapshot_id: snapshot.snapshot_id(),
        sequence_number: snapshot.sequence_number(),
    });
    OperationIntent::new(OperationIntentParts {
        target: TableTarget {
            ident: crate::iceberg::TableIdent::from_strs(["db", "t"]).unwrap(),
            uuid: Some(metadata.uuid()),
        },
        target_ref: "main".into(),
        start,
        changes: FileChanges {
            added: vec![added],
            removed: Vec::new(),
        },
        dependencies: Vec::new(),
        protocol,
        shape: RequestShape::SnapshotProducing,
        summary: Default::default(),
        token: fixture.operation.token(),
    })
    .unwrap()
}

fn insert(metadata: &TableMetadata) -> CommitProtocol {
    CommitProtocol::Append {
        schema: Arc::clone(metadata.current_schema()),
        output_spec_id: metadata.default_partition_spec_id(),
    }
}

fn refresh(metadata: &TableMetadata, mode: MvRefreshMode) -> CommitProtocol {
    CommitProtocol::MvRefresh {
        mode,
        admitted: Default::default(),
        writer: WriterSchemaSpec {
            schema_id: metadata.current_schema_id(),
            default_spec_id: metadata.default_partition_spec_id(),
        },
    }
}

struct Committed {
    outcome: Result<(), String>,
    sends: usize,
    registered: Option<StatisticsFile>,
}

/// Commits one append that computed both columns on the new rows.
async fn commit(
    fixture: &Fixture,
    metadata: &TableMetadata,
    protocol: CommitProtocol,
) -> Committed {
    let catalog = Catalog {
        fixture,
        metadata: metadata.clone(),
        sends: AtomicUsize::new(0),
        registered: Default::default(),
    };
    let statistics = WriteStatisticsPreparer {
        op_kind: CommitOpKind::FastAppend,
        drafts: vec![draft(1, 90..110), draft(2, 3..9)],
    };
    let report = attempt::run(
        &fixture.operation,
        &intent(fixture, metadata, protocol),
        &PreparedChange::default(),
        &[&FastAppendPreparer, &statistics],
        &catalog,
        RetryPolicy::from_properties(metadata.properties()).unwrap(),
    )
    .await;
    Committed {
        outcome: match report.publication {
            PublicationOutcome::Committed(_) => Ok(()),
            other => Err(format!("{other:?}")),
        },
        sends: catalog.sends.load(Ordering::SeqCst),
        registered: catalog.registered.into_inner().unwrap(),
    }
}

/// A table with real manifests: `snapshots` appends of one file each.
async fn written_table(fixture: &Fixture, snapshots: usize) -> TableMetadata {
    let location = format!("file://{}", fixture.directory.path().display());
    let mut metadata = table_metadata(&location, &[id_and_k()], &[], Vec::new());
    for _ in 0..snapshots {
        let next = intent(fixture, &metadata, insert(&metadata));
        metadata = fixture.stage(metadata, &next, &FastAppendPreparer).await.0;
    }
    metadata
}

fn with_statistics(metadata: &TableMetadata, file: StatisticsFile) -> TableMetadata {
    metadata
        .clone()
        .into_builder(None)
        .set_statistics(file)
        .build()
        .unwrap()
        .metadata
}

#[tokio::test]
async fn publishing_computed_drafts_checks_the_staged_location_before_writing_statistics() {
    for (location, publish) in [
        ("s3://orders--table-s3/", false),
        ("s3://orders--table-s3/path", true),
    ] {
        // The operation writes to its local fixture directory. Only the table
        // returned by the catalog determines whether statistics can be sent.
        let fixture = Fixture::new();
        let metadata = table_metadata(location, &[id_and_k()], &[], Vec::new());
        let trace = Arc::new(std::sync::Mutex::new(Vec::new()));
        let committed = crate::fs_io::TEST_STORAGE_REQUESTS
            .scope(
                trace.clone(),
                commit(&fixture, &metadata, insert(&metadata)),
            )
            .await;
        assert_eq!(committed.outcome, Ok(()));
        assert_eq!(committed.sends, 1);
        assert_eq!(committed.registered.is_some(), publish);
        assert_eq!(
            trace
                .lock()
                .unwrap()
                .iter()
                .any(|event| event.operation == "write" && event.path.ends_with(".puffin")),
            publish
        );
    }
}

#[tokio::test]
async fn a_refresh_publishes_nothing_from_older_snapshots() {
    let seed = Fixture::new();
    let metadata = written_table(&seed, 2).await;
    let current = metadata.current_snapshot().unwrap();
    let older = current.parent_snapshot_id().unwrap();
    let io = local_file_io(seed.directory.path());
    let path = local_path(seed.directory.path(), "older.puffin");
    let sketches = vec![SketchSpec::column(1, 0..100), SketchSpec::column(2, 0..4)];
    let file = write_statistics(&io, &path, older, sketches).await;
    let metadata = with_statistics(&metadata, file);

    for mode in [MvRefreshMode::Incremental, MvRefreshMode::AggregateState] {
        let fixture = Fixture::new();
        let protocol = refresh(&metadata, mode);
        let (committed, opens) = observing_opens(commit(&fixture, &metadata, protocol)).await;
        assert_eq!(committed.outcome, Ok(()));
        assert_eq!(committed.registered, None);
        assert_eq!(opens.of(&path), 0);
    }

    let fixture = Fixture::new();
    let (committed, opens) = observing_opens(commit(&fixture, &metadata, insert(&metadata))).await;
    assert_eq!(committed.outcome, Ok(()));
    let registered = committed.registered.expect("an INSERT merges both columns");
    let ndv: BTreeMap<i32, &str> = registered
        .blob_metadata
        .iter()
        .map(|blob| (blob.fields[0], blob.properties["ndv"].as_str()))
        .collect();
    assert_eq!(ndv, BTreeMap::from([(1, "110"), (2, "9")]));
    assert_eq!(opens.of(&path), 1);
}

/// The registration promised a sketch, so losing it is corruption and not the
/// absence of statistics. Nothing is sent, and new healthy statistics recover.
#[tokio::test]
async fn unreadable_statistics_fail_before_anything_is_sent() {
    let seed = Fixture::new();
    let metadata = written_table(&seed, 1).await;
    let snapshot = metadata.current_snapshot_id().unwrap();
    let directory = seed.directory.path();
    let io = local_file_io(directory);

    let mut absent = registration(snapshot, &[(1, Some("4"))]);
    absent.statistics_path = local_path(directory, "absent.puffin");
    let corrupt = write_statistics(
        &io,
        &local_path(directory, "corrupt.puffin"),
        snapshot,
        vec![SketchSpec::column(1, 0..4).with_body(b"corrupt")],
    )
    .await;
    let mut lacking = write_statistics(
        &io,
        &local_path(directory, "lacking.puffin"),
        snapshot,
        vec![SketchSpec::column(1, 0..4)],
    )
    .await;
    lacking
        .blob_metadata
        .push(registered_blob(snapshot, 2, Some("4")));

    for file in [absent, corrupt, lacking] {
        let path = file.statistics_path.clone();
        let broken = with_statistics(&metadata, file);
        let fixture = Fixture::new();
        let committed = commit(&fixture, &broken, insert(&broken)).await;
        let error = committed.outcome.unwrap_err();
        assert!(error.contains(&path), "{error}");
        assert_eq!(committed.sends, 0);
    }

    let healthy = write_statistics(
        &io,
        &local_path(directory, "healthy.puffin"),
        snapshot,
        vec![SketchSpec::column(1, 0..100)],
    )
    .await;
    let repaired = with_statistics(&metadata, healthy);
    let fixture = Fixture::new();
    let committed = commit(&fixture, &repaired, insert(&repaired)).await;
    assert_eq!(committed.outcome, Ok(()));
    assert_eq!(committed.sends, 1);
}
