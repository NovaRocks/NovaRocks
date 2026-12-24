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

use super::*;
use crate::access_binding::IcebergReadBinding;
use crate::catalog::error::{CatalogCommitEvidence, CatalogOutcome};
use crate::catalog::transaction::CommitProof;
use crate::commit::operation::IcebergCommitAttempt;
use crate::commit::staging::StagingBase;
use crate::iceberg::spec::{
    FormatVersion, NestedField, Operation, PartitionSpec, PrimitiveType, Schema, Snapshot,
    SortOrder, Summary, TableMetadata, TableMetadataBuilder,
};
use crate::resources::IcebergCatalogRuntime;
use async_trait::async_trait;
use novarocks_connector_api::connector::ConnectorMutationFailureKind;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorName, LocalConnectorBindingEpoch,
};
use novarocks_resource_api::stop::StopSource;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[path = "tests/retained_sketches.rs"]
mod retained_sketches;

struct Rig {
    _runtime: tokio::runtime::Runtime,
    directory: tempfile::TempDir,
    operation: IcebergCommitOperation,
    stop: StopSource,
    metadata: TableMetadata,
    projection: Projection,
}

impl Rig {
    fn new() -> Self {
        Self::with_table(async |_, location| {
            let schema = Schema::builder()
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .unwrap();
            let metadata = TableMetadataBuilder::new(
                schema,
                PartitionSpec::unpartition_spec(),
                SortOrder::unsorted_order(),
                location,
                FormatVersion::V2,
                HashMap::from([
                    ("commit.retry.num-retries".into(), "2".into()),
                    ("commit.retry.min-wait-ms".into(), "1".into()),
                    ("commit.retry.max-wait-ms".into(), "2".into()),
                    ("commit.retry.total-timeout-ms".into(), "10000".into()),
                ]),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
            append_snapshot(metadata, 7)
        })
    }

    /// Measures the current snapshot of a table built at the given location,
    /// inside the runtime so that it can store statistics files first.
    fn with_table(build: impl AsyncFnOnce(&std::path::Path, String) -> TableMetadata) -> Self {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let location = format!("file://{}", directory.path().display());
        let binding = IcebergReadBinding::new(
            None,
            novarocks_fs::FsAccessResolver::new(),
            Arc::new(novarocks_fs::TokioFileIoRuntime::new(
                runtime.handle().clone(),
            )),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(novarocks_fs::TokioFileIoSpawner::new(
                runtime.handle().clone(),
            )),
        );
        let stop = StopSource::new();
        let operation_id = novarocks_connector_types::testkit::connector_mutation_operation_id();
        let operation = IcebergCommitOperation::new(
            OperationToken::from_mutation(operation_id),
            &location,
            binding,
            ConnectorRequestContext::try_new(
                Instant::now() + Duration::from_secs(30),
                stop.view(),
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap(),
            IcebergCatalogRuntime::new(runtime.handle().clone()),
            OperationLimits::default(),
        )
        .unwrap();
        let metadata = runtime.block_on(build(directory.path(), location));
        let measured = metadata.current_snapshot().unwrap();
        let (snapshot_id, sequence_number) = (measured.snapshot_id(), measured.sequence_number());
        let projection = Projection {
            descriptor: CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").unwrap(),
                catalog_name: CatalogName::parse("statistics-operation-test").unwrap(),
            },
            incarnation: LocalConnectorBindingEpoch::from_bytes([4; 16]),
            operation_id,
            target: crate::iceberg::TableIdent::from_strs(["db", "t"]).unwrap(),
            uuid: metadata.uuid(),
            snapshot_id,
            sequence_number,
            data_version: StatisticsDataVersion::new(Bytes::from_static(b"measured-snapshot-7")),
            revision: StatisticsEvidenceRevision::new(Bytes::from_static(b"revision-7")),
        };
        Self {
            _runtime: runtime,
            directory,
            operation,
            stop,
            metadata,
            projection,
        }
    }

    fn preparer(&self) -> Arc<dyn Preparer> {
        Arc::new(self.draft_preparer(drafts()))
    }

    fn draft_preparer(&self, drafts: Vec<StatisticsArtifactDraft>) -> StatisticsDraftPreparer {
        StatisticsDraftPreparer {
            snapshot_id: self.projection.snapshot_id,
            sequence_number: self.projection.sequence_number,
            drafts: drafts.into(),
            cpu: None,
            cpu_owner: None,
            request: self.operation.request_context().clone(),
            reserved: std::num::NonZeroU64::MIN,
        }
    }

    fn publisher(&self, metadata: TableMetadata, behavior: Behavior) -> Arc<TestPublisher> {
        Arc::new(TestPublisher {
            metadata: Mutex::new(metadata),
            metadata_location: format!(
                "file://{}/metadata/base.metadata.json",
                self.directory.path().display()
            ),
            projection: self.projection.clone(),
            journal: PublicationJournal::new(self.operation.token()),
            behavior,
            sends: AtomicUsize::new(0),
            loads: AtomicUsize::new(0),
            paths: Mutex::new(Vec::new()),
        })
    }

    fn run(
        &self,
        publisher: Arc<TestPublisher>,
        preparer: Arc<dyn Preparer>,
    ) -> ExternalMutationOutcome<()> {
        run_publication(
            &self.operation,
            self.projection.intent().unwrap(),
            preparer,
            Arc::new(publisher.journal.observe(publisher.clone())),
            &publisher.journal,
            RetryPolicy::from_properties(self.metadata.properties()).unwrap(),
        )
    }
}

fn drafts() -> Vec<StatisticsArtifactDraft> {
    let body = Bytes::from_static(include_bytes!(
        "../../../../../../../tests/datasketches-tck/fixtures/theta/rust_quickselect_n1000_ordered_v3.sk"
    ));
    let draft = StatisticsArtifactDraft::try_new(
        vec![1],
        APACHE_DATASKETCHES_THETA_V1,
        body,
        BTreeMap::new(),
    )
    .unwrap();
    validate_artifacts(&[draft.identity().clone()], vec![draft]).unwrap()
}

fn append_snapshot(metadata: TableMetadata, id: i64) -> TableMetadata {
    let snapshot = Snapshot::builder()
        .with_snapshot_id(id)
        .with_parent_snapshot_id(metadata.current_snapshot_id())
        .with_sequence_number(metadata.next_sequence_number())
        .with_timestamp_ms(metadata.last_updated_ms())
        .with_manifest_list(format!(
            "{}/metadata/snapshot-{id}.avro",
            metadata.location()
        ))
        .with_schema_id(metadata.current_schema_id())
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .build();
    metadata
        .into_builder(None)
        .set_branch_snapshot(snapshot, "main")
        .unwrap()
        .build()
        .unwrap()
        .metadata
}

enum Behavior {
    Commit,
    CommitFinalizationFailed,
    Reject,
    Unknown,
    PanicAfterIssue,
    ConflictThenCommit,
    /// The first send conflicts because another ANALYZE of the same snapshot
    /// registered this file first.
    ConflictWithAnalyze(crate::iceberg::spec::StatisticsFile),
    ExpireThenCommit,
    RefuseCapacity,
}

struct TestPublisher {
    metadata: Mutex<TableMetadata>,
    metadata_location: String,
    projection: Projection,
    journal: PublicationJournal<()>,
    behavior: Behavior,
    sends: AtomicUsize,
    loads: AtomicUsize,
    paths: Mutex<Vec<String>>,
}

#[async_trait]
impl Publisher for TestPublisher {
    async fn load_target(&self, _: &IcebergCommitAttempt) -> crate::iceberg::Result<StagingBase> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        Ok(StagingBase::Existing {
            metadata: self.metadata.lock().unwrap().clone(),
            metadata_location: self.metadata_location.clone(),
        })
    }

    fn preflight_recovery(
        &self,
        request: &FrozenRequest,
        operation: &IcebergCommitOperation,
    ) -> crate::iceberg::Result<()> {
        // Exercise actual request ownership and provenance, not an empty
        // synthetic request with a predicted output path.
        assert_eq!(request.shape(), RequestShape::MetadataOnly);
        assert_eq!(
            request.requirements(),
            &[crate::iceberg::TableRequirement::UuidMatch {
                uuid: self.projection.uuid
            }]
        );
        assert_eq!(request.artifacts().references().len(), 1);
        if matches!(self.behavior, Behavior::RefuseCapacity) {
            let mut projection = self.projection.clone();
            projection.data_version = StatisticsDataVersion::new(Bytes::from(vec![b'x'; 65500]));
            return projection.preflight(request, operation, &self.journal);
        }
        self.projection.preflight(request, operation, &self.journal)
    }

    async fn send_once(&self, request: FrozenRequest) -> CatalogOutcome<CommitProof> {
        let send = self.sends.fetch_add(1, Ordering::SeqCst);
        let [crate::iceberg::TableUpdate::SetStatistics { statistics }] = request.updates() else {
            panic!("expected exact statistics update")
        };
        assert_eq!(statistics.snapshot_id, self.projection.snapshot_id);
        self.paths
            .lock()
            .unwrap()
            .push(statistics.statistics_path.clone());
        match self.behavior {
            Behavior::Unknown => {
                return CatalogOutcome::unknown(
                    "injected lost statistics response",
                    CatalogCommitEvidence::for_target("db.t"),
                );
            }
            Behavior::PanicAfterIssue => panic!("injected statistics bridge panic after issue"),
            Behavior::Reject => {
                return CatalogOutcome::uncommitted(
                    ConnectorMutationFailureKind::InvalidRequest,
                    "injected definite statistics rejection",
                );
            }
            Behavior::ConflictThenCommit if send == 0 => {
                let metadata = self.metadata.lock().unwrap().clone();
                *self.metadata.lock().unwrap() = append_snapshot(metadata, 8);
                return CatalogOutcome::uncommitted(
                    ConnectorMutationFailureKind::Conflict,
                    "injected statistics conflict",
                );
            }
            Behavior::ConflictWithAnalyze(ref other) if send == 0 => {
                let mut metadata = self.metadata.lock().unwrap();
                let builder = metadata.clone().into_builder(None);
                *metadata = builder
                    .set_statistics(other.clone())
                    .build()
                    .unwrap()
                    .metadata;
                return CatalogOutcome::uncommitted(
                    ConnectorMutationFailureKind::Conflict,
                    "injected conflict with another ANALYZE",
                );
            }
            _ => {}
        }
        let mut metadata = self.metadata.lock().unwrap();
        let mut builder = metadata.clone().into_builder(None);
        if matches!(self.behavior, Behavior::ExpireThenCommit) {
            builder = builder.remove_snapshots(&[7]);
        }
        *metadata = builder
            .set_statistics(statistics.clone())
            .build()
            .unwrap()
            .metadata;
        if matches!(self.behavior, Behavior::CommitFinalizationFailed) {
            return CatalogOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                receipt: CommitProof::applied(None),
                finalization: ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Unavailable,
                    "injected post-proof catalog finalization failure",
                )),
            };
        }
        CatalogOutcome::committed(CommitProof::applied(None), ExternalMutationEffect::Applied)
    }
}

fn borrowed_source(
    rig: &Rig,
    publisher: &Arc<TestPublisher>,
) -> async_publication::StatisticsPublicationSource {
    async_publication::StatisticsPublicationSource::from_original(
        rig.operation.clone(),
        rig.projection.intent().unwrap(),
        rig.preparer(),
        Arc::new(publisher.journal.observe(publisher.clone())),
        publisher.journal.clone(),
        RetryPolicy::from_properties(rig.metadata.properties()).unwrap(),
    )
}

#[test]
fn borrowed_statistics_source_retains_needed_ready_before_original_gc() {
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::Commit);
    let mut source = borrowed_source(&rig, &publisher);
    rig._runtime.block_on(async {
        let ready = source.finish().await.unwrap();
        let StatisticsPublicationReady::Committed {
            effect: ExternalMutationEffect::Applied,
            finalization: ExternalMutationFinalization::Complete,
            ..
        } = ready
        else {
            panic!("expected applied statistics before cleanup");
        };
        assert!(!publisher.journal.cleanup_inventory_is_disposed());
        assert!(exists(&publisher.paths.lock().unwrap()[0]));
        assert_eq!(source.finish().await.unwrap(), ready);
        assert_eq!(publisher.sends.load(Ordering::SeqCst), 1);
        // This original fixture predates MIO. The new API must refuse its
        // missing source and retain the positive fact; no sync fallback.
        assert!(source.close(rig.operation.request_context()).await.is_err());
        assert_eq!(source.finish().await.unwrap(), ready);
        publisher
            .journal
            .settle_committed_cleanup_in(&rig.operation, rig.operation.request_context())
            .await
            .unwrap();
        assert!(publisher.journal.cleanup_inventory_is_disposed());
        assert!(exists(&publisher.paths.lock().unwrap()[0]));
        assert_eq!(publisher.sends.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn borrowed_statistics_source_unwind_keeps_same_unknown_and_never_republishes() {
    use futures::FutureExt;
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::PanicAfterIssue);
    let mut source = borrowed_source(&rig, &publisher);
    rig._runtime.block_on(async {
        assert!(
            std::panic::AssertUnwindSafe(source.finish())
                .catch_unwind()
                .await
                .is_err()
        );
        assert!(source.finish().await.is_err());
        assert_eq!(publisher.sends.load(Ordering::SeqCst), 1);
        let outcome = publisher
            .journal
            .recover_bridge_in(
                &rig.operation,
                rig.operation.request_context(),
                "original borrowed publication panicked".into(),
            )
            .await;
        let ExternalMutationOutcome::CommitUnknown { evidence, .. } = outcome else {
            panic!("issued mutation without conclusion must retain Unknown");
        };
        assert_eq!(evidence.operation_id(), rig.projection.operation_id);
        assert!(!publisher.journal.cleanup_inventory_is_disposed());
        assert!(exists(&publisher.paths.lock().unwrap()[0]));
        assert!(source.finish().await.is_err());
        assert_eq!(publisher.sends.load(Ordering::SeqCst), 1);
    });
}

fn exists(path: &str) -> bool {
    std::path::Path::new(path.strip_prefix("file://").unwrap()).exists()
}

#[test]
fn statistics_current_head_movement_preserves_measured_snapshot_and_no_cas() {
    let rig = Rig::new();
    let publisher = rig.publisher(append_snapshot(rig.metadata.clone(), 8), Behavior::Commit);
    let outcome = rig.run(publisher.clone(), rig.preparer());
    let ExternalMutationOutcome::KnownCommitted {
        effect: ExternalMutationEffect::Applied,
        cleanup: ExternalMutationFinalization::Complete,
        finalization: ExternalMutationFinalization::Complete,
        ..
    } = outcome
    else {
        panic!("expected committed statistics")
    };
    let metadata = publisher.metadata.lock().unwrap();
    assert_eq!(metadata.current_snapshot_id(), Some(8));
    let statistics = metadata.statistics_for_snapshot(7).unwrap();
    assert!(exists(&statistics.statistics_path));
    assert_eq!(statistics.blob_metadata[0].snapshot_id, 7);
    assert_eq!(statistics.blob_metadata[0].sequence_number, 1);
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 1);
}

#[test]
fn statistics_post_proof_finalization_failure_keeps_commit_and_puffin() {
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::CommitFinalizationFailed);
    let outcome = rig.run(publisher.clone(), rig.preparer());
    assert!(matches!(outcome, ExternalMutationOutcome::KnownCommitted {
        ref finalization, ..
    } if matches!(finalization, ExternalMutationFinalization::Failed(failure) if failure.message().contains("post-proof"))));
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 1);
    assert!(exists(&publisher.paths.lock().unwrap()[0]));
}

#[test]
fn statistics_snapshot_expiration_after_preparation_is_an_accepted_orphan() {
    let rig = Rig::new();
    let publisher = rig.publisher(
        append_snapshot(rig.metadata.clone(), 8),
        Behavior::ExpireThenCommit,
    );
    assert!(matches!(
        rig.run(publisher.clone(), rig.preparer()),
        ExternalMutationOutcome::KnownCommitted {
            finalization: ExternalMutationFinalization::Complete,
            ..
        }
    ));
    let metadata = publisher.metadata.lock().unwrap();
    assert!(metadata.snapshot_by_id(7).is_none());
    assert_eq!(metadata.current_snapshot_id(), Some(8));
    assert!(exists(
        &metadata.statistics_for_snapshot(7).unwrap().statistics_path
    ));
}

#[test]
fn statistics_snapshot_expiration_before_preparation_is_known_uncommitted() {
    let rig = Rig::new();
    let metadata = append_snapshot(rig.metadata.clone(), 8)
        .into_builder(None)
        .remove_snapshots(&[7])
        .build()
        .unwrap()
        .metadata;
    let publisher = rig.publisher(metadata, Behavior::Commit);
    assert!(
        matches!(rig.run(publisher.clone(), rig.preparer()), ExternalMutationOutcome::KnownUncommitted { ref failure, cleanup: ExternalMutationFinalization::Complete } if failure.kind() == ConnectorMutationFailureKind::Conflict)
    );
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 0);
    assert!(rig.operation.artifacts().unwrap().is_empty());
}

#[test]
fn statistics_unknown_retains_actual_complete_recovery_and_never_retries() {
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::Unknown);
    let ExternalMutationOutcome::CommitUnknown { evidence, .. } =
        rig.run(publisher.clone(), rig.preparer())
    else {
        panic!("expected unknown publication")
    };
    assert_eq!(evidence.operation_id(), rig.projection.operation_id);
    assert_eq!(
        evidence.schema_version(),
        STATISTICS_PUBLICATION_EVIDENCE_VERSION
    );
    let payload: StatisticsRecovery = serde_json::from_slice(evidence.connector_payload()).unwrap();
    payload.publication.validate(rig.operation.token()).unwrap();
    assert_eq!(payload.measured_snapshot_id, 7);
    assert_eq!(payload.measured_sequence_number, 1);
    assert!(exists(&payload.statistics_path));
    assert_eq!(rig.operation.artifacts().unwrap().len(), 1);
    assert_eq!(publisher.loads.load(Ordering::SeqCst), 1);
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 1);
    let round_trip: StatisticsRecovery =
        serde_json::from_slice(&serde_json::to_vec(&payload).unwrap()).unwrap();
    assert_eq!(payload.publication, round_trip.publication);
}

#[test]
fn statistics_bridge_panic_after_issue_retains_puffin_and_checked_evidence() {
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::PanicAfterIssue);
    let ExternalMutationOutcome::CommitUnknown { evidence, .. } =
        rig.run(publisher.clone(), rig.preparer())
    else {
        panic!("expected unknown bridge outcome")
    };
    let payload: StatisticsRecovery = serde_json::from_slice(evidence.connector_payload()).unwrap();
    assert!(exists(&payload.statistics_path));
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 1);
    assert_eq!(rig.operation.artifacts().unwrap().len(), 1);
}

#[test]
fn statistics_definite_rejection_cleans_registered_puffin() {
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::Reject);
    assert!(matches!(
        rig.run(publisher.clone(), rig.preparer()),
        ExternalMutationOutcome::KnownUncommitted {
            cleanup: ExternalMutationFinalization::Complete,
            ..
        }
    ));
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 1);
    assert!(!exists(&publisher.paths.lock().unwrap()[0]));
    assert!(rig.operation.artifacts().unwrap().is_empty());
}

#[test]
fn statistics_conflict_reloads_and_allocates_a_fresh_attempt_without_rescanning() {
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::ConflictThenCommit);
    assert!(matches!(
        rig.run(publisher.clone(), rig.preparer()),
        ExternalMutationOutcome::KnownCommitted {
            finalization: ExternalMutationFinalization::Complete,
            ..
        }
    ));
    let paths = publisher.paths.lock().unwrap();
    assert_eq!(paths.len(), 2);
    assert_ne!(paths[0], paths[1]);
    assert!(!exists(&paths[0]));
    assert!(exists(&paths[1]));
    assert_eq!(publisher.loads.load(Ordering::SeqCst), 2);
    assert_eq!(
        publisher.metadata.lock().unwrap().current_snapshot_id(),
        Some(8)
    );
}

#[test]
fn statistics_oversized_identity_refuses_send_and_cleans() {
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::RefuseCapacity);
    let outcome = rig.run(publisher.clone(), rig.preparer());
    assert!(
        matches!(outcome, ExternalMutationOutcome::KnownUncommitted { ref failure, cleanup: ExternalMutationFinalization::Complete } if failure.kind() == ConnectorMutationFailureKind::ResourceExhausted),
        "{outcome:?}"
    );
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 0);
    assert!(rig.operation.artifacts().unwrap().is_empty());
}

#[test]
fn statistics_large_owned_ledger_publishes_with_bounded_recovery() {
    let rig = Rig::new();
    let abandoned = rig.operation.begin_attempt().unwrap();
    for _ in 0..1500 {
        abandoned
            .allocate(crate::commit::model::ArtifactKind::Statistics)
            .unwrap();
    }
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::Commit);
    let outcome = rig.run(publisher.clone(), rig.preparer());
    assert!(
        matches!(
            outcome,
            ExternalMutationOutcome::KnownCommitted {
                finalization: ExternalMutationFinalization::Complete,
                ..
            }
        ),
        "{outcome:?}"
    );
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 1);
    assert!(exists(&publisher.paths.lock().unwrap()[0]));
    assert!(rig.operation.artifacts().unwrap().is_empty());
}

struct RefuseCpuThenStop {
    stop: StopSource,
    submitted: AtomicUsize,
}
impl novarocks_connector_api::connector::StatisticsCpuPort for RefuseCpuThenStop {
    fn submit_in(
        &self,
        source: &mut Option<novarocks_connector_api::connector::StatisticsCpuInput>,
    ) -> Result<(), ConnectorError> {
        assert!(
            source.is_some(),
            "refused original input stays with its owner"
        );
        self.submitted.fetch_add(1, Ordering::SeqCst);
        let refusal = ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
            "original CPU capacity refusal before later stop",
        );
        self.stop.request_stop();
        Err(refusal)
    }
    fn poll_finished(
        &self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), ConnectorError>> {
        panic!("refused CPU source never accepted a physical job")
    }
    fn poll_closed(
        &self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), ConnectorError>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        None
    }
    fn metadata_bytes(&self) -> Result<std::num::NonZeroU64, ConnectorError> {
        panic!("this boundary regression does not install capacity geometry")
    }
}

#[test]
fn scoped_cpu_refusal_survives_later_stop_and_cleans_without_send() {
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::Commit);
    let refusal = Arc::new(RefuseCpuThenStop {
        stop: rig.stop.clone(),
        submitted: AtomicUsize::new(0),
    });
    let cpu: Arc<dyn novarocks_connector_api::connector::StatisticsCpuPort> = refusal.clone();
    let path = Arc::new(Mutex::new(None));
    let atomic = Arc::new(
        crate::fs_io::manifest_stream_tests::AtomicManifestWriterBoundary::new(
            rig.directory.path(),
        ),
    );
    let preparer = Arc::new(AbortableCpuRefusalPreparer {
        inner: StatisticsDraftPreparer {
            cpu: Some(Arc::downgrade(&cpu)),
            cpu_owner: Some((
                rig.projection.descriptor.clone(),
                rig.projection.incarnation,
            )),
            ..rig.draft_preparer(drafts())
        },
        operation: rig.operation.clone(),
        atomic,
        path: path.clone(),
    });
    let outcome = rig.run(publisher.clone(), preparer);
    let ExternalMutationOutcome::KnownUncommitted {
        failure,
        cleanup: ExternalMutationFinalization::Complete,
    } = outcome
    else {
        panic!("original refused publication must remain uncommitted: {outcome:?}");
    };
    assert_eq!(
        failure.kind(),
        ConnectorMutationFailureKind::ResourceExhausted
    );
    assert!(failure.message().contains("original CPU capacity refusal"));
    assert_eq!(refusal.submitted.load(Ordering::SeqCst), 1);
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 0);
    assert!(rig.operation.artifacts().unwrap().is_empty());
    assert!(!exists(path.lock().unwrap().as_ref().unwrap()));
    assert!(
        std::fs::read_dir(rig.directory.path().join(".atomic"))
            .unwrap()
            .next()
            .is_none(),
        "actual abort must remove its atomic temporary file"
    );
}

struct AbortableCpuRefusalPreparer {
    inner: StatisticsDraftPreparer,
    operation: IcebergCommitOperation,
    atomic: Arc<crate::fs_io::manifest_stream_tests::AtomicManifestWriterBoundary>,
    path: Arc<Mutex<Option<String>>>,
}

#[async_trait]
impl Preparer for AbortableCpuRefusalPreparer {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        _: &OperationIntent,
    ) -> crate::iceberg::Result<PreparedChange> {
        let file_io = crate::iceberg::io::FileIOBuilder::new(Arc::new(MetadataFaultStorage {
            inner: Some(view.artifacts().file_io().clone()),
            stop: None,
            atomic: Some((self.operation.clone(), self.atomic.clone())),
        }))
        .build();
        let writer = MetadataFaultWriter {
            inner: view.artifacts(),
            file_io,
            path: self.path.clone(),
        };
        self.inner.prepare_artifacts(view.metadata(), &writer).await
    }
}

struct FailAfterClose {
    inner: StatisticsDraftPreparer,
    stop: Option<StopSource>,
    path: Arc<Mutex<Option<String>>>,
}

#[derive(Clone)]
struct StopAtMetadata(StopSource);

impl std::fmt::Debug for StopAtMetadata {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("StopAtMetadata")
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct MetadataFaultStorage {
    #[serde(skip)]
    inner: Option<crate::iceberg::io::FileIO>,
    #[serde(skip)]
    stop: Option<StopAtMetadata>,
    #[serde(skip)]
    atomic: Option<(
        IcebergCommitOperation,
        Arc<crate::fs_io::manifest_stream_tests::AtomicManifestWriterBoundary>,
    )>,
}

impl MetadataFaultStorage {
    fn inner(&self) -> crate::iceberg::Result<&crate::iceberg::io::FileIO> {
        self.inner.as_ref().ok_or_else(|| {
            preparation_error(internal(
                "Metadata fault fixture has no live operation FileIO",
            ))
        })
    }
}

#[typetag::serde(name = "iru5-statistics-operation-metadata-fault")]
#[async_trait]
impl crate::iceberg::io::Storage for MetadataFaultStorage {
    async fn exists(&self, path: &str) -> crate::iceberg::Result<bool> {
        self.inner()?.exists(path).await
    }

    async fn metadata(
        &self,
        path: &str,
    ) -> crate::iceberg::Result<crate::iceberg::io::FileMetadata> {
        assert!(
            exists(path),
            "metadata fault must follow actual Puffin close"
        );
        let metadata = self.inner()?.new_input(path)?.metadata().await?;
        if self.atomic.is_some() {
            return Ok(metadata);
        }
        if let Some(stop) = &self.stop {
            stop.0.request_stop();
            Ok(metadata)
        } else {
            Err(preparation_error(unavailable(
                "Injected Puffin metadata failure after close",
            )))
        }
    }
    async fn read(&self, path: &str) -> crate::iceberg::Result<Bytes> {
        self.inner()?.new_input(path)?.read().await
    }
    async fn reader(
        &self,
        path: &str,
    ) -> crate::iceberg::Result<Box<dyn crate::iceberg::io::FileRead>> {
        self.inner()?.new_input(path)?.reader().await
    }
    async fn write(&self, path: &str, bytes: Bytes) -> crate::iceberg::Result<()> {
        self.inner()?.new_output(path)?.write(bytes).await
    }
    async fn writer(
        &self,
        path: &str,
    ) -> crate::iceberg::Result<Box<dyn crate::iceberg::io::FileWrite>> {
        if let Some((operation, atomic)) = &self.atomic {
            return atomic.writer(operation, path).await;
        }
        self.inner()?.new_output(path)?.writer().await
    }
    async fn delete(&self, path: &str) -> crate::iceberg::Result<()> {
        self.inner()?.delete(path).await
    }
    async fn delete_prefix(&self, path: &str) -> crate::iceberg::Result<()> {
        self.inner()?.delete_prefix(path).await
    }
    async fn delete_stream(
        &self,
        mut paths: futures::stream::BoxStream<'static, String>,
    ) -> crate::iceberg::Result<()> {
        while let Some(path) = futures::StreamExt::next(&mut paths).await {
            self.delete(&path).await?;
        }
        Ok(())
    }
    fn new_input(&self, path: &str) -> crate::iceberg::Result<crate::iceberg::io::InputFile> {
        Ok(crate::iceberg::io::InputFile::new(
            Arc::new(self.clone()),
            path.into(),
        ))
    }
    fn new_output(&self, path: &str) -> crate::iceberg::Result<crate::iceberg::io::OutputFile> {
        Ok(crate::iceberg::io::OutputFile::new(
            Arc::new(self.clone()),
            path.into(),
        ))
    }
}

#[typetag::serde(name = "iru5-statistics-operation-metadata-fault-factory")]
impl crate::iceberg::io::StorageFactory for MetadataFaultStorage {
    fn build(
        &self,
        _: &crate::iceberg::io::StorageConfig,
    ) -> crate::iceberg::Result<Arc<dyn crate::iceberg::io::Storage>> {
        self.inner()?;
        Ok(Arc::new(self.clone()))
    }
}

struct MetadataFaultWriter<'a> {
    inner: &'a dyn ArtifactWriter,
    file_io: crate::iceberg::io::FileIO,
    path: Arc<Mutex<Option<String>>>,
}

impl ArtifactWriter for MetadataFaultWriter<'_> {
    fn file_io(&self) -> &crate::iceberg::io::FileIO {
        &self.file_io
    }
    fn allocate(
        &self,
        kind: crate::commit::model::ArtifactKind,
    ) -> crate::iceberg::Result<crate::commit::model::ObjectIdentity> {
        let object = self.inner.allocate(kind)?;
        *self.path.lock().unwrap() = Some(object.path().into());
        Ok(object)
    }
    fn attempt_token(&self) -> crate::commit::model::AttemptToken {
        self.inner.attempt_token()
    }
    fn check_active(&self) -> crate::iceberg::Result<()> {
        self.inner.check_active()
    }
    fn snapshot_artifacts(
        &self,
        lists: &[crate::commit::model::ObjectIdentity],
        statistics: &[crate::commit::model::ObjectIdentity],
    ) -> crate::iceberg::Result<crate::commit::model::AttemptArtifacts> {
        self.inner.snapshot_artifacts(lists, statistics)
    }

    fn record_manifest(
        &self,
        object: &crate::commit::model::ObjectIdentity,
        added_paths: &[String],
        existing_paths: &[String],
        replaces: &[String],
    ) -> crate::iceberg::Result<()> {
        self.inner
            .record_manifest(object, added_paths, existing_paths, replaces)
    }

    fn record_manifest_list(
        &self,
        object: &crate::commit::model::ObjectIdentity,
        snapshot_id: i64,
        paths: &[String],
    ) -> crate::iceberg::Result<()> {
        self.inner.record_manifest_list(object, snapshot_id, paths)
    }
    fn stage_snapshot_id(
        &self,
        stage: usize,
        metadata: &crate::iceberg::spec::TableMetadata,
    ) -> crate::iceberg::Result<i64> {
        self.inner.stage_snapshot_id(stage, metadata)
    }
}

#[async_trait]
impl Preparer for FailAfterClose {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        _: &OperationIntent,
    ) -> crate::iceberg::Result<PreparedChange> {
        let file_io = crate::iceberg::io::FileIOBuilder::new(Arc::new(MetadataFaultStorage {
            inner: Some(view.artifacts().file_io().clone()),
            stop: self.stop.clone().map(StopAtMetadata),
            atomic: None,
        }))
        .build();
        let writer = MetadataFaultWriter {
            inner: view.artifacts(),
            file_io,
            path: self.path.clone(),
        };
        self.inner.prepare_artifacts(view.metadata(), &writer).await
    }
}

#[test]
fn statistics_failure_after_puffin_close_is_typed_and_cleans_complete_object() {
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::Commit);
    let path = Arc::new(Mutex::new(None));
    let preparer = Arc::new(FailAfterClose {
        inner: rig.draft_preparer(drafts()),
        stop: None,
        path: path.clone(),
    });
    assert!(
        matches!(rig.run(publisher.clone(), preparer), ExternalMutationOutcome::KnownUncommitted { ref failure, cleanup: ExternalMutationFinalization::Complete } if failure.kind() == ConnectorMutationFailureKind::Unavailable)
    );
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 0);
    assert!(!exists(path.lock().unwrap().as_ref().unwrap()));
}

#[test]
fn statistics_cancellation_after_puffin_close_vetoes_send_and_cleans() {
    let rig = Rig::new();
    let publisher = rig.publisher(rig.metadata.clone(), Behavior::Commit);
    let path = Arc::new(Mutex::new(None));
    let preparer = Arc::new(FailAfterClose {
        inner: rig.draft_preparer(drafts()),
        stop: Some(rig.stop.clone()),
        path: path.clone(),
    });
    assert!(
        matches!(rig.run(publisher.clone(), preparer), ExternalMutationOutcome::KnownUncommitted { ref failure, cleanup: ExternalMutationFinalization::Complete } if failure.kind() == ConnectorMutationFailureKind::Cancelled)
    );
    assert_eq!(publisher.sends.load(Ordering::SeqCst), 0);
    assert!(!exists(path.lock().unwrap().as_ref().unwrap()));
}
