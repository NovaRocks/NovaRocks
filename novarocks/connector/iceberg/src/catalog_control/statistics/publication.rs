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

//! One measured statistics intent, prepared on fresh authoritative metadata.

use super::*;
use crate::commit::attempt::observation::PublicationJournal;
use crate::commit::attempt::prepared::CatalogPublisher;
use crate::commit::attempt::{self, Publisher, RecoveryPreflight, RetryPolicy};
use crate::commit::model::{
    ArtifactWriter, BaseIdentity, Dependency, FileChanges, FrozenRequest, OperationIntent,
    OperationIntentParts, OperationToken, RequestShape, StartSnapshot, TableTarget,
};
use crate::commit::operation::{IcebergCommitOperation, OperationLimits};
use crate::commit::recovery::FrozenPublicationFacts;
use crate::commit::staging::{PreparedChange, Preparer, StagedView};
use crate::iceberg::spec::TableMetadata;
use crate::statistics_ancestry::{SketchScope, reusable_sketches};
use crate::stats_assembler::{RetainedSketch, statistics_publication_owned_bytes};
use crate::stats_loader::StatsLoader;
use serde::{Deserialize, Serialize};

pub(super) fn preparation_error(error: ConnectorError) -> crate::iceberg::Error {
    crate::iceberg::Error::new(crate::iceberg::ErrorKind::Unexpected, error.message())
        .with_source(error)
}

/// Measurements and aggregate bodies never change when catalog metadata moves.
pub(super) struct StatisticsDraftPreparer {
    pub(super) snapshot_id: i64,
    pub(super) sequence_number: i64,
    pub(super) drafts: Arc<[StatisticsArtifactDraft]>,
    pub(super) cpu:
        Option<std::sync::Weak<dyn novarocks_connector_api::connector::StatisticsCpuPort>>,
    pub(super) cpu_owner: Option<(
        novarocks_connector_types::CatalogConnectorBinding,
        novarocks_connector_types::LocalConnectorBindingEpoch,
    )>,
    pub(super) request: novarocks_connector_api::connector::ConnectorRequestContext,
    /// The peak already reserved on `request` for publishing the drafts alone.
    pub(super) reserved: std::num::NonZeroU64,
}

impl Preparer for StatisticsDraftPreparer {
    fn prepare<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        view: &'life1 StagedView<'life2>,
        _intent: &'life3 OperationIntent,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = crate::iceberg::Result<PreparedChange>>
                + Send
                + 'async_trait,
        >,
    >
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(make_statistics_preparation(
            self,
            view.metadata(),
            view.artifacts(),
        ))
    }
}
fn make_statistics_preparation<'a>(
    original: &'a StatisticsDraftPreparer,
    metadata: &'a TableMetadata,
    writer: &'a dyn ArtifactWriter,
) -> impl std::future::Future<Output = crate::iceberg::Result<PreparedChange>> + Send + 'a {
    original.prepare_artifacts(metadata, writer)
}
/// Actual pointee boxed by the Preparer implementation above. Its nested
/// Puffin/error state is inline in this F, not inferred from the outer caller.
pub(super) fn preparation_future_bytes() -> usize {
    fn bytes<A, B, C, F: std::future::Future>(_: fn(A, B, C) -> F) -> usize {
        std::mem::size_of::<F>()
    }
    bytes(make_statistics_preparation)
}

impl StatisticsDraftPreparer {
    async fn prepare_artifacts(
        &self,
        metadata: &TableMetadata,
        writer: &dyn ArtifactWriter,
    ) -> crate::iceberg::Result<PreparedChange> {
        writer.check_active()?;
        let retained = self.retained_sketches(metadata, writer.file_io()).await;
        writer.check_active()?;
        let retained = retained.map_err(preparation_error)?;
        let cpu = match &self.cpu {
            Some(_) => {
                let (descriptor, incarnation) = self
                    .cpu_owner
                    .as_ref()
                    .expect("scoped statistics preparer retains its Connector owner");
                let cpu = scoped_cpu::original_cpu(&self.cpu).map_err(preparation_error)?;
                Some((cpu, descriptor, *incarnation))
            }
            None => None,
        };
        let written = crate::stats_assembler::write_analyzed_puffin_allocated(
            writer,
            self.snapshot_id,
            self.sequence_number,
            Arc::clone(&self.drafts),
            retained,
            cpu,
        )
        .await;
        let statistics = if self.cpu.is_some() {
            // The scoped writer already preserves the original typed failure.
            // A later stop must not replace a refusal selected before real exit.
            let statistics = written?;
            writer.check_active()?;
            statistics
        } else {
            // Legacy String I/O needs this original typed late-stop projection.
            writer.check_active()?;
            written?
        };
        let statistics = statistics.ok_or_else(|| {
            preparation_error(corrupt(
                "Non-empty statistics drafts produced no Puffin file",
            ))
        })?;
        Ok(PreparedChange {
            requirements: vec![],
            updates: vec![crate::iceberg::TableUpdate::SetStatistics { statistics }],
        })
    }

    /// The sketches of columns this ANALYZE did not compute.
    ///
    /// Registering a file replaces the snapshot's previous one, so sketches that
    /// are not copied into the new file would be lost. Each attempt looks them up
    /// again, because another ANALYZE may have registered more since. The columns
    /// are those of the measured snapshot, which time travel still shows, and
    /// those of the table now, which can be newer than that snapshot.
    ///
    /// Design: ADR-0388 (docs/adr/ADR-0388-reuse-each-columns-nearest-ndv-sketch.md)
    /// Design: ADR-0477 (docs/adr/ADR-0477-keep-column-statistics-through-schema-changes.md)
    async fn retained_sketches(
        &self,
        metadata: &TableMetadata,
        file_io: &crate::iceberg::io::FileIO,
    ) -> Result<Vec<RetainedSketch>, ConnectorError> {
        let measured = metadata
            .snapshot_by_id(self.snapshot_id)
            .ok_or_else(|| corrupt("Statistics preparation lost its measured snapshot"))?
            .schema(metadata)
            .map_err(|error| corrupt(format!("resolve the measured snapshot schema: {error}")))?;
        let computed: BTreeSet<i32> = self
            .drafts
            .iter()
            .flat_map(|draft| draft.identity().input_fields().iter().copied())
            .collect();
        let others = [&measured, metadata.current_schema()]
            .into_iter()
            .flat_map(|schema| schema.field_id_to_fields().keys().copied())
            .filter(|field| !computed.contains(field))
            .collect();
        let earlier = reusable_sketches(metadata, self.snapshot_id, &others, SketchScope::History);
        if earlier.is_empty() {
            return Ok(Vec::new());
        }
        // Whole files, although some of their sketches may not be needed: the
        // exact need is known only after reading each footer.
        let files: BTreeMap<&str, u64> = earlier
            .values()
            .map(|sketch| {
                let bytes = u64::try_from(sketch.file.file_size_in_bytes).unwrap_or(0);
                (sketch.file.statistics_path.as_str(), bytes)
            })
            .collect();
        let peak = files
            .values()
            .fold(self.reserved, |peak, bytes| peak.saturating_add(*bytes));
        self.request.reserve_owned_metadata(peak).await?;
        let mut blobs = StatsLoader::load_registered_blobs(&earlier, file_io)
            .await
            .map_err(corrupt)?;
        Ok(earlier
            .iter()
            .map(|(field, sketch)| RetainedSketch {
                blob: blobs.remove(field).expect("every requested sketch is read"),
                registration: sketch.blob.clone(),
            })
            .collect())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StatisticsRecovery {
    version: u16,
    measured_snapshot_id: i64,
    measured_sequence_number: i64,
    data_version: Vec<u8>,
    evidence_revision: Vec<u8>,
    statistics_path: String,
    publication: FrozenPublicationFacts,
}

#[derive(Clone)]
pub(super) struct Projection {
    pub(super) descriptor: novarocks_connector_types::CatalogConnectorBinding,
    pub(super) incarnation: novarocks_connector_types::LocalConnectorBindingEpoch,
    pub(super) operation_id: novarocks_connector_types::ConnectorMutationOperationId,
    pub(super) target: crate::iceberg::TableIdent,
    pub(super) uuid: uuid::Uuid,
    pub(super) snapshot_id: i64,
    pub(super) sequence_number: i64,
    pub(super) data_version: StatisticsDataVersion,
    pub(super) revision: StatisticsEvidenceRevision,
}

impl Projection {
    pub(super) fn intent(&self) -> crate::iceberg::Result<OperationIntent> {
        OperationIntent::new(OperationIntentParts {
            target: TableTarget {
                ident: self.target.clone(),
                uuid: Some(self.uuid),
            },
            target_ref: "main".into(),
            start: Some(StartSnapshot {
                snapshot_id: self.snapshot_id,
                sequence_number: self.sequence_number,
            }),
            changes: FileChanges::default(),
            dependencies: vec![Dependency::MeasuredSnapshotExists(self.snapshot_id)],
            protocol: crate::commit::model::CommitProtocol::Legacy,
            shape: RequestShape::MetadataOnly,
            summary: BTreeMap::new(),
            token: OperationToken::from_mutation(self.operation_id),
        })
    }

    fn preflight(
        &self,
        request: &FrozenRequest,
        operation: &IcebergCommitOperation,
        journal: &PublicationJournal<()>,
    ) -> crate::iceberg::Result<()> {
        let evidence = self.prepare_evidence(request, operation)?;
        journal.record(evidence, (), request)
    }
    pub(super) fn prepare_evidence(
        &self,
        request: &FrozenRequest,
        operation: &IcebergCommitOperation,
    ) -> crate::iceberg::Result<ExternalMutationEvidence> {
        if request.shape() != RequestShape::MetadataOnly
            || request.identifier() != &self.target
            || request.target_ref() != "main"
            || operation.token() != OperationToken::from_mutation(self.operation_id)
            || !matches!(request.base(), BaseIdentity::Existing { uuid, .. } if *uuid == self.uuid)
        {
            return Err(preparation_error(invalid(
                "Statistics frozen request differs from its original measurement target",
            )));
        }
        let [crate::iceberg::TableUpdate::SetStatistics { statistics }] = request.updates() else {
            return Err(preparation_error(corrupt(
                "Statistics publication must contain exactly one SetStatistics update",
            )));
        };
        if statistics.snapshot_id != self.snapshot_id {
            return Err(preparation_error(corrupt(
                "Statistics publication changed its measured snapshot",
            )));
        }
        let payload = StatisticsRecovery {
            version: STATISTICS_PUBLICATION_EVIDENCE_VERSION,
            measured_snapshot_id: self.snapshot_id,
            measured_sequence_number: self.sequence_number,
            data_version: self.data_version.as_bytes().to_vec(),
            evidence_revision: self.revision.as_bytes().to_vec(),
            statistics_path: statistics.statistics_path.clone(),
            publication: FrozenPublicationFacts::from_request(request, operation)?,
        };
        let mut encoded = StatisticsEvidenceWriter {
            bytes: Vec::with_capacity(
                novarocks_connector_types::MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES,
            ),
            limit_exceeded: false,
        };
        if let Err(error) = serde_json::to_writer(&mut encoded, &payload) {
            return Err(preparation_error(if encoded.limit_exceeded {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "External mutation evidence payload exceeds its original limit",
                )
            } else {
                internal(format!("Encode statistics recovery facts: {error}"))
            }));
        }
        let bytes = encoded.bytes;
        ExternalMutationEvidence::try_new(
            STATISTICS_PUBLICATION_EVIDENCE_VERSION,
            self.descriptor.clone(),
            self.incarnation,
            self.operation_id,
            STATISTICS_OPERATION_KIND,
            Bytes::from(bytes),
        )
        .map_err(preparation_error)
    }

    pub(super) fn preflight_callback(&self, journal: &PublicationJournal<()>) -> RecoveryPreflight {
        let projection = self.clone();
        let journal = journal.clone();
        Arc::new(move |request, operation| projection.preflight(request, operation, &journal))
    }
}

// One bounded first-party encoding buffer. This does not change the evidence
// format or its existing public limit; refusal still precedes send.
struct StatisticsEvidenceWriter {
    bytes: Vec<u8>,
    limit_exceeded: bool,
}
impl std::io::Write for StatisticsEvidenceWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self
            .bytes
            .len()
            .checked_add(bytes.len())
            .is_none_or(|n| n > novarocks_connector_types::MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES)
        {
            self.limit_exceeded = true;
            return Err(std::io::Error::other(
                "Statistics recovery evidence exceeds its original limit",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The runner and the journal own every transition after output allocation.
fn run_publication(
    operation: &IcebergCommitOperation,
    intent: OperationIntent,
    preparer: Arc<dyn Preparer>,
    publisher: Arc<dyn Publisher>,
    journal: &PublicationJournal<()>,
    policy: RetryPolicy,
) -> ExternalMutationOutcome<()> {
    let run_operation = operation.clone();
    match operation.runtime().block_on(async move {
        attempt::run(
            &run_operation,
            &intent,
            &PreparedChange::default(),
            &[preparer.as_ref()],
            publisher.as_ref(),
            policy,
        )
        .await
    }) {
        Ok(report) => journal.project(report),
        Err(error) => {
            let operation_for_recovery = operation.clone();
            let recovery = journal.clone();
            match operation.runtime().block_on(async move {
                recovery
                    .recover_bridge(
                        &operation_for_recovery,
                        format!("Statistics publication runtime bridge failed: {error}"),
                    )
                    .await
            }) {
                Ok(outcome) => outcome,
                // Recovery reads the journal before awaiting cleanup. A second
                // bridge failure must still preserve any observed proof.
                Err(error) => journal.bridge_failure(
                    operation,
                    format!("Statistics publication recovery bridge failed: {error}"),
                ),
            }
        }
    }
}

pub(super) fn publish(
    session: IcebergStatisticsCollectionSession,
    drafts: Vec<StatisticsArtifactDraft>,
    revision: StatisticsEvidenceRevision,
) -> Result<ExternalMutationOutcome<()>, ConnectorError> {
    let snapshot_id = session
        .snapshot_id
        .ok_or_else(|| corrupt("Statistics session has no measured snapshot"))?;
    let sequence_number = session
        .sequence_number
        .ok_or_else(|| corrupt("Statistics session has no measured sequence"))?;
    let projection = Projection {
        descriptor: session.connector.descriptor().clone(),
        incarnation: session.connector.incarnation(),
        operation_id: session.operation_id,
        target: session.physical_table.identifier().clone(),
        uuid: session.physical_table.metadata().uuid(),
        snapshot_id,
        sequence_number,
        data_version: session.data_version.clone(),
        revision,
    };
    let intent = projection
        .intent()
        .map_err(|error| corrupt(error.to_string()))?;
    let policy = match RetryPolicy::from_properties(session.physical_table.metadata().properties())
    {
        Ok(policy) => policy,
        Err(error) => return Ok(known_uncommitted(invalid(error.to_string()))),
    };
    let operation = match IcebergCommitOperation::new(
        intent.token(),
        session.physical_table.metadata().location(),
        session
            .connector
            .runtime()
            .resources()
            .planning_binding()
            .clone(),
        session.context.clone(),
        session
            .connector
            .runtime()
            .resources()
            .catalog_runtime()
            .clone(),
        OperationLimits::default(),
    ) {
        Ok(operation) => operation,
        Err(error) => {
            return Ok(ExternalMutationOutcome::KnownUncommitted {
                failure: attempt::before_send_failure(&error),
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
    };
    #[cfg(test)]
    STATISTICS_TRANSACTION_ADMISSIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let journal = PublicationJournal::for_runtime(
        operation.token(),
        session.connector.runtime().resources().catalog_runtime(),
    );
    let publisher = journal.observe_prepared(Arc::new(CatalogPublisher {
        expected_table_uuid: None,
        catalog_operation: crate::catalog::admission::CatalogOperation::Statistics,
        catalog: Arc::clone(session.connector.runtime().novarocks_catalog()),
        ident: projection.target.clone(),
        target_ref: "main".into(),
        operation: operation.token(),
        recovery_preflight: projection.preflight_callback(&journal),
    }));
    let reserved = statistics_publication_owned_bytes(
        &drafts,
        &session.physical_table,
        &session.expectations,
    )?;
    let preparer = Arc::new(StatisticsDraftPreparer {
        snapshot_id,
        sequence_number,
        drafts: drafts.into(),
        cpu: None,
        cpu_owner: None,
        request: session.context.clone(),
        reserved,
    });
    let outcome = run_publication(
        &operation,
        intent,
        preparer,
        Arc::new(publisher),
        &journal,
        policy,
    );
    if matches!(outcome, ExternalMutationOutcome::KnownCommitted { .. }) {
        session
            .connector
            .runtime()
            .control_state()
            .invalidate_table(
                &session.table_payload.namespace,
                &session.table_payload.table,
            );
    }
    Ok(outcome)
}

#[cfg(test)]
#[path = "publication/tests.rs"]
mod tests;
