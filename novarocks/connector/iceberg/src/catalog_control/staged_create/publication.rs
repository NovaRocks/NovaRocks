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

//! Canonical create staging and one-send publication observation.

use super::*;
use crate::catalog::publication::CatalogEvidencePolicy;
use crate::catalog::publication_send::{PreparationResult, PreparedPublication};
use crate::commit::attempt::observation::PublicationJournal;
use crate::commit::attempt::prepared::PublicationPreparer;
use crate::commit::attempt::{self, RetryPolicy};
use crate::commit::fast_append::CompactFastAppendPreparer;
use crate::commit::model::{
    ArtifactWriter, FileChanges, FrozenRequest, ObjectIdentity, OperationIntent,
    OperationIntentParts, OperationToken, RequestShape, StagedCreateIdentity, TableTarget,
};
use crate::commit::operation::{IcebergCommitAttempt, IcebergCommitOperation, OperationLimits};
use crate::commit::publication_descriptor::PublicationDescriptor;
use crate::commit::recovery::FrozenPublicationFacts;
use crate::commit::staging::{PreparedChange, Preparer, StagingBase};
use crate::iceberg::{Error, ErrorKind};
use async_trait::async_trait;
use novarocks_connector_api::connector::ConnectorOperationControl;
use novarocks_connector_api::connector::ExternalMutationOutcome;
use novarocks_connector_types::LocalConnectorBindingEpoch;

mod definition;
pub(in crate::catalog_control) use definition::publish_definition;

fn iceberg_error(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, message)
}

/// The same live ledger serves publication and every later bounded cleanup.
pub(super) fn ensure_operation(
    adapter: &IcebergStagedCreateAdapter,
    prepared: &mut PreparedOperation,
    operation_id: ConnectorStagedCreateOperationId,
    context: &ConnectorRequestContext,
) -> Result<IcebergCommitOperation, ConnectorError> {
    if let Some(operation) = &prepared.publication {
        return Ok(operation.clone());
    }
    let operation = IcebergCommitOperation::new(
        OperationToken::from_mutation(operation_id),
        prepared.staged.table.metadata().location(),
        adapter.runtime.resources().planning_binding().clone(),
        prepared.staged.target_context(context),
        adapter.runtime.resources().catalog_runtime().clone(),
        OperationLimits::default(),
    )
    .map_err(|error| internal(error.to_string()))?;
    if let Some(write) = &prepared.write {
        let inventory = write.seal.adopt_inventory(|inventory| {
            for entry in inventory.files.entries() {
                let addition = entry
                    .addition
                    .as_ref()
                    .ok_or_else(|| corrupt("Iceberg staged-create inventory contains a removal"))?;
                let object = ObjectIdentity::from_shared_path(addition.object_path.clone())
                    .map_err(|error| corrupt(error.to_string()))?;
                operation
                    .adopt_session_data(object)
                    .map_err(|error| internal(error.to_string()))?;
            }
            Ok(())
        })?;
        // The complete path ledger owns cleanup, including if the operation
        // cannot install its manifest input.
        prepared.publication = Some(operation.clone());
        operation
            .install_stage_new_files(
                0,
                crate::commit::PendingNewFiles {
                    received: inventory.files,
                    source: Arc::new(prepared.staged.table.metadata().clone()),
                    codec: inventory.codec,
                },
            )
            .map_err(|error| internal(error.to_string()))?;
    } else {
        prepared.publication = Some(operation.clone());
    }
    Ok(operation)
}

pub(super) fn create_intent(
    prepared: &PreparedOperation,
    token: OperationToken,
) -> crate::iceberg::Result<OperationIntent> {
    let write = prepared
        .write
        .as_ref()
        .ok_or_else(|| iceberg_error("Create publication requires a sealed write"))?;
    let managed = prepared.document_properties.is_some();
    if managed && write.write.row_count() != 0 {
        return Err(iceberg_error(
            "Document-managed create requires a zero-row sealed write",
        ));
    }
    let intent =
        prepared
            .staged
            .intent(token, publication_marker(prepared.publication_id), managed)?;
    if managed {
        Ok(intent)
    } else {
        intent.with_compact_stage(0)
    }
}

impl StagedTableCreate {
    fn intent(
        &self,
        token: OperationToken,
        marker: String,
        managed: bool,
    ) -> crate::iceberg::Result<OperationIntent> {
        use crate::commit::model::CommitProtocol;
        if matches!(self.base, CreateBase::Created) {
            let table = &self.table;
            let metadata = table.metadata();
            return OperationIntent::new(OperationIntentParts {
                target: TableTarget {
                    ident: table.identifier().clone(),
                    uuid: Some(metadata.uuid()),
                },
                target_ref: "main".into(),
                start: None,
                changes: FileChanges::default(),
                dependencies: vec![],
                protocol: CommitProtocol::Append {
                    schema: metadata.current_schema().clone(),
                    output_spec_id: metadata.default_partition_spec_id(),
                },
                shape: RequestShape::SnapshotProducing,
                summary: BTreeMap::from([(CTAS_OPERATION_MARKER.into(), marker)]),
                token,
            });
        }
        if let CreateBase::Replace(base) = &self.base {
            return replacement::intent(self.table.identifier(), &base.metadata, token, marker);
        }
        OperationIntent::new(OperationIntentParts {
            target: TableTarget {
                ident: self.table.identifier().clone(),
                uuid: None,
            },
            target_ref: "main".into(),
            start: None,
            changes: FileChanges::default(),
            dependencies: vec![],
            protocol: if managed {
                CommitProtocol::Legacy
            } else {
                CommitProtocol::CreateTable
            },
            shape: RequestShape::Create,
            summary: if managed || matches!(self.base, CreateBase::Staged(StageSource::Native)) {
                BTreeMap::new()
            } else {
                BTreeMap::from([(CTAS_OPERATION_MARKER.into(), marker)])
            },
            token,
        })
    }
    fn prefix(&self) -> PreparedChange {
        PreparedChange {
            updates: self.publication_updates.clone(),
            requirements: match &self.base {
                CreateBase::Replace(base) => base.requirements.clone(),
                CreateBase::Created | CreateBase::Staged(_) => Vec::new(),
            },
        }
    }
}
pub(super) fn create_prefix(
    prepared: &PreparedOperation,
) -> Result<PreparedChange, ConnectorError> {
    let mut prefix = prepared.staged.prefix();
    if let Some(properties) = &prepared.document_properties {
        prefix.updates.push(TableUpdate::SetProperties {
            updates: properties.clone(),
        });
    }
    Ok(prefix)
}

pub(super) struct CreateStages {
    append: Option<CompactFastAppendPreparer>,
    statistics: crate::commit::write_stack::control::WriteStatisticsPreparer,
}

impl CreateStages {
    pub(super) fn new(prepared: &PreparedOperation, operation: &IcebergCommitOperation) -> Self {
        let append = prepared
            .document_properties
            .is_none()
            .then(|| CompactFastAppendPreparer(operation.clone()));
        let drafts = prepared
            .write
            .as_ref()
            .map_or_else(Vec::new, |write| write.seal.statistics.to_vec());
        Self {
            append,
            statistics: crate::commit::write_stack::control::WriteStatisticsPreparer {
                op_kind: crate::commit::CommitOpKind::FastAppend,
                drafts,
            },
        }
    }

    pub(super) fn preparers(&self) -> Vec<&dyn Preparer> {
        self.append.as_ref().map_or_else(Vec::new, |append| {
            vec![append as &dyn Preparer, &self.statistics]
        })
    }
}

pub(super) struct CreatePublisher {
    pub(super) adapter: IcebergStagedCreateAdapter,
    pub(super) prepared: Arc<PreparedOperation>,
    pub(super) operation_id: ConnectorStagedCreateOperationId,
    pub(super) journal: PublicationJournal<ConnectorStagedCreateReceipt>,
}

impl StagedTableCreate {
    async fn load_base(
        &self,
        runtime: &IcebergMetadataContext,
        token: OperationToken,
        attempt: &IcebergCommitAttempt,
    ) -> crate::iceberg::Result<StagingBase> {
        attempt.check_active()?;
        if matches!(self.base, CreateBase::Created) {
            // Read fresh metadata on every append round. The intent still
            // binds the response UUID, schema and spec that the writer used.
            let catalog = runtime.novarocks_catalog();
            let base = catalog
                .load_commit_base_for_request(
                    crate::catalog::CatalogTableName::from_identifier(self.table.identifier()),
                    attempt.file_io().clone(),
                    crate::catalog::SnapshotLoading::All,
                    attempt.read_binding(),
                )
                .await?;
            attempt.check_active()?;
            return Ok(StagingBase::Existing {
                metadata: base.metadata,
                metadata_location: base.metadata_location,
            });
        }
        if let CreateBase::Replace(base) = &self.base {
            return Ok(StagingBase::Existing {
                metadata: base.metadata.as_ref().clone(),
                metadata_location: base.metadata_location.clone(),
            });
        }
        Ok(StagingBase::Create {
            native: matches!(self.base, CreateBase::Staged(StageSource::Native)),
            staged: StagedCreateIdentity::new(token, Arc::new(self.table.metadata().clone())),
            initialization_updates: self.initialization_updates.clone(),
        })
    }
}

#[async_trait]
impl PublicationPreparer for CreatePublisher {
    async fn load_target(
        &self,
        attempt: &IcebergCommitAttempt,
    ) -> crate::iceberg::Result<StagingBase> {
        self.prepared
            .staged
            .load_base(
                &self.adapter.runtime,
                OperationToken::from_mutation(self.operation_id),
                attempt,
            )
            .await
    }

    fn preflight_recovery(
        &self,
        request: &FrozenRequest,
        operation: &IcebergCommitOperation,
    ) -> crate::iceberg::Result<()> {
        let facts = FrozenPublicationFacts::from_request(request, operation)?;
        facts.validate_create_target(
            operation.token(),
            request.identifier(),
            self.prepared.staged.table.metadata(),
            self.prepared.staged.base.recovery(),
            request.ref_snapshot_after("main"),
        )?;
        let ident = request.identifier();
        let expected_snapshot_id = request.ref_snapshot_after("main");
        let metadata_path = self
            .prepared
            .staged
            .final_metadata_path
            .as_ref()
            .map(StagedMetadataPath::as_str);
        let payload = serde_json::to_vec(&PublishEvidenceV2 {
            version: EVIDENCE_VERSION,
            operation_marker: publication_marker(self.prepared.publication_id),
            table_uuid: self.prepared.staged.table.metadata().uuid().to_string(),
            expected_snapshot_id,
            final_metadata_path: metadata_path.map(str::to_owned),
            handle_digest: self.prepared.handle_digest,
            namespace: ident.namespace.to_url_string(),
            table: ident.name.clone(),
            facts,
        })
        .map_err(|error| {
            iceberg_error(format!(
                "Encode complete staged-create recovery envelope: {error}"
            ))
        })?;
        let evidence = self
            .adapter
            .evidence(
                self.operation_id,
                "staged-create-publish",
                Bytes::from(payload),
            )
            .map_err(|error| iceberg_error(error.to_string()))?;
        // UUID and snapshot are already frozen before send, so receipt
        // construction cannot fail after a committed owner result.
        let receipt = publication_receipt(
            &self.adapter,
            self.operation_id,
            &self.prepared.staged.table,
            expected_snapshot_id,
        )
        .map_err(|error| iceberg_error(error.to_string()))?;
        let no_op = self
            .adapter
            .receipt(
                self.operation_id,
                ConnectorStagedCreateReceiptPhase::Published,
                ExternalMutationEffect::NoOp,
                Bytes::new(),
            )
            .map_err(|error| iceberg_error(error.to_string()))?;
        self.journal
            .record_for_effects(evidence, receipt, no_op, request)
    }

    fn evidence_policy(&self) -> CatalogEvidencePolicy {
        self.adapter.runtime.novarocks_catalog().evidence_policy()
    }
    async fn prepare_send(
        self: Arc<Self>,
        request: FrozenRequest,
        descriptor: PublicationDescriptor,
        generation: LocalConnectorBindingEpoch,
        preparation: ConnectorRequestContext,
    ) -> PreparationResult<PreparedPublication> {
        preparation.check_active()?;
        let expectation = matches!(
            self.prepared.staged.base,
            CreateBase::Staged(StageSource::Rest)
        )
        .then(|| publication_expectation(&self.prepared, request.ref_snapshot_after("main")));
        self.adapter
            .runtime
            .novarocks_catalog()
            .prepare_frozen_publication(
                request,
                crate::catalog::admission::CatalogOperation::CreateTable(
                    crate::catalog::CatalogCreateIntent::CreateTableAsSelect,
                ),
                expectation,
                descriptor,
                generation,
                preparation,
            )
            .await
    }
}

pub(super) fn publish(
    adapter: &IcebergStagedCreateAdapter,
    prepared: &mut PreparedOperation,
    operation_id: ConnectorStagedCreateOperationId,
    context: &ConnectorRequestContext,
) -> Result<ExternalMutationOutcome<ConnectorStagedCreateReceipt>, ConnectorError> {
    if operation_id.to_bytes() != prepared.operation_id().to_bytes() {
        return Err(invalid(
            "Create publication must preserve the original staged operation token",
        ));
    }
    let operation = ensure_operation(adapter, prepared, operation_id, context)?;
    let intent =
        create_intent(prepared, operation.token()).map_err(|error| corrupt(error.to_string()))?;
    let prefix = create_prefix(prepared)?;
    let policy = RetryPolicy::from_properties(prepared.staged.table.metadata().properties())
        .map_err(|error| invalid(error.to_string()))?;
    let journal = prepared
        .stage_publication
        .journal
        .next_frontier()
        .map_err(|error| internal(error.to_string()))?;
    prepared.final_publication = Some(journal.clone());
    let publisher = journal.observe_prepared(Arc::new(CreatePublisher {
        adapter: adapter.clone(),
        prepared: Arc::new(prepared.clone()),
        operation_id,
        journal: journal.clone(),
    }));
    let stages = CreateStages::new(prepared, &operation);
    let run_operation = operation.clone();
    let result = operation.runtime().block_on(async move {
        let preparers = stages.preparers();
        attempt::run(
            &run_operation,
            &intent,
            &prefix,
            &preparers,
            &publisher,
            policy,
        )
        .await
    });
    Ok(match result {
        Ok(report) => journal.project(report),
        Err(error) => match operation.runtime().block_on({
            let operation = operation.clone();
            let journal = journal.clone();
            async move {
                journal
                    .recover_bridge(
                        &operation,
                        format!("Staged-create publication runtime: {error}"),
                    )
                    .await
            }
        }) {
            Ok(outcome) => outcome,
            Err(error) => journal.bridge_failure(
                &operation,
                format!("Staged-create recovery runtime: {error}"),
            ),
        },
    })
}

pub(super) async fn publish_async(
    adapter: &IcebergStagedCreateAdapter,
    prepared: &mut PreparedOperation,
    operation_id: ConnectorStagedCreateOperationId,
    context: &ConnectorRequestContext,
) -> Result<ExternalMutationOutcome<ConnectorStagedCreateReceipt>, ConnectorError> {
    if operation_id.to_bytes() != prepared.operation_id().to_bytes() {
        return Err(invalid(
            "Create publication must preserve the original staged operation token",
        ));
    }
    let operation = ensure_operation(adapter, prepared, operation_id, context)?;
    let intent =
        create_intent(prepared, operation.token()).map_err(|error| corrupt(error.to_string()))?;
    let prefix = create_prefix(prepared)?;
    let policy = RetryPolicy::from_properties(prepared.staged.table.metadata().properties())
        .map_err(|error| invalid(error.to_string()))?;
    let journal = prepared
        .stage_publication
        .journal
        .next_frontier()
        .map_err(|error| internal(error.to_string()))?;
    prepared.final_publication = Some(journal.clone());
    let publisher = journal.observe_prepared(Arc::new(CreatePublisher {
        adapter: adapter.clone(),
        prepared: Arc::new(prepared.clone()),
        operation_id,
        journal: journal.clone(),
    }));
    let stages = CreateStages::new(prepared, &operation);
    let preparers = stages.preparers();
    let report = attempt::run(&operation, &intent, &prefix, &preparers, &publisher, policy).await;
    Ok(journal.project(report))
}

/// Append a fresh exact positive observation to the final request's entry.
/// The stage frontier remains unchanged and cannot receive this proof.
pub(super) fn record_observed_publication(
    prepared: &PreparedOperation,
    table: &crate::iceberg::table::Table,
) -> Result<ExternalMutationOutcome<ConnectorStagedCreateReceipt>, ConnectorError> {
    use crate::commit::publication_descriptor::{AttributionPlan, PositiveAttributionObservation};
    let journal = prepared
        .final_publication
        .as_ref()
        .ok_or_else(|| invalid("Staged publication has no retained final frontier"))?;
    let entry = journal
        .current_entry()
        .ok_or_else(|| invalid("Staged publication has no final request entry"))?;
    if let committed @ ExternalMutationOutcome::KnownCommitted { .. } =
        journal.catalog_entry_outcome(entry)
    {
        return Ok(committed);
    }
    let descriptor = journal
        .entry_descriptor(entry)
        .ok_or_else(|| invalid("Staged publication final request is unavailable"))?;
    let observation = match &descriptor.attribution {
        AttributionPlan::Glue(_) => descriptor
            .attribution
            .observe_glue(table.metadata(), table.metadata_location())
            .ok_or_else(|| invalid("Observed Glue table has a different create identity"))?,
        AttributionPlan::Property { key, .. } => {
            let value =
                table.metadata().properties().get(key).ok_or_else(|| {
                    invalid("Observed staged publication has no operation property")
                })?;
            PositiveAttributionObservation::PropertyMarker {
                table_uuid: table.metadata().uuid(),
                key: key.clone(),
                value: value.clone(),
            }
        }
        AttributionPlan::Snapshot {
            snapshot_id,
            marker_key,
            ..
        } => {
            let snapshot = table
                .metadata()
                .snapshot_by_id(*snapshot_id)
                .ok_or_else(|| invalid("Observed staged publication has no exact snapshot"))?;
            let value = snapshot
                .summary()
                .additional_properties
                .get(marker_key)
                .ok_or_else(|| {
                    invalid("Observed staged publication has no exact snapshot marker")
                })?;
            PositiveAttributionObservation::SnapshotMarker {
                table_uuid: table.metadata().uuid(),
                snapshot_id: *snapshot_id,
                marker_key: marker_key.clone(),
                marker_value: value.clone(),
            }
        }
        _ => {
            return Err(invalid(
                "Staged publication has no supported positive attribution probe",
            ));
        }
    };
    if let Err(error) = journal.append_positive_proof_with_finalization(
        descriptor.key,
        observation,
        ExternalMutationFinalization::Complete,
    ) {
        if let committed @ ExternalMutationOutcome::KnownCommitted { .. } =
            journal.catalog_entry_outcome(entry)
        {
            return Ok(committed);
        }
        return Err(invalid(error.to_string()));
    }
    Ok(journal.catalog_entry_outcome(entry))
}

#[cfg(test)]
mod tests;
