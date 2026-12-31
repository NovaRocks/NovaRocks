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

//! CREATE TABLE uses the same REST transaction and snapshot preparation as
//! CTAS, without a source, writer inventory, or synthetic write session.

use super::*;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceipt as Receipt,
    ConnectorCatalogMutationReceiving, ConnectorCatalogMutationRequest, ConnectorReplacementTarget,
};

type Outcome = ExternalMutationOutcome<Receipt>;

struct DefinitionPublisher {
    runtime: Arc<IcebergMetadataContext>,
    staged: StagedTableCreate,
    publication: StagePublication<Receipt>,
    operation_id: ConnectorStagedCreateOperationId,
}

#[async_trait]
impl PublicationPreparer for DefinitionPublisher {
    async fn load_target(
        &self,
        attempt: &IcebergCommitAttempt,
    ) -> crate::iceberg::Result<StagingBase> {
        self.staged
            .load_base(
                &self.runtime,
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
            self.staged.table.metadata(),
            self.staged.base.recovery(),
            request.ref_snapshot_after("main"),
        )?;
        self.publication.journal.record(
            self.publication.evidence.clone(),
            self.publication.receipt.clone(),
            request,
        )
    }

    fn evidence_policy(&self) -> CatalogEvidencePolicy {
        self.publication.policy
    }

    async fn prepare_send(
        self: Arc<Self>,
        request: FrozenRequest,
        descriptor: PublicationDescriptor,
        generation: LocalConnectorBindingEpoch,
        preparation: ConnectorRequestContext,
    ) -> PreparationResult<PreparedPublication> {
        preparation.check_active()?;
        let expectation =
            matches!(self.staged.base, CreateBase::Staged(StageSource::Rest)).then(|| {
                crate::catalog::StagedPublicationExpectation {
                    staged_table_uuid: self.staged.table.metadata().uuid(),
                    snapshot_id: request.ref_snapshot_after("main"),
                    final_table_location: None,
                    final_metadata_path: None,
                    properties: vec![(
                        CTAS_OPERATION_MARKER.into(),
                        operation_marker(self.operation_id),
                    )],
                }
            });
        self.runtime
            .novarocks_catalog()
            .prepare_frozen_publication(
                request,
                crate::catalog::admission::CatalogOperation::CreateTable(
                    crate::catalog::CatalogCreateIntent::EmptyTable,
                ),
                expectation,
                descriptor,
                generation,
                preparation,
            )
            .await
    }
}

fn rejected(failure: ConnectorMutationFailure) -> Outcome {
    Outcome::KnownUncommitted {
        failure,
        cleanup: ExternalMutationFinalization::Complete,
    }
}

pub(in crate::catalog_control) async fn publish_definition(
    runtime: &Arc<IcebergMetadataContext>,
    request: &ConnectorCatalogMutationRequest,
    (creation, evidence, receipt): (TableCreation, ExternalMutationEvidence, Receipt),
    active: &mut PublicationJournal<Receipt>,
    receiving: Option<&ConnectorCatalogMutationReceiving>,
) -> Result<Outcome, ConnectorError> {
    let ConnectorCatalogMutationOperation::CreateTable {
        table, replacement, ..
    } = &request.operation
    else {
        return Err(internal("Expected a table creation request"));
    };
    let mut publication = StagePublication {
        journal: active.clone(),
        receipt,
        evidence,
        policy: runtime.novarocks_catalog().evidence_policy(),
    };
    let proposed = PreparedStagedTable {
        requested_location: creation.location,
        final_metadata_path: None,
        format_version: creation.format_version,
        properties: creation.properties.into_iter().collect(),
        schema: creation.schema,
        partition_spec: creation.partition_spec,
        sort_order: creation.sort_order,
    };
    let marker = operation_marker(request.operation_id);
    let staged = if let Some(original @ ConnectorReplacementTarget::Existing { .. }) = replacement {
        match replacement::stage(runtime, table, &request.context, proposed, original).await {
            Ok(staged) => staged,
            Err(failure) => return Ok(rejected(failure)),
        }
    } else {
        let target = NewTableRequest {
            table,
            context: &request.context,
            operation_id: request.operation_id,
            intent: crate::catalog::CatalogCreateIntent::EmptyTable,
            marker: marker.clone(),
            replace: replacement.is_some(),
            managed: false,
        };
        let mut initial_create = None;
        let staged = match prepare_rest_staged_table_async(
            runtime,
            target,
            &mut publication,
            proposed,
            Ok,
            |receipt| {
                initial_create = Some(receipt.clone());
                if let Some(receiving) = receiving {
                    receiving.record_initial_create(receipt)?;
                }
                Ok(())
            },
        )
        .await
        {
            Ok(staged) => staged,
            Err(
                RestStagedPrepareFailure::Conflict(failure)
                | RestStagedPrepareFailure::StageUncommitted(failure),
            ) => return Ok(rejected(failure)),
            Err(RestStagedPrepareFailure::CommitUnknown(message)) => {
                return Ok(active.catalog_bridge_failure(message));
            }
            Err(RestStagedPrepareFailure::AppliedButUnusable(message)) => {
                let finalization = publication.fail_finalization(message.clone());
                if let Some(receipt) = initial_create {
                    return Ok(Outcome::KnownCommitted {
                        effect: ExternalMutationEffect::Applied,
                        receipt,
                        finalization,
                        cleanup: ExternalMutationFinalization::Complete,
                    });
                }
                return Ok(rejected(failure_from_connector(corrupt(message))));
            }
            Err(RestStagedPrepareFailure::Unsupported(message)) => {
                return Ok(rejected(ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Unsupported,
                    message,
                )));
            }
            Err(RestStagedPrepareFailure::KnownUncommitted(message)) => {
                return Ok(rejected(failure_from_connector(invalid(message))));
            }
        };
        *active = active
            .next_frontier()
            .map_err(|error| internal(error.to_string()))?;
        publication.journal = active.clone();
        staged
    };
    if let Some(refusal) = staged.location_refusal.clone() {
        return Ok(rejected(failure_from_connector(refusal)));
    }
    let operation = IcebergCommitOperation::new(
        OperationToken::from_mutation(request.operation_id),
        staged.table.metadata().location(),
        runtime.resources().planning_binding().clone(),
        staged.target_context(&request.context),
        runtime.resources().catalog_runtime().clone(),
        OperationLimits::default(),
    )
    .map_err(|error| internal(error.to_string()))?;
    let intent = staged
        .intent(operation.token(), marker, false)
        .map_err(|error| corrupt(error.to_string()))?;
    let prefix = staged.prefix();
    let policy = RetryPolicy::from_properties(staged.table.metadata().properties())
        .map_err(|error| invalid(error.to_string()))?;
    let definition = Arc::new(DefinitionPublisher {
        runtime: Arc::clone(runtime),
        staged,
        publication,
        operation_id: request.operation_id,
    });
    // Hand Applied to the original statement before the finalization child
    // exits. The synchronous adapter has no statement receiver.
    let observed;
    let direct;
    let publisher: &dyn attempt::Publisher = if let Some(receiving) = receiving {
        observed = active.observe_catalog_prepared(definition, receiving, &request.context);
        &observed
    } else {
        direct = active.observe_prepared(definition);
        &direct
    };
    let report = attempt::run(
        &operation,
        &intent,
        &prefix,
        &[&crate::commit::fast_append::FastAppendPreparer],
        publisher,
        policy,
    )
    .await;
    let outcome = active.project(report);
    if matches!(outcome, Outcome::KnownCommitted { .. }) {
        runtime
            .control_state()
            .invalidate_table_cache(&table.namespace, &table.table);
    }
    Ok(outcome)
}
