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

//! Read-only asynchronous reconciliation of original catalog mutations.

use super::*;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationReceiving, ConnectorProcessLocalPayload,
};
use novarocks_connector_types::LocalConnectorBindingKey;
use std::{future::Future, pin::Pin};

struct Original {
    connector: IcebergMetadata,
    request: ConnectorCatalogMutationReconcileRequest,
}

pub(super) fn reconcile_async<'a>(
    connector: &'a IcebergMetadata,
    request: ConnectorCatalogMutationReconcileRequest,
    receiving: &'a ConnectorCatalogMutationReceiving,
) -> Pin<Box<dyn Future<Output = Result<ReconciliationOutcome, ConnectorError>> + Send + 'a>> {
    let original = Arc::new(Original {
        connector: connector.clone(),
        request,
    });
    // The request's retained evidence owns the exact journal. No request or
    // generation is reconstructed from its serializable payload.
    let installed = receiving.retain_original_owner(ConnectorProcessLocalPayload::new(
        LocalConnectorBindingKey {
            catalog_name: connector.descriptor().catalog_name.clone(),
            incarnation: connector.incarnation(),
        },
        original.clone(),
    ));
    Box::pin(async move {
        installed?;
        let connector = &original.connector;
        let request = &original.request;
        let evidence = &request.evidence;
        let target = validated_reconciliation_target(connector, evidence)?;
        let drop_namespace = evidence.operation_kind() == "drop-namespace";
        if drop_namespace {
            let observed = receiving.observation();
            if !matches!(
                &target,
                IcebergMutationEvidenceTarget::Namespace {
                    namespace,
                    should_exist: false,
                } if observed.drop_namespace() == Some(namespace.as_str())
            ) {
                return Err(invalid(
                    "DROP SCHEMA evidence differs from the original namespace",
                ));
            }
        }
        if matches!(
            &target,
            IcebergMutationEvidenceTarget::Unattributable { .. }
        ) {
            return match recover_reconciliation(evidence, &request.context)? {
                RecoveredReconciliation::Ready(outcome) => Ok(outcome),
                RecoveredReconciliation::Pending { journal, entry, .. } => {
                    Ok(journal.catalog_entry_outcome(entry))
                }
            };
        }
        if evidence.operation_kind() == "keyed-documents"
            && matches!(
                &target,
                IcebergMutationEvidenceTarget::KeyedSlotChange { .. }
            )
        {
            return reconcile_keyed_slot(connector, evidence, &request.context, receiving).await;
        }
        if matches!(&target, IcebergMutationEvidenceTarget::TableVersion { .. })
            && connector
                .runtime()
                .novarocks_catalog()
                .implementation_name()
                == "glue"
        {
            return reconcile_glue_alter(connector, &target, evidence, &request.context).await;
        }
        let namespace = evidence.operation_kind() == "create-namespace"
            && matches!(
                &target,
                IcebergMutationEvidenceTarget::Namespace {
                    should_exist: true,
                    ..
                }
            );
        let table = evidence.operation_kind() == "create-table"
            && matches!(&target, IcebergMutationEvidenceTarget::Table { .. });
        if !namespace && !table && !drop_namespace {
            return Err(unsupported(
                "asynchronous reconciliation requires ordinary CREATE TABLE, CREATE SCHEMA, DROP SCHEMA or exact keyed mutation evidence",
            ));
        }
        let (journal, entry, descriptor) = match recover_reconciliation(evidence, &request.context)?
        {
            RecoveredReconciliation::Ready(outcome) => return Ok(outcome),
            RecoveredReconciliation::Pending {
                journal,
                entry,
                descriptor,
            } => (journal, entry, descriptor),
        };
        if matches!(
            &descriptor.attribution,
            crate::commit::publication_descriptor::AttributionPlan::ObserveOnly
        ) {
            // Namespace and ordinary REST table state cannot attribute this
            // publication. Keep the original journal verdict.
            return Ok(journal.catalog_entry_outcome(entry));
        }
        if let IcebergMutationEvidenceTarget::Table {
            namespace, table, ..
        } = &target
            && create_snapshot_probe(&target, &descriptor, evidence)
        {
            // A later append can move main. A matching table name or the
            // property written by an immediate CREATE cannot prove this append.
            let fresh = request.context.clone().after_external_effect();
            let observed = connector
                .runtime()
                .observe_table_original_for_request_with_snapshots_async(
                    namespace,
                    table,
                    &fresh,
                    crate::catalog::SnapshotLoading::All,
                )
                .await
                .map(|loaded| {
                    descriptor
                        .attribution
                        .observe_table_metadata(loaded.table.metadata())
                });
            let outcome = finish_reconciliation_observation(
                connector,
                &journal,
                entry,
                &descriptor,
                evidence,
                observed,
            );
            if matches!(outcome, ExternalMutationOutcome::KnownCommitted { .. }) {
                connector
                    .runtime()
                    .control_state()
                    .invalidate_table_cache(namespace, table);
            }
            return Ok(outcome);
        }
        Err(internal(
            "Catalog mutation attribution does not match its original operation",
        ))
    })
}

async fn reconcile_keyed_slot(
    connector: &IcebergMetadata,
    evidence: &ExternalMutationEvidence,
    context: &ConnectorRequestContext,
    receiving: &ConnectorCatalogMutationReceiving,
) -> Result<ReconciliationOutcome, ConnectorError> {
    use crate::commit::publication_descriptor::PositiveAttributionObservation;
    use novarocks_connector_api::connector::{
        CommitConclusion, CommitProof, ConnectorDocumentStorageObservation,
    };

    let (journal, entry, descriptor) = match recover_reconciliation(evidence, context)? {
        RecoveredReconciliation::Ready(outcome) => return Ok(outcome),
        RecoveredReconciliation::Pending {
            journal,
            entry,
            descriptor,
        } => (journal, entry, descriptor),
    };
    let mut request = journal
        .keyed_observation_request()
        .cloned()
        .ok_or_else(|| invalid("Keyed slot evidence has no original document observation scope"))?;
    request.context = context.clone().after_external_effect();
    let storage = crate::document_storage::IcebergDocumentStorage::new(
        connector.descriptor().clone(),
        connector.incarnation(),
        Arc::clone(connector.runtime()),
    );
    let decoded = storage.decode_keyed_slot_change_evidence(request.clone(), evidence.clone())?;
    let observed = slot_writer_observation(&request.object_id, &decoded)?;
    let attribution = PositiveAttributionObservation::KeyedSlotWriter(observed.clone());
    if !descriptor.attribution.matches_observation(&attribution) {
        return Err(invalid(
            "SlotWriter evidence differs from the original frozen snapshot and slot",
        ));
    }
    let conclusion = match storage
        .resolve_keyed_commit_async(request.clone(), decoded)
        .await
    {
        Ok(conclusion) => conclusion,
        Err(error) => {
            return Ok(unresolved_reconciliation(
                evidence,
                format!("Exact keyed slot observation remains unresolved: {error}"),
            ));
        }
    };
    let appended = match conclusion {
        CommitConclusion::Committed(_) => {
            let applied = journal.append_positive_proof_with_finalization(
                descriptor.key,
                attribution,
                connector
                    .runtime()
                    .novarocks_catalog()
                    .positive_attribution_finalization(),
            );
            if applied.is_ok() {
                connector
                    .runtime()
                    .control_state()
                    .invalidate_table_cache(&request.target.namespace, &request.target.table);
            }
            applied
        }
        CommitConclusion::NotCommitted(CommitProof::NegativeProof) => {
            journal.append_negative_slot_proof(entry, observed)
        }
        CommitConclusion::NotCommitted(_)
        | CommitConclusion::InvalidatedUndetermined
        | CommitConclusion::StillUnknown => {
            return Ok(journal.catalog_entry_outcome(entry));
        }
    };
    if let Err(error) = appended {
        let original = journal.catalog_entry_outcome(entry);
        if !matches!(original, ExternalMutationOutcome::CommitUnknown { .. }) {
            return Ok(original);
        }
        return Ok(unresolved_reconciliation(
            evidence,
            format!("Keyed slot resolution was refused by its original journal: {error}"),
        ));
    }
    finish_keyed_reconciliation(&journal, entry, context, receiving).await
}

async fn finish_keyed_reconciliation(
    journal: &crate::commit::attempt::observation::PublicationJournal<
        ConnectorCatalogMutationReceipt,
    >,
    entry: crate::commit::attempt::observation::JournalEntryRef,
    context: &ConnectorRequestContext,
    receiving: &ConnectorCatalogMutationReceiving,
) -> Result<ReconciliationOutcome, ConnectorError> {
    let needed = match journal.catalog_entry_outcome(entry) {
        ExternalMutationOutcome::KnownCommitted {
            effect,
            receipt,
            finalization,
            ..
        } => receiving.record_needed_committed(effect, &receipt, &finalization),
        _ => Ok(()),
    };
    // Cleanup consumes the original selection and artifact ledger after the
    // Connector records the exact publication proof and its verdict.
    if let Err(error) = journal
        .settle_keyed_document_cleanup_in(entry, context)
        .await
    {
        journal.record_entry_cleanup(entry, ExternalMutationFinalization::Failed(failure(&error)));
    }
    needed?;
    Ok(journal.catalog_entry_outcome(entry))
}

fn slot_writer_observation(
    object_id: &novarocks_connector_types::ConnectorTableObjectId,
    evidence: &novarocks_connector_api::connector::UnknownCommitEvidence,
) -> Result<crate::commit::publication_descriptor::KeyedSlotWriterObservation, ConnectorError> {
    use crate::commit::publication_descriptor::KeyedSlotWriterObservation;
    use novarocks_connector_api::connector::UnknownCommitIdentity;

    let UnknownCommitIdentity::SlotWriter { slot } = &evidence.identity else {
        return Err(invalid(
            "Original pure slot change has no exact SlotWriter witness",
        ));
    };
    let table_uuid = std::str::from_utf8(object_id.as_bytes())
        .ok()
        .and_then(|encoded| uuid::Uuid::parse_str(encoded).ok())
        .ok_or_else(|| invalid("Original slot target has an invalid table UUID"))?;
    Ok(KeyedSlotWriterObservation {
        table_uuid,
        snapshot_id: evidence.preselected_snapshot,
        parent: evidence.asserted_parent,
        slot: (slot.owner.clone(), slot.name.clone()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_connector_api::connector::{
        ConnectorSlotName, UnknownCommitEvidence, UnknownCommitIdentity,
    };
    use novarocks_connector_types::ConnectorTableObjectId;

    #[test]
    fn keyed_slot_d14_uses_iceberg_encoded_object_identity() {
        let table_uuid = uuid::Uuid::now_v7();
        let object =
            ConnectorTableObjectId::try_new(bytes::Bytes::from(table_uuid.to_string())).unwrap();
        let evidence = UnknownCommitEvidence {
            asserted_parent: Some(8),
            preselected_snapshot: 10,
            identity: UnknownCommitIdentity::SlotWriter {
                slot: ConnectorSlotName::try_new("novarocks.mv", "management").unwrap(),
            },
        };
        let observed = slot_writer_observation(&object, &evidence).unwrap();
        assert_eq!(observed.table_uuid, table_uuid);
        assert_eq!(observed.snapshot_id, 10);
        assert_eq!(observed.parent, Some(8));
    }
}
