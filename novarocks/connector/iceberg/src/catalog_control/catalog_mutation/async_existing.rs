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

//! Direct async leaves for catalog and table publications.

#[path = "handoff.rs"]
mod handoff;
#[path = "rest_handoff.rs"]
mod rest_handoff;

use super::*;
use crate::catalog::publication_send::PreparationFailure;
use crate::commit::attempt::observation::{
    PendingPublicationFinalization, PublicationJournal, PublicationReceipts,
};
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationReceiving, ConnectorProcessLocalPayload,
};
use novarocks_connector_types::LocalConnectorBindingKey;
use std::{future::Future, pin::Pin, sync::OnceLock};

type Outcome = ExternalMutationOutcome<ConnectorCatalogMutationReceipt>;
pub(in crate::catalog_control) struct Original {
    pub(super) connector: IcebergMetadata,
    pub(super) request: ConnectorCatalogMutationRequest,
    journal: PublicationJournal<ConnectorCatalogMutationReceipt>,
    table: OnceLock<OriginalTable>,
    #[cfg(test)]
    definition_journal: OnceLock<PublicationJournal<ConnectorCatalogMutationReceipt>>,
}
enum OriginalTable {
    Physical(crate::loaded_table::IcebergPhysicalTable),
    Catalog(crate::loaded_table::IcebergLoadedTable),
}

pub(super) fn execute_async<'a>(
    connector: &'a IcebergMetadata,
    request: ConnectorCatalogMutationRequest,
    receiving: &'a ConnectorCatalogMutationReceiving,
) -> Pin<Box<dyn Future<Output = Result<Outcome, ConnectorError>> + Send + 'a>> {
    let original = Arc::new(Original {
        connector: connector.clone(),
        journal: PublicationJournal::for_runtime(
            crate::commit::model::OperationToken::from_mutation(request.operation_id),
            connector.runtime().resources().catalog_runtime(),
        ),
        request,
        table: OnceLock::new(),
        #[cfg(test)]
        definition_journal: OnceLock::new(),
    });
    // The exact operation and journal outlive the borrower and every physical
    // child. This receipt is installed before constructing the opaque future.
    let installed = receiving.retain_original_owner(ConnectorProcessLocalPayload::new(
        LocalConnectorBindingKey {
            catalog_name: connector.descriptor().catalog_name.clone(),
            incarnation: connector.incarnation(),
        },
        original.clone(),
    ));
    Box::pin(async move {
        installed?;
        if let Err(error) = ConnectorCatalogMutation::admit(&original.connector, &original.request)
        {
            return Ok(known_uncommitted(error));
        }
        match &original.request.operation {
            ConnectorCatalogMutationOperation::CreateNamespace { .. }
            | ConnectorCatalogMutationOperation::DropNamespace { .. } => {
                namespace_publication(&original, receiving).await
            }
            ConnectorCatalogMutationOperation::DropView { .. } => {
                drop_ordinary_view(&original, receiving).await
            }
            ConnectorCatalogMutationOperation::CreateTable { .. } => {
                create_table(&original, receiving).await
            }
            ConnectorCatalogMutationOperation::UnregisterTable { .. }
                if is_rest(&original.connector) =>
            {
                drop_table(&original, receiving).await
            }
            ConnectorCatalogMutationOperation::RegisterTable { .. }
            | ConnectorCatalogMutationOperation::UnregisterTable { .. }
            | ConnectorCatalogMutationOperation::RenameTable { .. } => {
                if is_rest(&original.connector) {
                    rest_handoff::execute(&original, receiving).await
                } else {
                    handoff::execute(&original, receiving).await
                }
            }
            ConnectorCatalogMutationOperation::DropTable { .. } => {
                drop_table(&original, receiving).await
            }
            ConnectorCatalogMutationOperation::PurgeTable { .. } => {
                purge_table(&original, receiving).await
            }
            ConnectorCatalogMutationOperation::MaterializedView(operation) => {
                super::materialized_views::execute(&original, receiving, operation).await
            }
            ConnectorCatalogMutationOperation::AlterProperties { .. }
            | ConnectorCatalogMutationOperation::SetTableProperties { .. }
            | ConnectorCatalogMutationOperation::AlterSchema { .. } => {
                alter_table_metadata(&original, receiving).await
            }
            _ => unreachable!("only admitted async existing leaves construct this original"),
        }
    })
}

impl Original {
    #[cfg(test)]
    pub(super) fn current_evidence(&self) -> Option<ExternalMutationEvidence> {
        let active = self.definition_journal.get().unwrap_or(&self.journal);
        active.entry_evidence(active.current_entry()?)
    }

    fn retain_table(&self, table: OriginalTable) -> &OriginalTable {
        assert!(
            self.table.set(table).is_ok(),
            "one original catalog table receiver"
        );
        self.table
            .get()
            .expect("original table installed before interpretation")
    }
    fn call_error(&self, error: crate::iceberg::Error) -> Outcome {
        // Send certainty comes only from this journal. The existing typed
        // error author supplies the cause, never the effect or replay policy.
        let actual = crate::commit::attempt::before_send_failure(&error);
        let Some(entry) = self.journal.current_entry() else {
            return Outcome::KnownUncommitted {
                failure: actual,
                cleanup: ExternalMutationFinalization::Complete,
            };
        };
        let original_failure = self.journal.has_catalog_publication_failure();
        match self.journal.catalog_entry_outcome(entry) {
            Outcome::CommitUnknown { evidence, failure } => Outcome::CommitUnknown {
                failure: if original_failure { failure } else { actual },
                evidence,
            },
            Outcome::KnownUncommitted { failure, cleanup } => Outcome::KnownUncommitted {
                failure: if original_failure { failure } else { actual },
                cleanup,
            },
            outcome @ Outcome::KnownCommitted { .. } => outcome,
        }
    }
}

async fn finish(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
    pending: PendingPublicationFinalization<ConnectorCatalogMutationReceipt>,
) -> Result<Outcome, ConnectorError> {
    finish_with_result(original, receiving, pending, |_| {}).await
}

async fn finish_with_result(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
    pending: PendingPublicationFinalization<ConnectorCatalogMutationReceipt>,
    project: impl FnOnce(&mut Outcome),
) -> Result<Outcome, ConnectorError> {
    let entry = pending.entry();
    // Receive actual Applied and its same finite context before any ready child
    // Drop. The concrete shared adapter deliberately does nothing for NoOp.
    pending.receive_catalog_applied(receiving, &original.request.context)?;
    let policy = pending.evidence_policy();
    if let Err(error) = pending.finish(policy).await {
        return Ok(original.call_error(error));
    }
    let mut outcome = original.journal.catalog_entry_outcome(entry);
    project(&mut outcome);
    if let Outcome::KnownCommitted {
        effect,
        receipt,
        finalization,
        ..
    } = &outcome
    {
        receiving.record_needed_committed(*effect, receipt, finalization)?;
    }
    Ok(outcome)
}

async fn create_table(
    original: &Arc<Original>,
    receiving: &ConnectorCatalogMutationReceiving,
) -> Result<Outcome, ConnectorError> {
    let connector = &original.connector;
    let request = &original.request;
    let ConnectorCatalogMutationOperation::CreateTable { table, policy, .. } = &request.operation
    else {
        unreachable!("only a create request enters create preparation")
    };
    let reads = AsyncCreateCatalogReads {
        original: Arc::clone(original),
    };
    let prepared = prepare_ordinary_create(connector, request, *policy, &reads).await;
    let (frozen, external, receipts) = match prepared {
        Err(CreatePreparationFailure::Connector(PreparationFailure(failure))) => {
            return Ok(Outcome::KnownUncommitted {
                failure,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
        Err(CreatePreparationFailure::Source(error)) => return Err(error),
        Ok(PreparedCreate::NoOp(seed)) => {
            let seed = *seed;
            receiving.record_needed_committed(
                ExternalMutationEffect::NoOp,
                &seed,
                &ExternalMutationFinalization::Complete,
            )?;
            return Ok(Outcome::KnownCommitted {
                effect: ExternalMutationEffect::NoOp,
                receipt: seed,
                finalization: ExternalMutationFinalization::Complete,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
        Ok(PreparedCreate::Transaction(prepared)) => {
            let mut active = original.journal.clone();
            let outcome = super::super::staged_create::publish_definition(
                connector.runtime(),
                request,
                *prepared,
                &mut active,
                Some(receiving),
            )
            .await?;
            #[cfg(test)]
            let _ = original.definition_journal.set(active);
            if let Outcome::KnownCommitted {
                effect,
                receipt,
                finalization,
                ..
            } = &outcome
            {
                receiving.record_needed_committed(*effect, receipt, finalization)?;
            }
            return Ok(outcome);
        }
        Ok(PreparedCreate::Mutation(prepared)) => *prepared,
    };
    let outcome =
        publish_catalog_request(original, receiving, frozen, external, receipts, None).await?;
    if matches!(outcome, Outcome::KnownCommitted { .. }) {
        connector
            .runtime()
            .control_state()
            .invalidate_table_cache(&table.namespace, &table.table);
    }
    Ok(outcome)
}

async fn namespace_publication(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
) -> Result<Outcome, ConnectorError> {
    let (frozen, external, seed) =
        match prepare_namespace_publication(&original.connector, &original.request).await {
            Ok(prepared) => prepared,
            Err(error) => return Ok(known_uncommitted(error)),
        };
    publish_catalog_request(
        original,
        receiving,
        frozen,
        external,
        PublicationReceipts::same(seed),
        None,
    )
    .await
}

async fn drop_ordinary_view(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
) -> Result<Outcome, ConnectorError> {
    use crate::catalog::catalog_request::CatalogPublicationRequest;
    use crate::catalog_control::views::current;
    use crate::rest_protocol::view_metadata::ViewObjectKind;
    use novarocks_connector_api::connector::ConnectorViewRequest;

    let connector = &original.connector;
    let request = &original.request;
    let ConnectorCatalogMutationOperation::DropView { view, policy } = &request.operation else {
        unreachable!("only ordinary view DROP enters this author")
    };
    let prepared = connector
        .runtime()
        .resources()
        .catalog_runtime()
        .observe_preparation_async(
            async {
                let current = current::observe(
                    connector,
                    &ConnectorViewRequest {
                        view: view.clone(),
                        context: request.context.clone(),
                    },
                )
                .await?;
                let Some(current) = current else {
                    return if *policy == DropPolicy::NoOpIfMissing {
                        Ok(None)
                    } else {
                        Err(not_found("Iceberg view does not exist").into())
                    };
                };
                if let ViewObjectKind::MaterializedView { storage_table } = current.identify()?.kind
                {
                    return Err(PreparationFailure(
                        ConnectorMutationFailure::new(
                            ConnectorMutationFailureKind::InvalidRequest,
                            "DROP VIEW cannot drop an Iceberg materialized view",
                        )
                        .with_existing_object(storage_table.materialized_view_kind()),
                    ));
                }
                let frozen = CatalogPublicationRequest::DropView(CatalogTableName::discovery(
                    view.namespace.clone(),
                    view.view.clone(),
                ))
                .freeze(request.operation_id.to_bytes())?;
                let evidence = mutation_evidence(
                    connector,
                    request.operation_id,
                    &request.operation,
                    &request.context,
                )?;
                Ok::<_, PreparationFailure>(Some((frozen, evidence)))
            },
            |error| error.0.clone(),
        )
        .await;
    let seed = receipt(connector, request.operation_id, request.operation.kind())?;
    let (frozen, evidence) = match prepared {
        Ok(Some(prepared)) => prepared,
        Ok(None) => {
            receiving.record_needed_committed(
                ExternalMutationEffect::NoOp,
                &seed,
                &ExternalMutationFinalization::Complete,
            )?;
            return Ok(Outcome::KnownCommitted {
                effect: ExternalMutationEffect::NoOp,
                receipt: seed,
                finalization: ExternalMutationFinalization::Complete,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
        Err(PreparationFailure(failure)) => {
            return Ok(Outcome::KnownUncommitted {
                failure,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
    };
    publish_catalog_request(
        original,
        receiving,
        frozen,
        evidence,
        PublicationReceipts::same(seed),
        None,
    )
    .await
}

pub(super) async fn publish_catalog_request(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
    frozen: crate::catalog::catalog_request::FrozenCatalogPublication,
    external: ExternalMutationEvidence,
    receipts: PublicationReceipts<ConnectorCatalogMutationReceipt>,
    returning_view: Option<super::materialized_views::ReturningView>,
) -> Result<Outcome, ConnectorError> {
    use crate::catalog::catalog_request::CatalogResponseDocument;
    let connector = &original.connector;
    let request = &original.request;
    if let Err(error) = original.journal.prepare_catalog_with_receipts(
        external,
        receipts,
        frozen.targets(),
        frozen.request_bytes().to_vec(),
        frozen.attribution().clone(),
        request.context.clone(),
    ) {
        return Ok(known_uncommitted(invalid(error.to_string())));
    }
    let catalog = Arc::clone(connector.runtime().novarocks_catalog());
    let policy = catalog.evidence_policy();
    let read_binding = connector.runtime().resources().planning_binding().clone();
    let response = CatalogResponseDocument::default();
    let wire_response = response.clone();
    let pending = original
        .journal
        .publish_once_to_finalization(
            request.context.clone(),
            policy,
            move |descriptor, generation, context| async move {
                catalog
                    .prepare_catalog_publication(
                        frozen,
                        descriptor,
                        generation,
                        context,
                        wire_response,
                        read_binding,
                    )
                    .await
            },
        )
        .await;
    let pending = match pending {
        Ok(pending) => pending,
        Err(error) => return Ok(original.call_error(error)),
    };
    finish_with_result(original, receiving, pending, |outcome| {
        if let Some(view) = returning_view
            && let Outcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                receipt,
                ..
            } = outcome
        {
            *receipt = view.project_receipt(
                receipt.clone(),
                response.take(),
                original.request.context.clone(),
            );
        }
    })
    .await
}

// Column comments only need the observed schema. Other schema mutations
// keep their original author, which may require data observations.
pub(super) fn table_column_comment(
    operation: &ConnectorCatalogMutationOperation,
) -> Option<&ConnectorSchemaChange> {
    let ConnectorCatalogMutationOperation::AlterSchema { changes, .. } = operation else {
        return None;
    };
    match changes.as_slice() {
        [change @ ConnectorSchemaChange::SetColumnComment { .. }] => Some(change),
        _ => None,
    }
}

async fn alter_table_metadata(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
) -> Result<Outcome, ConnectorError> {
    let connector = &original.connector;
    let request = &original.request;
    use ConnectorCatalogMutationOperation::{AlterProperties, AlterSchema, SetTableProperties};

    let table = match &request.operation {
        AlterProperties { table, .. }
        | AlterSchema { table, .. }
        | SetTableProperties { table, .. } => table,
        _ => unreachable!("table metadata preparation requires an alteration"),
    };
    let prepared = connector
        .runtime()
        .resources()
        .catalog_runtime()
        .observe_preparation_async(
            async {
                ensure_owner(connector, &table.catalog_name)?;
                let runtime = connector.runtime();
                let loaded = if matches!(
                    &request.operation,
                    SetTableProperties {
                        expected_mv: Some(_),
                        ..
                    }
                ) {
                    // MV storage properties use the same exact current version
                    // as admission. That proof only needs the referenced snapshots.
                    runtime
                        .observe_table_original_for_request_with_snapshots_async(
                            &table.namespace,
                            &table.table,
                            &request.context,
                            crate::catalog::SnapshotLoading::Refs,
                        )
                        .await?
                } else {
                    runtime
                        .load_table_original_for_request_async(
                            &table.namespace,
                            &table.table,
                            &request.context,
                        )
                        .await?
                };
                let OriginalTable::Physical(loaded) =
                    original.retain_table(OriginalTable::Physical(loaded))
                else {
                    unreachable!("table metadata preparation retains its original physical table")
                };
                let metadata = loaded.table.metadata();
                let change = match &request.operation {
                    AlterProperties {
                        changes,
                        authority,
                        expected_committed_partitioning,
                        ..
                    } => prepare_property_change(
                        metadata,
                        changes,
                        *authority,
                        expected_committed_partitioning.as_ref(),
                    )?,
                    SetTableProperties {
                        properties,
                        mv_scope,
                        expected_mv,
                        ..
                    } => {
                        validate_mv_property_target(&loaded.table, expected_mv.as_ref())?;
                        let change = prepare_set_table_properties(
                            metadata,
                            properties,
                            expected_mv.is_none() && mv_scope.is_none(),
                            &request.context,
                        )?;
                        if let Some(scope) = mv_scope {
                            let other = if let Some(peer) = &scope.peer {
                                let peer_table = connector
                                    .runtime()
                                    .observe_table_classified_for_request_with_snapshots_async(
                                        &peer.table.namespace,
                                        &peer.table.table,
                                        &request.context,
                                        crate::catalog::SnapshotLoading::Refs,
                                    )
                                    .await
                                    .map_err(|(kind, message)| ConnectorError::new(kind, message))?
                                    .into_table();
                                crate::document_storage::observation::validate_expected_object(
                                    &peer.object,
                                    peer_table.metadata(),
                                )?;
                                Some(crate::catalog_control::staged_create::mv_storage_locations(
                                    peer_table.metadata(),
                                ))
                            } else {
                                None
                            };
                            check_mv_property_locations(
                                metadata,
                                &change,
                                other.as_ref(),
                                &scope.view_metadata,
                            )?;
                        }
                        change
                    }
                    AlterSchema { .. } => {
                        let change = table_column_comment(&request.operation)
                            .expect("direct async schema alteration requires one column comment");
                        reject_reserved_schema_change(change)?;
                        prepare_schema_updates(metadata, change)?
                    }
                    _ => unreachable!("table metadata preparation requires an alteration"),
                };
                let frozen = crate::commit::staging::freeze_observed_change(
                    loaded.table.identifier().clone(),
                    "main",
                    metadata,
                    loaded.table.metadata_location().ok_or_else(|| {
                        invalid("Table publication requires an authoritative metadata location")
                    })?,
                    crate::commit::model::RequestShape::MetadataOnly,
                    crate::commit::model::AttemptToken::new(
                        crate::commit::model::OperationToken::from_mutation(request.operation_id),
                        0,
                    ),
                    change,
                    &request.context,
                    loaded.glue.clone(),
                )?;
                let external = evidence(
                    connector,
                    request.operation_id,
                    request.operation.kind(),
                    IcebergMutationEvidenceTarget::TableVersion {
                        namespace: table.namespace.to_string(),
                        table: table.table.to_string(),
                        table_uuid: metadata.uuid().to_string(),
                        before_metadata_location: loaded
                            .table
                            .metadata_location()
                            .map(str::to_owned),
                    },
                )?;
                let seed = receipt(connector, request.operation_id, request.operation.kind())?;
                Ok::<_, PreparationFailure>((frozen, external, seed))
            },
            |error| error.0.clone(),
        )
        .await;
    let (frozen, external, seed) = match prepared {
        Ok(value) => value,
        Err(PreparationFailure(failure)) => {
            return Ok(Outcome::KnownUncommitted {
                failure,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
    };
    if let Err(error) = original.journal.record(external, seed, &frozen) {
        return Ok(known_uncommitted(invalid(error.to_string())));
    }
    let catalog = Arc::clone(connector.runtime().novarocks_catalog());
    let policy = catalog.evidence_policy();
    let operation = catalog_admission_request(request)?.operation;
    let pending = original
        .journal
        .publish_once_to_finalization(
            request.context.clone(),
            policy,
            move |descriptor, generation, context| async move {
                catalog
                    .prepare_frozen_publication(
                        frozen, operation, None, descriptor, generation, context,
                    )
                    .await
            },
        )
        .await;
    let outcome = match pending {
        Ok(pending) => finish(original, receiving, pending).await?,
        Err(error) => original.call_error(error),
    };
    if matches!(outcome, Outcome::KnownCommitted { .. }) {
        connector
            .runtime()
            .control_state()
            .invalidate_table_cache(&table.namespace, &table.table);
    }
    Ok(match (&request.operation, outcome) {
        (
            SetTableProperties {
                expected_mv: Some(_),
                ..
            },
            Outcome::CommitUnknown { evidence, failure },
        ) => Outcome::CommitUnknown {
            evidence,
            failure: crate::commit::commit_failure::original_commit_failure(
                crate::commit::model::CommitOperation::AlterMaterializedViewProperties,
                crate::commit::commit_failure::CommitFailureKind::Unknown,
                failure,
            ),
        },
        (_, outcome) => outcome,
    })
}

async fn drop_table(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
) -> Result<Outcome, ConnectorError> {
    use crate::catalog::catalog_request::{CatalogPublicationRequest, CatalogResponseDocument};
    let connector = &original.connector;
    let request = &original.request;
    let (table, policy, data_disposition, managed) = match &request.operation {
        ConnectorCatalogMutationOperation::DropTable {
            table,
            policy,
            data_disposition,
            managed,
        } => (table, policy, data_disposition, managed.as_ref()),
        ConnectorCatalogMutationOperation::UnregisterTable { table } => (
            table,
            &DropPolicy::FailIfMissing,
            &ConnectorDropTableDataDisposition::Retain,
            None,
        ),
        _ => unreachable!(),
    };
    let seed = match receipt(connector, request.operation_id, request.operation.kind()) {
        Ok(seed) => seed,
        Err(error) => return Ok(known_uncommitted(error)),
    };
    let prepared = connector
        .runtime()
        .resources()
        .catalog_runtime()
        .observe_preparation_async(
            async {
                ensure_owner(connector, &table.catalog_name)?;
                request.context.check_active()?;
                if matches!(request.operation, ConnectorCatalogMutationOperation::UnregisterTable{..}){
                    let catalog=connector.runtime().novarocks_catalog();
                    let binding=connector.runtime().resources().planning_binding().for_request(request.context.clone());
                    if !catalog.namespace_exists_for_read(CatalogNamespaceName::new(table.namespace.clone()),binding).await? {
                        return Err(ConnectorError::from_domain(ConnectorErrorKind::NotFound,novarocks_failure_types::connector_reason::CatalogDdlFailure::SchemaNotFound(format!("Schema '{}' does not exist",table.namespace))).into());
                    }
                }
                // Managed names are exact. Ordinary REST names may need discovery.
                let target = if is_rest(connector) && managed.is_none() {
                    rest_handoff::resolve(original, table).await?
                } else {
                    CatalogTableName::discovery(table.namespace.clone(), table.table.clone())
                };
                if matches!(
                    request.operation,
                    ConnectorCatalogMutationOperation::UnregisterTable { .. }
                ) {
                    rest_handoff::ordinary(&target)?;
                }
                let canonical = target.canonical();
                let source = connector
                    .runtime()
                    .novarocks_catalog()
                    .prepared_drop()
                    .map(|owner| {
                        owner.consume(&request.context, request.operation_id.to_bytes(), &target)
                    })
                    .transpose()?;
                let captured = if let Some(source) = &source {
                    source.receipt()
                } else {
                    let catalog = Arc::clone(connector.runtime().novarocks_catalog());
                    let binding = connector
                        .runtime()
                        .resources()
                        .planning_binding()
                        .for_request(request.context.clone());
                    let exists = catalog
                        .table_exists_for_read(target.clone(), binding)
                        .await?;
                    request.context.check_active()?;
                    if !exists {
                        if *policy == DropPolicy::NoOpIfMissing {
                            return Ok(None);
                        }
                        if matches!(request.operation, ConnectorCatalogMutationOperation::UnregisterTable{..}){
                         return Err(ConnectorError::from_domain(ConnectorErrorKind::NotFound,novarocks_failure_types::connector_reason::CatalogDdlFailure::RelationNotFound(format!("Table '{target}' does not exist"))).into());
                        }
                        return Err(not_found("Iceberg table does not exist").into());
                    }
                    let binding = connector
                        .runtime()
                        .resources()
                        .planning_binding()
                        .for_request(request.context.clone());
                    let loaded = catalog.load_table_for_read(target.clone(), binding).await;
                    request.context.check_active()?;

                    match loaded {
                        Ok(loaded) => {
                            validate_managed_drop_current(managed, &loaded)?;
                            let OriginalTable::Catalog(loaded) =
                                original.retain_table(OriginalTable::Catalog(loaded))
                            else {
                                unreachable!("drop preparation retains its original catalog table")
                            };
                            crate::catalog::CatalogDropTableReceipt {
                                table_uuid: Some(Arc::from(loaded.metadata().uuid().to_string())),
                                table_location: Some(Arc::from(loaded.metadata().location())),
                                metadata_location: loaded.metadata_location().map(Arc::from),
                                last_updated_ms: loaded.metadata().last_updated_ms(),
                            }
                        }
                        Err(error) => return Err(super::drop_capture_error(error).into()),
                    }
                };
                let external = evidence(
                    connector,
                    request.operation_id,
                    request.operation.kind(),
                    IcebergMutationEvidenceTarget::Table {
                        namespace: table.namespace.to_string(),
                        table: table.table.to_string(),
                        should_exist: false,
                        before_uuid: captured.table_uuid.as_ref().map(ToString::to_string),
                    },
                )?;
                let publication = CatalogPublicationRequest::DropTable {
                    table: target,
                    no_op_if_missing: *policy == DropPolicy::NoOpIfMissing,
                    purge: *data_disposition == ConnectorDropTableDataDisposition::Purge,
                    capture: Some(captured.clone()),
                };
                let mut frozen = connector
                    .runtime()
                    .novarocks_catalog()
                    .freeze_catalog_request(publication, request.operation_id.to_bytes())?;
                frozen.attach_drop(source);
                Ok::<_, PreparationFailure>(Some((frozen, external, canonical, captured)))
            },
            |error| error.0.clone(),
        )
        .await;
    let (frozen, external, canonical, captured) = match prepared {
        Err(PreparationFailure(failure)) => {
            return Ok(Outcome::KnownUncommitted {
                failure,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
        Ok(None) => {
            receiving.record_needed_committed(
                ExternalMutationEffect::NoOp,
                &seed,
                &ExternalMutationFinalization::Complete,
            )?;
            return Ok(Outcome::KnownCommitted {
                effect: ExternalMutationEffect::NoOp,
                receipt: seed,
                finalization: ExternalMutationFinalization::Complete,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
        Ok(Some(prepared)) => prepared,
    };
    let drop_scope = frozen.drop_scope();
    if let Err(error) = original.journal.prepare_catalog_with_receipts(
        external,
        PublicationReceipts::same(seed),
        frozen.targets(),
        frozen.request_bytes().to_vec(),
        frozen.attribution().clone(),
        request.context.clone(),
    ) {
        return Ok(known_uncommitted(invalid(error.to_string())));
    }
    let catalog = Arc::clone(connector.runtime().novarocks_catalog());
    let policy = catalog.evidence_policy();
    let read_binding = connector.runtime().resources().planning_binding().clone();
    let pending = original
        .journal
        .publish_once_to_finalization(
            request.context.clone(),
            policy,
            move |descriptor, generation, context| async move {
                catalog
                    .prepare_catalog_publication(
                        frozen,
                        descriptor,
                        generation,
                        context,
                        CatalogResponseDocument::default(),
                        read_binding,
                    )
                    .await
            },
        )
        .await;
    let outcome = match pending {
        Ok(pending) => finish(original, receiving, pending).await?,
        Err(error) => original.call_error(error),
    };
    if matches!(
        outcome,
        Outcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            ..
        }
    ) {
        connector
            .runtime()
            .control_state()
            .invalidate_table_cache(&table.namespace, &table.table);
        let witness = original.journal.current_entry().and_then(|entry| {
            drop_scope
                .as_ref()
                .and_then(|scope| original.journal.applied_drop_witness(entry, scope))
        });
        if *data_disposition == ConnectorDropTableDataDisposition::Purge
            && !is_rest(connector)
            && let Some(cleanup) = witness.as_ref().and_then(|witness| {
                crate::catalog_control::drop_cleanup::PostCommitCleanupRequest::from_journal_drop(
                    canonical, &captured, witness,
                )
            })
        {
            connector.runtime().drop_cleanup().enqueue(cleanup);
        }
    }
    Ok(outcome)
}

async fn purge_table(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
) -> Result<Outcome, ConnectorError> {
    use crate::catalog::catalog_request::CatalogPublicationRequest;
    let connector = &original.connector;
    let request = &original.request;
    let ConnectorCatalogMutationOperation::PurgeTable {
        table,
        expected_object_id,
        expected_properties,
    } = &request.operation
    else {
        unreachable!()
    };
    let prepare = async {
        ensure_owner(connector, &table.catalog_name)?;
        request.context.check_active()?;
        let mut checked = std::collections::BTreeSet::new();
        if expected_properties
            .iter()
            .any(|(key, _)| key.is_empty() || !checked.insert(key.as_ref()))
        {
            return Err(invalid(
                "exact table purge requires unique nonempty ownership property keys",
            )
            .into());
        }
        let target = CatalogTableName::discovery(table.namespace.clone(), table.table.clone());
        let runtime = connector.runtime();
        let binding = runtime
            .resources()
            .planning_binding()
            .for_request(request.context.clone());
        let loaded = runtime
            .novarocks_catalog()
            .load_table_for_read(target.clone(), binding)
            .await?;
        request.context.check_active()?;
        let metadata = loaded.metadata();
        let object_id = crate::document_storage::observation::table_object_id(metadata)?;
        if &object_id != expected_object_id {
            return Err(PreparationFailure(ConnectorMutationFailure::new(
                ConnectorMutationFailureKind::Conflict,
                "exact table purge target UUID changed",
            )));
        }
        for (key, expected) in expected_properties {
            if metadata.properties().get(key.as_ref()).map(String::as_str) != expected.as_deref() {
                return Err(PreparationFailure(ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::Conflict,
                    format!("exact table purge target ownership property changed: {key}"),
                )));
            }
        }
        let uuid = metadata.uuid();
        original.retain_table(OriginalTable::Catalog(loaded));
        let external = evidence(
            connector,
            request.operation_id,
            request.operation.kind(),
            IcebergMutationEvidenceTarget::Unattributable {
                namespace: table.namespace.to_string(),
                name: table.table.to_string(),
                expected_uuid: Some(uuid),
            },
        )?;
        let frozen = CatalogPublicationRequest::PurgeTable {
            table: target,
            uuid,
        }
        .freeze(request.operation_id.to_bytes())?;
        let seed = receipt(connector, request.operation_id, request.operation.kind())?;
        Ok::<_, PreparationFailure>((frozen, external, seed))
    };
    let prepared = connector
        .runtime()
        .resources()
        .catalog_runtime()
        .observe_preparation_async(prepare, |error| error.0.clone())
        .await;
    let (frozen, external, seed) = match prepared {
        Ok(prepared) => prepared,
        Err(PreparationFailure(failure)) => {
            return Ok(Outcome::KnownUncommitted {
                failure,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
    };
    let outcome = publish_catalog_request(
        original,
        receiving,
        frozen,
        external,
        PublicationReceipts::same(seed),
        None,
    )
    .await?;
    if matches!(
        outcome,
        Outcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            ..
        }
    ) {
        connector
            .runtime()
            .control_state()
            .invalidate_table_cache(&table.namespace, &table.table);
    }
    Ok(outcome)
}
