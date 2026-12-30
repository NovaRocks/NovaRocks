// SPDX-License-Identifier: Apache-2.0
//! One statement, one retained journal, a separate send authority for each name.

use super::*;
use crate::catalog::catalog_request::{CatalogPublicationRequest, CatalogResponseDocument};
use crate::catalog::glue::{handoff::Action, rename::Rename};
use novarocks_connector_api::connector::ConnectorCatalogMutationOperation as Operation;

enum Prepared {
    Single(Action),
    Rename(Box<Rename>),
    NoOp,
}

pub(super) async fn execute(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
) -> Result<Outcome, ConnectorError> {
    let request = &original.request;
    let runtime = original.connector.runtime();
    let catalog = runtime
        .novarocks_catalog()
        .native_glue()
        .expect("admitted Glue handoff");
    let binding = runtime
        .resources()
        .planning_binding()
        .for_request(request.context.clone());
    let seed = receipt(
        &original.connector,
        request.operation_id,
        request.operation.kind(),
    )?;
    let prepared = runtime
        .resources()
        .catalog_runtime()
        .observe_preparation_async(
            async {
                request.context.check_active()?;
                if let Operation::RenameTable { .. } = &request.operation {
                    Ok::<_, ConnectorError>(
                        match catalog.prepare_rename(&request.operation, &binding).await? {
                            Some(rename) => Prepared::Rename(Box::new(rename)),
                            None => Prepared::NoOp,
                        },
                    )
                } else {
                    catalog
                        .prepare_registration(&request.operation, &binding)
                        .await
                        .map(Prepared::Single)
                }
            },
            |error| ConnectorMutationFailure::from_connector(error.clone()),
        )
        .await;

    let mut outcome = match prepared {
        Err(error) => return Ok(known_uncommitted(error)),
        Ok(Prepared::NoOp) => Outcome::KnownCommitted {
            effect: ExternalMutationEffect::NoOp,
            receipt: seed,
            finalization: ExternalMutationFinalization::Complete,
            cleanup: ExternalMutationFinalization::Complete,
        },
        Ok(Prepared::Single(action)) => {
            let table = action.table.clone();
            let pointer = action.pointer.clone();
            let mut outcome = publish(original, receiving, &seed, action, true).await?;
            if let Outcome::CommitUnknown { failure, .. } = &mut outcome {
                let state = catalog
                    .observe_handoff(&request.context, &table, pointer.as_deref())
                    .await;
                *failure = diagnostic(
                    failure,
                    format!(
                        "{} outcome unknown, observed {state}",
                        request.operation.kind()
                    ),
                );
            }
            outcome
        }
        Ok(Prepared::Rename(rename)) => {
            let mut created = publish(original, receiving, &seed, rename.create(), true).await?;
            match &mut created {
                Outcome::CommitUnknown { failure, .. } => {
                    let (state, _) = rename.observe(catalog, &binding).await;
                    *failure = diagnostic(failure, format!("target creation unknown, {state}"));
                }
                Outcome::KnownCommitted {
                    effect: ExternalMutationEffect::Applied,
                    finalization,
                    ..
                } => {
                    // B was created. Even successful compensation cannot erase
                    // that effect or turn failure to remove A into SQL success.
                    let removed = followup(original, receiving, &seed, rename.remove()).await;
                    if let Outcome::KnownUncommitted { failure, .. }
                    | Outcome::CommitUnknown { failure, .. } = &removed
                    {
                        let (state, compensation) = rename.observe(catalog, &binding).await;
                        let detail = if matches!(removed, Outcome::CommitUnknown { .. }) {
                            format!("source removal unknown, {state}, no compensation")
                        } else if let Some(action) = compensation {
                            match followup(original, receiving, &seed, action).await {
                                Outcome::KnownCommitted { .. } => {
                                    format!("source removal rejected, {state}, target removed")
                                }
                                Outcome::KnownUncommitted { failure: cause, .. } => format!(
                                    "source removal rejected, {state}, compensation failed: {cause}"
                                ),
                                Outcome::CommitUnknown { failure: cause, .. } => {
                                    let (after, _) = rename.observe(catalog, &binding).await;
                                    format!(
                                        "source removal rejected, {state}, compensation unknown: {cause}, {after}"
                                    )
                                }
                            }
                        } else {
                            format!("source removal rejected, {state}, no compensation")
                        };
                        *finalization =
                            ExternalMutationFinalization::Failed(diagnostic(failure, detail));
                    }
                }
                _ => {}
            }
            created
        }
    };
    if let Outcome::KnownCommitted {
        effect,
        receipt,
        finalization,
        ..
    } = &mut outcome
    {
        receiving.record_needed_committed(*effect, receipt, finalization)?;
    }
    Ok(outcome)
}

fn diagnostic(failure: &ConnectorMutationFailure, detail: String) -> ConnectorMutationFailure {
    ConnectorMutationFailure::new(failure.kind(), format!("{} ({detail})", failure.message()))
}

async fn followup(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
    seed: &ConnectorCatalogMutationReceipt,
    action: Action,
) -> Outcome {
    publish(original, receiving, seed, action, false)
        .await
        .unwrap_or_else(known_uncommitted)
}

async fn publish(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
    seed: &ConnectorCatalogMutationReceipt,
    action: Action,
    first: bool,
) -> Result<Outcome, ConnectorError> {
    let connector = &original.connector;
    let request = &original.request;
    let runtime = connector.runtime();
    let catalog = Arc::clone(runtime.novarocks_catalog());
    let table = action.table.clone();
    let external = evidence(
        connector,
        request.operation_id,
        request.operation.kind(),
        IcebergMutationEvidenceTarget::Table {
            namespace: table.namespace.to_string(),
            table: table.name.to_string(),
            should_exist: action.input.is_some(),
            before_uuid: None,
        },
    )?;
    let frozen = match catalog.freeze_catalog_request(
        CatalogPublicationRequest::Handoff(action),
        request.operation_id.to_bytes(),
    ) {
        Ok(frozen) => frozen,
        Err(error) => return Ok(known_uncommitted(invalid(error.to_string()))),
    };
    let journal = if first {
        original.journal.clone()
    } else {
        original
            .journal
            .next_frontier()
            .map_err(|error| internal(error.to_string()))?
    };
    let entry = journal
        .prepare_catalog_with_receipts(
            external,
            PublicationReceipts::same(seed.clone()),
            frozen.targets(),
            frozen.request_bytes().to_vec(),
            frozen.attribution().clone(),
            request.context.clone(),
        )
        .map_err(|error| internal(error.to_string()))?;
    let policy = catalog.evidence_policy();
    let binding = runtime.resources().planning_binding().clone();
    let pending = journal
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
                        binding,
                    )
                    .await
            },
        )
        .await;
    runtime
        .control_state()
        .invalidate_table_cache(&table.namespace, &table.name);
    if let Ok(pending) = pending {
        if first {
            pending.receive_catalog_applied(receiving, &request.context)?;
        }
        // Catalog-only actions have no physical finalizer. Even if control
        // exits late, only this entry may answer the send question.
        if let Err(error) = pending.finish(policy).await {
            tracing::warn!(%error, "Glue handoff finalization failed");
        }
    }
    let mut outcome = journal.catalog_entry_outcome(entry);
    if let Outcome::KnownUncommitted { failure, .. } = &mut outcome {
        use novarocks_failure_types::connector_reason::CatalogDdlFailure;
        let cause = match failure.kind() {
            ConnectorMutationFailureKind::AlreadyExists => Some(
                CatalogDdlFailure::RelationAlreadyExists(format!("Table '{table}' already exists")),
            ),
            ConnectorMutationFailureKind::NotFound => Some(CatalogDdlFailure::RelationNotFound(
                format!("Table '{table}' does not exist"),
            )),
            _ => None,
        };
        if let Some(cause) = cause {
            *failure = failure
                .clone()
                .with_connector_source(ConnectorError::from_domain(
                    ConnectorErrorKind::InvalidRequest,
                    cause,
                ));
        }
    }
    Ok(outcome)
}
