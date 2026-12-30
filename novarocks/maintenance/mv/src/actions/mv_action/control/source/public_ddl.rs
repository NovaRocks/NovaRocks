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
use novarocks_connector_api::connector::{ConnectorTableMetadata, KeyedDocumentView};
use novarocks_connector_types::ConnectorCurrentView;
use novarocks_failure_types::connector_reason::CatalogDdlFailure;
use novarocks_sql::analyze_error::AnalyzeError;

pub(super) struct CommentStorageObservation {
    view: ConnectorCurrentView,
    table: Box<ConnectorTableMetadata>,
    documents: Box<KeyedDocumentView>,
}

pub(super) struct Rename {
    old: ConnectorCurrentView,
    new: novarocks_connector_types::ConnectorViewIdentity,
}

fn analyzed(error: AnalyzeError) -> MvConnectorFailure {
    MvConnectorFailure::new(MvConnectorFailureKind::InvalidRequest, error.to_string())
        .with_analyze_error(Some(error))
}

/// Check the transfer as the statement user, against the observed object.
async fn check_transfer(
    policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
    context: &ConnectorRequestContext,
    view: &novarocks_connector_types::ConnectorViewIdentity,
    owner: &str,
    span: novarocks_sql_parser::Span,
) -> Result<(), MvConnectorFailure> {
    use novarocks_access_control::{CatalogAction, TableName};
    use novarocks_scalar_types::CompileControlError;
    use novarocks_sql::compiler::SqlCompileError;

    let access = novarocks_query::preparation::access_checks::caller_access(context, policy)
        .map_err(|error| invalid(error.to_string()))?;
    novarocks_query::preparation::access_checks::wait_for_access(
        context.stop(),
        span,
        access.check_catalog(
            view.catalog_name.as_str(),
            CatalogAction::SetMaterializedViewAuthorization {
                view: TableName::new(view.namespace.as_ref(), view.view.as_ref()),
                user: owner.to_owned(),
            },
        ),
    )
    .await
    .map_err(|error| match error {
        SqlCompileError::Analyze(error) => analyzed(error),
        SqlCompileError::Cancelled => {
            MvConnectorFailure::new(MvConnectorFailureKind::Unavailable, error.to_string())
                .with_compile_control(Some(CompileControlError::Cancelled))
        }
        error => MvConnectorFailure::new(MvConnectorFailureKind::Unavailable, error.to_string()),
    })
}

impl ControlSource {
    pub(super) async fn index_rename(&self, body: &Body) {
        use crate::domain::rewrite_prep::admitted_runtime;
        let Some(rename) = &body.rename else { return };
        let pin = body.planning.as_ref().expect("prepared rename pin");
        let ports = &body.input.ports;
        let writer = pin.control_runtime_id();
        let current = || admitted_runtime(ports.catalog_application(), &rename.new.catalog_name);
        let Some(ticket) = ports.rewrite().index.begin_rename(
            current(),
            writer,
            &rename.old.identity,
            rename.old.version.uuid,
            &rename.new,
        ) else {
            return;
        };
        let context = self
            .call
            .receiving
            .observation()
            .finalization_context()
            .and_then(|context| context.as_ref().ok())
            .cloned()
            .unwrap_or_else(|| body.context.clone().after_external_effect());
        match rename.read_destination(pin, context).await {
            Ok(candidate) => {
                ticket.install_if_unchanged(current(), writer, candidate);
            }
            Err(error) => {
                tracing::debug!(target = ?rename.new, %error, "skip MV index installation after rename")
            }
        }
    }

    pub(super) async fn prepare_public_view_ddl(
        &self,
        body: &mut Body,
        planning: ConnectorControlPlanningPin,
        action: &PublicMvDdl,
    ) -> Result<(), MvConnectorFailure> {
        use novarocks_connector_api::connector::{
            ConnectorMaterializedViewMutation, ConnectorOperationControl, ConnectorTableRequest,
            ConnectorTableResolution, ConnectorViewRequest,
        };
        use novarocks_connector_types::{CatalogName, ConnectorErrorKind, ConnectorTableIdentity};
        use novarocks_connector_types::{
            ConnectorObjectKind, ConnectorPropertyChange, ConnectorViewIdentity,
        };
        let view = ConnectorViewIdentity {
            catalog_name: planning.binding().descriptor().catalog_name.clone(),
            namespace: self.target.namespace().into(),
            view: self.target.name().into(),
        };
        let destination = match action {
            PublicMvDdl::Rename { destination, .. } => {
                let catalog_name = CatalogName::parse(
                    destination
                        .catalog
                        .as_deref()
                        .ok_or_else(|| invalid("MV rename destination requires a catalog"))?,
                )
                .map_err(|error| shared(SharedFailureCause::new(error)))?;
                Some(ConnectorViewIdentity {
                    catalog_name,
                    namespace: destination.database.as_str().into(),
                    view: destination.name.as_str().into(),
                })
            }
            _ => None,
        };
        self.check_business_refusal()?;
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            &planning,
            body.context.clone(),
        )
        .map_err(connector)?;
        context
            .original_operation_control()
            .check_active()
            .map_err(connector)?;
        let comment_column = matches!(action, PublicMvDdl::CommentColumn { .. });
        let current = match planning.binding().view_metadata() {
            Some(capability)
                if !comment_column
                    || capability
                        .view_capabilities(context.clone())
                        .await
                        .map_err(connector)?
                        .load =>
            {
                capability
                    .current_view(ConnectorViewRequest {
                        view: view.clone(),
                        context: context.clone(),
                    })
                    .await
                    .map_err(connector)?
            }
            _ if comment_column => None,
            _ => {
                return Err(connector(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "Catalog does not support views",
                )));
            }
        };
        let current = match current {
            Some(current)
                if matches!(current.kind, ConnectorObjectKind::MaterializedView { .. }) =>
            {
                current
            }
            None if comment_column => {
                let PublicMvDdl::CommentColumn { column, value } = action else {
                    unreachable!();
                };
                let qualified = format!(
                    "{}.{}.{}",
                    view.catalog_name.as_str(),
                    view.namespace,
                    view.view
                );
                let table =
                    novarocks_catalog::connector::schema_creation::load_coordinator_table_async(
                        planning.binding().metadata().as_ref(),
                        ConnectorTableRequest {
                            table: ConnectorTableIdentity {
                                catalog_name: view.catalog_name.clone(),
                                namespace: view.namespace.clone(),
                                table: view.view.clone(),
                            },
                            context: context.clone(),
                            resolution: ConnectorTableResolution::StrictBaseTable,
                        },
                    )
                    .await
                    .map_err(|error| {
                        if error.kind() == ConnectorErrorKind::NotFound {
                            ddl_failure(CatalogDdlFailure::RelationNotFound(format!(
                                "Table does not exist: {qualified}"
                            )))
                        } else {
                            connector(error)
                        }
                    })?;
                if table.schema().field_with_name(column).is_err() {
                    return Err(ddl_failure(CatalogDdlFailure::ColumnNotFound(format!(
                        "Column does not exist: {column}"
                    ))));
                }
                let value = value.as_ref().ok_or_else(|| {
                    connector(ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        "COMMENT ON COLUMN IS NULL is not supported for tables",
                    ))
                })?;
                let ports = &body.input.ports;
                let target = novarocks_catalog::resolver::ResolvedTableTarget {
                    connector_name: planning.binding().descriptor().connector_name.clone(),
                    catalog: view.catalog_name.as_str().to_owned(),
                    namespace: view.namespace.to_string(),
                    table: view.view.to_string(),
                };
                crate::domain::iceberg_guard::reject_if_iceberg_mv_table_with_planning_pin_and_context_async(
                    ports.storage_observation(),
                    &planning,

                    &target,
                    crate::domain::iceberg_guard::IcebergMvUserMutation::AlterTable,
                    context,
                )
                .await
                .map_err(|error| {
                    error.failure_cause().cloned().map_or_else(|| invalid(error), shared)
                })?;
                body.operation = Some(ConnectorCatalogMutationOperation::AlterSchema {
                    column_condition: novarocks_connector_types::ColumnCondition::Unconditional,
                    table: ConnectorTableIdentity {
                        catalog_name: view.catalog_name,
                        namespace: view.namespace,
                        table: view.view,
                    },
                    changes: vec![
                        novarocks_connector_types::ConnectorSchemaChange::SetColumnComment {
                            path: novarocks_connector_types::ConnectorColumnPath {
                                segments: vec![column.clone()],
                            },
                            comment: value.clone(),
                        },
                    ],
                });
                return self.check_business_refusal();
            }
            other => {
                let object = if other.is_some() {
                    Some("view")
                } else {
                    match novarocks_catalog::connector::schema_creation::load_coordinator_table_async(
                        planning.binding().metadata().as_ref(),
                        ConnectorTableRequest {
                            table: ConnectorTableIdentity {
                                catalog_name: view.catalog_name.clone(),
                                namespace: view.namespace.clone(),
                                table: view.view.clone(),
                            },
                            context: context.clone(),
                            resolution: ConnectorTableResolution::StrictBaseTable,
                        },
                    )
                    .await
                    {
                        Ok(_) => Some("table"),
                        Err(error) if error.kind() == ConnectorErrorKind::NotFound => None,
                        Err(error) => return Err(connector(error)),
                    }
                };
                if object.is_none()
                    && matches!(
                        action,
                        PublicMvDdl::Rename {
                            if_exists: true,
                            ..
                        }
                    )
                {
                    body.public_noop = true;
                    return Ok(());
                }
                let qualified = format!(
                    "{}.{}.{}",
                    view.catalog_name.as_str(),
                    view.namespace,
                    view.view
                );
                let rename = matches!(action, PublicMvDdl::Rename { .. });
                let kind = if rename {
                    "Materialized View"
                } else {
                    "Materialized view"
                };
                let suggestion = object.map_or_else(String::new, |object| {
                    let command = object.to_ascii_uppercase();
                    let hint = match action {
                        PublicMvDdl::Rename { .. } => {
                            format!(" Did you mean ALTER {command} {qualified} RENAME TO ...?")
                        }
                        // Tables do not support ownership transfer.
                        PublicMvDdl::SetOwner { .. } if object == "table" => String::new(),
                        PublicMvDdl::SetOwner { .. } => format!(
                            " Did you mean ALTER {command} {qualified} SET AUTHORIZATION ...?"
                        ),
                        PublicMvDdl::Comment { .. } | PublicMvDdl::CommentColumn { .. } => {
                            format!(" Did you mean COMMENT ON {command} {qualified} IS ...?")
                        }
                    };
                    format!(", but a {object} with that name exists.{hint}")
                });
                return Err(ddl_failure(CatalogDdlFailure::RelationNotFound(format!(
                    "{kind} '{qualified}' does not exist{suggestion}"
                ))));
            }
        };
        self.check_business_refusal()?;
        if comment_column {
            use crate::storage::NamedViewStorage;
            use crate::storage::observe_public_view_storage;
            match observe_public_view_storage(&planning, &current, context.clone(), None).await {
                Ok(NamedViewStorage::Managed {
                    original,
                    documents,
                }) => {
                    body.input
                        .activity
                        .protect(&documents.table, &documents.object_id);
                    body.comment_storage = Some(CommentStorageObservation {
                        view: current.clone(),
                        table: original,
                        documents,
                    });
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(
                        view = ?current.identity,
                        detail = %error,
                        "Could not freeze MV storage for column-comment version carry",
                    );
                }
            }
        }
        let expected_uuid = current.version.uuid;
        let operation = match action {
            PublicMvDdl::Rename { .. } => {
                let target = destination.expect("qualified MV rename destination");
                let target_pin = if target.catalog_name == view.catalog_name {
                    planning.clone()
                } else {
                    novarocks_connector_api::connector::ConnectorControlResolver::acquire_current(
                        body.input.ports.connector_control(),
                        &target.catalog_name,
                    )
                    .map_err(|error| {
                        if error.kind() == ConnectorErrorKind::NotFound {
                            ddl_failure(CatalogDdlFailure::CatalogNotFound(format!(
                                "Target catalog '{}' not found",
                                target.catalog_name.as_str()
                            )))
                        } else {
                            connector(error)
                        }
                    })?
                };
                let target_context =
                    novarocks_query::preparation::request::context_for_planning_pin_typed(
                        &target_pin,
                        body.context.clone(),
                    )
                    .map_err(connector)?;
                let existing_view = match target_pin.binding().view_metadata() {
                    Some(capability) => capability
                        .current_view(ConnectorViewRequest {
                            view: target.clone(),
                            context: target_context.clone(),
                        })
                        .await
                        .map_err(connector)?,
                    None => None,
                };
                let qualified = format!(
                    "{}.{}.{}",
                    target.catalog_name.as_str(),
                    target.namespace,
                    target.view
                );
                if let Some(existing) = existing_view {
                    let detail = match existing.kind {
                        ConnectorObjectKind::MaterializedView { .. } => {
                            format!("Target materialized view '{qualified}' already exists")
                        }
                        _ => format!(
                            "Target materialized view '{qualified}' does not exist, but a view with that name exists."
                        ),
                    };
                    return Err(ddl_failure(CatalogDdlFailure::RelationAlreadyExists(
                        detail,
                    )));
                }
                match novarocks_catalog::connector::schema_creation::load_coordinator_table_async(
                    target_pin.binding().metadata().as_ref(),
                    ConnectorTableRequest {
                        table: ConnectorTableIdentity {
                            catalog_name: target.catalog_name.clone(),
                            namespace: target.namespace.clone(),
                            table: target.view.clone(),
                        },
                        context: target_context,
                        resolution: ConnectorTableResolution::StrictBaseTable,
                    },
                )
                .await
                {
                    Ok(_) => {
                        return Err(ddl_failure(CatalogDdlFailure::RelationAlreadyExists(
                            format!(
                                "Target materialized view '{qualified}' does not exist, but a table with that name exists."
                            ),
                        )));
                    }
                    Err(error) if error.kind() == ConnectorErrorKind::NotFound => {}
                    Err(error) => return Err(connector(error)),
                }
                if target.catalog_name != view.catalog_name {
                    return Err(ddl_failure(CatalogDdlFailure::NotSupported(
                        crate::command::CROSS_CATALOG_MV_RENAME.into(),
                    )));
                }
                if target.namespace != view.namespace {
                    return Err(ddl_failure(CatalogDdlFailure::NotSupported(
                        "Cross-schema materialized view renames are not supported".into(),
                    )));
                }
                use crate::storage::NamedViewStorage;
                use crate::storage::observe_storage_ownership;
                if let NamedViewStorage::Managed { documents, .. } =
                    observe_storage_ownership(&planning, &current, context.clone())
                        .await
                        .map_err(document_failure)?
                {
                    body.input
                        .activity
                        .protect(&documents.table, &documents.object_id);
                }
                body.rename = Some(Rename {
                    old: current,
                    new: target.clone(),
                });
                ConnectorMaterializedViewMutation::Rename {
                    view,
                    expected_uuid,
                    target,
                }
            }
            PublicMvDdl::Comment { value } => {
                let key = Arc::from("comment");
                let change = match value {
                    Some(value) => ConnectorPropertyChange::Set {
                        key,
                        value: value.clone(),
                    },
                    None => ConnectorPropertyChange::Unset {
                        key,
                        if_exists: true,
                    },
                };
                ConnectorMaterializedViewMutation::PatchProperties {
                    view,
                    expected_uuid,
                    changes: vec![change],
                }
            }
            PublicMvDdl::CommentColumn { column, value } => {
                ConnectorMaterializedViewMutation::SetColumnComment {
                    view,
                    expected_uuid,
                    column: column.clone(),
                    comment: value.clone(),
                }
            }
            PublicMvDdl::SetOwner { owner, span } => {
                let owner = owner.clone().map_err(|error| analyzed(*error))?;
                let policy = body.input.ports.connector_control_host().access_control();
                check_transfer(policy, &context, &view, &owner, *span).await?;
                ConnectorMaterializedViewMutation::SetOwner {
                    view,
                    expected_uuid,
                    owner,
                }
            }
        };
        body.operation = Some(ConnectorCatalogMutationOperation::MaterializedView(
            operation,
        ));
        self.check_business_refusal()
    }

    pub(super) async fn carry_comment_publication(
        &self,
        body: &mut Body,
    ) -> Result<(), MvConnectorFailure> {
        use crate::persistence::keyed_documents::resolve_current_view_documents_with_history;
        use novarocks_connector_api::connector::{
            ConnectorDocumentManagementAdmissionRequest, ConnectorDocumentManagementOperation,
            ConnectorMvVersionCarry, ExternalMutationEffect, KeyedMutation, KeyedMutationIntent,
        };
        use novarocks_connector_types::ConnectorObjectKind;

        let Some(storage) = body.comment_storage.take() else {
            return Ok(());
        };
        // The journal's early Applied receipt proves the effect. The Connector
        // attaches the confirmed view version to its necessary committed receipt.
        let Some(written) = self
            .call
            .receiving
            .observation()
            .needed_committed()
            .filter(|needed| needed.effect() == ExternalMutationEffect::Applied)
            .and_then(|needed| needed.receipt().mv_view_version_change())
            .cloned()
        else {
            return Ok(());
        };
        if storage.view.version.uuid != written.view_uuid
            || storage.view.kind
                != (ConnectorObjectKind::MaterializedView {
                    storage_table: written.storage_table.clone(),
                })
            || written.view_operation_id
                != ConnectorMutationOperationId::from_bytes(*self.operation.as_bytes())
        {
            return Ok(());
        }

        let planning = body
            .planning
            .as_ref()
            .expect("original column-comment planning pin");
        let documents = planning
            .derive_document_storage_lease()
            .map_err(connector)?;
        let context = {
            let observation = self.call.receiving.observation();
            match observation.finalization_context() {
                Some(Ok(context)) => context.clone(),
                Some(Err(error)) => return Err(connector(error.clone())),
                None => body.context.clone().after_external_effect(),
            }
        };
        let current = resolve_current_view_documents_with_history(
            *storage.documents,
            documents.catalog_handle().clone(),
            &storage.view,
            |snapshot_id| {
                documents.project_keyed_snapshot(&storage.table, snapshot_id, true, context.clone())
            },
        )
        .map_err(invalid)?;
        if current.servable_publication().is_none()
            || current
                .versions
                .binding_document
                .view
                .as_ref()
                .and_then(|binding| binding.view_uuid)
                != Some(written.view_uuid)
        {
            return Ok(());
        }
        let (Some(publication_snapshot), Some(publication), Some(refresh_state)) = (
            current.publication_snapshot,
            current.publication_record,
            current
                .publication
                .and_then(|publication| publication.refresh_state),
        ) else {
            return Ok(());
        };
        if refresh_state.view_version_id != written.template_version_id {
            return Ok(());
        }

        let operation = ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes());
        let admission = documents
            .admit_management(
                ConnectorDocumentManagementAdmissionRequest::try_new(
                    documents.owner().clone(),
                    documents.catalog_handle().clone(),
                    operation,
                    current.view.table,
                    Some(current.view.object_id),
                    ConnectorDocumentManagementOperation::CarryMvViewVersion,
                    context.clone(),
                )
                .map_err(connector)?,
            )
            .map_err(connector)?;
        let intent = KeyedMutationIntent {
            admission,
            expected_metadata: current.view.metadata_version,
            expected_snapshot: current.view.current_snapshot,
            mutation: KeyedMutation::CarryMvViewVersion(Box::new(ConnectorMvVersionCarry {
                view: written,
                publication_snapshot,
                publication,
                refresh_state,
            })),
        };
        self.comment_carry.start(
            planning.derive_mutation_lease().map_err(connector)?,
            operation,
            ConnectorCatalogMutationOperation::KeyedDocuments { intent },
            context,
        );
        std::future::poll_fn(|cx| {
            self.comment_carry.poll_progress(cx);
            let state = self
                .comment_carry
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if !state.exited {
                return Poll::Pending;
            }
            Poll::Ready(
                state
                    .result
                    .as_ref()
                    .expect("terminal version carry")
                    .clone(),
            )
        })
        .await
        .map_err(connector)?;
        match self
            .comment_carry
            .receiving
            .observation()
            .validated_outcome()
        {
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                finalization: ExternalMutationFinalization::Complete,
                ..
            })) => Ok(()),
            Some(Ok(ExternalMutationOutcome::CommitUnknown { failure, .. })) => Err(rekind(
                mutation(failure.clone()),
                MvConnectorFailureKind::CommitUnknown,
            )),
            Some(Ok(
                ExternalMutationOutcome::KnownUncommitted { failure, .. }
                | ExternalMutationOutcome::KnownCommitted {
                    finalization: ExternalMutationFinalization::Failed(failure),
                    ..
                },
            )) => Err(mutation(failure.clone())),
            Some(Err(error)) => Err(connector(error.clone())),
            None => Err(invalid("MV version carry has no terminal receipt")),
        }
    }

    pub(in crate::actions::mv_action::control) fn public_noop(&self) -> bool {
        self.loan().public_noop
    }
}

impl Rename {
    async fn read_destination(
        &self,
        pin: &ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    ) -> Result<crate::rewrite_index::Candidate, crate::persistence::documents::MvDocumentError>
    {
        use crate::persistence::documents::MvDocumentError;
        use crate::storage::NamedViewStorage;
        use crate::storage::observe_public_view_storage;
        use novarocks_catalog::query_catalog::relation::observe_public_view;
        let public = observe_public_view(pin, self.new.clone(), context.clone(), None)
            .await?
            .ok_or_else(|| MvDocumentError::Contract("renamed view is absent".into()))?;
        let NamedViewStorage::Managed {
            original,
            documents,
        } = observe_public_view_storage(pin, &public, context.clone(), None).await?
        else {
            return Err(MvDocumentError::Contract(
                "renamed view has no managed storage".into(),
            ));
        };
        let current = crate::domain::lake_rebuild::current_from_storage_documents(
            pin, &original, *documents, &public, context,
        )?;
        Ok(crate::rewrite_index::Candidate::from_current(&current))
    }
}
