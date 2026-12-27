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

//! The private T CREATE borrows the original S CREATE's stage and Work scope.

use super::{CreatePhaseFailure, connector, invalid, mutation};
use crate::mv::domain::application::{MvApplicationError, MvApplicationErrorKind};
use crate::query_execution::mv_assembly::create_publication::{
    CreatedAggregateState, EmptyCreateWrite,
};
use bytes::Bytes;
use novarocks_connector_api::connector::write_stack::{
    ConnectorWriteBeginRequest, ConnectorWriteSessionFlavor,
};
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    ConnectorError, ConnectorMutationOperationId, ConnectorSourceType, ConnectorTableIdentity,
    ConnectorTableObjectId, CreatePolicy, DdlPropertyValue, LakePublicationId,
};
use novarocks_mv::persistence::aggregate_state::{
    AggregateStateBinding, AggregateStateCall, AggregateStateComponent, AggregateStateField,
    AggregateStateGroupKey, AggregateStateHash, AggregateStateLayout,
    AggregateStateLayoutReference, AggregateStateRelation, build_aggregate_state_layout_version,
};
use novarocks_query::api::{StatementBackendHealthFailure, StatementExternalEffectDisposition};
use novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout;
use std::{
    collections::BTreeSet,
    future::poll_fn,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

#[derive(Default)]
pub(crate) struct PrivateAggregateCreateReceiving {
    stage: Mutex<Option<Result<ConnectorStagedCreatePrepareOutcome, ConnectorError>>>,
    publication: ConnectorStagedCreatePublicationReceiving,
    adjudication:
        Mutex<Option<Result<ConnectorStagedCreatePublicationAdjudicationOutcome, ConnectorError>>>,
    abort: Mutex<Option<Result<ConnectorStagedCreateAbortOutcome, ConnectorError>>>,
    published: AtomicBool,
    unknown: AtomicBool,
}

impl PrivateAggregateCreateReceiving {
    pub(crate) fn effect(&self) -> Option<StatementExternalEffectDisposition> {
        use StatementExternalEffectDisposition as Effect;
        let observation = self.publication.observation();
        if self.published.load(Ordering::Acquire) || observation.applied_receipt().is_some() {
            Some(Effect::KnownCommitted)
        } else if self.unknown.load(Ordering::Acquire) {
            Some(Effect::CommitUnknown)
        } else {
            None
        }
    }

    pub(crate) fn foreign_exit_unproven(&self) -> bool {
        self.publication.observation().foreign_exit_unproven()
    }
}

pub(crate) struct PrivateAggregateCreate {
    stage: Option<Result<ConnectorStagedCreatePrepareOutcome, ConnectorError>>,
    handle: Option<ConnectorStagedTableHandle>,
    empty: EmptyCreateWrite,
    publication: Option<ConnectorStagedCreatePublication>,
    result: Option<Result<ConnectorStagedCreatePublishOutcome, ConnectorError>>,
    abort: Option<Result<ConnectorStagedCreateAbortOutcome, ConnectorError>>,
}

pub(crate) struct PrivateAggregateCreateInput<'a> {
    pub(crate) activity: &'a novarocks_mv::activity::MvActivityRegistration,
    pub(crate) host: &'a Arc<novarocks_catalog::ConnectorControlHost>,
    pub(crate) planning: &'a ConnectorControlPlanningPin,
    pub(crate) origin: LakePublicationId,
    pub(crate) context: &'a ConnectorRequestContext,
    pub(crate) result_locations:
        &'a novarocks_connector_api::connector::ConnectorMvStorageLocations,
    pub(crate) view_metadata: Option<&'a novarocks_connector_types::ConnectorStorageLocation>,
    pub(crate) result_table: &'a ConnectorTableIdentity,
    pub(crate) result_object: &'a ConnectorTableObjectId,
}

impl PrivateAggregateCreate {
    pub(crate) fn new(
        session_properties: Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>,
    ) -> Self {
        Self {
            stage: None,
            handle: None,
            empty: EmptyCreateWrite::new(session_properties),
            publication: None,
            result: None,
            abort: None,
        }
    }

    pub(crate) async fn create(
        &mut self,
        input: &PrivateAggregateCreateInput<'_>,
        staged: &ConnectorStagedCreateSession,
        documents: &ConnectorDocumentStorage,
        layout: &SqlMvAggregateStateTableLayout,
        receiving: &PrivateAggregateCreateReceiving,
    ) -> Result<CreatedAggregateState, CreatePhaseFailure> {
        let origin = ConnectorMutationOperationId::from_bytes(input.origin.to_bytes());
        let operation_id = aggregate_state_create_operation(origin);
        let result = self
            .prepare_and_publish(input, staged, documents, layout, receiving, origin)
            .await;
        if result.is_err()
            && let Some(handle) = self.handle.clone()
            && self.can_abort(receiving)
        {
            self.abort = Some(
                staged
                    .abort_async(
                        ConnectorStagedCreateAbortRequest {
                            operation_id,
                            handle,
                            write: self.empty.proof().cloned(),
                            context: input.context.clone(),
                        },
                        &receiving.abort,
                    )
                    .await,
            );
        }
        result
    }

    async fn prepare_and_publish(
        &mut self,
        input: &PrivateAggregateCreateInput<'_>,
        staged: &ConnectorStagedCreateSession,
        documents: &ConnectorDocumentStorage,
        layout: &SqlMvAggregateStateTableLayout,
        receiving: &PrivateAggregateCreateReceiving,
        origin: ConnectorMutationOperationId,
    ) -> Result<CreatedAggregateState, CreatePhaseFailure> {
        use MvApplicationErrorKind as Kind;

        let operation_id = aggregate_state_create_operation(origin);
        let table_name = aggregate_state_table_name(origin);
        let table = ConnectorTableIdentity {
            catalog_name: input.result_table.catalog_name.clone(),
            namespace: input.result_table.namespace.clone(),
            table: table_name.as_str().into(),
        };
        let admission = documents
            .admit_management(
                ConnectorDocumentManagementAdmissionRequest::try_new(
                    documents.owner().clone(),
                    documents.catalog_handle().clone(),
                    operation_id,
                    table.clone(),
                    None,
                    ConnectorDocumentManagementOperation::Create,
                    input.context.clone(),
                )
                .map_err(connector)?,
            )
            .map_err(connector)?;
        let columns = layout
            .state_columns
            .iter()
            .map(|column| crate::catalog_application::statement::connector_column(&column.ddl))
            .collect::<Result<Vec<_>, _>>()
            .map_err(invalid)?;
        let value_types = layout
            .state_columns
            .iter()
            .map(|column| column.value_type.value_type().clone())
            .collect();
        let names = layout
            .state_columns
            .iter()
            .map(|column| column.ddl.name.as_str().into())
            .collect();
        let publication = input.origin;
        let request = staged
            .prepare_document_managed_typed_request(
                publication,
                operation_id,
                table.clone(),
                columns,
                Some(value_types),
                names,
                state_table_properties(layout).into(),
                Default::default(),
                CreatePolicy::FailIfExists,
                admission.clone(),
                input.context.clone(),
            )
            .map_err(connector)?;
        self.stage = Some(staged.prepare_async(request, &receiving.stage).await);
        let handle = match self.stage.as_ref().expect("original state stage result") {
            Ok(ConnectorStagedCreatePrepareOutcome::Prepared { handle, .. }) => handle.clone(),
            Ok(
                ConnectorStagedCreatePrepareOutcome::Conflict { failure }
                | ConnectorStagedCreatePrepareOutcome::KnownUncommitted { failure },
            ) => {
                return Err(mutation(Kind::Engine, failure).into());
            }
            Ok(ConnectorStagedCreatePrepareOutcome::CommitUnknown { failure, .. }) => {
                return Err(mutation(Kind::CommitUnknown, failure).into());
            }
            Ok(ConnectorStagedCreatePrepareOutcome::AppliedButUnusable { .. }) => {
                return Err(MvApplicationError::new(
                    Kind::CommitUnknown,
                    "Aggregate state CREATE stage was applied but is unusable",
                )
                .into());
            }
            Err(error) => return Err(connector(error.clone()).into()),
        };
        self.handle = Some(handle.clone());
        let target = handle
            .document_target()
            .ok_or_else(|| invalid("aggregate state stage has no exact object"))?;
        if target.target() != &table {
            return Err(invalid("Aggregate state staged a different table").into());
        }
        register_staged_state(
            input.activity,
            input.result_table,
            input.result_object,
            &table,
            target.object_id(),
        );
        let locations = target
            .locations()
            .ok_or_else(|| invalid("Aggregate state stage has no storage locations"))?;
        staged
            .validate_mv_storage_locations(
                input.result_locations,
                Some(locations),
                input.view_metadata,
            )
            .map_err(connector)?;
        let version = bind_layout(layout, target)?;
        let binding = AggregateStateBinding {
            table_name,
            table_uuid: iceberg_uuid(target.object_id())?,
            storage_uuid: iceberg_uuid(input.result_object)?,
            layout: Some(
                AggregateStateLayoutReference::from_version(&version)
                    .map_err(|error| invalid(error.to_string()))?,
            ),
        };
        let writer = staged
            .plan_write(ConnectorStagedWritePlanningRequest {
                handle: handle.clone(),
                context: input.context.clone(),
            })
            .map_err(connector)?;
        self.empty
            .seal(
                input.host,
                input.planning,
                staged,
                &handle,
                ConnectorWriteBeginRequest {
                    catalog_session: Default::default(),
                    table: format!("{}.{}", table.namespace, table.table).into(),
                    target_ref: ConnectorWriteTargetRef::main(),
                    intent: ConnectorWriteIntent::Append,
                    purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
                    input: ConnectorWriteInputRequest::Data { fields: Vec::new() },
                    base: None,
                    flavor: ConnectorWriteSessionFlavor::StagedCreate(writer.table().clone()),
                    context: writer.context().clone(),
                },
            )
            .await
            .map_err(connector)?;
        let proof = self
            .empty
            .proof()
            .ok_or_else(|| invalid("aggregate state CREATE lacks its seal"))?
            .clone();
        self.publication = Some(
            staged
                .begin_publish_original(
                    ConnectorStagedCreatePublishRequest {
                        operation_id,
                        handle: handle.clone(),
                        write: proof,
                        payload: ConnectorStagedCreatePublicationPayload::KeyedDocuments(
                            KeyedCreateIntent {
                                target: target.clone(),
                                admission,
                                documents: aggregate_state_create_documents(input.result_object)
                                    .map_err(connector)?,
                            },
                        ),
                        context: input.context.clone(),
                    },
                    &receiving.publication,
                )
                .map_err(connector)?,
        );
        self.result = Some(poll_fn(|cx| self.publication.as_mut().unwrap().poll_result(cx)).await);
        match self
            .result
            .as_ref()
            .expect("original state CREATE result")
            .clone()
        {
            Ok(ConnectorStagedCreatePublishOutcome::Applied { finalization, .. }) => {
                receiving.published.store(true, Ordering::Release);
                check_finalization(finalization)?;
            }
            Ok(ConnectorStagedCreatePublishOutcome::CommitUnknown { failure, evidence }) => {
                match staged
                    .adjudicate_publication_async(
                        ConnectorStagedCreatePublicationAdjudicationRequest {
                            target_operation_id: operation_id,
                            evidence,
                            context: input.context.clone().after_external_effect(),
                        },
                        &receiving.adjudication,
                    )
                    .await
                {
                    Ok(ConnectorStagedCreatePublicationAdjudicationOutcome::Published {
                        finalization,
                        ..
                    }) => {
                        receiving.published.store(true, Ordering::Release);
                        check_finalization(finalization)?;
                    }
                    _ => {
                        receiving.unknown.store(true, Ordering::Release);
                        return Err(mutation(Kind::CommitUnknown, &failure).into());
                    }
                }
            }
            Ok(
                ConnectorStagedCreatePublishOutcome::Conflict { failure, .. }
                | ConnectorStagedCreatePublishOutcome::KnownUncommitted { failure, .. },
            ) => {
                return Err(mutation(Kind::Engine, &failure).into());
            }
            Ok(ConnectorStagedCreatePublishOutcome::NoOp { .. }) => {
                return Err(invalid("aggregate state CREATE returned NoOp").into());
            }
            Err(error) => {
                let observation = receiving.publication.observation();
                let kind = if observation.applied_receipt().is_some() {
                    Kind::KnownCommittedFinalizeFailed
                } else if observation.confirmed_not_sent() {
                    Kind::Engine
                } else {
                    receiving.unknown.store(true, Ordering::Release);
                    Kind::CommitUnknown
                };
                return Err(MvApplicationError::from_connector(kind, error).into());
            }
        }
        let observed = documents
            .observe_aggregate_state(
                crate::mv::domain::staged_create::keyed_request(
                    documents,
                    table,
                    target.object_id().clone(),
                    input.context.clone(),
                ),
                input.result_object,
                None,
            )
            .await
            .map_err(|error| {
                MvApplicationError::new(
                    Kind::KnownCommittedFinalizeFailed,
                    format!("Observe the newly published aggregate state table: {error}"),
                )
            })?;
        if observed.current.object_id != *target.object_id()
            || observed.head != ConnectorAggregateStateHead::Empty
        {
            return Err(MvApplicationError::new(
                Kind::KnownCommittedFinalizeFailed,
                "Published aggregate state does not match its original empty object",
            )
            .into());
        }
        Ok(CreatedAggregateState {
            binding,
            layout: version,
        })
    }

    fn can_abort(&self, receiving: &PrivateAggregateCreateReceiving) -> bool {
        match self.result.as_ref() {
            Some(Ok(
                ConnectorStagedCreatePublishOutcome::Conflict { .. }
                | ConnectorStagedCreatePublishOutcome::KnownUncommitted { .. },
            )) => true,
            Some(Err(_)) => receiving.publication.observation().confirmed_not_sent(),
            None => self.publication.is_none() && self.empty.allows_staged_abort(),
            _ => false,
        }
    }

    pub(crate) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.empty.local_health_failure()
    }

    pub(crate) fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.empty.poll_closed(cx).is_pending()
            || self
                .publication
                .as_mut()
                .is_some_and(|op| op.poll_closed(cx).is_pending())
        {
            return Poll::Pending;
        }
        Poll::Ready(())
    }

    pub(crate) fn cleanup_retained(
        &self,
        staged: &ConnectorStagedCreateSession,
    ) -> Result<bool, ConnectorError> {
        if let Some(handle) = &self.handle {
            return staged
                .cleanup_responsibility(handle)
                .map(|state| state == ConnectorMetadataCleanupResponsibility::Retained);
        }
        Ok(matches!(
            self.stage,
            Some(Err(_))
                | Some(Ok(
                    ConnectorStagedCreatePrepareOutcome::CommitUnknown { .. }
                        | ConnectorStagedCreatePrepareOutcome::AppliedButUnusable { .. }
                ))
        ))
    }
}

fn state_table_properties(
    layout: &SqlMvAggregateStateTableLayout,
) -> Vec<(std::sync::Arc<str>, DdlPropertyValue)> {
    // A new table has no data distribution to size against. Iceberg can evolve
    // this initial physical spec without changing the persistent hash.
    const INITIAL_BUCKETS: u32 = 16;
    let relation = &layout.state_columns[layout.relation_id_column].ddl.name;
    let hash = &layout.state_columns[layout.group_hash_column].ddl.name;
    let partitions = vec![
        Some(relation.clone()),
        Some(format!("bucket({hash}, {INITIAL_BUCKETS})")),
    ];
    let mut sorted = BTreeSet::new();
    let sort = layout
        .relations
        .iter()
        .flat_map(|relation| &relation.group_keys)
        .filter_map(|key| {
            let column = &layout.state_columns[key.column];
            // Iceberg sort sources must be primitive. The computation still
            // compares the complete grouping value for every state row.
            (!column.value_type.data_type().is_nested() && sorted.insert(key.column))
                .then(|| Some(column.ddl.name.clone()))
        })
        .collect::<Vec<_>>();
    let mut properties = vec![
        ("format".into(), DdlPropertyValue::Varchar("PARQUET".into())),
        ("format_version".into(), DdlPropertyValue::Integer(3)),
        (
            "partitioning".into(),
            DdlPropertyValue::ArrayVarchar(partitions),
        ),
    ];
    if !sort.is_empty() {
        properties.push(("sorted_by".into(), DdlPropertyValue::ArrayVarchar(sort)));
    }
    properties
}

fn bind_layout(
    plan: &SqlMvAggregateStateTableLayout,
    target: &ConnectorPreparedCreateDocumentTarget,
) -> Result<ConnectorDocumentVersion, MvApplicationError> {
    let fields = target.fields().iter().map(|field| AggregateStorageField {
        ordinal: field.request_ordinal(),
        name: field.name(),
        nullable: field.nullable(),
        id: field.connector_field_id().as_ref(),
        source_type: field.source_type(),
    });
    bind_layout_fields(plan, fields)
}

pub(crate) fn bind_observed_state_layout(
    plan: &SqlMvAggregateStateTableLayout,
    schema: &novarocks_mv::persistence::runtime_bindings::MvExactTargetSchemaFacts,
) -> Result<ConnectorDocumentVersion, MvApplicationError> {
    let fields = schema.fields.iter().map(|field| AggregateStorageField {
        ordinal: field.ordinal,
        name: &field.name,
        nullable: field.nullable,
        id: field.field_id.as_bytes(),
        source_type: &field.source_type,
    });
    bind_layout_fields(plan, fields)
}

pub(crate) fn preview_replacement_layout(
    documents: &ConnectorDocumentStorage,
    current: &KeyedDocumentView,
    target: &crate::mv::domain::refresh::target_binding::MvTargetBinding,
    result_object: &ConnectorTableObjectId,
    plan: &SqlMvAggregateStateTableLayout,
    operation_id: ConnectorMutationOperationId,
    context: &ConnectorRequestContext,
) -> Result<
    (
        ConnectorPreparedAggregateStateLayout,
        ConnectorDocumentVersion,
    ),
    MvApplicationError,
> {
    let object = current.object_id.clone();
    let fields = target.write_input_fields().map_err(invalid)?;
    let exact = target
        .planning_pin()
        .derive_write_lease()
        .map_err(connector)?;
    let base = crate::query_execution::mv_assembly::iceberg_activation::publication_write_base(
        &exact,
        target.handle(),
        "main",
        ConnectorWriteIntent::Append,
        ConnectorWriteInputRequest::Data {
            fields: fields.to_vec(),
        },
        context.clone(),
    )
    .map_err(connector)?;
    let admission = ConnectorDocumentManagementAdmissionRequest::try_new(
        documents.owner().clone(),
        documents.catalog_handle().clone(),
        operation_id,
        current.table.clone(),
        Some(object.clone()),
        ConnectorDocumentManagementOperation::Publication,
        context.clone(),
    )
    .map_err(connector)?;
    let admission = documents.admit_management(admission).map_err(connector)?;
    let publication =
        LakePublicationId::try_from_bytes(operation_id.to_bytes()).map_err(connector)?;
    let mut declaration = ConnectorDocumentPublicationDeclaration::try_new(
        publication,
        admission,
        object,
        base,
        ConnectorManagedPublicationTechnique::Full,
        ConnectorManagedPublicationEmptyInputDisposition::CommitEmptyWrite,
        None,
        None,
    )
    .map_err(connector)?
    .for_aggregate_state(result_object.clone(), current.current_snapshot)
    .map_err(connector)?;
    if let Some(root) = current.roots.get(AGGREGATE_STATE_DOCUMENT_OWNER) {
        if root.dangling {
            return Err(invalid("Aggregate state layout root is dangling"));
        }
        declaration = declaration
            .with_expected_root(AGGREGATE_STATE_DOCUMENT_OWNER.into(), root.identity)
            .map_err(connector)?;
    }
    prepare_replacement_layout_for_publication(documents, &declaration, target, plan, context)
}

pub(crate) fn prepare_replacement_layout_for_publication(
    documents: &ConnectorDocumentStorage,
    declaration: &ConnectorDocumentPublicationDeclaration,
    target: &crate::mv::domain::refresh::target_binding::MvTargetBinding,
    plan: &SqlMvAggregateStateTableLayout,
    context: &ConnectorRequestContext,
) -> Result<
    (
        ConnectorPreparedAggregateStateLayout,
        ConnectorDocumentVersion,
    ),
    MvApplicationError,
> {
    let properties = state_table_properties(plan);
    let array = |name| {
        properties
            .iter()
            .find_map(|(key, value)| match value {
                DdlPropertyValue::ArrayVarchar(value) if key.as_ref() == name => {
                    Some(value.clone())
                }
                _ => None,
            })
            .unwrap_or_default()
    };
    let definition = ConnectorAggregateStateLayoutDefinition {
        columns: plan
            .state_columns
            .iter()
            .map(|column| crate::catalog_application::statement::connector_column(&column.ddl))
            .collect::<Result<_, _>>()
            .map_err(invalid)?,
        declarations: plan
            .state_columns
            .iter()
            .map(|column| column.value_type.value_type().clone())
            .collect(),
        partitioning: array("partitioning"),
        sort_columns: array("sorted_by"),
    };
    let preview = documents
        .prepare_aggregate_state_replacement_layout(
            declaration,
            target.metadata(),
            &definition,
            context,
        )
        .map_err(connector)?;
    let fields = preview.fields().iter().map(|field| AggregateStorageField {
        ordinal: field.request_ordinal(),
        name: field.name(),
        nullable: field.nullable(),
        id: field.connector_field_id().as_ref(),
        source_type: field.source_type(),
    });
    let version = bind_layout_fields(plan, fields)?;
    Ok((preview, version))
}

struct AggregateStorageField<'a> {
    ordinal: u32,
    name: &'a str,
    nullable: bool,
    id: &'a [u8],
    source_type: &'a ConnectorSourceType,
}

fn bind_layout_fields<'a>(
    plan: &SqlMvAggregateStateTableLayout,
    storage: impl ExactSizeIterator<Item = AggregateStorageField<'a>>,
) -> Result<ConnectorDocumentVersion, MvApplicationError> {
    if plan.state_columns.len() != storage.len() {
        return Err(invalid(
            "aggregate state storage changed its declared field count",
        ));
    }
    let fields =
        plan.state_columns
            .iter()
            .zip(storage)
            .enumerate()
            .map(|(ordinal, (column, field))| {
                if field.ordinal as usize != ordinal
                    || field.name != column.ddl.name
                    || field.nullable != column.ddl.nullable
                {
                    return Err(invalid("aggregate state storage changed a declared field"));
                }
                let field_id = i32::from_be_bytes(field.id.try_into().map_err(|_| {
                    invalid("Iceberg aggregate state field ID has the wrong width")
                })?);
                let mut logical_type = Vec::new();
                novarocks_scalar_types::write_value_type_identity_observed(
                    column.value_type.value_type(),
                    |chunk| {
                        logical_type.extend_from_slice(chunk);
                        Ok::<(), std::convert::Infallible>(())
                    },
                )
                .unwrap();
                Ok(AggregateStateField {
                    field_id,
                    logical_type_identity: logical_type.into(),
                    storage_type: field.source_type.clone(),
                    nullable: field.nullable,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
    let relations = plan
        .relations
        .iter()
        .map(|relation| {
            let group_keys = relation
                .group_keys
                .iter()
                .map(|key| AggregateStateGroupKey {
                    expression_identity: Bytes::copy_from_slice(&key.expression_identity),
                    field: fields[key.column].clone(),
                })
                .collect();
            let calls = relation
                .calls
                .iter()
                .map(|call| {
                    let components = call.contract.components();
                    if components.len() != call.columns.len() {
                        return Err(invalid(
                            "aggregate state fields differ from the bound function contract",
                        ));
                    }
                    Ok(AggregateStateCall {
                        binding_signature: Bytes::copy_from_slice(&call.binding_signature),
                        contract: call.ordinary.clone(),
                        maintenance_format: call.contract.format().clone(),
                        components: components
                            .iter()
                            .zip(&call.columns)
                            .map(|(component, ordinal)| AggregateStateComponent {
                                field: fields[*ordinal].clone(),
                                encoding: component.encoding,
                            })
                            .collect(),
                    })
                })
                .collect::<Result<Vec<_>, MvApplicationError>>()?;
            Ok(AggregateStateRelation {
                relation_id: relation.relation_id,
                group_keys,
                calls,
                row_count_field: fields[relation.row_count_column].field_id,
            })
        })
        .collect::<Result<Vec<_>, MvApplicationError>>()?;
    build_aggregate_state_layout_version(&AggregateStateLayout {
        hash: AggregateStateHash::from_algorithm(plan.hash)
            .map_err(|error| invalid(error.to_string()))?,
        relation_id_field: fields[plan.relation_id_column].field_id,
        group_hash_field: fields[plan.group_hash_column].field_id,
        relations,
    })
    .map_err(|error| invalid(error.to_string()))
}

fn iceberg_uuid(object: &ConnectorTableObjectId) -> Result<uuid::Uuid, MvApplicationError> {
    let bytes =
        std::str::from_utf8(object.as_bytes()).map_err(|error| invalid(error.to_string()))?;
    uuid::Uuid::parse_str(bytes).map_err(|error| invalid(error.to_string()))
}

fn check_finalization(
    finalization: ExternalMutationFinalization,
) -> Result<(), CreatePhaseFailure> {
    match finalization {
        ExternalMutationFinalization::Complete => Ok(()),
        ExternalMutationFinalization::Failed(failure) => Err(mutation(
            MvApplicationErrorKind::KnownCommittedFinalizeFailed,
            &failure,
        )
        .into()),
    }
}

fn register_staged_state(
    activity: &novarocks_mv::activity::MvActivityRegistration,
    result: &novarocks_connector_types::ConnectorTableIdentity,
    result_id: &ConnectorTableObjectId,
    state: &novarocks_connector_types::ConnectorTableIdentity,
    state_id: &ConnectorTableObjectId,
) {
    activity.protect(result, result_id);
    activity.protect(state, state_id);
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn staged_state_is_protected_before_send_even_without_a_visible_result() {
        use novarocks_connector_types::{CatalogName, ConnectorTableIdentity};
        let table = |name: &'static str| ConnectorTableIdentity {
            catalog_name: CatalogName::parse("ice").unwrap(),
            namespace: "db".into(),
            table: name.into(),
        };
        let id = |value: &'static [u8]| {
            ConnectorTableObjectId::try_new(bytes::Bytes::from_static(value)).unwrap()
        };
        let gate = novarocks_mv::activity::MvActivityGate::default();
        let original = gate.begin().unwrap();
        let registration = original.registration();
        register_staged_state(
            &registration,
            &table("s"),
            &id(b"s"),
            &table("t"),
            &id(b"t"),
        );
        assert!(gate.protects(&table("t"), &id(b"t")));
        assert!(gate.protects(&table("s"), &id(b"s")));
        assert!(!gate.protects(&table("t"), &id(b"other")));
        drop(original);
        assert!(!gate.protects(&table("t"), &id(b"t")));
    }
}
