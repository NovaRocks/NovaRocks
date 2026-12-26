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
use novarocks_connector_api::connector::{
    DocumentIdentity, KeyedDocumentView, KeyedMutation, KeyedMutationIntent,
};
use novarocks_mv::persistence::keyed_documents::bind_created_view;

fn unpublished_at(view: &KeyedDocumentView, root: DocumentIdentity) -> bool {
    view.current_snapshot.is_none()
        && view.before_first_data_publication
        && view
            .roots
            .get(MV_RESULT_DOCUMENT_OWNER)
            .is_some_and(|entry| !entry.dangling && entry.identity == root)
}

impl Body {
    async fn creation_storage(
        &mut self,
        object: &ConnectorTableObjectId,
    ) -> Result<KeyedDocumentView, MvApplicationError> {
        self.document_storage
            .observe_keyed_documents_async(super::super::keyed_request(
                &self.document_storage,
                self.table.clone(),
                object.clone(),
                self.input.context.clone(),
            ))
            .await
            .map_err(|error| match error {
                novarocks_connector_api::connector::KeyedDocumentReadError::Invalid(error) => {
                    MvApplicationError::from_connector(
                        MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                        error,
                    )
                }
                other => MvApplicationError::new(
                    MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                    other.to_string(),
                ),
            })
    }

    /// V and S are already published. Failure here may not compensate either
    /// object or authorize another CREATE to take over this table.
    pub(super) async fn finish_creation_binding(
        &mut self,
        state: &State,
        uuid: [u8; 16],
    ) -> Result<(), CreatePhaseFailure> {
        let staged = self
            .keyed
            .as_ref()
            .ok_or_else(|| invalid("CREATE lost its staged documents"))?;
        let binding =
            bind_created_view(staged, uuid).map_err(|error| invalid(error.to_string()))?;
        let object = staged.target.object_id().clone();
        let current = self.creation_storage(&object).await?;
        if !unpublished_at(&current, binding.initial.identity()) {
            return Err(MvApplicationError::new(
                MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                "CREATE result storage changed before public UUID binding",
            )
            .into());
        }
        let root = binding.bound.identity();
        let operation = ConnectorMutationOperationId::from_bytes(uuid::Uuid::now_v7().into_bytes());
        let context = self.input.context.clone();
        context.check_active().map_err(connector)?;
        let admission = self
            .document_storage
            .admit_management(
                ConnectorDocumentManagementAdmissionRequest::try_new(
                    self.document_storage.owner().clone(),
                    self.catalog.clone(),
                    operation,
                    self.table.clone(),
                    Some(object.clone()),
                    ConnectorDocumentManagementOperation::SingleTargetUpdate,
                    context.clone(),
                )
                .map_err(connector)?,
            )
            .map_err(connector)?;
        let mutation_request = ConnectorCatalogMutationOperation::KeyedDocuments {
            intent: KeyedMutationIntent {
                admission,
                expected_metadata: current.metadata_version,
                expected_snapshot: None,
                mutation: KeyedMutation::BindMvCreate(Box::new(binding)),
            },
        };
        let lease = self
            .input
            .planning
            .derive_mutation_lease()
            .map_err(connector)?;
        let submitted = lease
            .execute_operation_async_in(
                operation,
                mutation_request,
                context.clone(),
                &state.create_binding,
            )
            .await;
        let (outcome, started) = {
            let observed = state.create_binding.observation();
            let outcome = observed
                .validated_outcome()
                .map(|result| result.cloned().map_err(Clone::clone));
            (outcome, observed.connector_call_started())
        };
        match outcome {
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                finalization: ExternalMutationFinalization::Complete,
                cleanup: ExternalMutationFinalization::Complete,
                ..
            })) => Ok(()),
            Some(Ok(ExternalMutationOutcome::CommitUnknown { failure, .. })) => {
                if context.check_active().is_ok()
                    && let Ok(view) = self.creation_storage(&object).await
                    && unpublished_at(&view, root)
                {
                    return Ok(());
                }
                Err(mutation(MvApplicationErrorKind::CommitUnknown, &failure).into())
            }
            Some(Ok(
                ExternalMutationOutcome::KnownUncommitted { failure, .. }
                | ExternalMutationOutcome::KnownCommitted {
                    finalization: ExternalMutationFinalization::Failed(failure),
                    ..
                }
                | ExternalMutationOutcome::KnownCommitted {
                    cleanup: ExternalMutationFinalization::Failed(failure),
                    ..
                },
            )) => Err(mutation(
                MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                &failure,
            )
            .into()),
            _ => {
                let kind = if started {
                    MvApplicationErrorKind::CommitUnknown
                } else {
                    MvApplicationErrorKind::KnownCommittedFinalizeFailed
                };
                Err(MvApplicationError::from_connector(
                    kind,
                    submitted.err().unwrap_or_else(|| {
                        ConnectorError::new(
                            novarocks_connector_types::ConnectorErrorKind::Internal,
                            "CREATE binding returned no exact receipt",
                        )
                    }),
                )
                .into())
            }
        }
    }
}
