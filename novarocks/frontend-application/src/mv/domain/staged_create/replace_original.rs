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
use crate::mv::domain::{
    iceberg_refresh::create_configuration_document,
    staged_create::reset_storage::{ResultStorageResetInput, prepare_result_storage_reset},
};
use crate::query_execution::mv_assembly::create_preparation::ObservedMvReplacement;
use novarocks_mv_application::management::EffectResponsibility;
use novarocks_spi::connector::{CommitConclusion, ConnectorDocumentVersion, ConnectorTableRequest};

impl CreateOriginal {
    pub(super) fn reset_committed(&self) -> bool {
        self.state.reset_committed.load(Ordering::Acquire)
            || self.state.reset.observation().applied_receipt().is_some()
    }
}

impl Body {
    pub(super) async fn prepare_replacement(
        &mut self,
        replacement: &ObservedMvReplacement,
    ) -> Result<(), CreatePhaseFailure> {
        let current = &replacement.current;
        let original = ConnectorDocumentManagementOperation::Publication;
        let runtime = self.input.planning.control_runtime_id();
        self.entrance.bind_named_current(current, runtime);
        let request = ManagementRequest::try_new(
            self.catalog.clone(),
            current.view.table.clone(),
            Some(current.view.object_id.clone()),
            original,
            Some(current.management_dependencies(runtime)),
            EffectScope::CATALOG_COMMIT,
        )
        .map_err(|error| invalid(format!("Prepare MV replacement admission: {error}")))?;
        let cancellation = self.input.cancellation.clone();
        let management = self
            .entrance
            .acquire_async(request, async move {
                let _ = cancellation.cancelled().await;
            })
            .await
            .map_err(CreatePhaseFailure::name_admission)?;
        self.management = Some(Ok(management));
        let admission = ConnectorDocumentManagementAdmissionRequest::try_new(
            self.document_storage.owner().clone(),
            self.catalog.clone(),
            self.operation,
            current.view.table.clone(),
            Some(current.view.object_id.clone()),
            original,
            self.input.context.clone(),
        )
        .map_err(provider)?;
        self.admission = Some(
            self.document_storage
                .admit_management(admission)
                .map_err(provider)?,
        );
        Ok(())
    }

    pub(super) async fn prepare_replacement_storage(
        &mut self,
        state: &State,
        replacement: &ObservedMvReplacement,
    ) -> Result<(), CreatePhaseFailure> {
        if self.reset.is_some() {
            return Err(invalid("MV storage replacement has already been prepared").into());
        }
        let definition = novarocks_mv_application::persistence::codec::build_definition(
            u64::try_from(self.input.plan.created_at_ms)
                .map_err(|_| invalid("Invalid MV replacement timestamp"))?,
            novarocks_mv_application::persistence::codec::QuerySource::try_from(
                self.input.seed.definition.query_definition.clone(),
            )
            .map_err(invalid)?,
        )
        .map_err(|error| invalid(error.to_string()))?;
        let configuration =
            create_configuration_document(&self.input.seed.refresh).map_err(invalid)?;
        let admission = self
            .admission
            .as_ref()
            .ok_or_else(|| invalid("MV storage replacement lacks its admission"))?
            .clone();
        let current = &replacement.current;
        let layout =
            crate::mv::domain::staged_create::reset_storage::preflight_result_storage_layout(
                &self.input.plan,
                current,
                &replacement.storage,
                &self.document_storage,
                admission,
                true,
                &self.input.context,
            )?;
        let prior_state = current
            .root_aggregate_state_binding()
            .map_err(|error| invalid(error.to_string()))?;
        let plan = self.input.plan.clone();
        let aggregate = if let Some(sql_layout) = plan.aggregate_state_layout.as_ref() {
            if let Some(binding) = prior_state {
                Some(
                    self.prepare_reused_state(replacement, binding, sql_layout)
                        .await?,
                )
            } else {
                let child = self.private_state.as_mut().ok_or_else(|| {
                    invalid("MV replacement has no original aggregate create source")
                })?;
                let prepared = child
                    .create(
                        &private_aggregate_create::PrivateAggregateCreateInput {
                            host: self.input.ports.typed_connector_control(),
                            planning: &self.input.planning,
                            origin: LakePublicationId::try_from_uuid(self.input.operation_id)
                                .map_err(|error| invalid(error.to_string()))?,
                            context: &self.input.context,
                            result_table: &current.view.table,
                            result_object: &current.view.object_id,
                        },
                        &self.staged_session,
                        &self.document_storage,
                        sql_layout,
                        &state.aggregate_create,
                    )
                    .await?;
                self.created_aggregate_state = Some(prepared.binding.clone());
                Some((prepared.binding, prepared.layout))
            }
        } else {
            None
        };
        self.reset = Some(prepare_result_storage_reset(ResultStorageResetInput {
            plan: &self.input.plan,
            definition: &definition,
            observed: current,
            layout,
            storage_observation: self.input.ports.storage_observation(),
            configuration: Some(&configuration),
            aggregate,
            context: &self.input.context,
        })?);
        Ok(())
    }

    async fn prepare_reused_state(
        &mut self,
        replacement: &ObservedMvReplacement,
        mut state: AggregateStateBinding,
        layout: &novarocks_sql::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout,
    ) -> Result<(AggregateStateBinding, ConnectorDocumentVersion), CreatePhaseFailure> {
        let planning = &self.input.planning;
        let table = state.state_table(&replacement.current.view.table);
        let original = crate::connector::schema_creation::load_frontend_table_async(
            planning.binding().metadata().as_ref(),
            ConnectorTableRequest {
                table,
                context: self.input.context.clone(),
                resolution: ConnectorTableResolution::StrictBaseTable,
            },
        )
        .await
        .map_err(provider)?;
        let view = self
            .document_storage
            .project_keyed_documents_from_observed(&original, self.input.context.clone())
            .map_err(|error| invalid(error.to_string()))?;
        let owner = novarocks_spi::connector::aggregate_state_storage_owner(&view.slots)
            .map_err(provider)?;
        if !owner.as_ref().is_some_and(|owner| {
            owner == &replacement.current.view.object_id
                && state.matches_state_table(
                    &replacement.current.view.table,
                    &view.table,
                    &view.object_id,
                    owner,
                )
        }) {
            return Err(invalid("Original aggregate storage is missing or replaced; explicitly rebuild the materialized view").into());
        }
        let target = crate::mv::domain::refresh::target_binding::complete_target_binding(
            self.input.ports.storage_observation(),
            planning.clone(),
            original,
            &self.input.context,
        )
        .map_err(provider)?;
        let (_, version) = private_aggregate_create::preview_replacement_layout(
            &self.document_storage,
            &view,
            &target,
            &replacement.current.view.object_id,
            layout,
            self.operation,
            &self.input.context,
        )?;
        state.layout = novarocks_mv_application::persistence::aggregate_state::AggregateStateLayoutReference::from_version(&version)
            .map_err(|error| invalid(error.to_string()))?;
        Ok((state, version))
    }

    pub(super) async fn publish_replacement_storage(
        &mut self,
        state: &State,
        replacement: &ObservedMvReplacement,
    ) -> Result<(), CreatePhaseFailure> {
        let operation = self
            .reset
            .take()
            .ok_or_else(|| invalid("MV replacement has no prepared reset"))?;
        let lease = self
            .input
            .planning
            .derive_mutation_lease()
            .map_err(provider)?;
        let responsibility = EffectResponsibility::new(
            EffectIdentity::from_bytes(self.operation.to_bytes()),
            replacement.current.management_target.clone(),
            self.entrance.incarnation().clone(),
            EffectScope::CATALOG_COMMIT,
            super::super::now_management_timestamp().map_err(invalid)?,
        );
        self.management_mut()?
            .mark_dispatched(responsibility)
            .map_err(|error| invalid(error.to_string()))?;
        let call = lease
            .execute_operation_async_in(
                self.operation,
                operation,
                self.input.context.clone(),
                &state.reset,
            )
            .await;
        let (outcome, dispatched) = {
            let observation = state.reset.observation();
            (
                observation
                    .validated_outcome()
                    .map(|result| result.cloned().map_err(Clone::clone)),
                observation.dispatched(),
            )
        };
        match outcome {
            Some(Ok(ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                finalization,
                ..
            })) => {
                state.reset_committed.store(true, Ordering::Release);
                self.record_terminal(EffectDisposition::KnownCommitted)?;
                self.cleanup_replacement_state(state, replacement, true)
                    .await;
                if let ExternalMutationFinalization::Failed(failure) = finalization {
                    return Err(mutation(
                        MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                        &failure,
                    )
                    .into());
                }
                Ok(())
            }
            Some(Ok(ExternalMutationOutcome::KnownUncommitted { failure, .. })) => {
                self.record_terminal(EffectDisposition::KnownUncommitted)?;
                self.cleanup_replacement_state(state, replacement, false)
                    .await;
                Err(mutation(MvApplicationErrorKind::Engine, &failure).into())
            }
            Some(Ok(ExternalMutationOutcome::CommitUnknown { failure, evidence })) => {
                let view = &replacement.current.view;
                let request = super::super::keyed_request(
                    &self.document_storage,
                    view.table.clone(),
                    view.object_id.clone(),
                    self.input.context.clone().after_external_effect(),
                );
                let verdict = match self
                    .document_storage
                    .decode_mv_storage_reset_evidence(request.clone(), evidence)
                {
                    Ok(evidence) => {
                        self.document_storage
                            .resolve_keyed_commit_async(request, evidence)
                            .await
                    }
                    Err(error) => Err(error),
                };
                match verdict {
                    Ok(CommitConclusion::Committed(_)) => {
                        state.reset_committed.store(true, Ordering::Release);
                        self.record_terminal(EffectDisposition::KnownCommitted)?;
                        self.cleanup_replacement_state(state, replacement, true)
                            .await;
                        Ok(())
                    }
                    Ok(CommitConclusion::NotCommitted(_)) => {
                        self.record_terminal(EffectDisposition::KnownUncommitted)?;
                        self.cleanup_replacement_state(state, replacement, false)
                            .await;
                        Err(mutation(MvApplicationErrorKind::Engine, &failure).into())
                    }
                    Ok(
                        CommitConclusion::InvalidatedUndetermined | CommitConclusion::StillUnknown,
                    )
                    | Err(_) => {
                        self.record_terminal(EffectDisposition::CommitUnknown)?;
                        Err(mutation(MvApplicationErrorKind::CommitUnknown, &failure).into())
                    }
                }
            }
            _ => {
                let (disposition, kind) = if dispatched {
                    (
                        EffectDisposition::CommitUnknown,
                        MvApplicationErrorKind::CommitUnknown,
                    )
                } else {
                    (
                        EffectDisposition::KnownUncommitted,
                        MvApplicationErrorKind::Engine,
                    )
                };
                self.record_terminal(disposition)?;
                if !dispatched {
                    self.cleanup_replacement_state(state, replacement, false)
                        .await;
                }
                let error = call.err().unwrap_or_else(|| {
                    ConnectorError::new(
                        novarocks_spi::connector::ConnectorErrorKind::Internal,
                        "MV storage reset returned no terminal receipt",
                    )
                });
                Err(MvApplicationError::from_connector(kind, error).into())
            }
        }
    }

    async fn cleanup_replacement_state(
        &mut self,
        state: &State,
        replacement: &ObservedMvReplacement,
        committed: bool,
    ) {
        let current = &replacement.current;
        let retired = if committed {
            if self.input.plan.aggregate_state_layout.is_some() {
                return;
            }
            match current.root_aggregate_state_binding() {
                Ok(retired) => retired,
                Err(error) => {
                    tracing::warn!(table = ?current.view.table, %error, "MV replacement cannot identify the retired aggregate state table");
                    return;
                }
            }
        } else {
            self.created_aggregate_state.clone()
        };
        let Some(retired) = retired else { return };
        let context = state
            .reset
            .observation()
            .finalization_context()
            .and_then(|context| context.as_ref().ok().cloned())
            .unwrap_or_else(|| self.input.context.clone().after_external_effect());
        if let Err(error) = super::super::reset_storage::purge_exact_aggregate_storage(
            &self.input.planning,
            &self.document_storage,
            &current.view.table,
            &current.view.object_id,
            &retired,
            context,
            &state.aggregate_compensation,
        )
        .await
        {
            tracing::warn!(table = ?retired.state_table(&current.view.table), uuid = %retired.table_uuid, %error,
                "MV replacement could not purge its retired or unused aggregate state table");
        }
    }
}
