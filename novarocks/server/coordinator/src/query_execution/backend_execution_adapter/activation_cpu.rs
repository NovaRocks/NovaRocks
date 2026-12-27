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

//! Owned, synchronous activation work for one already-placed attempt.
//! The original job keeps its open sources, Connector access and credential
//! table. Dropping a waiter never hands the worker an installation capability.

use super::*;
use crate::query_execution::artifact::ScheduleBoundDistributedQuery;
use crate::query_execution::attempt_plan_facts::StatementDetailNodes;
use crate::query_execution::lifecycle_plan::QueryInitOptions;
use crate::rpc::fragment_encoder::instance::encode_query_options;
use crate::rpc::fragment_encoder::submission::encode_rpc_submission;
use crate::runtime_filter::compiler::compile_scheduled_runtime_filter_deployment;
use crate::runtime_filter::feedback::PreparedFeedback;
use crate::task_execution::manifest_projection::ManifestAttemptInputs;
use crate::task_execution::sources::{AttemptCreationHeaderFacts, SubmissionTaskPlans};
use novarocks_connector_api::connector::CredentialLeaseDescriptor;
use novarocks_connector_types::{CatalogProperties, OperationIdentity};
use novarocks_execution_types::{OperationKind, OperationWaitCaps};
use novarocks_query::cancellation::QueryCancellationView;
use novarocks_query::cpu::ExecutorRunError;
use novarocks_rpc_codec::lifecycle::QueryOptions as ProtocolQueryOptions;

pub(super) struct ActivationWork {
    pub(super) scheduled: ScheduleBoundDistributedQuery,
    pub(super) catalog_mode: novarocks_execution_types::CatalogManagementMode,
    pub(super) manifest: Arc<TaskManifestBinding>,
    pub(super) options: Arc<ResolvedQueryOptions>,
    pub(super) identity: OperationIdentity,
    pub(super) descriptors: Vec<CredentialLeaseDescriptor>,
    pub(super) writer: Option<CatalogProperties>,
    pub(super) transport: TransportBudget,
    pub(super) wait_caps: OperationWaitCaps,
    pub(super) query_deadline: Option<Instant>,
    pub(super) statement_detail_nodes: Option<Arc<StatementDetailNodes>>,
    #[cfg(all(test, novarocks_dev_controls))]
    pub(super) probe: Option<Arc<super::tests::activation::Probe>>,
}

pub(super) struct ComputedActivation {
    pub(super) task_prepared: TaskExecutionPreparedQuery,
    pub(super) inputs: ManifestAttemptInputs,
    pub(super) prices: novarocks_coordination::graph::CreationPrices,
    pub(super) creation_header_preparation: CreationHeaderMaterialPreparation,
}

pub(super) fn check_stop(cancellation: &CancellationView) -> Result<(), AttemptActivationFailure> {
    if let Some(reason) = cancellation.reason() {
        return Err(AttemptActivationFailure::new(
            AttemptPreparationFailure::from_input(
                novarocks_query::session_outcome::governed_cancellation_failure_input(reason),
            ),
        ));
    }
    Ok(())
}

impl ActivationWork {
    pub(super) async fn dispatch(
        self,
        dispatcher: &DispatchExecutor,
        cancellation: &CancellationView,
        feedback: &RuntimeFilterFeedbackState,
    ) -> Result<(ComputedActivation, bool), AttemptActivationFailure> {
        #[cfg(all(test, novarocks_dev_controls))]
        let install = self.probe.clone();
        let worker = cancellation.clone();
        let result = novarocks_coordination::dispatch::run_dispatch_job(
            &dispatcher.governed(QueryCancellationView::governed(cancellation.clone(), None)),
            move || {
                #[cfg(all(test, novarocks_dev_controls))]
                if let Some(probe) = &self.probe {
                    probe.published();
                }
                check_stop(&worker)?;
                self.compute()
            },
        )
        .await;
        #[cfg(all(test, novarocks_dev_controls))]
        if let Some(probe) = install {
            probe.before_install().await;
        }
        // A result arriving before a cancellation wakeup still belongs to the
        // original attempt. Re-read its verdict before any online installation.
        check_stop(cancellation)?;
        match result {
            Ok(original) => {
                let (computed, mapping) = original?;
                let enabled = !mapping.is_empty();
                feedback.install(mapping).map_err(projection_message)?;
                Ok((computed, enabled))
            }
            Err(ExecutorRunError::Cancelled(_)) => Err(AttemptActivationFailure::new(
                AttemptPreparationFailure::from_input(
                    novarocks_query::session_outcome::governed_cancellation_failure_input(
                        cancellation.cancelled().await,
                    ),
                ),
            )),
            Err(ExecutorRunError::Job(error)) => {
                tracing::error!(%error, "Attempt activation job failed");
                Err(AttemptActivationFailure::new(
                    AttemptPreparationFailure::from_input(ExecutionFailureInput::new(
                        error.failure_fact(),
                        SafeDetail::truncating("attempt activation job failed"),
                        ExecutionFailureSite::Coordinator,
                    )),
                ))
            }
            Err(ExecutorRunError::Submission(error)) => {
                tracing::error!(%error, "Attempt activation dispatch refused");
                Err(AttemptActivationFailure::new(
                    AttemptPreparationFailure::from_input(ExecutionFailureInput::new(
                        error.failure_fact(),
                        SafeDetail::truncating("attempt activation dispatch refused"),
                        ExecutionFailureSite::Coordinator,
                    )),
                ))
            }
        }
    }

    fn compute(self) -> Result<(ComputedActivation, PreparedFeedback), AttemptActivationFailure> {
        let manifest = self.manifest.as_ref();
        let execution = manifest.execution();
        let scheduled = self.scheduled;
        let deployment = compile_scheduled_runtime_filter_deployment(
            scheduled
                .runtime_filter_scheduled_view()
                .map_err(projection_failure)?,
        )
        .map_err(projection_failure)?;
        #[cfg(all(test, novarocks_dev_controls))]
        if let Some(probe) = &self.probe {
            probe.mapping();
        }
        let tasks_by_key = manifest
            .tasks()
            .iter()
            .map(|task| (task.task_key(), task.identity()))
            .collect::<std::collections::BTreeMap<_, _>>();
        let mapping = PreparedFeedback::new(deployment.feedback_declaration(), |key| {
            tasks_by_key.get(&key).copied()
        })
        .map_err(projection_message)?;
        let deployment = scheduled
            .seal_runtime_filter_deployment(deployment.contributions())
            .map_err(projection_failure)?;
        let ready = scheduled
            .attach_runtime_filter_deployment(deployment)
            .map_err(projection_failure)?;

        let live_backends = manifest
            .node_executions()
            .iter()
            .map(|node_execution| node_execution.backend().target().clone())
            .collect::<Vec<_>>();
        let options = QueryInitOptions::new(
            execution,
            live_backends,
            &self.options,
            ProtocolQueryOptions::from_proto(encode_query_options(self.options.runtime_options())),
        )
        .map_err(projection_failure)?;
        // The frozen writer handle must resolve against the same generation
        // as its original session, including writes with no connector reads.
        let catalog_mode = self.catalog_mode;
        let options = match (catalog_mode, self.writer.as_ref()) {
            (novarocks_execution_types::CatalogManagementMode::Static, _) => options,
            (_, Some(writer)) => {
                let catalogs = crate::query_execution::artifact::merge_write_session_catalog(
                    options.catalog_set(),
                    writer,
                )
                .map_err(projection_failure)?;
                options.with_catalog_set(catalogs)
            }
            (_, None) => options,
        };
        let task_prepared = ready
            .prepare_task_execution(options, Some(catalog_mode))
            .map_err(projection_failure)?;
        let submission = encode_rpc_submission(
            &task_prepared
                .submission_view()
                .map_err(projection_failure)?,
        )
        .map_err(projection_message)?;
        let (submissions, root_fetch) = task_prepared
            .seal_task_submission(submission)
            .map_err(projection_failure)?
            .into_parts();
        if !root_fetch.uses_result_buffer() {
            return Err(projection_message(
                "logical execution root does not own a Result buffer",
            ));
        }

        let mut runtime_filters = Vec::with_capacity(manifest.node_executions().len());
        let compiled_filters = task_prepared.runtime_filter_contributions();
        for node_execution in manifest.node_executions() {
            let backend = node_execution.backend();
            let contribution = match compiled_filters.get(&backend.worker_index()) {
                Some(contribution) => contribution.clone(),
                None if compiled_filters.is_empty() => Default::default(),
                None => {
                    return Err(projection_message(format!(
                        "runtime filter deployment omits manifest backend {}",
                        backend.process_id()
                    )));
                }
            };
            runtime_filters.push((backend.process_id(), contribution));
        }
        let query_options = *task_prepared.init_options().query_options().as_proto();
        let creation_header = AttemptCreationHeaderFacts::freeze_managed(
            catalog_mode,
            manifest.node_execution_catalogs(),
            task_prepared.catalog_set(),
            runtime_filters,
            query_options,
            &self.descriptors,
            self.identity.clone(),
        )
        .map_err(|error| projection_message(error.to_string()))?
        .with_query_deadline(self.query_deadline);

        let mut plans = SubmissionTaskPlans::index_manifest(submissions, manifest)
            .map_err(|error| projection_message(error.to_string()))?;
        #[cfg(all(test, novarocks_dev_controls))]
        if let Some(probe) = &self.probe {
            probe.graph();
        }
        let mut inputs = ManifestAttemptInputs::freeze(manifest, &mut plans, self.transport)
            .map_err(|error| projection_message(error.to_string()))?;
        inputs.statement_detail = self.statement_detail_nodes.and_then(|plan_nodes| {
            crate::task_execution::statement_plan::statement_detail_plan(&inputs.graph, &plan_nodes)
        });
        let mut creation_header_preparation = CreationHeaderMaterialPreparation::new(
            novarocks_coordinator_rpc::pricing::price_header,
        );
        creation_header_preparation
            .freeze(
                &creation_header,
                inputs.graph.node_executions().copied(),
                self.wait_caps.for_kind(OperationKind::CreationHeader),
            )
            .map_err(|error| {
                AttemptActivationFailure::new(AttemptPreparationFailure::from_input(
                    error.preparation_input(),
                ))
            })?;
        let prices = inputs
            .graph
            .price_creations(self.wait_caps.for_kind(OperationKind::CreateTask))
            .map_err(|error| {
                AttemptActivationFailure::new(AttemptPreparationFailure::from_input(
                    error.preparation_input(),
                ))
            })?;
        Ok((
            ComputedActivation {
                prices,
                task_prepared,
                inputs,
                creation_header_preparation,
            },
            mapping,
        ))
    }
}
