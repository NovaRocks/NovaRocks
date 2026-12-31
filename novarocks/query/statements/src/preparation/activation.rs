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

use super::manifest_projection::ManifestAttemptInputs;
use crate::{
    api::{AttemptActivationFailure, AttemptPreparationFailure},
    cancellation::deadlines::CancellationView,
    cpu::DispatchExecutor,
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
    filter::feedback::RuntimeFilterFeedbackState,
    preparation::{
        artifact::{TaskExecutionPreparedQuery, TaskManifestBinding},
        contract::{DistributedQueryError, ResolvedQueryOptions},
    },
};
use novarocks_connector_api::connector::CredentialLeaseDescriptor;
use novarocks_connector_types::{CatalogProperties, OperationIdentity};
use novarocks_coordination::header::{
    ActivationEncoding, CreationHeaderMaterialPreparation, HeaderInputs,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use std::{sync::Arc, time::Instant};

use crate::filter::feedback::PreparedFeedback;
use crate::preparation::artifact::ScheduleBoundDistributedQuery;
use crate::preparation::artifact::submission::bind_task_placements;
use crate::preparation::lifecycle_plan::QueryInitOptions;

use crate::cancellation::QueryCancellationView;
use crate::cpu::ExecutorRunError;
use crate::preparation::attempt_plan_facts::StatementDetailNodes;
use novarocks_execution_types::{OperationKind, OperationWaitCaps};

#[cfg(novarocks_dev_controls)]
pub trait ActivationProbe: Send + Sync {
    fn published(&self);
    fn mapping(&self);
    fn graph(&self);
    fn before_install(&self) -> futures::future::BoxFuture<'_, ()>;
}

pub struct ActivationWork<E: ActivationEncoding> {
    pub encoding: E,
    pub scheduled: ScheduleBoundDistributedQuery,
    pub catalog_mode: novarocks_execution_types::CatalogManagementMode,
    pub manifest: Arc<TaskManifestBinding>,
    pub options: Arc<ResolvedQueryOptions>,
    pub query_credentials: novarocks_connector_types::QueryCredentials,
    pub identity: OperationIdentity,
    pub descriptors: Vec<CredentialLeaseDescriptor>,
    pub writer: Option<CatalogProperties>,
    pub limits: novarocks_attempt::config::FrozenTransportLimits,
    pub creation: &'static novarocks_coordination::creation::CreationServices,
    pub price_header: novarocks_coordination::header::HeaderPricing,
    pub wait_caps: OperationWaitCaps,
    pub query_deadline: Option<Instant>,
    pub timing: novarocks_execution_types::NodeExecutionTiming,
    pub statement_detail_nodes: Option<Arc<StatementDetailNodes>>,
    #[cfg(novarocks_dev_controls)]
    pub probe: Option<Arc<dyn ActivationProbe>>,
}

pub struct ComputedActivation<C> {
    pub task_prepared: TaskExecutionPreparedQuery<C>,
    pub inputs: ManifestAttemptInputs,
    pub prices: novarocks_coordination::graph::CreationPrices,
    pub creation_header_preparation: CreationHeaderMaterialPreparation,
}

pub fn check_stop(cancellation: &CancellationView) -> Result<(), AttemptActivationFailure> {
    if let Some(reason) = cancellation.reason() {
        return Err(AttemptActivationFailure::new(
            AttemptPreparationFailure::from_input(
                crate::session_outcome::governed_cancellation_failure_input(reason),
            ),
        ));
    }
    Ok(())
}

impl<E: ActivationEncoding> ActivationWork<E> {
    pub async fn dispatch(
        self,
        dispatcher: &DispatchExecutor,
        cancellation: &CancellationView,
        feedback: &RuntimeFilterFeedbackState,
    ) -> Result<(ComputedActivation<E::Contribution>, bool), AttemptActivationFailure> {
        #[cfg(novarocks_dev_controls)]
        let install = self.probe.clone();
        let worker = cancellation.clone();
        let result = novarocks_coordination::dispatch::run_dispatch_job(
            &dispatcher.governed(QueryCancellationView::governed(cancellation.clone(), None)),
            move || {
                #[cfg(novarocks_dev_controls)]
                if let Some(probe) = &self.probe {
                    probe.published();
                }
                check_stop(&worker)?;
                self.compute()
            },
        )
        .await;
        #[cfg(novarocks_dev_controls)]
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
                    crate::session_outcome::governed_cancellation_failure_input(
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

    fn compute(
        self,
    ) -> Result<(ComputedActivation<E::Contribution>, PreparedFeedback), AttemptActivationFailure>
    {
        let manifest = self.manifest.as_ref();
        let execution = manifest.execution();
        let scheduled = self.scheduled;
        let deployment = E::filters(
            scheduled
                .runtime_filter_scheduled_view()
                .map_err(projection_failure)?,
        )
        .map_err(|error| {
            projection_failure(DistributedQueryError::new(
                crate::preparation::contract::DistributedQueryErrorKind::ContractViolation,
                error.0,
            ))
        })?;
        #[cfg(novarocks_dev_controls)]
        if let Some(probe) = &self.probe {
            probe.mapping();
        }
        let tasks_by_key = manifest
            .tasks()
            .iter()
            .map(|task| (task.task_key(), task.identity()))
            .collect::<std::collections::BTreeMap<_, _>>();
        let mapping = PreparedFeedback::new(&deployment.declaration, |key| {
            tasks_by_key.get(&key).copied()
        })
        .map_err(projection_message)?;
        let deployment = scheduled
            .seal_runtime_filter_deployment(deployment.contributions)
            .map_err(projection_failure)?;
        let ready = scheduled
            .attach_runtime_filter_deployment(deployment)
            .map_err(projection_failure)?;

        let live_backends = manifest
            .node_executions()
            .iter()
            .map(|node_execution| node_execution.backend().target().clone())
            .collect::<Vec<_>>();
        let options = QueryInitOptions::new(execution, live_backends, &self.options)
            .map_err(projection_failure)?;
        // The frozen writer handle must resolve against the same generation
        // as its original session, including writes with no connector reads.
        let catalog_mode = self.catalog_mode;
        let options = match (catalog_mode, self.writer.as_ref()) {
            (novarocks_execution_types::CatalogManagementMode::Static, _) => options,
            (_, Some(writer)) => {
                let catalogs = crate::preparation::artifact::merge_write_session_catalog(
                    options.catalog_set(),
                    E::project_catalogs,
                    writer,
                )
                .map_err(projection_failure)?;
                options.with_catalog_set(catalogs)
            }
            (_, None) => options,
        };
        let task_prepared = ready
            .prepare_task_execution(options, Some(catalog_mode), E::project_catalogs)
            .map_err(projection_failure)?;
        let submission = bind_task_placements(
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
        let query_options = task_prepared.init_options().submission_options();
        let creation_header = E::header(HeaderInputs {
            mode: catalog_mode,
            required: manifest.node_execution_catalogs(),
            catalogs: task_prepared.catalog_set(),
            filters: runtime_filters,
            options: query_options,
            query_credentials: &self.query_credentials,
            descriptors: &self.descriptors,
            identity: self.identity,
            deadline: self.query_deadline,
            timing: self.timing,
        })
        .map_err(|error| projection_message(error.to_string()))?;
        let mut plans = manifest
            .index_submissions(submissions)
            .map_err(|error| projection_message(error.to_string()))?;
        #[cfg(novarocks_dev_controls)]
        if let Some(probe) = &self.probe {
            probe.graph();
        }
        let mut inputs =
            ManifestAttemptInputs::freeze(manifest, &mut plans, self.limits, self.creation)
                .map_err(|error| projection_message(error.to_string()))?;
        if let Some(nodes) = self.statement_detail_nodes {
            inputs.statement_detail =
                crate::preparation::statement_plan::statement_detail_plan(&inputs.graph, &nodes);
            inputs.statement_display = nodes.display.as_ref().map(|display| display.publish());
        }
        let mut creation_header_preparation =
            CreationHeaderMaterialPreparation::new(self.price_header);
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

pub fn projection_failure(error: DistributedQueryError) -> AttemptActivationFailure {
    AttemptActivationFailure::new(AttemptPreparationFailure::from_input(
        error.into_execution_failure_input(),
    ))
}

pub fn projection_message(message: impl Into<String>) -> AttemptActivationFailure {
    AttemptActivationFailure::new(attempt_runtime_failure(
        QueryFailureReason::PreparationProtocol,
        message.into(),
    ))
}

pub fn attempt_runtime_failure(
    reason: QueryFailureReason,
    diagnostic: impl std::fmt::Display,
) -> AttemptPreparationFailure {
    tracing::debug!(reason = ?reason, error = %diagnostic, "Attempt preparation failed");
    // These are this owner's reasons. Foreign display strings remain private
    // diagnostics and never supply machine facts or a client-safe promise.
    let safe = match reason {
        QueryFailureReason::Cancelled => "logical execution was cancelled during preparation",
        QueryFailureReason::DeadlineExceeded => {
            "logical execution deadline expired during preparation"
        }
        QueryFailureReason::PreparationProtocol => "attempt preparation contract failed",
        QueryFailureReason::ObservationLost => "attempt topology observation became unavailable",
        QueryFailureReason::NoNodesAvailable => "No nodes available to run query",
        _ => "attempt preparation failed",
    };
    AttemptPreparationFailure::from_input(ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating(safe),
        ExecutionFailureSite::Coordinator,
    ))
}
