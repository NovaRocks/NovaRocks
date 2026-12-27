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

//! Frozen protocol facts and original payload ownership from one bound manifest.

use crate::query_execution::artifact::TaskManifestBinding;
use novarocks_attempt::start::{AttemptStart, PayloadRef};
use novarocks_coordination::activation::{
    ActivationManifest, AttemptActivationInputs, AttemptPlanPolicy, BoundAttempt,
};
use novarocks_coordination::send::FrozenSendRequests;
use novarocks_coordination::{
    PlanSeal,
    creation::PricedTaskCreation,
    graph::{TaskGraph, TaskPlanSource, build_task_graph_from_manifest},
};
use novarocks_coordination::{header::CreationHeaderMaterialPreparation, members::FrozenMember};
use novarocks_execution_types::TaskIdentity;
use novarocks_execution_types::WorkerProcessDescriptor;
use novarocks_result_types::PerKind;
use novarocks_rpc_codec::TransportBudget;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::Arc,
};

/// Facts owned by the projected attempt across the handoff to the original QA drive.
pub(crate) struct ManifestAttemptInputs {
    pub(crate) plan: PlanSeal,
    pub(crate) graph: TaskGraph,
    pub(crate) transport: TransportBudget,
    pub(crate) writers: BTreeSet<TaskIdentity>,
    pub(crate) summary_sources: PerKind<BTreeSet<TaskIdentity>>,
    pub(crate) members: Arc<[FrozenMember]>,
    pub(crate) backends: Arc<[WorkerProcessDescriptor]>,
    pub(crate) statement_detail: Option<novarocks_query::query_control::StatementDetailPlan>,
    pub(crate) statement_analyzed: bool,
    pub(crate) require_all_task_terminals: bool,
}

impl ManifestAttemptInputs {
    pub(crate) fn freeze(
        manifest: &TaskManifestBinding,
        plans: &mut dyn TaskPlanSource,
        transport: TransportBudget,
    ) -> Result<Self, TaskExecutionError> {
        let graph = build_task_graph_from_manifest(
            manifest.graph_inputs(),
            plans,
            &super::creation::CREATION,
        )?;
        let writers = manifest
            .writer_cohorts()
            .map(|cohort| cohort.task())
            .collect();
        let mut summary_sources = PerKind::empty();
        for (kind, task, _) in manifest.summary_sources() {
            if summary_sources.get(kind).is_none() {
                summary_sources.insert(kind, BTreeSet::new());
            }
            summary_sources
                .get_mut(kind)
                .expect("declared kind")
                .insert(task);
        }
        let mut processes = BTreeSet::new();
        let mut members = Vec::with_capacity(manifest.node_executions().len());
        let mut backends = Vec::with_capacity(manifest.node_executions().len());
        for node_execution in manifest.node_executions() {
            let backend = node_execution.backend();
            let descriptor = backend.target().descriptor();
            if !processes.insert(backend.process_id()) {
                return Err(TaskExecutionError::Schedule(format!(
                    "manifest repeats exact backend {}",
                    backend.process_id()
                )));
            }
            members.push(FrozenMember::from_placement(node_execution));
            backends.push(descriptor.clone());
        }
        members.sort_unstable_by_key(|member| member.node_execution);
        Ok(Self {
            plan: manifest.plan(),
            graph,
            transport,
            writers,
            summary_sources,
            members: members.into(),
            backends: backends.into(),
            statement_detail: None,
            statement_analyzed: false,
            require_all_task_terminals: false,
        })
    }

    /// Reserve the one public status and protocol-fact projections while the
    /// dormant owner still holds the same frozen Backend manifest. The active
    /// owner will bind their publishers to the original QA drive.
    pub(crate) fn prepare_publications(
        self,
        prices: novarocks_coordination::graph::CreationPrices,
    ) -> Result<PreparedManifestAttempt, TaskExecutionError> {
        let (protocol, protocol_facts) = AttemptProtocolFactsPublisher::for_graph(
            self.plan,
            &self.graph,
            &self.writers,
            &self.summary_sources,
        )?;
        Ok(PreparedManifestAttempt {
            inputs: self,
            prices,
            publications: ManifestPublications {
                #[cfg(novarocks_dev_controls)]
                usage_observation: None,
                protocol,
                protocol_facts: Some(protocol_facts),
                unobserved_statement: None,
            },
        })
    }
}

pub(crate) struct ManifestPublications {
    #[cfg(novarocks_dev_controls)]
    pub(super) usage_observation: Option<crate::preparation_diagnostics::UsageObservation>,
    pub(in crate::task_execution) protocol: AttemptProtocolFactsPublisher,
    pub(crate) protocol_facts: Option<AttemptProtocolFactsReceiver>,
    pub(in crate::task_execution) unobserved_statement: Option<(
        novarocks_query::query_control::StatementExecutionWriter,
        bool,
    )>,
}

pub(crate) struct PreparedManifestAttempt {
    inputs: ManifestAttemptInputs,
    prices: novarocks_coordination::graph::CreationPrices,
    pub(crate) publications: ManifestPublications,
}

impl PreparedManifestAttempt {
    pub(crate) fn graph(&self) -> &TaskGraph {
        &self.inputs.graph
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn bind_usage_observation(
        &mut self,
        observer: Option<crate::preparation_diagnostics::UsageObservation>,
    ) {
        self.publications.usage_observation = observer;
    }

    /// The attempt owns the per-Task baselines. They leave with its publisher
    /// and do not consume result-window retention for optional details.
    pub(crate) fn bind_statement_usage(
        &mut self,
        writer: novarocks_query::statement_usage::StatementUsageWriter,
    ) {
        self.publications.protocol.bind_statement_usage(writer);
    }

    /// Try to retain optional statistics backing before the host issues work.
    /// On ordinary capacity refusal the host commits a compact unavailable
    /// observation at the original startup gate, without refusing the graph.
    pub(crate) fn bind_statement_execution(
        &mut self,
        observation: &crate::query_execution::logical_execution::StatementExecutionProjection,
        deadline: Option<std::time::Instant>,
    ) -> Result<bool, novarocks_query::query_control::StatementExecutionError> {
        use novarocks_query::query_control::{StatementExecutionError, StatementExecutionWriter};

        let graph = self.graph();
        let root = graph.root_identity();
        let result = (|| {
            let retention = observation
                .retention
                .as_ref()
                .ok_or(StatementExecutionError::RetentionCapacity)?;
            let stages = super::statement_plan::statement_stages(graph);
            let bytes = StatementExecutionWriter::attempt_retention_bytes(
                stages.len(),
                stages
                    .iter()
                    .map(|stage| (stage.tasks.len(), stage.upstream.len())),
            )?;
            let retention = retention
                .track_payload_bytes(bytes)
                .map_err(|_| StatementExecutionError::RetentionCapacity)?;
            observation.writer.register_retained_attempt(
                root,
                stages,
                observation.output,
                deadline,
                retention,
            )
        })();
        match result {
            Ok(()) => {
                observation.writer.register_detail_plan(
                    root.query_execution_id(),
                    self.inputs.statement_analyzed,
                    self.inputs.statement_detail.take(),
                )?;
                self.publications
                    .protocol
                    .bind_statement_execution(observation.writer.clone());
                Ok(true)
            }
            Err(StatementExecutionError::RetentionCapacity) => {
                self.publications.unobserved_statement =
                    Some((observation.writer.clone(), observation.output));
                tracing::debug!(
                    ?root,
                    "Original statement execution statistics could not retain graph backing"
                );
                Ok(false)
            }
            Err(StatementExecutionError::RegistrationClosed) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

pub(crate) struct AttemptManifestProjection {
    pub(crate) start: AttemptStart,
    pub(crate) members: Arc<[FrozenMember]>,
    pub(crate) backends: Arc<[WorkerProcessDescriptor]>,
    pub(crate) publications: ManifestPublications,
    pub(crate) creations: BTreeMap<PayloadRef, PricedTaskCreation>,
    pub(crate) requests: FrozenSendRequests,
}

impl AttemptManifestProjection {
    /// Move the already bound graph's creation seeds and retain the creation header
    /// backing with one payload identity sequence. Core receives only the
    /// frozen protocol projection.
    pub(crate) fn from_prepared_manifest(
        prepared: PreparedManifestAttempt,
        creation_header: &mut CreationHeaderMaterialPreparation,
        activation: AttemptActivationInputs,
        policy: AttemptPlanPolicy,
        dynamic_filters: Option<PayloadRef>,
        next_payload: &mut NonZeroU64,
    ) -> Result<Self, TaskExecutionError> {
        let ManifestAttemptInputs {
            graph,
            transport,
            writers,
            summary_sources,
            require_all_task_terminals,
            members,
            backends,
            ..
        } = prepared.inputs;
        let BoundAttempt {
            start,
            creations,
            creation_header,
        } = ActivationManifest {
            graph,
            prices: prepared.prices,
            transport: novarocks_coordinator_rpc::pricing::transport_limits(transport),
            writers,
            summary_sources,
            require_all_task_terminals,
        }
        .bind(
            creation_header,
            activation,
            policy,
            dynamic_filters,
            next_payload,
        )?;
        Ok(Self {
            start,
            members,
            backends,
            publications: prepared.publications,
            creations,
            requests: FrozenSendRequests::with_creation_header(creation_header),
        })
    }
}

use novarocks_coordination::error::TaskExecutionError;
type AttemptProtocolFactsPublisher =
    novarocks_coordination::protocol_facts::AttemptProtocolFactsPublisher<
        novarocks_query::query_control::StatementExecutionWriter,
    >;
use novarocks_coordination::protocol_facts::AttemptProtocolFactsReceiver;
