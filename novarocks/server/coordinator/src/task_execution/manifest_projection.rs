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

use super::{
    creation::PricedTaskCreation,
    error::TaskExecutionError,
    graph::{TaskGraph, TaskPlanSource, build_task_graph_from_manifest},
    host::transport::{
        AttemptCreationHeaderMaterial, CreationHeaderMaterialPreparation, FrozenSendRequests,
    },
    protocol_facts::{AttemptProtocolFactsPublisher, AttemptProtocolFactsReceiver},
};
use crate::{
    control_runtime::membership::FrozenMember, query_execution::artifact::TaskManifestBinding,
};
use novarocks_attempt::{
    config::{CoordinationBudgets, FrozenTransportLimits, TaskUpdateRetryPolicy},
    effect::PumpKind,
    ids::IdSeed,
    start::{AttemptSources, AttemptStart, FrozenAttemptPlan, PayloadRef},
};
use novarocks_coordination_types::{
    AttemptActivation, AttemptActivationIdentity, AttemptLifecyclePolicy, MonotonicInstant,
};
use novarocks_execution_types::TaskIdentity;
use novarocks_execution_types::WorkerProcessDescriptor;
use novarocks_query::api::{PlanSeal, WorkerProcessObservationPort};
use novarocks_result_types::PerKind;
use novarocks_rpc_codec::TransportBudget;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::Arc,
    time::Duration,
};

/// Stateless codec arithmetic shared by the real core and protocol fixtures.
pub(crate) fn price_task(
    fields: novarocks_attempt::dispatch::TaskOperationFields<'_>,
) -> Result<novarocks_attempt::start::OperationSize, novarocks_attempt::error::TaskExecutionError> {
    use novarocks_attempt::{
        dispatch::TaskOperationFields, effect::TaskDomainIntent, start::OperationSize,
    };
    use novarocks_rpc_codec::operation::wire_size::{self, UpdateFields};
    let sizes = match fields {
        TaskOperationFields::Update {
            identity,
            wait,
            domain,
        } => {
            let fields = match domain {
                TaskDomainIntent::SplitAssignment { queued_bytes, .. } => {
                    UpdateFields::Split(*queued_bytes)
                }
                TaskDomainIntent::OpenExchangeEdges { edges } => UpdateFields::Open(edges),
                TaskDomainIntent::CloseExchangeDestination { destinations } => {
                    UpdateFields::Withdraw(destinations)
                }
                TaskDomainIntent::TaskDynamicFilter { version, payload } => {
                    UpdateFields::Filter(*version, payload.queued_bytes)
                }
            };
            wire_size::task_update_sizes(wait, identity, fields)
        }
        TaskOperationFields::Cancel(request) => wire_size::cancel(request, true)
            .and_then(wire_size::batch_item)
            .and_then(|item| Ok((item, wire_size::cancel_reply_bound()?))),
    };
    let (request, reply) = sizes.map_err(|_| {
        novarocks_attempt::error::TaskExecutionError::Schedule(
            "Task operation size overflow".into(),
        )
    })?;
    Ok(OperationSize { request, reply })
}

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
        let graph = build_task_graph_from_manifest(manifest, plans, transport)?;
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
            members.push(FrozenMember {
                node_execution: node_execution.node_execution(),
                endpoint: descriptor.endpoint().clone(),
                observation: None,
            });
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

    pub(crate) fn bind_process_observations(
        mut self,
        port: &dyn WorkerProcessObservationPort,
    ) -> Self {
        for member in Arc::get_mut(&mut self.members).expect("unshared projected membership") {
            member.observation = port.bind_process_at_endpoint(
                member.node_execution.worker_process_id(),
                &member.endpoint,
            );
        }
        self
    }

    /// Reserve the one public status and protocol-fact projections while the
    /// dormant owner still holds the same frozen Backend manifest. The active
    /// owner will bind their publishers to the original QA drive.
    pub(crate) fn prepare_publications(
        self,
    ) -> Result<PreparedManifestAttempt, TaskExecutionError> {
        let (protocol, protocol_facts) = AttemptProtocolFactsPublisher::for_graph(
            self.plan,
            &self.graph,
            &self.writers,
            &self.summary_sources,
        )?;
        Ok(PreparedManifestAttempt {
            inputs: self,
            publications: ManifestPublications {
                protocol,
                protocol_facts: Some(protocol_facts),
                unobserved_statement: None,
            },
        })
    }
}

pub(crate) struct ManifestPublications {
    pub(in crate::task_execution) protocol: AttemptProtocolFactsPublisher,
    pub(crate) protocol_facts: Option<AttemptProtocolFactsReceiver>,
    pub(in crate::task_execution) unobserved_statement: Option<(
        novarocks_query::query_control::StatementExecutionWriter,
        bool,
    )>,
}

pub(crate) struct PreparedManifestAttempt {
    inputs: ManifestAttemptInputs,
    pub(crate) publications: ManifestPublications,
}

impl PreparedManifestAttempt {
    pub(crate) fn node_execution_count(&self) -> usize {
        self.inputs.members.len()
    }

    pub(crate) fn graph(&self) -> &TaskGraph {
        &self.inputs.graph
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
            let stages = graph.statement_stages();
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

pub(crate) struct AttemptPlanPolicy {
    pub(crate) coordination: CoordinationBudgets,
    pub(crate) retry: TaskUpdateRetryPolicy,
    pub(crate) wait_caps: novarocks_execution_types::OperationWaitCaps,
    pub(crate) max_error_duration: Duration,
    pub(crate) statement_deadline: Option<MonotonicInstant>,
}

pub(crate) struct AttemptActivationInputs {
    pub(crate) identity: AttemptActivationIdentity,
    pub(crate) ids: IdSeed,
    pub(crate) initial_now: MonotonicInstant,
    pub(crate) lifecycle: AttemptLifecyclePolicy,
    pub(crate) observe_dev_root: bool,
    pub(crate) observe_lifecycle_diagnostics: bool,
}

/// The original values are fully projected before an AP Scope opens.
/// Binding real paid sources below performs only concrete metadata moves.
pub(crate) struct AttemptManifestProjection {
    start: FrozenManifestStart,
    members: Arc<[FrozenMember]>,
    #[cfg(test)]
    backends: Arc<[WorkerProcessDescriptor]>,
    publications: ManifestPublications,
    creations: BTreeMap<PayloadRef, PricedTaskCreation>,
    requests: FrozenSendRequests,
    creation_header: Arc<AttemptCreationHeaderMaterial>,
}

struct FrozenManifestStart {
    activation: AttemptActivation,
    plan: FrozenAttemptPlan,
    ids: IdSeed,
    initial_now: MonotonicInstant,
    observe_dev_root: bool,
    observe_lifecycle_diagnostics: bool,
}

pub(crate) struct BoundAttemptManifestProjection {
    pub(crate) start: AttemptStart,
    pub(crate) members: Arc<[FrozenMember]>,
    #[cfg(test)]
    pub(crate) backends: Arc<[WorkerProcessDescriptor]>,
    pub(crate) publications: ManifestPublications,
    pub(crate) creations: BTreeMap<PayloadRef, PricedTaskCreation>,
    pub(crate) requests: FrozenSendRequests,
    pub(crate) creation_header: Arc<AttemptCreationHeaderMaterial>,
}

impl AttemptManifestProjection {
    pub(crate) fn diagnostic_node_executions(&self) -> usize {
        let lifecycle = self.start.observe_lifecycle_diagnostics;
        let profile = self.start.activation.policy.retain_diagnostics;
        if lifecycle || profile {
            self.start
                .plan
                .headers
                .values()
                .filter(|header| header.has_runtime_filter)
                .count()
        } else {
            0
        }
    }
    pub(crate) fn pumps(&self) -> &[(PayloadRef, PumpKind)] {
        &self.start.plan.pumps
    }

    pub(crate) fn bind_sources(self, sources: AttemptSources) -> BoundAttemptManifestProjection {
        let Self {
            start,
            members,
            #[cfg(test)]
            backends,
            publications,
            creations,
            requests,
            creation_header,
        } = self;
        BoundAttemptManifestProjection {
            start: AttemptStart {
                activation: start.activation,
                plan: start.plan,
                ids: start.ids,
                initial_now: start.initial_now,
                sources,
                observe_dev_root: start.observe_dev_root,
                observe_lifecycle_diagnostics: start.observe_lifecycle_diagnostics,
            },
            members,
            #[cfg(test)]
            backends,
            publications,
            creations,
            requests,
            creation_header,
        }
    }

    /// Move the already bound graph's creation seeds and retain the creation header
    /// backing with one payload identity sequence. Core receives only the
    /// frozen protocol projection.
    pub(crate) fn from_prepared_manifest(
        prepared: PreparedManifestAttempt,
        creation_header: &mut CreationHeaderMaterialPreparation,
        activation: AttemptActivationInputs,
        policy: AttemptPlanPolicy,
        pumps: Box<[(PayloadRef, PumpKind)]>,
        next_payload: &mut NonZeroU64,
    ) -> Result<Self, TaskExecutionError> {
        let ManifestAttemptInputs {
            graph,
            transport,
            writers,
            summary_sources,
            require_all_task_terminals,
            members,
            #[cfg(test)]
            backends,
            ..
        } = prepared.inputs;
        let identity = activation.identity;
        if identity.execution() != graph.execution_id() {
            return Err(TaskExecutionError::Schedule(
                "attempt projection differs from the original bound manifest".into(),
            ));
        }
        let mut next = *next_payload;
        let (graph, creations) = graph.into_attempt_graph(
            &mut next,
            policy
                .wait_caps
                .for_kind(novarocks_execution_types::OperationKind::CreateTask),
        )?;
        let (creation_header_material, creation_header) =
            creation_header.take_material(&mut next)?;
        let creation_header = Arc::new(creation_header);
        let message_limits = transport.message_limits();
        let response_field = |control| {
            let method = crate::rpc::task_transport::wire::apply_method(control);
            novarocks_rpc_codec::operation::wire_size::apply_response_limit_size(
                crate::rpc::transport::apply_response_limit(message_limits, method),
            )
        };
        let start = FrozenManifestStart {
            activation: AttemptActivation {
                identity,
                policy: activation.lifecycle,
            },
            plan: FrozenAttemptPlan {
                graph,
                writers,
                summary_sources,
                headers: creation_header_material,
                coordination: policy.coordination,
                transport: FrozenTransportLimits {
                    ordinary_request_max_bytes: message_limits.request_max_bytes(false),
                    ordinary_response_max_bytes: message_limits.response_max_bytes(false),
                    control_request_max_bytes: message_limits.request_max_bytes(true),
                    control_response_max_bytes: message_limits.response_max_bytes(true),
                    ordinary_response_limit_field_bytes: response_field(false),
                    control_response_limit_field_bytes: response_field(true),
                },
                retry: policy.retry,
                pumps,
                require_all_task_terminals,
                wait_caps: policy.wait_caps,
                statement_deadline: policy.statement_deadline,
                max_error_duration: policy.max_error_duration,
            },
            ids: activation.ids,
            initial_now: activation.initial_now,
            observe_dev_root: activation.observe_dev_root,
            observe_lifecycle_diagnostics: activation.observe_lifecycle_diagnostics,
        };
        *next_payload = next;
        Ok(Self {
            start,
            members,
            #[cfg(test)]
            backends,
            publications: prepared.publications,
            creations,
            requests: FrozenSendRequests::with_creation_header(creation_header.clone()),
            creation_header,
        })
    }
}
