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
    host::transport::{AttemptEstablishMaterial, EstablishMaterialPreparation, FrozenSendRequests},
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
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::{
    AttemptActivation, AttemptActivationIdentity, AttemptAuthorizationLimits,
    AttemptInheritedAdmission, AttemptLifecyclePolicy, MonotonicInstant,
};
use novarocks_execution_types::WorkerProcessDescriptor;
use novarocks_execution_types::{AdmissionEpochCapability, ParticipationRef, TaskIdentity};
use novarocks_query::api::{PlanSeal, WorkerProcessObservationPort};
use novarocks_query::coordination::ReplacementWorkerAdmissionEvidence;
use novarocks_result_types::PerKind;
use novarocks_task_codec::TransportBudget;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU64, NonZeroUsize},
    sync::Arc,
    time::Duration,
};

/// Facts owned by the projected attempt across the handoff to the original QA drive.
pub(crate) struct ManifestAttemptInputs {
    pub(crate) plan: PlanSeal,
    pub(crate) graph: TaskGraph,
    pub(crate) transport: TransportBudget,
    pub(crate) writers: BTreeSet<TaskIdentity>,
    pub(crate) summary_sources: PerKind<BTreeSet<TaskIdentity>>,
    pub(crate) admission_epochs: BTreeMap<WorkerProcessId, AdmissionEpochCapability>,
    pub(crate) preparing_positions: BTreeMap<WorkerProcessId, usize>,
    pub(crate) members: Arc<[FrozenMember]>,
    pub(crate) backends: Arc<[WorkerProcessDescriptor]>,
    pub(crate) statement_detail: Option<novarocks_query::query_control::StatementDetailPlan>,
    pub(crate) statement_analyzed: bool,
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
        let mut admission_epochs = BTreeMap::new();
        let mut preparing_positions = BTreeMap::new();
        let mut members = Vec::with_capacity(manifest.participations().len());
        let mut backends = Vec::with_capacity(manifest.participations().len());
        for participation in manifest.participations() {
            let backend = participation.backend();
            let descriptor = backend.target().descriptor();
            preparing_positions.insert(backend.process_id(), descriptor.preparing_positions());
            if admission_epochs
                .insert(backend.process_id(), backend.admission_epoch_capability())
                .is_some()
            {
                return Err(TaskExecutionError::Schedule(format!(
                    "manifest repeats admission authority for backend {}",
                    backend.process_id()
                )));
            }
            members.push(FrozenMember {
                participation: participation.participation(),
                endpoint: descriptor.endpoint().clone(),
                observation: None,
            });
            backends.push(descriptor.clone());
        }
        members.sort_unstable_by_key(|member| member.participation);
        Ok(Self {
            plan: manifest.plan(),
            graph,
            transport,
            writers,
            summary_sources,
            admission_epochs,
            preparing_positions,
            members: members.into(),
            backends: backends.into(),
            statement_detail: None,
            statement_analyzed: false,
        })
    }

    pub(crate) fn bind_process_observations(
        mut self,
        port: &dyn WorkerProcessObservationPort,
    ) -> Self {
        for member in Arc::get_mut(&mut self.members).expect("unshared projected membership") {
            member.observation = port.bind_process_at_endpoint(
                member.participation.worker_process_id(),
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
    pub(crate) fn participants(&self) -> usize {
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
                .reserve_payload_bytes(bytes)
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
    pub(crate) initial_lease: Duration,
    pub(crate) steady_lease: Duration,
}

pub(crate) struct AttemptActivationInputs<'a> {
    pub(crate) identity: AttemptActivationIdentity,
    pub(crate) authorization_limits: AttemptAuthorizationLimits,
    pub(crate) replacement_admissions: Option<&'a [ReplacementWorkerAdmissionEvidence]>,
    pub(crate) ids: IdSeed,
    pub(crate) initial_now: MonotonicInstant,
    pub(crate) lifecycle: AttemptLifecyclePolicy,
    pub(crate) require_split_completion: bool,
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
    establish: Arc<AttemptEstablishMaterial>,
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
    pub(crate) establish: Arc<AttemptEstablishMaterial>,
}

impl AttemptManifestProjection {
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
            establish,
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
            establish,
        }
    }

    /// Move the already bound graph's creation seeds and retain the Establish
    /// backing with one payload identity sequence. Core receives only the
    /// frozen protocol projection.
    pub(crate) fn from_prepared_manifest(
        prepared: PreparedManifestAttempt,
        establish: &mut EstablishMaterialPreparation,
        activation: AttemptActivationInputs<'_>,
        policy: AttemptPlanPolicy,
        pumps: Box<[(PayloadRef, PumpKind)]>,
        next_payload: &mut NonZeroU64,
    ) -> Result<Self, TaskExecutionError> {
        let ManifestAttemptInputs {
            graph,
            transport,
            writers,
            summary_sources,
            admission_epochs,
            preparing_positions,
            members,
            #[cfg(test)]
            backends,
            ..
        } = prepared.inputs;
        let identity = activation.identity;
        if activation.authorization_limits.activation != identity {
            return Err(TaskExecutionError::Schedule(
                "attempt authorization limits differ from the exact activation".into(),
            ));
        }
        if identity.execution() != graph.execution_id() {
            return Err(TaskExecutionError::Schedule(
                "attempt projection differs from the original bound manifest".into(),
            ));
        }
        let inherited_admissions: Box<[_]> = match activation.replacement_admissions {
            None => Box::new([]),
            Some(admissions) => {
                validate_replacement_admissions(graph.participations().copied(), admissions)?;
                admissions
                    .iter()
                    .map(|admission| AttemptInheritedAdmission {
                        participation: admission.participation(),
                        receipt: admission.receipt(),
                    })
                    .collect()
            }
        };
        let window = policy.coordination.dispatch.create_permits();
        let deployment_window = NonZeroUsize::new(window).ok_or_else(|| {
            TaskExecutionError::Schedule("the attempt deployment window is empty".into())
        })?;
        let preparation_positions = preparing_positions
            .into_iter()
            .map(|(backend, positions)| {
                NonZeroUsize::new(positions)
                    .filter(|positions| *positions >= deployment_window)
                    .map(|positions| (backend, positions))
                    .ok_or_else(|| {
                        TaskExecutionError::Schedule(format!(
                            "backend {backend} cannot cover the configured deployment window"
                        ))
                    })
            })
            .collect::<Result<_, _>>()?;
        let mut next = *next_payload;
        let (graph, creations) = graph.into_attempt_graph(&mut next)?;
        let (establish_material, establish) = establish.take_material(&mut next)?;
        let establish = Arc::new(establish);
        let windows = super::intent::RequestWindows::for_transport(transport)
            .map_err(TaskExecutionError::Schedule)?;
        let message_limits = transport.message_limits();
        let operation_bytes = |control| {
            let method = crate::rpc::task_transport::wire::apply_method(control);
            crate::rpc::transport::apply_operations_max_bytes(message_limits, method).ok_or_else(
                || {
                    TaskExecutionError::Schedule(
                        "Apply request limit cannot hold its response limit field".into(),
                    )
                },
            )
        };
        let start = FrozenManifestStart {
            activation: AttemptActivation {
                identity,
                policy: activation.lifecycle,
                inherited_admissions,
            },
            plan: FrozenAttemptPlan {
                graph,
                authorization_limits: activation.authorization_limits,
                writers,
                summary_sources,
                admission_epochs,
                preparation_positions,
                deployment_window,
                establish_material,
                coordination: policy.coordination,
                transport: FrozenTransportLimits {
                    max_batch_items: transport.max_batch_items(),
                    batch_target_encoded_bytes: transport.batch_target_encoded_bytes(),
                    ordinary_request_max_bytes: operation_bytes(false)?,
                    control_request_max_bytes: operation_bytes(true)?,
                    ordinary_queued_max_bytes: windows.empty_queue_capacity(false),
                    control_queued_max_bytes: windows.empty_queue_capacity(true),
                    max_query_backend_queued_operations: transport
                        .max_query_backend_queued_operations(),
                    max_query_backend_queued_bytes: transport.max_query_backend_queued_bytes(),
                    max_backend_queued_operations: transport.max_backend_queued_operations(),
                    max_backend_queued_bytes: transport.max_backend_queued_bytes(),
                    coordinator_queue_residence: transport.coordinator_queue_residence(),
                },
                retry: policy.retry,
                pumps,
                require_split_completion: activation.require_split_completion,
                initial_lease: policy.initial_lease,
                steady_lease: policy.steady_lease,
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
            requests: FrozenSendRequests::with_establish(establish.clone()),
            establish,
        })
    }
}

/// Project only the qualified receipts already retained by the logical owner.
pub(crate) fn validate_replacement_admissions(
    mut expected: impl ExactSizeIterator<Item = ParticipationRef>,
    admissions: &[ReplacementWorkerAdmissionEvidence],
) -> Result<(), TaskExecutionError> {
    let actual = admissions
        .iter()
        .map(ReplacementWorkerAdmissionEvidence::participation)
        .collect::<BTreeSet<_>>();
    if admissions.len() != actual.len()
        || expected.len() != actual.len()
        || expected.any(|participant| !actual.contains(&participant))
    {
        return Err(TaskExecutionError::Schedule(
            "qualified replacement admission set differs from the Task manifest participations"
                .into(),
        ));
    }
    Ok(())
}
