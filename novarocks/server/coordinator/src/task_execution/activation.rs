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

//! Preparation and release of the original attempt materials.

use novarocks_coordination::{
    activation::{AttemptActivationInputs, AttemptPlanPolicy},
    header::CreationHeaderMaterialPreparation,
    members::Members,
};
pub(crate) mod release;

use super::{
    filters::DynamicFilters,
    manifest_projection::{AttemptManifestProjection, PreparedManifestAttempt},
    profile_diagnostics::ProfileDiagnosticSnapshot,
    publish::Publications,
    send::SendEnv,
};
use crate::{
    coordination::writer::splits::SplitSupply,
    query_execution::{
        lifecycle_diagnostics::RuntimeFilterTerminalRollupSnapshot,
        logical_binding::OriginalAttemptObservation,
        split_assignment_round::RoundSplitAssignmentPlan,
    },
    rpc::{
        data_runtime::CoordinatorDataRuntime, task_result_transport::RpcTaskResultTransport,
        transport::Client,
    },
    runtime_filter::feedback::RuntimeFilterFeedbackState,
};
use novarocks_attempt::{AttemptCore, Core, input::MembershipView, start::PayloadRef};
use novarocks_coordination::WorkerProcessObservationService;
use novarocks_coordination::closing::ClosingRoster;
use novarocks_coordination::diagnostics::collector::{Collector, CollectorInput, CollectorParts};
use novarocks_coordination::send::FrozenSendRequests;
use novarocks_coordination::send::SendPayloads;
use novarocks_coordination_types::{MonotonicClock, MonotonicInstant};
use novarocks_execution_types::{NodeExecutionRef, OperationWaitCaps};
use novarocks_logical_execution::input::BackendFact;
use novarocks_query::{api::AttemptActivationFailure, query_control::StatementExecutionWriter};
use release::{ReleaseInputs, ResourceExit};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::sync::{mpsc::UnboundedSender, oneshot, watch};

#[derive(Clone, Copy)]
pub(crate) struct ActivationRequest {
    pub(crate) wait_caps: OperationWaitCaps,
    pub(crate) max_error_duration: Duration,
    pub(crate) statement_deadline: Option<MonotonicInstant>,
}

/// The inbox carries a notification only. A failed writer cannot drop the
/// one copy of a projection that the supervisor needs for release.
pub(crate) struct ActivationSlot {
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) header: OnceLock<Arc<novarocks_coordination::send::job::HeaderPause>>,
    #[cfg(test)]
    pub(crate) probe: crate::coordination::supervision::probe::Probe,
    pub(crate) request: ActivationRequest,
    /// Set once the statement registered this attempt. It outlives a failed
    /// activation and a failed writer, so release can always conclude the rows.
    pub(crate) details: OnceLock<StatementExecutionWriter>,
    material: Mutex<Option<ActivatedMaterial>>,
    result: Mutex<Option<BackendFact>>,
    pub(crate) release: Arc<tokio::sync::Mutex<ReleaseInputs>>,
    pub(crate) exit: ResourceExit,
}

impl ActivationSlot {
    pub(crate) fn new(request: ActivationRequest) -> Arc<Self> {
        Arc::new(Self {
            #[cfg(all(test, novarocks_dev_controls))]
            header: OnceLock::new(),
            #[cfg(test)]
            probe: Default::default(),
            request,
            details: OnceLock::new(),
            material: Mutex::new(None),
            result: Mutex::new(None),
            release: Arc::default(),
            exit: ResourceExit::new(),
        })
    }

    pub(crate) fn complete(&self, result: BackendFact) {
        *self.result.lock().unwrap_or_else(|e| e.into_inner()) = Some(result);
    }

    pub(crate) fn take_result(&self) -> Option<BackendFact> {
        self.result.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    #[cfg(test)]
    pub(crate) fn with_prepared(&self, change: impl FnOnce(&mut ActivatedMaterial)) {
        change(
            self.material
                .lock()
                .unwrap()
                .as_mut()
                .expect("held activation"),
        );
    }

    pub(crate) fn take_material(&self) -> Option<ActivatedMaterial> {
        self.material
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

pub(crate) struct ActivatedMaterial {
    pub(crate) core: Core,
    pub(crate) clients: BTreeMap<NodeExecutionRef, SendEnv>,
    pub(crate) requests: FrozenSendRequests,
    pub(crate) payloads: SendPayloads,
    pub(crate) roster: ClosingRoster,
    pub(crate) members: Members,
    pub(crate) initial_membership: MembershipView,
    pub(crate) split: Option<SplitSupply>,
    pub(crate) filters: Option<Arc<DynamicFilters>>,
    /// Present if someone asked for final statistics.
    pub(crate) collection: Option<Collection>,
    pub(crate) publications: Publications,
    pub(crate) statement: Option<StatementExecutionWriter>,
    pub(crate) next_payload: NonZeroU64,
}

/// The collector and the writer's ends of it.
pub(crate) struct Collection {
    pub(crate) input: UnboundedSender<CollectorInput>,
    pub(crate) collector: Collector,
    pub(crate) rollup: Option<oneshot::Receiver<RuntimeFilterTerminalRollupSnapshot>>,
}

pub(crate) struct Activation<'a> {
    pub(crate) inputs: AttemptActivationInputs,
    pub(crate) prepared: PreparedManifestAttempt,
    pub(crate) split_plan: &'a mut Option<RoundSplitAssignmentPlan>,
    pub(crate) header: &'a mut CreationHeaderMaterialPreparation,
    pub(crate) policy: AttemptPlanPolicy,
    pub(crate) process: WorkerProcessObservationService,
    pub(crate) data: &'a CoordinatorDataRuntime,
    pub(crate) clock: Arc<dyn MonotonicClock>,
    pub(crate) transport: Arc<dyn crate::rpc::task_result_transport::TaskResultTransport>,
    pub(crate) rpc: Arc<RpcTaskResultTransport>,
    pub(crate) feedback: Option<Arc<RuntimeFilterFeedbackState>>,
    pub(crate) observation: Arc<OriginalAttemptObservation>,
    /// Where an EXPLAIN ANALYZE waits for its snapshot.
    pub(crate) profile: Option<watch::Sender<Option<Arc<ProfileDiagnosticSnapshot>>>>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) root_observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) filter_observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

impl Activation<'_> {
    pub(crate) fn prepare(self, slot: &ActivationSlot) -> Result<(), AttemptActivationFailure> {
        use crate::query_execution::backend_execution_adapter::projection_message;
        let activation = self.inputs.identity;
        let mut next_payload = NonZeroU64::MIN;
        let mut issue = || {
            let reference = PayloadRef(next_payload);
            next_payload = next_payload
                .checked_add(1)
                .expect("payload identity exhausted");
            reference
        };
        let has_splits = self
            .split_plan
            .as_ref()
            .is_some_and(RoundSplitAssignmentPlan::has_sources);
        let dynamic = self.feedback.as_ref().map(|_| issue());
        let fragments = self
            .prepared
            .graph()
            .tasks()
            .map(|task| (task.identity(), task.fragment_id()))
            .collect();
        let tasks = has_splits.then(|| {
            self.prepared
                .graph()
                .tasks()
                .map(|task| (task.task_key(), task.identity()))
                .collect()
        });
        let roster = ClosingRoster::freeze(
            self.prepared.graph().node_executions().copied(),
            self.policy.max_error_duration,
            self.policy.retry,
            self.policy.wait_caps,
            self.clock.clone(),
        );
        let projected = AttemptManifestProjection::from_prepared_manifest(
            self.prepared,
            self.header,
            self.inputs,
            self.policy,
            dynamic,
            &mut next_payload,
        )
        .map_err(|error| {
            AttemptActivationFailure::new(
                novarocks_query::api::AttemptPreparationFailure::from_input(
                    error.preparation_input(),
                ),
            )
        })?;
        let AttemptManifestProjection {
            start,
            members,
            backends,
            publications,
            creations,
            requests,
            ..
        } = projected;
        #[cfg(test)]
        let start = if let Some(nodes) = slot.probe.scans.get() {
            let mut start = start;
            start
                .plan
                .graph
                .tasks
                .get_mut(&start.plan.graph.root.task_id())
                .unwrap()
                .split_plan_nodes = nodes.clone();
            start
        } else {
            start
        };
        let by_process = backends
            .iter()
            .enumerate()
            .map(|(index, backend)| (backend.process_id(), index))
            .collect::<BTreeMap<_, _>>();
        let mut clients = BTreeMap::new();
        for member in members.iter() {
            let node = member.node_execution;
            let index = by_process[&node.worker_process_id()];
            clients.insert(
                node,
                SendEnv {
                    client: Client::for_backend_in(backends.clone(), index, self.data.clone()),
                    apply: self.data.apply_send_port().clone(),
                    transport: self.data.transport_budget(),
                    clock: self.clock.clone(),
                },
            );
        }
        let (members, initial_membership) = Members::subscribe(self.process, members);
        let statement = publications.protocol.statement_execution().cloned();
        let (rollup, rollup_reader) = start
            .observe_lifecycle_diagnostics
            .then(oneshot::channel)
            .unzip();
        let (split_profile, split_reader) = (has_splits && self.profile.is_some())
            .then(oneshot::channel)
            .unzip();
        let wanted = statement.is_some() || self.profile.is_some() || rollup.is_some();
        let collection = wanted.then(|| {
            let (input, collector) = Collector::new(CollectorParts {
                execution: activation.execution(),
                tasks: fragments,
                nodes: start
                    .plan
                    .headers
                    .iter()
                    .filter(|(_, header)| {
                        header.has_runtime_filter && (self.profile.is_some() || rollup.is_some())
                    })
                    .map(|(&node, _)| node)
                    .collect(),
                transport: self.transport,
                clock: self.clock,
                details: statement.clone().map(|s| {
                    Arc::new(s) as Arc<dyn novarocks_coordination::diagnostics::TaskDetails>
                }),
                snapshot: self.profile,
                rollup,
                split: split_reader,
            });
            Collection {
                input,
                collector,
                rollup: rollup_reader,
            }
        });
        let core =
            Core::new(start, novarocks_coordinator_rpc::pricing::price_task).map_err(|error| {
                projection_message(format!("attempt initialization failed: {error:?}"))
            })?;
        let filters = self.feedback.zip(dynamic).map(|(feedback, reference)| {
            super::filters::bind(
                reference,
                self.rpc,
                feedback,
                #[cfg(novarocks_dev_controls)]
                self.filter_observer,
            )
        });
        let publications = Publications::new(
            self.observation,
            publications,
            #[cfg(novarocks_dev_controls)]
            self.root_observer,
            #[cfg(novarocks_dev_controls)]
            self.data.control_rpc.clone(),
        );
        // Sources leave the plan only after everything that can fail.
        let split = tasks.map(|tasks| {
            let plan = self.split_plan.take().expect("nonempty assignment plan");
            crate::coordination::writer::splits::prepare(
                activation.execution(),
                plan,
                tasks,
                self.data,
                split_profile,
            )
        });
        *slot.material.lock().unwrap_or_else(|e| e.into_inner()) = Some(ActivatedMaterial {
            core,
            clients,
            requests,
            payloads: SendPayloads::new(creations),
            roster,
            members,
            initial_membership,
            split,
            filters,
            collection,
            publications,
            statement,
            next_payload,
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests;
