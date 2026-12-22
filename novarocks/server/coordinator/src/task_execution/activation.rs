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

pub(crate) mod release;

use super::{
    closing::ClosingRoster,
    diagnostics::DiagnosticReads,
    filters::DynamicFilters,
    manifest_projection::{
        AttemptActivationInputs, AttemptManifestProjection, AttemptPlanPolicy,
        PreparedManifestAttempt, price_task,
    },
    members::Members,
    profile_diagnostics::TaskFinalInfoCollector,
    publish::Publications,
    send::{CreationHeaderMaterialPreparation, FrozenSendRequests, SendPayloads, job::SendEnv},
    split::pump::SplitPump,
};
use crate::{
    query_execution::{
        logical_binding::OriginalAttemptObservation,
        split_assignment_round::RoundSplitAssignmentPlan,
    },
    rpc::{
        data_runtime::CoordinatorDataRuntime, task_result_transport::RpcTaskResultTransport,
        transport::Client,
    },
    runtime_filter::feedback::RuntimeFilterFeedbackState,
};
use novarocks_attempt::{
    AttemptCore, Core,
    effect::PumpKind,
    input::{AttemptSourceId, MembershipView},
    start::{AttemptSources, PayloadRef},
};
use novarocks_coordination_types::{MonotonicClock, MonotonicInstant};
use novarocks_execution_types::{NodeExecutionRef, OperationWaitCaps};
use novarocks_logical_execution::input::BackendFact;
use novarocks_query::{
    api::{AttemptActivationFailure, WorkerProcessObservationService},
    query_control::StatementExecutionWriter,
};
use release::{ReleaseInputs, ResourceExit};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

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
    pub(crate) header: OnceLock<Arc<super::send::job::HeaderPause>>,
    #[cfg(test)]
    pub(crate) probe: crate::coordination::supervision::probe::Probe,
    pub(crate) request: ActivationRequest,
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
    pub(crate) split: Option<Arc<SplitPump>>,
    pub(crate) filters: Option<Arc<DynamicFilters>>,
    pub(crate) diagnostics: Arc<DiagnosticReads>,
    pub(crate) publications: Publications,
    pub(crate) statement: Option<StatementExecutionWriter>,
    pub(crate) next_payload: NonZeroU64,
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
    pub(crate) profile: Option<TaskFinalInfoCollector>,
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
        let split = self
            .split_plan
            .as_ref()
            .filter(|plan| plan.has_sources())
            .map(|_| (issue(), Arc::new(OnceLock::new())));
        let dynamic = self.feedback.as_ref().map(|_| issue());
        let pumps = [
            split
                .as_ref()
                .map(|(id, _)| (*id, PumpKind::SplitAssignment)),
            dynamic.map(|id| (id, PumpKind::DynamicFilters)),
        ]
        .into_iter()
        .flatten()
        .collect();
        let tasks = split.as_ref().map(|_| {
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
            pumps,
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
        let diagnostics = DiagnosticReads::new(
            &start,
            split.clone(),
            self.transport.clone(),
            self.clock,
            &mut next_payload,
        );
        let core = Core::new(start, price_task).map_err(|error| {
            projection_message(format!("attempt initialization failed: {error:?}"))
        })?;
        let filters = self.feedback.zip(dynamic).map(|(feedback, reference)| {
            DynamicFilters::new(
                reference,
                self.rpc,
                feedback,
                #[cfg(novarocks_dev_controls)]
                self.filter_observer,
            )
        });
        let statement = publications.protocol.statement_execution().cloned();
        let publications = Publications::new(
            self.observation,
            publications,
            self.profile,
            diagnostics.clone(),
            #[cfg(novarocks_dev_controls)]
            self.root_observer,
            #[cfg(novarocks_dev_controls)]
            self.data.control_rpc.clone(),
        );
        // Keep opened sources on the dormant owner until all fallible
        // preparation has completed. The release slot owns them from here.
        let split = split.zip(tasks).map(|((reference, profile), tasks)| {
            let plan = self.split_plan.take().expect("nonempty assignment plan");
            let pump = SplitPump::prepare(
                reference,
                activation.execution(),
                plan,
                tasks,
                self.data.clone(),
                profile,
            )
            .expect("nonempty assignment has a pump");
            slot.release
                .try_lock()
                .expect("activation owns release inputs")
                .split = Some(pump.clone());
            pump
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
            diagnostics,
            publications,
            statement,
            next_payload,
        });
        Ok(())
    }
}

// The old core constructor still requires distinct role identifiers until
// the host is retired. Ordered apply/drive never route by these values.
pub(super) fn input_roles() -> AttemptSources {
    let role = |n| AttemptSourceId(NonZeroU64::new(n).unwrap());
    AttemptSources {
        actor: role(1),
        owner: role(2),
        publication: role(3),
        process: role(4),
        backend_source: role(5),
        transport: role(6),
        subscription: role(7),
        observation: role(8),
        membership: role(9),
        mailbox: [0; 4],
    }
}

#[cfg(test)]
mod tests;
