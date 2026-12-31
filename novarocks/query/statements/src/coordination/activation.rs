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

//! Bind a prepared attempt to local readers, publications and the original split sources.
use crate::coordination::{binding::OriginalAttemptObservation, publish::Publications};
use crate::filter::feedback::RuntimeFilterFeedbackState;
use crate::preparation::manifest_projection::{AttemptManifestProjection, PreparedManifestAttempt};
use crate::{
    blocking_io::ConnectorBlockingIoSupervisor, filter::reader::Feedback,
    query_control::StatementExecutionWriter, split_assignment_round::RoundSplitAssignmentPlan,
};
use novarocks_attempt::{AttemptCore, Core, start::PayloadRef};
use novarocks_coordination::WorkerProcessObservationService;
use novarocks_coordination::closing::ClosingRoster;
use novarocks_coordination::diagnostics::collector::{Collector, CollectorParts};
pub(crate) use novarocks_coordination::runtime::activation::Collection;
use novarocks_coordination::split::observation::ScanObservation;
use novarocks_coordination::{
    activation::{AttemptActivationInputs, AttemptPlanPolicy},
    header::CreationHeaderMaterialPreparation,
    members::Members,
};
use novarocks_coordination::{
    diagnostics::profile::ProfileDiagnosticSnapshot,
    filters::FilterReadPort,
    runtime::{
        activation::{ActivatedMaterial, ActivationSlot},
        ports::Bindings,
    },
};
use novarocks_execution_types::WorkerProcessDescriptor;

use novarocks_coordination::send::SendPayloads;
use novarocks_coordination_types::MonotonicClock;

use crate::api::AttemptActivationFailure;
use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc};
use tokio::sync::{oneshot, watch};

/// The role installs the same wire implementation for initial planning and later sends.
pub trait AttemptTransport {
    type Backend: novarocks_coordination::send::job::ApplyPort;
    fn backend(
        &self,
        workers: Arc<[WorkerProcessDescriptor]>,
        index: usize,
        clock: Arc<dyn MonotonicClock>,
    ) -> Self::Backend;
    fn pricing(&self) -> novarocks_attempt::dispatch::TaskPricing;
    fn split_codec(&self) -> &'static dyn novarocks_coordination::split::SplitCodec;
    fn source_jobs(&self) -> ConnectorBlockingIoSupervisor;
    #[cfg(novarocks_dev_controls)]
    fn control_observer(
        &self,
    ) -> Option<Arc<dyn novarocks_coordination::runtime::ports::ControlObserver>>;
    #[cfg(novarocks_dev_controls)]
    fn window_observer(&self) -> Option<Box<dyn novarocks_coordination::split::WindowObserver>>;
}
pub struct Activation<'a, D, T> {
    pub inputs: AttemptActivationInputs,
    pub prepared: PreparedManifestAttempt,
    pub split_affinity: novarocks_coordination::split::SplitAffinityPolicy,
    pub split_plan: &'a mut Option<RoundSplitAssignmentPlan>,
    pub header: &'a mut CreationHeaderMaterialPreparation,
    pub policy: AttemptPlanPolicy,
    pub process: WorkerProcessObservationService,
    pub data: &'a D,
    pub clock: Arc<dyn MonotonicClock>,
    pub transport: Arc<dyn novarocks_coordination::diagnostics::TaskResultTransport>,
    pub rpc: Arc<T>,
    pub feedback: Option<Arc<RuntimeFilterFeedbackState>>,
    pub observation: Arc<OriginalAttemptObservation>,
    /// Where an EXPLAIN ANALYZE waits for its snapshot.
    pub profile: Option<watch::Sender<Option<Arc<ProfileDiagnosticSnapshot>>>>,
    #[cfg(novarocks_dev_controls)]
    pub root_observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    pub filter_observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

impl<D: AttemptTransport, T: FilterReadPort> Activation<'_, D, T> {
    pub fn prepare<B>(self, slot: &ActivationSlot<B>) -> Result<(), AttemptActivationFailure>
    where
        B: Bindings<
                Backend = D::Backend,
                Sources = ConnectorBlockingIoSupervisor,
                Feedback = Feedback<T>,
                Statement = StatementExecutionWriter,
                Publication = Publications,
            >,
    {
        use crate::preparation::activation::projection_message;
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
        let origins = self
            .prepared
            .graph()
            .tasks()
            .map(
                |task| novarocks_coordination::diagnostics::profile::TaskOrigin {
                    task: task.identity(),
                    fragment: task.fragment_id(),
                    instance: task.instance_index(),
                },
            )
            .collect();
        let tasks = has_splits.then(|| {
            self.prepared
                .graph()
                .tasks()
                .map(|task| (task.task_key(), task.identity()))
                .collect::<BTreeMap<_, _>>()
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
            AttemptActivationFailure::new(crate::api::AttemptPreparationFailure::from_input(
                error.preparation_input(),
            ))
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
        #[cfg(feature = "test-support")]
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
        // Task placement indexes and the projected backend order need not agree.
        let tasks = tasks
            .map(|tasks| {
                tasks
                    .into_iter()
                    .map(|(key, task)| {
                        let process = task.worker_process_id();
                        let node_id = by_process
                            .get(&process)
                            .and_then(|&index| backends[index].node_id())
                            .ok_or_else(|| {
                                projection_message(format!(
                                    "missing installation identity for split worker {process}"
                                ))
                            })?;
                        Ok((
                            key,
                            novarocks_coordination::split::SplitDestination {
                                task,
                                node_id: node_id.clone(),
                            },
                        ))
                    })
                    .collect::<Result<BTreeMap<_, _>, AttemptActivationFailure>>()
            })
            .transpose()?;
        let mut clients = BTreeMap::new();
        for member in members.iter() {
            let node = member.node_execution;
            let index = by_process[&node.worker_process_id()];
            clients.insert(
                node,
                self.data
                    .backend(backends.clone(), index, self.clock.clone()),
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
        let scans = (has_splits && (statement.is_some() || self.profile.is_some()))
            .then(|| Arc::new(ScanObservation::new(self.clock.clone())));
        if let (Some(scans), Some(feedback)) = (&scans, &self.feedback) {
            feedback.observe(scans);
        }
        let wanted = statement.is_some() || self.profile.is_some() || rollup.is_some();
        let filter_clock = self.clock.clone();
        let collection = wanted.then(|| {
            let (input, collector) = Collector::new(CollectorParts {
                execution: activation.execution(),
                tasks: origins,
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
                scans: scans.clone(),
            });
            Collection {
                input,
                collector,
                rollup: rollup_reader,
            }
        });
        let core = Core::new(start, self.data.pricing()).map_err(|error| {
            projection_message(format!("attempt initialization failed: {error:?}"))
        })?;
        let filters = self.feedback.zip(dynamic).map(|(feedback, reference)| {
            crate::filter::reader::bind(
                reference,
                self.rpc,
                feedback,
                filter_clock,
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
            self.data.control_observer(),
        );
        // Sources leave the plan only after everything that can fail.
        let split = tasks.map(|tasks| {
            let plan = self.split_plan.take().expect("nonempty assignment plan");
            let observed = scans.clone();
            super::split_supply::prepare(
                activation.execution(),
                plan,
                tasks,
                self.split_affinity,
                self.data,
                split_profile,
                observed,
            )
        });
        // The supply filled in the scans, so their size is known now.
        if let (Some(statement), Some(scans)) = (&statement, scans) {
            statement.register_scan_observation(activation.execution(), scans);
        }
        slot.prepare(ActivatedMaterial {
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
