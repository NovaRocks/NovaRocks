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

//! Share one frozen graph across the diagnostic and publication assertions.

use super::super::*;
use crate::task_execution::{
    clock::ManualClock,
    manifest_projection::ManifestPublications,
    profile_diagnostics::ProfileDiagnosticObserver,
    protocol_facts::{AttemptProtocolFactsPublisher, AttemptProtocolFactsReceiver},
    publish::Publications,
    tests::{start, unstarted_chain_graph},
};
use novarocks_coordination_types::AttemptComputationCut;
use novarocks_execution_types::{OperationKind, root_result::RootResultEnd};
use novarocks_physical_plan::PlanVersionId;
use novarocks_query::api::PlanSeal;
use std::time::Duration;

pub(in crate::task_execution) fn action(id: u64) -> AttemptActionId {
    AttemptActionId::new(NonZeroU64::new(id).unwrap())
}

pub(in crate::task_execution) fn request(id: u64) -> AttemptRequestToken {
    AttemptRequestToken::new(NonZeroU64::new(id).unwrap())
}

pub(in crate::task_execution) fn info(task: TaskIdentity) -> Arc<FinalTaskInfo> {
    let key = FinalTaskInfoKey::new(task, TaskStopVersion::FIRST);
    Arc::new(FinalTaskInfo::try_new(key, Vec::new(), false).unwrap())
}

pub(in crate::task_execution) struct TaskTransport(
    pub(in crate::task_execution) Option<TaskIdentity>,
);

impl TaskResultTransport for TaskTransport {
    fn final_node_execution_info(
        &self,
        _: NodeExecutionRef,
        _: tokio::time::Instant,
    ) -> futures::future::BoxFuture<'_, Result<FinalNodeExecutionInfoRead, FinalReadError>> {
        panic!("this Task-only fixture has no runtime filter contribution")
    }

    fn final_task_info(
        &self,
        requested: FinalTaskInfoKey,
        _: tokio::time::Instant,
    ) -> futures::future::BoxFuture<'_, Result<FinalTaskInfoRead, FinalReadError>> {
        let returned = self.0.unwrap_or(requested.identity());
        Box::pin(async move { Ok(FinalTaskInfoRead::Available(info(returned))) })
    }
}

pub(in crate::task_execution) struct Graph {
    pub(in crate::task_execution) start: AttemptStart,
    pub(in crate::task_execution) plan: PlanSeal,
    pub(in crate::task_execution) publications: Publications,
    pub(in crate::task_execution) receiver: AttemptProtocolFactsReceiver,
    pub(in crate::task_execution) reads: Arc<DiagnosticReads>,
    pub(in crate::task_execution) observer: Option<ProfileDiagnosticObserver>,
    pub(in crate::task_execution) cut: AttemptComputationCut,
    pub(in crate::task_execution) clock: Arc<ManualClock>,
}

impl Graph {
    pub(in crate::task_execution) fn new(
        transport: Arc<dyn TaskResultTransport>,
        retain: bool,
    ) -> Self {
        let mut start = start();
        start.activation.policy.retain_diagnostics = retain;
        let graph = unstarted_chain_graph();
        let root = graph.root_identity();
        let node = graph.task(root.task_id()).unwrap().node_execution();
        let header = start.plan.headers.pop_first().unwrap().1;
        start.plan.headers.insert(node, header);
        let plan = PlanSeal::Version(PlanVersionId::try_new([192; 16]).unwrap());
        let (protocol, receiver) = AttemptProtocolFactsPublisher::for_graph(
            plan,
            &graph,
            &Default::default(),
            &Default::default(),
        )
        .unwrap();
        let mut profile = retain.then(|| TaskFinalInfoCollector::for_profile(&graph));
        let observer = profile
            .as_mut()
            .map(|collector| collector.enable_profile_observation().unwrap());
        let mut next = NonZeroU64::new(10).unwrap();
        start.plan.graph = graph
            .into_attempt_graph(
                &mut next,
                start.plan.wait_caps.for_kind(OperationKind::CreateTask),
            )
            .unwrap()
            .0;
        let clock = Arc::new(ManualClock::new());
        let reads = DiagnosticReads::new(&start, None, transport, clock.clone(), &mut next);
        let activation = start.activation.identity;
        assert_eq!(activation.execution(), root.query_execution_id());
        let observation = OriginalAttemptObservation::new(activation, retain, false);
        let publications = Publications::new(
            observation,
            ManifestPublications {
                protocol,
                protocol_facts: None,
                unobserved_statement: None,
            },
            profile,
            reads.clone(),
            #[cfg(novarocks_dev_controls)]
            None,
            #[cfg(novarocks_dev_controls)]
            None,
        );
        let cut = AttemptComputationCut {
            activation,
            root,
            cut: clock.now(),
            diagnostic_deadline: clock.now().saturating_add(Duration::from_secs(1)),
            convergence_deadline: clock.now().saturating_add(Duration::from_secs(60)),
            end: RootResultEnd {
                sequence: NonZeroU64::MIN,
                output_rows: 0,
            },
        };
        Self {
            start,
            plan,
            publications,
            receiver,
            reads,
            observer,
            cut,
            clock,
        }
    }
}
