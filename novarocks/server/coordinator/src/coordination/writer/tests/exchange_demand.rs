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
//! What each producer is actually sent once its consumers finish.

use super::fixtures::*;
use super::*;
use crate::{
    rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback},
    task_execution::{
        clock::ManualClock,
        send::tests::{bind, env, roster, shutdown},
        tests::start,
    },
};
use novarocks_attempt::{
    AttemptCore,
    effect::{DispatchBatch, EffectBody},
    start::{FrozenCreation, FrozenExchangeEdge, FrozenTask, OperationSize, PayloadRef},
};
use novarocks_coordination::send::FrozenSendRequests;
use novarocks_coordination::send::PreparedSendBatch;
use novarocks_coordination::send::SendPayloads;
use novarocks_coordination_types::{AttemptActionId, MonotonicInstant};
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeEdgeId, NodeExecutionRef, StageId, TaskDomainUpdate,
    TaskId, TaskIdentity, TaskOperationId, TaskState, descriptor::FragmentNodeId,
};
use novarocks_rpc_codec::{
    FieldPath, TransportBudget,
    operation::{
        DecodedOperation, decode_control_operation_batch, decode_ordinary_operation_batch,
    },
};
use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc};

const SOURCE: usize = 0;
const MIDDLE: usize = 1;
const CONSUMER: usize = 2;
const DIRECT: usize = 3;
const PEER: usize = 4;
const ROOT: usize = 5;

/// Producer and consumer of each edge. SOURCE feeds CONSUMER through MIDDLE,
/// and DIRECT without it. PEER shares a Worker with SOURCE.
const LINKS: [(usize, usize); 6] = [
    (SOURCE, MIDDLE),
    (MIDDLE, CONSUMER),
    (SOURCE, DIRECT),
    (CONSUMER, ROOT),
    (DIRECT, ROOT),
    (PEER, ROOT),
];
const TO_MIDDLE: u32 = 1;
const TO_CONSUMER: u32 = 2;
const TO_DIRECT: u32 = 3;
const PEER_TO_ROOT: u32 = 6;

fn edge(id: u32) -> ExchangeEdgeId {
    ExchangeEdgeId::new(id).unwrap()
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Work {
    Open(Vec<ExchangeEdgeId>),
    Close(Vec<(ExchangeEdgeId, TaskIdentity)>),
    Cancel,
}

/// One operation the Worker received.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Received {
    control: bool,
    id: TaskOperationId,
    task: TaskIdentity,
    work: Work,
}

struct Flow {
    script: Script,
    tasks: Vec<TaskIdentity>,
    versions: Vec<u64>,
    subscribed_at: MonotonicInstant,
    peer: Loopback,
    data: CoordinatorDataRuntime,
    failures: SendFailures,
    seen: usize,
    received: Vec<Received>,
}

impl Flow {
    async fn start() -> Self {
        let mut start = start();
        let old = start.plan.graph.tasks.values().next().unwrap();
        let (execution, coordinator) = (
            old.identity.query_execution_id(),
            old.node_execution.coordinator_process_id(),
        );
        let workers = std::array::from_fn::<_, 5, _>(|_| {
            novarocks_cluster_types::testkit::worker_process_id()
        });
        let tasks: Vec<_> = (1u32..)
            .zip([0, 1, 2, 3, 0, 4])
            .map(|(n, worker)| {
                TaskIdentity::new(
                    execution,
                    StageId::new(n).unwrap(),
                    TaskId::new(n).unwrap(),
                    workers[worker],
                )
            })
            .collect();
        let graph = &mut start.plan.graph;
        graph.root = tasks[ROOT];
        graph.tasks = (1u32..)
            .zip(&tasks)
            .map(|(n, &identity)| {
                let task = FrozenTask {
                    identity,
                    node_execution: NodeExecutionRef::new(
                        execution,
                        coordinator,
                        identity.worker_process_id(),
                    ),
                    fragment_id: n,
                    split_plan_nodes: Box::new([]),
                    creation: FrozenCreation {
                        resource: PayloadRef(NonZeroU64::new(n.into()).unwrap()),
                        size: OperationSize {
                            request: 256,
                            reply: 256,
                        },
                    },
                };
                (identity.task_id(), task)
            })
            .collect();
        graph.stages = tasks
            .iter()
            .map(|&task| (task.stage_id(), Box::<[_]>::from([task])))
            .collect();
        graph.edges = (1u32..)
            .zip(LINKS)
            .map(|(n, (producer, consumer))| {
                let row = FrozenExchangeEdge {
                    edge: edge(n),
                    producer_stage: tasks[producer].stage_id(),
                    consumer_stage: tasks[consumer].stage_id(),
                    destination_node: FragmentNodeId::new(n as i32),
                    delivery: ExchangeDeliveryRequirement::DemandDriven,
                    producers: [tasks[producer]].into(),
                    destinations: [tasks[consumer]].into(),
                };
                (edge(n), row)
            })
            .collect();
        let mut script = Script::with_headers(start, NonZeroU64::new(100).unwrap());
        script.manual_updates = true;
        Self {
            seen: script.effects.len(),
            subscribed_at: script.now,
            script,
            versions: vec![1; tasks.len()],
            tasks,
            peer: Loopback::start().await,
            data: CoordinatorDataRuntime::new(tokio::runtime::Handle::current()),
            failures: SendFailures::default(),
            received: Vec::new(),
        }
    }

    fn see(&mut self, task: usize, state: TaskState) {
        self.versions[task] += 1;
        let mut frame = self
            .script
            .status(self.tasks[task], state, self.versions[task]);
        // Every frame belongs to the subscription opened at the start.
        frame.opening.started_at = self.subscribed_at;
        frame.opening.opened_at = Some(self.subscribed_at);
        self.script.frame(frame);
    }

    /// Finish every send this turn produced, and return what the Worker got.
    /// Replies to operations selected by `lose` never arrive.
    async fn turn(&mut self, lose: impl Fn(&Work) -> bool) -> Vec<Received> {
        let before = self.received.len();
        loop {
            self.script.drive();
            let sends: Vec<_> = self.script.effects[self.seen..]
                .iter()
                .filter_map(|effect| match &effect.body {
                    EffectBody::SendBatch { batch } => Some((effect.id, batch.clone())),
                    _ => None,
                })
                .collect();
            self.seen = self.script.effects.len();
            if sends.is_empty() {
                let failed = self.script.terminal();
                assert!(failed.is_none(), "{failed:?}");
                return self.received[before..].to_vec();
            }
            for (id, batch) in sends {
                self.send(id, batch, &lose).await;
            }
        }
    }

    async fn send(
        &mut self,
        id: AttemptActionId,
        batch: DispatchBatch,
        lose: &impl Fn(&Work) -> bool,
    ) {
        use novarocks_attempt::effect::{OperationIntent, TaskDomainIntent};
        let lost = batch.operations.iter().any(|op| match op {
            OperationIntent::UpdateTask { domain, .. } => match domain.as_ref() {
                TaskDomainIntent::OpenExchangeEdges { edges } => lose(&Work::Open(edges.clone())),
                TaskDomainIntent::CloseExchangeDestination { destinations } => {
                    lose(&Work::Close(destinations.clone()))
                }
                other => panic!("unexpected update {other:?}"),
            },
            OperationIntent::CancelTask(_) => lose(&Work::Cancel),
            other => panic!("unexpected operation {other:?}"),
        });
        if lost {
            self.peer.expect_transport_unknown();
        } else {
            self.peer.expect_matching_receipts();
        }
        let node = self
            .script
            .streams
            .keys()
            .copied()
            .find(|node| node.worker_process_id() == batch.backend)
            .unwrap();
        let prepared = PreparedSendBatch::resolve(
            id,
            &batch,
            &FrozenSendRequests::default(),
            &SendPayloads::new(BTreeMap::new()),
        )
        .unwrap();
        // The core judges each report against the time of the turn it serves.
        let clock = ManualClock::default();
        clock.advance(self.script.now.since_origin());
        let mut env = env(&self.peer, node, &self.data);
        env.clock = Arc::new(clock);
        let mut roster = roster(node, env.clock.clone());
        let counts = (
            self.peer.applied_requests().len(),
            self.peer.applied_controls().len(),
        );
        let (mut state, job, mut reports) = bind(prepared, &mut roster, env);
        job.run().await;
        while let Ok(report) = reports.try_recv() {
            if let Some(fact) = state.settle(report, &mut self.failures) {
                self.script.fact(fact);
            }
        }
        self.record(counts, batch.operations.len());
    }

    /// The finished job made exactly one request. Read it from the Worker.
    fn record(&mut self, (applied, controls): (usize, usize), expected: usize) {
        let (all, originals) = (self.peer.applied_requests(), self.peer.applied_controls());
        assert_eq!(all.len(), applied + 1);
        let control = originals.len() > controls;
        let path = FieldPath::root("exchange_demand");
        let operations = if control {
            assert_eq!(originals.len(), controls + 1);
            decode_control_operation_batch(&originals[controls], TransportBudget::DEFAULT, path)
                .unwrap()
        } else {
            decode_ordinary_operation_batch(
                &all[applied],
                TransportBudget::DEFAULT,
                path,
                std::time::Instant::now(),
            )
            .unwrap()
            .operations
        };
        assert_eq!(operations.len(), expected);
        for operation in operations {
            let id = operation.envelope().operation_id();
            let (task, work) = match operation {
                DecodedOperation::UpdateTask(update) => {
                    let work = match update.domain() {
                        TaskDomainUpdate::OpenExchangeEdges { edges } => Work::Open(edges.clone()),
                        TaskDomainUpdate::CloseExchangeDestination { destinations } => {
                            Work::Close(destinations.clone())
                        }
                        other => panic!("unexpected update {other:?}"),
                    };
                    (update.identity(), work)
                }
                DecodedOperation::CancelTask(cancel) => (cancel.identity(), Work::Cancel),
                other => panic!("unexpected operation {other:?}"),
            };
            self.received.push(Received {
                control,
                id,
                task,
                work,
            });
        }
    }

    /// What the Worker received for one Task: the method and the work.
    fn to(&self, received: &[Received], task: usize) -> Vec<(bool, Work)> {
        received
            .iter()
            .filter(|item| item.task == self.tasks[task])
            .map(|item| (item.control, item.work.clone()))
            .collect()
    }

    /// Move time to the next timer until something is sent.
    async fn next_send(&mut self) -> Vec<Received> {
        for _ in 0..8 {
            self.script.now = self.script.core.next_deadline().unwrap();
            let received = self.turn(|_| false).await;
            if !received.is_empty() {
                return received;
            }
        }
        panic!("no timer released a send")
    }

    async fn finish(mut self) {
        shutdown(&mut self.peer, &mut self.data).await;
    }
}

fn open(edges: &[u32]) -> (bool, Work) {
    (false, Work::Open(edges.iter().copied().map(edge).collect()))
}

#[tokio::test]
async fn a_finished_branch_stops_while_the_shared_producer_keeps_serving_the_other() {
    let mut flow = Flow::start().await;
    for task in [ROOT, SOURCE, MIDDLE, CONSUMER, DIRECT] {
        flow.see(task, TaskState::Running);
    }
    let both = vec![edge(TO_MIDDLE), edge(TO_DIRECT)];
    let first = flow.turn(|work| *work == Work::Open(both.clone())).await;
    // Edges that become ready together share one request.
    assert_eq!(flow.to(&first, SOURCE), [open(&[TO_MIDDLE, TO_DIRECT])]);
    assert_eq!(flow.to(&first, MIDDLE), [open(&[TO_CONSUMER])]);
    let opened = first
        .iter()
        .find(|item| item.task == flow.tasks[SOURCE])
        .unwrap()
        .clone();

    flow.see(CONSUMER, TaskState::Finished);
    flow.see(PEER, TaskState::Running);
    let closed = Work::Close(vec![(edge(TO_MIDDLE), flow.tasks[MIDDLE])]);
    let mut second = flow.turn(|work| *work == closed).await;
    if !second.iter().any(|item| item.id == opened.id) {
        second.extend(flow.next_send().await);
    }
    assert_eq!(flow.to(&second, MIDDLE), [(true, Work::Cancel)]);
    // The lost open is replayed as it was first sent, withdrawn member included.
    assert_eq!(
        second.iter().filter(|item| **item == opened).count(),
        1,
        "{second:?}"
    );
    let to_source = flow.to(&second, SOURCE);
    assert!(to_source.contains(&(true, closed.clone())), "{second:?}");
    assert!(!to_source.contains(&(true, Work::Cancel)), "{second:?}");
    assert_eq!(flow.to(&second, PEER), [open(&[PEER_TO_ROOT])]);
    flow.finish().await;
}

#[tokio::test]
async fn an_edge_whose_consumer_is_gone_is_never_opened() {
    let mut flow = Flow::start().await;
    // MIDDLE is not installed, so the edge into it cannot have been opened.
    for task in [ROOT, CONSUMER, DIRECT] {
        flow.see(task, TaskState::Running);
    }
    flow.turn(|_| false).await;
    flow.see(CONSUMER, TaskState::Finished);
    flow.see(SOURCE, TaskState::Running);
    flow.see(PEER, TaskState::Running);
    flow.turn(|_| false).await;
    let received = flow.received.clone();
    let opens: Vec<_> = flow
        .to(&received, SOURCE)
        .into_iter()
        .filter(|(_, work)| matches!(work, Work::Open(_)))
        .collect();
    assert_eq!(opens, [open(&[TO_DIRECT])]);
    assert_eq!(flow.to(&received, MIDDLE), [(true, Work::Cancel)]);
    assert_eq!(flow.to(&received, PEER), [open(&[PEER_TO_ROOT])]);
    flow.finish().await;
}

#[tokio::test]
async fn a_lost_close_is_dropped_once_its_producer_is_cancelled() {
    let mut flow = Flow::start().await;
    for task in [ROOT, SOURCE, MIDDLE, CONSUMER, DIRECT] {
        flow.see(task, TaskState::Running);
    }
    flow.turn(|_| false).await;

    flow.see(CONSUMER, TaskState::Finished);
    let closed = Work::Close(vec![(edge(TO_MIDDLE), flow.tasks[MIDDLE])]);
    let received = flow.turn(|work| *work == closed).await;
    assert_eq!(flow.to(&received, SOURCE), [(true, closed)]);
    assert_eq!(flow.to(&received, MIDDLE), [(true, Work::Cancel)]);

    // The replay timer is due in the same turn that ends the last demand.
    flow.script.now = flow
        .script
        .now
        .saturating_add(std::time::Duration::from_secs(5));
    flow.see(DIRECT, TaskState::Finished);
    flow.see(PEER, TaskState::Running);
    let received = flow.turn(|_| false).await;
    assert_eq!(flow.to(&received, SOURCE), [(true, Work::Cancel)]);
    assert_eq!(flow.to(&received, MIDDLE), []);
    assert_eq!(flow.to(&received, PEER), [open(&[PEER_TO_ROOT])]);
    flow.finish().await;
}
