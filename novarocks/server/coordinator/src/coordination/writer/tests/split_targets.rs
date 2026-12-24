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

//! What the other Workers are sent while one of them owes a split receipt.

use super::fixtures::*;
use super::*;
use crate::{
    fixtures::splits::{Batches, STANDARD, Splits, round_source},
    query_execution::{
        split_assignment::{AssignmentTarget, ScanNodeKey},
        split_assignment_round::RoundSplitAssignmentPlan,
    },
    rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback},
    task_execution::{
        clock::ManualClock,
        closing::ClosingRoster,
        send::{
            FrozenSendRequests, PreparedSendBatch, SendPayloads,
            report::{SendReport, SendState},
            tests::{bind, env, roster, shutdown},
        },
        split::{SplitEvent, pump::SplitPump},
        tests::start,
    },
};
use novarocks_attempt::{
    effect::{DispatchBatch, EffectBody, OperationIntent, PumpKind},
    start::{FrozenCreation, FrozenExchangeEdge, FrozenTask, OperationSize, PayloadRef},
};
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeEdgeId, NodeExecutionRef, PlanNodeId, StageId, TaskId,
    TaskIdentity, TaskState, descriptor::FragmentNodeId,
};
use novarocks_proto::novarocks as proto;
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, mpsc};

const SCAN: i32 = 7;
const PUMP: PayloadRef = PayloadRef(NonZeroU64::new(50).unwrap());
const SLOW: usize = 0;

/// One split request a Worker received: `(sequence, name)` pairs and the seal.
type Request = (Vec<(u64, u64)>, bool);

struct Send {
    worker: usize,
    state: SendState,
    reports: mpsc::UnboundedReceiver<SendReport>,
    job: tokio::task::JoinHandle<()>,
    _roster: ClosingRoster,
}

/// Three scan Tasks on three Workers behind the real pump, core and sender.
struct Supply {
    script: Script,
    tasks: [TaskIdentity; 3],
    peers: Vec<Loopback>,
    data: CoordinatorDataRuntime,
    pump: Arc<SplitPump>,
    events: mpsc::UnboundedReceiver<SplitEvent>,
    emit: mpsc::UnboundedSender<SplitEvent>,
    runner: Option<tokio::task::JoinHandle<()>>,
    requests: FrozenSendRequests,
    payloads: u64,
    failures: SendFailures,
    seen: usize,
    sends: Vec<Send>,
    /// Holds the first receipt of the slow Worker.
    withheld: Option<Arc<Notify>>,
    fetches: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
}

impl Supply {
    async fn start(batches: &[&[u64]], withheld: Arc<Notify>) -> Self {
        let mut start = start();
        let old = start.plan.graph.tasks.values().next().unwrap();
        let (execution, coordinator) = (
            old.identity.query_execution_id(),
            old.node_execution.coordinator_process_id(),
        );
        let task = |stage, task| {
            TaskIdentity::new(
                execution,
                StageId::new(stage).unwrap(),
                TaskId::new(task).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            )
        };
        let tasks = [task(1, 1), task(1, 2), task(1, 3)];
        let root = task(2, 4);
        let graph = &mut start.plan.graph;
        graph.root = root;
        graph.tasks = tasks
            .iter()
            .chain([&root])
            .map(|&identity| {
                let scans = tasks
                    .contains(&identity)
                    .then(|| PlanNodeId::new(SCAN).unwrap());
                let task = FrozenTask {
                    identity,
                    node_execution: NodeExecutionRef::new(
                        execution,
                        coordinator,
                        identity.worker_process_id(),
                    ),
                    fragment_id: identity.stage_id().get(),
                    split_plan_nodes: scans.into_iter().collect(),
                    creation: FrozenCreation {
                        resource: PayloadRef(
                            NonZeroU64::new(identity.task_id().get().into()).unwrap(),
                        ),
                        size: OperationSize {
                            request: 256,
                            reply: 256,
                        },
                    },
                };
                (identity.task_id(), task)
            })
            .collect();
        graph.stages = [
            (tasks[0].stage_id(), Box::<[_]>::from(tasks)),
            (root.stage_id(), Box::<[_]>::from([root])),
        ]
        .into();
        // The root never reports itself installed, so this edge stays closed.
        let edge = ExchangeEdgeId::new(1).unwrap();
        graph.edges = [(
            edge,
            FrozenExchangeEdge {
                edge,
                producer_stage: tasks[0].stage_id(),
                consumer_stage: root.stage_id(),
                destination_node: FragmentNodeId::new(1),
                delivery: ExchangeDeliveryRequirement::DemandDriven,
                producers: tasks.into(),
                destinations: [root].into(),
            },
        )]
        .into();
        start.plan.pumps = [(PUMP, PumpKind::SplitAssignment)].into();
        let mut script = Script::with_headers(start, NonZeroU64::new(100).unwrap());
        script.manual_updates = true;

        let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let splits = Splits::new(8);
        let fetches = Arc::new(AtomicUsize::new(0));
        let closes = Arc::new(AtomicUsize::new(0));
        let source = Batches {
            batches: batches
                .iter()
                .map(|batch| batch.iter().map(|&id| splits.split(STANDARD, id)).collect())
                .collect(),
            fetches: fetches.clone(),
            closes: closes.clone(),
        };
        let scan = ScanNodeKey::new(tasks[0].stage_id().get(), SCAN);
        let key = |task: TaskIdentity| execution.task_key(task.stage_id(), task.task_id());
        let targets = (0..)
            .zip(tasks)
            .map(|(worker_index, task)| AssignmentTarget {
                worker_index,
                task_key: key(task),
            });
        let plan = RoundSplitAssignmentPlan::new(
            BTreeMap::from([(scan, targets.collect())]),
            vec![round_source(
                execution,
                scan,
                Box::new(source),
                splits.encoder(),
            )],
            Duration::ZERO,
            data.connector_blocking_io().clone(),
        );
        let pump = SplitPump::prepare(
            PUMP,
            execution,
            plan,
            tasks.map(|task| (key(task), task)).into(),
            data.clone(),
            Arc::default(),
        )
        .unwrap();
        let mut peers = Vec::new();
        for _ in tasks {
            peers.push(Loopback::start().await);
        }
        let (emit, events) = mpsc::unbounded_channel();
        let mut supply = Self {
            script,
            tasks,
            peers,
            data,
            pump,
            events,
            emit,
            runner: None,
            requests: FrozenSendRequests::default(),
            payloads: 1000,
            failures: SendFailures::default(),
            seen: 0,
            sends: Vec::new(),
            withheld: Some(withheld),
            fetches,
            closes,
        };
        for task in tasks {
            let running = supply.script.status(task, TaskState::Running, 2);
            supply.script.frame(running);
        }
        supply
    }

    /// Moves every part that can move until `reached` holds.
    async fn until(&mut self, reached: impl Fn(&Self) -> bool) {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                self.step().await;
                if reached(self) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("split supply stopped moving");
    }

    async fn step(&mut self) {
        while let Ok(event) = self.events.try_recv() {
            match event {
                SplitEvent::Update(update) => {
                    self.payloads += 1;
                    let payload = PayloadRef(NonZeroU64::new(self.payloads).unwrap());
                    let (task, assignment, fact) = update.bind(payload);
                    self.requests
                        .install_split_payload(payload, task, assignment)
                        .unwrap();
                    self.script.fact(fact);
                }
                SplitEvent::Retire(payload) => drop(self.requests.take_split_payload(payload)),
                SplitEvent::Fact(result) => {
                    assert!(result.cause.is_none(), "{:?}", result.fact);
                    self.script.fact(result.fact);
                }
                SplitEvent::Unresolved(_) => panic!("unproven source close"),
            }
        }
        let mut index = 0;
        while index < self.sends.len() {
            if !self.sends[index].job.is_finished() {
                index += 1;
                continue;
            }
            let mut send = self.sends.remove(index);
            send.job.await.unwrap();
            while let Ok(report) = send.reports.try_recv() {
                if let Some(fact) = send.state.settle(report, &mut self.failures) {
                    self.script.fact(fact);
                }
            }
        }
        self.script.drive();
        assert!(
            self.script.terminal().is_none(),
            "{:?}",
            self.script.terminal()
        );
        let mut run = None;
        for effect in self.script.effects.split_off(self.seen) {
            match &effect.body {
                EffectBody::SendBatch { batch }
                    if matches!(&*batch.operations, [OperationIntent::UpdateTask { .. }]) =>
                {
                    self.send(effect.id, batch);
                }
                EffectBody::StartPump { .. } => run = Some(effect.id),
                EffectBody::PumpSplitProgress { .. }
                | EffectBody::PumpUpdateAdmitted { .. }
                | EffectBody::PumpOperationReleased { .. }
                | EffectBody::PumpOperationSettled { .. } => {
                    self.pump.apply_notice(&effect.body).unwrap();
                }
                _ => {}
            }
        }
        self.seen = self.script.effects.len();
        // Every target is known to be installed before the first turn.
        if let Some(id) = run {
            let emit = self.emit.clone();
            let run = self.pump.clone().run(
                id,
                Arc::new(move |event| emit.send(event).expect("live writer")),
            );
            assert!(self.runner.replace(tokio::spawn(run)).is_none());
        }
    }

    fn send(&mut self, id: AttemptActionId, batch: &DispatchBatch) {
        let worker = self
            .tasks
            .iter()
            .position(|task| task.worker_process_id() == batch.backend)
            .unwrap();
        let peer = &self.peers[worker];
        match self.withheld.take_if(|_| worker == SLOW) {
            Some(release) => peer.expect_matching_receipts_after(release),
            None => peer.expect_matching_receipts(),
        }
        let node = self.script.stream(self.tasks[worker]).node_execution;
        let prepared = PreparedSendBatch::resolve(
            id,
            batch,
            &self.requests,
            &SendPayloads::new(BTreeMap::new()),
        )
        .unwrap();
        let clock = ManualClock::default();
        clock.advance(self.script.now.since_origin());
        let mut env = env(peer, node, &self.data);
        env.clock = Arc::new(clock);
        let mut roster = roster(node, env.clock.clone());
        let (state, job, reports) = bind(prepared, &mut roster, env);
        self.sends.push(Send {
            worker,
            state,
            reports,
            job: tokio::spawn(job.run()),
            _roster: roster,
        });
    }

    fn idle(&self, worker: usize) -> bool {
        self.sends.iter().all(|send| send.worker != worker)
    }

    /// Read from what the Worker received, not from what was meant to be sent.
    fn received(&self, worker: usize) -> Vec<Request> {
        use proto::{task_operation::Operation, update_task_request::Update};
        let requests = self.peers[worker].applied_requests();
        requests
            .iter()
            .map(|request| {
                let [operation] = &*request.operations else {
                    panic!("one update per request")
                };
                let Some(Operation::UpdateTask(update)) = &operation.operation else {
                    panic!("unexpected operation")
                };
                let Some(Update::SplitAssignment(assignment)) = &update.update else {
                    panic!("unexpected update")
                };
                assert_eq!(assignment.plan_node_id, SCAN);
                let splits = assignment.splits.iter().map(|item| {
                    let split = item.split.as_ref().unwrap();
                    (item.sequence_id, split.retained_size_in_bytes)
                });
                (splits.collect(), assignment.no_more_splits)
            })
            .collect()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_withheld_receipt_leaves_the_other_workers_supplied_and_sealed() {
    let release = Arc::new(Notify::new());
    let mut supply = Supply::start(&[&[1, 2, 3], &[4, 5, 6]], release.clone()).await;
    supply
        .until(|supply| {
            [1, 2]
                .iter()
                .all(|&worker| supply.received(worker).len() == 2 && supply.idle(worker))
                && supply.received(SLOW).len() == 1
        })
        .await;

    // The slow Worker's receipt is still withheld by this test.
    assert!(!supply.idle(SLOW));
    let held = supply.received(SLOW);
    assert!(matches!(&*held, [(splits, false)] if splits.len() == 1 && splits[0].0 == 1));
    for worker in [1, 2] {
        let requests = supply.received(worker);
        let shape: Vec<_> = requests
            .iter()
            .map(|(splits, sealed)| {
                let sequences: Vec<_> = splits.iter().map(|split| split.0).collect();
                (sequences, *sealed)
            })
            .collect();
        assert_eq!(shape, [(vec![1], false), (vec![2], true)]);
    }

    release.notify_one();
    supply
        .until(|supply| supply.runner.as_ref().is_some_and(|run| run.is_finished()))
        .await;
    supply.runner.take().unwrap().await.unwrap();
    supply.step().await;
    let slow = supply.received(SLOW);
    assert_eq!(slow.len(), 2);
    assert_eq!(slow[0], held[0]);
    assert!(matches!(&slow[1], (splits, true) if splits.len() == 1 && splits[0].0 == 2));
    // Nothing placed on the slow Worker was handed to another one.
    let mut names: Vec<_> = (0..3)
        .flat_map(|worker| supply.received(worker))
        .flat_map(|(splits, _)| splits)
        .map(|split| split.1)
        .collect();
    names.sort_unstable();
    assert_eq!(names, [1, 2, 3, 4, 5, 6]);
    assert_eq!(supply.fetches.load(Ordering::SeqCst), 2);
    assert_eq!(supply.closes.load(Ordering::SeqCst), 1);

    let Supply {
        mut peers,
        mut data,
        ..
    } = supply;
    for peer in &mut peers {
        shutdown(peer, &mut data).await;
    }
    data.shutdown_connector_io_until(std::time::Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
}
