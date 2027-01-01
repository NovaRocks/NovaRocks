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

//! Scripted Workers answer under a paused clock. Every expected row, instant
//! and closure is written out by hand.

#[path = "tests/ending.rs"]
mod ending;
#[path = "tests/reads.rs"]
mod reads;
#[path = "tests/retry.rs"]
mod retry;
#[path = "tests/snapshot.rs"]
mod snapshot;

use futures::{FutureExt, future::BoxFuture};
use novarocks_attempt::publication::{NodeFact, NodeInfo};
use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_coordination::delivery::ComputationReadyToken;
use novarocks_coordination::diagnostics::{
    FinalNodeExecutionInfoRead, FinalReadError, FinalTaskInfoRead, TaskResultTransport,
    collector::*,
    profile::{
        ProfileDiagnosticClosure, ProfileDiagnosticMissing, ProfileDiagnosticSnapshot,
        ProfileSplitDiagnostic, ProfileSplitDiagnosticMissing, ProfileTaskDiagnostic, TaskOrigin,
    },
    rollup::{RuntimeFilterTerminalRollupSnapshot, RuntimeFilterTerminalRollupUnavailable},
};
use novarocks_coordination_types::{CounterObservation, MonotonicClock};
use novarocks_execution_types::{
    FinalTaskInfo, FinalTaskInfoKey, NodeExecutionRef, OperationOutcome, QueryExecutionId,
    TaskIdentity,
};
use novarocks_query::query_control::StatementDetailMissingReason;

use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};

use crate::fixtures::statement::Details;
use crate::task_execution::profile_diagnostics::ProfileDiagnosticObserver;
use novarocks_coordination::diagnostics::TaskDetails;
use novarocks_coordination_types::{
    AttemptActivationIdentity, AttemptComputationCut, MonotonicInstant,
};
use novarocks_execution_types::{
    AttemptId, QueryId, StageId, TaskExecutionCounters, TaskFinalCounters, TaskId, TaskStopVersion,
    root_result::RootResultEnd,
};
use std::{
    num::NonZeroU64,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Debug)]
struct PausedClock(Instant);

impl MonotonicClock for PausedClock {
    fn now(&self) -> MonotonicInstant {
        MonotonicInstant::from_origin(Instant::now() - self.0)
    }
}

type Reply<T> = Result<T, FinalReadError>;

struct Call<K, T> {
    key: K,
    started: Instant,
    deadline: Instant,
    reply: Option<oneshot::Sender<Reply<T>>>,
}

/// Holds every read until the test answers it.
#[derive(Default)]
pub(super) struct Workers {
    tasks: Mutex<Vec<Call<FinalTaskInfoKey, FinalTaskInfoRead>>>,
    nodes: Mutex<Vec<Call<NodeExecutionRef, FinalNodeExecutionInfoRead>>>,
}

fn hold<K, T: Send + 'static>(
    calls: &Mutex<Vec<Call<K, T>>>,
    key: K,
    deadline: Instant,
) -> BoxFuture<'static, Reply<T>> {
    let (reply, answer) = oneshot::channel();
    calls.lock().unwrap().push(Call {
        key,
        started: Instant::now(),
        deadline,
        reply: Some(reply),
    });
    async move {
        match answer.await {
            Ok(answer) => answer,
            Err(_) => std::future::pending().await,
        }
    }
    .boxed()
}

fn answer<K, T>(calls: &Mutex<Vec<Call<K, T>>>, matches: impl Fn(&K) -> bool, reply: Reply<T>) {
    let sender = calls
        .lock()
        .unwrap()
        .iter_mut()
        .filter(|call| matches(&call.key))
        // An attempt that already timed out no longer listens.
        .filter(|call| call.reply.as_ref().is_some_and(|reply| !reply.is_closed()))
        .find_map(|call| call.reply.take())
        .expect("a held read");
    assert!(sender.send(reply).is_ok(), "the read is still waiting");
}

impl TaskResultTransport for Workers {
    fn final_node_execution_info(
        &self,
        node: NodeExecutionRef,
        deadline: Instant,
    ) -> BoxFuture<'_, Reply<FinalNodeExecutionInfoRead>> {
        hold(&self.nodes, node, deadline)
    }

    fn final_task_info(
        &self,
        key: FinalTaskInfoKey,
        deadline: Instant,
    ) -> BoxFuture<'_, Reply<FinalTaskInfoRead>> {
        hold(&self.tasks, key, deadline)
    }
}

impl Workers {
    fn answer_task(&self, task: TaskIdentity, reply: Reply<FinalTaskInfoRead>) {
        answer(&self.tasks, |key| key.identity() == task, reply);
    }

    fn answer_node(&self, node: NodeExecutionRef, reply: Reply<FinalNodeExecutionInfoRead>) {
        answer(&self.nodes, |&key| key == node, reply);
    }

    fn task_starts(&self, task: TaskIdentity) -> Vec<Instant> {
        let calls = self.tasks.lock().unwrap();
        let calls = calls.iter().filter(|call| call.key.identity() == task);
        calls.map(|call| call.started).collect()
    }

    fn task_deadlines(&self, task: TaskIdentity) -> Vec<Instant> {
        let calls = self.tasks.lock().unwrap();
        let calls = calls.iter().filter(|call| call.key.identity() == task);
        calls.map(|call| call.deadline).collect()
    }

    fn node_starts(&self, node: NodeExecutionRef) -> Vec<Instant> {
        let calls = self.nodes.lock().unwrap();
        let calls = calls.iter().filter(|call| call.key == node);
        calls.map(|call| call.started).collect()
    }
}

/// The statement's own details, which a test can release early.
struct Watched {
    writer: novarocks_query::query_control::StatementExecutionWriter,
    released: Arc<AtomicBool>,
}

impl TaskDetails for Watched {
    fn wanted(&self) -> bool {
        self.writer.wanted() && !self.released.load(Ordering::SeqCst)
    }

    fn observe(
        &self,
        task: TaskIdentity,
        result: &Result<Arc<FinalTaskInfo>, ProfileDiagnosticMissing>,
    ) {
        self.writer.observe(task, result);
    }
}

struct Demand {
    details: bool,
    snapshot: bool,
    rollup: bool,
    split: bool,
}

const DETAILS: Demand = Demand {
    details: true,
    snapshot: false,
    rollup: false,
    split: false,
};
const EXPLAIN: Demand = Demand {
    snapshot: true,
    ..DETAILS
};

struct Running {
    origin: Instant,
    /// Tasks alternate between two Workers.
    tasks: Vec<TaskIdentity>,
    nodes: Vec<NodeExecutionRef>,
    workers: Arc<Workers>,
    details: Option<Details>,
    released: Arc<AtomicBool>,
    input: Option<mpsc::UnboundedSender<CollectorInput>>,
    split: Option<oneshot::Sender<ProfileSplitDiagnostic>>,
    rollup: Option<oneshot::Receiver<RuntimeFilterTerminalRollupSnapshot>>,
    observer: Option<ProfileDiagnosticObserver>,
    job: tokio::task::JoinHandle<()>,
}

impl Running {
    fn new(tasks: usize, nodes: usize, demand: Demand) -> Self {
        let execution =
            QueryExecutionId::new(QueryId::new(0x5f, 1), AttemptId::new(1).unwrap()).unwrap();
        let process = novarocks_cluster_types::testkit::worker_process_id;
        let processes = [process(), process()];
        let tasks: Vec<_> = (0..tasks)
            .map(|index| {
                TaskIdentity::new(
                    execution,
                    StageId::new(1).unwrap(),
                    TaskId::new(index as u32 + 1).unwrap(),
                    processes[index % 2],
                )
            })
            .collect();
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let nodes: Vec<_> = (0..nodes)
            .map(|_| NodeExecutionRef::new(execution, coordinator, process()))
            .collect();
        let details = demand.details.then(|| Details::new(&tasks));
        let (snapshot, observer) = demand
            .snapshot
            .then(ProfileDiagnosticObserver::channel)
            .unzip();
        let (rollup, rollup_result) = demand.rollup.then(oneshot::channel).unzip();
        let (split, split_source) = demand.split.then(oneshot::channel).unzip();
        let workers = Arc::new(Workers::default());
        let origin = Instant::now();
        let released = Arc::new(AtomicBool::new(false));
        let (input, collector) = Collector::new(CollectorParts {
            execution,
            // Reverse the identity order: the graph alone decides the rows.
            tasks: origins(&tasks).into(),
            nodes: nodes.clone().into(),
            transport: workers.clone(),
            clock: Arc::new(PausedClock(origin)),
            details: details.as_ref().map(|details| {
                Arc::new(Watched {
                    writer: details.writer().clone(),
                    released: released.clone(),
                }) as Arc<dyn TaskDetails>
            }),
            snapshot,
            rollup,
            split: split_source,
            scans: None,
        });
        Self {
            origin,
            tasks,
            nodes,
            workers,
            details,
            released,
            input: Some(input),
            split,
            rollup: rollup_result,
            observer,
            job: tokio::spawn(collector.run()),
        }
    }

    fn send(&self, input: CollectorInput) {
        let sent = self.input.as_ref().expect("open input").send(input);
        assert!(sent.is_ok(), "the collector is running");
    }

    /// As the writer does: query details first, then the collector.
    fn stop(&self, task: TaskIdentity) {
        let fact = CounterObservation::Stopped(stopped(task));
        if let Some(details) = &self.details {
            let execution = task.query_execution_id();
            details.writer().observe_counter(execution, &fact).unwrap();
        }
        self.send(CollectorInput::Counter(fact));
    }

    fn node(&self, node: NodeExecutionRef, info: NodeInfo) {
        self.send(CollectorInput::Node(NodeFact { node, info }));
    }

    /// The writer tells when cleanup ends, `end` after the start.
    fn until(&self, end: Duration) {
        self.send(CollectorInput::Until(MonotonicInstant::from_origin(end)));
    }

    /// Readiness recorded at this instant, with cleanup ending `end` after the start.
    fn ready(&self, end: Duration) -> ComputationReadyToken {
        let root = self.tasks[0];
        let now = MonotonicInstant::from_origin(Instant::now() - self.origin);
        let ready = ComputationReadyToken::from_runtime_cut(AttemptComputationCut {
            activation: AttemptActivationIdentity::from_parts(5, root.query_execution_id(), 1),
            root,
            cut: now,
            convergence_deadline: MonotonicInstant::from_origin(end),
            end: RootResultEnd {
                sequence: NonZeroU64::MIN,
                output_rows: 0,
            },
        });
        self.send(CollectorInput::Ready(ready));
        ready
    }

    fn details(&self) -> &Details {
        self.details.as_ref().expect("requested details")
    }

    fn snapshot(&self, ready: ComputationReadyToken) -> Option<Arc<ProfileDiagnosticSnapshot>> {
        let observer = self.observer.as_ref().expect("requested snapshot");
        observer.current(ready).unwrap()
    }

    fn elapsed(&self) -> Duration {
        Instant::now() - self.origin
    }

    /// Close the input and wait for the job itself.
    async fn finish(&mut self) {
        self.input = None;
        (&mut self.job).await.unwrap();
    }
}

fn stopped(task: TaskIdentity) -> TaskFinalCounters {
    TaskFinalCounters::actual_stopped(
        task,
        TaskStopVersion::FIRST,
        TaskExecutionCounters::no_work(),
    )
}

fn info(task: TaskIdentity) -> Arc<FinalTaskInfo> {
    let key = FinalTaskInfoKey::new(task, TaskStopVersion::FIRST);
    Arc::new(FinalTaskInfo::new(key, Vec::new(), false))
}

fn read(task: TaskIdentity) -> Reply<FinalTaskInfoRead> {
    Ok(FinalTaskInfoRead::Available(info(task)))
}

fn node_read() -> Reply<FinalNodeExecutionInfoRead> {
    Ok(FinalNodeExecutionInfoRead::Available(
        novarocks_coordinator_rpc::reads::terminal::contribution(
            &crate::fixtures::facts::fixture_runtime_filter_contribution(),
        ),
    ))
}

fn unanswered<T>() -> Reply<T> {
    Err(FinalReadError::Unanswered("connection reset".into()))
}

fn refused<T>() -> Reply<T> {
    Err(FinalReadError::Refused("unreadable reply".into()))
}

/// Let the job act on everything already delivered, without moving time.
async fn turn() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

/// Move time in steps the job can observe, then let it settle.
async fn after(wait: Duration) {
    tokio::time::sleep(wait).await;
    turn().await;
}

fn missing(
    snapshot: &ProfileDiagnosticSnapshot,
    task: TaskIdentity,
) -> Option<ProfileDiagnosticMissing> {
    let mut rows = snapshot.tasks.iter();
    let (_, row) = rows
        .find(|(row, _)| *row == task)
        .expect("one row per Task");
    match row {
        ProfileTaskDiagnostic::Available(info) => {
            assert_eq!(info.key().identity(), task);
            None
        }
        ProfileTaskDiagnostic::Missing(missing) => Some(*missing),
    }
}

const fn secs(value: u64) -> Duration {
    Duration::from_secs(value)
}

const fn millis(value: u64) -> Duration {
    Duration::from_millis(value)
}

/// Every Task of fragment 7 in graph order.
fn origins(tasks: &[TaskIdentity]) -> Vec<TaskOrigin> {
    (0..)
        .zip(tasks.iter().rev())
        .map(|(instance, &task)| TaskOrigin {
            task,
            fragment: 7,
            instance,
        })
        .collect()
}
