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

mod ending;
mod reads;
mod retry;
mod snapshot;

use super::*;
use crate::task_execution::profile_diagnostics::ProfileDiagnosticObserver;
use novarocks_coordination_types::{
    AttemptActivationIdentity, AttemptComputationCut, MonotonicInstant,
};
use novarocks_execution_types::{
    AttemptId, QueryId, StageId, TaskExecutionCounters, TaskFinalCounters, TaskId, TaskStopVersion,
    root_result::RootResultEnd,
};
use novarocks_query::{
    query_control::{
        ClientQueryDetailLookup, ClientQueryLifecyclePort, ClientQueryRegistration,
        ClientQueryStart, ClientQueryTime, QueryApplicationControl, StatementDetailOperators,
        StatementStagePlan,
    },
    session_control::{QueryControlService, SessionIdentity},
};
use novarocks_workload_control::{ResultWindowAlias, WorkloadConfig, WorkloadControl};
use std::{num::NonZeroU64, sync::Mutex};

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

/// A governed statement whose original writer registered every Task.
struct Details {
    control: Arc<QueryApplicationControl>,
    registration: ClientQueryRegistration,
    writer: StatementExecutionWriter,
    _retained: Box<dyn std::any::Any>,
}

impl Details {
    fn new(tasks: &[TaskIdentity]) -> Self {
        let workload = WorkloadControl::try_new_counted(WorkloadConfig::default()).unwrap();
        workload.owner.mark_ready().unwrap();
        let application = Arc::new(QueryApplicationControl::default());
        let control = QueryControlService::new(application.clone());
        let time = ClientQueryTime::now();
        let identity = || novarocks_query::identity::StatementIdentity::declared("root").unwrap();
        let registration = control
            .register_client_query(control.mint_client_query_id(), identity(), None, None, time)
            .unwrap();
        let ClientQueryStart::Claimed(claim) = control.claim_client_query(&registration, time)
        else {
            panic!("the registered query enters its session")
        };
        let session = control
            .register_claimed_session(
                SessionIdentity::client_statement(registration.id().clone(), identity()),
                claim,
            )
            .unwrap();
        let mut statement = control
            .begin_queued_governed_query_statement(
                session.token(),
                &workload.root_admission,
                None,
                None,
                None,
            )
            .now_or_never()
            .expect("available statement slot")
            .unwrap();
        let writer = control
            .statement_execution_writer(statement.token())
            .unwrap();
        let window =
            ResultWindowAlias::from_root_owner(statement.execution_owner_slot().as_ref().unwrap())
                .unwrap();
        let bytes =
            StatementExecutionWriter::attempt_retention_bytes(1, [(tasks.len(), 0)]).unwrap();
        writer
            .register_retained_attempt(
                tasks[0],
                vec![StatementStagePlan {
                    stage: tasks[0].stage_id(),
                    tasks: tasks.into(),
                    upstream: Box::new([]),
                    table_scan: true,
                }],
                true,
                None,
                window.track_payload_bytes(bytes).unwrap(),
            )
            .unwrap();
        Self {
            control: application,
            registration,
            writer,
            _retained: Box::new((workload, session, statement, window)),
        }
    }

    fn operators(&self, task: TaskIdentity) -> StatementDetailOperators {
        let now = ClientQueryTime::now();
        let id = self.registration.id().as_str();
        let (query, _) = self.control.query_owner(id, now).expect("a live query");
        let ClientQueryDetailLookup::Found(detail) =
            self.control.observe_client_query_detail(&query, false, now)
        else {
            panic!("the live query is visible")
        };
        let mut rows = detail.attempts[0].stages[0].tasks.iter();
        rows.find(|row| row.identity == task)
            .unwrap()
            .operators
            .clone()
    }

    fn missing(&self, task: TaskIdentity) -> StatementDetailMissingReason {
        match self.operators(task) {
            StatementDetailOperators::Missing(reason) => reason,
            StatementDetailOperators::Available(_) => panic!("{task} has operator details"),
        }
    }

    fn available(&self, task: TaskIdentity) -> Arc<FinalTaskInfo> {
        match self.operators(task) {
            StatementDetailOperators::Available(info) => info,
            StatementDetailOperators::Missing(reason) => panic!("{task} is missing: {reason:?}"),
        }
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
        let (input, collector) = Collector::new(CollectorParts {
            execution,
            // Reverse the identity order: the graph alone decides the rows.
            tasks: tasks.iter().rev().map(|&task| (task, 7)).collect(),
            nodes: nodes.clone().into(),
            transport: workers.clone(),
            clock: Arc::new(PausedClock(origin)),
            details: details.as_ref().map(|details| details.writer.clone()),
            snapshot,
            rollup,
            split: split_source,
        });
        Self {
            origin,
            tasks,
            nodes,
            workers,
            details,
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
            details.writer.observe_counter(execution, &fact).unwrap();
        }
        self.send(CollectorInput::Counter(fact));
    }

    fn node(&self, node: NodeExecutionRef, info: NodeInfo) {
        self.send(CollectorInput::Node(NodeFact { node, info }));
    }

    /// Readiness recorded at this instant, with cleanup ending `end` after the start.
    fn ready(&self, end: Duration) -> ComputationReadyToken {
        let root = self.tasks[0];
        let now = MonotonicInstant::from_origin(Instant::now() - self.origin);
        let ready = ComputationReadyToken::from_runtime_cut(AttemptComputationCut {
            activation: AttemptActivationIdentity::from_parts(5, root.query_execution_id(), 1),
            root,
            cut: now,
            diagnostic_deadline: now,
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
    Arc::new(FinalTaskInfo::try_new(key, Vec::new(), false).unwrap())
}

fn read(task: TaskIdentity) -> Reply<FinalTaskInfoRead> {
    Ok(FinalTaskInfoRead::Available(info(task)))
}

fn node_read() -> Reply<FinalNodeExecutionInfoRead> {
    Ok(FinalNodeExecutionInfoRead::Available(
        crate::fixtures::facts::fixture_runtime_filter_contribution(),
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
