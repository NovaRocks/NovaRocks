// SPDX-License-Identifier: Apache-2.0

//! Observe the original subscription job, paid input retirement and the
//! attempt's private subscription effects while a separate role clock runs.

use super::super::backend_all_frames::{
    OriginalGeneration, consume_with, retire_actual_work, start_generation_on,
};
use super::*;
use crate::{
    query_execution::backend_execution_adapter::child_tests as wc,
    rpc::{
        data_runtime::{CoordinatorDataRuntime, HeartbeatChannelGeneration},
        task_transport::{tests::Loopback, wire},
        transport::{Client, heartbeat},
    },
    task_execution::{
        host::{
            adapter::tests::start,
            subscriptions::{SubscriptionEnd, SubscriptionSource},
            transport::ActorTransportExecutor,
        },
        intent::{AckPayload, OperationIntent},
    },
};
use novarocks_attempt::observation::{SubscriptionRequest, opening::COVERED_LIVENESS_BUDGET};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, MAX_SPLIT_PROGRESS_NODES, NodeExecutionState, OperationOutcome,
    PlanNodeId, SplitProgress,
};
use novarocks_proto::novarocks as proto;
use novarocks_query::api::HeartbeatOutcome;
use novarocks_rpc_codec::{
    FieldPath, TransportBudget,
    operation::{
        CoveredCatchUpComplete, CoveredObservationBookmark, CoveredStatusStreamEvent,
        CoveredStatusStreamFact, decode_revision_status_subscription, encode_revision_status_event,
    },
};
use novarocks_workload_control::{ResultWindowClass, WorkClass, WorkRequest, WorkScope};
use prost::Message;
use std::{future::poll_fn, time::Instant};
use tokio::{
    runtime::{Builder, Handle},
    time::{sleep, timeout},
};

// Guard only the fixture's wait for a failed assertion or an absent witness.
// RPCs and observation policy use their own, unmodified absolute deadlines.
const WATCHDOG: Duration = Duration::from_secs(15);

struct Role {
    calls: CoordinatorDataRuntime,
    host: ActorTransportExecutor,
    peer: Loopback,
    scope: WorkScope,
}

fn exercise(check: impl AsyncFnOnce(&Role)) {
    let runtime = || {
        Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    };
    let data = runtime();
    let coordination = runtime();
    let peer = runtime();
    let control = CoordinationExecutor::for_test(coordination.handle().clone()).transport();
    let handle = data.handle().clone();
    peer.block_on(async {
        let (owner, capacity) = wc::fixture();
        let root = owner
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = root.owner.scope();
        let grant = capacity
            .try_acquire(&scope, ResultWindowClass::Client)
            .unwrap();
        let mut role = Role {
            calls: CoordinatorDataRuntime::new_with_executors(
                handle.clone(),
                control.clone(),
                TransportBudget::DEFAULT,
            ),
            host: ActorTransportExecutor::new(handle, control),
            peer: Loopback::start().await,
            scope,
        };
        check(&role).await;
        let until = Instant::now() + WATCHDOG;
        role.calls.drain_original_apply_until(until).await.unwrap();
        role.calls.drain_original_rpc_until(until).await.unwrap();
        role.calls.shutdown_connector_io_until(until).await.unwrap();
        assert!(role.peer.settle().await);
        drop((role, grant, capacity));
        wc::finish(owner, root);
    });
}

/// Exactly one non-yielding task per real worker. Dropping the senders on
/// unwind releases every thread without scheduling work on the frozen side.
struct Frozen {
    release: Vec<std::sync::mpsc::Sender<()>>,
    joins: Vec<tokio::task::JoinHandle<()>>,
}
impl Frozen {
    fn enter(handle: &Handle) -> Self {
        let mut this = Self {
            release: Vec::new(),
            joins: Vec::new(),
        };
        let (entered, observed) = std::sync::mpsc::channel();
        let workers = handle.metrics().num_workers();
        for _ in 0..workers {
            let (release, gate) = std::sync::mpsc::channel();
            let started = entered.clone();
            this.release.push(release);
            this.joins.push(handle.spawn(async move {
                started.send(std::thread::current().id()).unwrap();
                let _ = gate.recv();
            }));
        }
        let mut threads = std::collections::HashSet::new();
        for _ in 0..workers {
            assert!(threads.insert(observed.recv_timeout(WATCHDOG).unwrap()));
        }
        this
    }
    async fn release(self) {
        assert!(self.joins.iter().all(|j| !j.is_finished()));
        drop(self.release);
        for join in self.joins {
            join.await.unwrap();
        }
    }
}

struct Live {
    f: Fixture,
    capture: BatchCapture,
    source: Arc<SubscriptionSource<Recorder>>,
    driver: Driver,
    opening: AttemptActionId,
    request: Arc<SubscriptionRequest>,
    root: TaskIdentity,
    scans: Box<[PlanNodeId]>,
    job: OriginalGeneration,
    last_resume: Option<ReadProgressSnapshot>,
}

fn event(
    fact: CoveredStatusStreamFact,
    source_revision: Option<u64>,
) -> proto::TaskStatusStreamEvent {
    encode_revision_status_event(&CoveredStatusStreamEvent {
        fact,
        source_revision,
    })
    .unwrap()
}

impl Live {
    async fn open(
        role: &Role,
        index: usize,
        nodes: usize,
        proxy: Option<novarocks_cluster_types::RpcEndpoint>,
    ) -> Self {
        let mut start = start();
        let q = QueryExecutionId::new(
            QueryId::new(29, (index + 1) as i64),
            AttemptId::new(1).unwrap(),
        )
        .unwrap();
        let graph = &mut start.plan.graph;
        let previous = graph.root;
        let root = TaskIdentity::new(
            q,
            previous.stage_id(),
            previous.task_id(),
            previous.worker_process_id(),
        );
        let task = graph.tasks.get_mut(&root.task_id()).unwrap();
        let old = task.node_execution;
        let node = NodeExecutionRef::new(q, old.coordinator_process_id(), old.worker_process_id());
        let header = start.plan.headers.remove(&old).unwrap();
        start.plan.headers.insert(node, header);
        start.activation.identity = AttemptActivationIdentity::from_parts(1, q, 1);
        graph.root = root;
        graph.stages.insert(root.stage_id(), Box::new([root]));
        task.identity = root;
        task.node_execution = node;
        task.split_plan_nodes = (1..=nodes)
            .map(|n| PlanNodeId::new(n as i32).unwrap())
            .collect();
        let scans = task.split_plan_nodes.clone();

        // This prefix acknowledges all ordinary operations before the first
        // stream starts. No pending update can time out during the data stall.
        let (driver, opening, request) = Driver::install(start);
        let capture: BatchCapture = Arc::new(Mutex::new(Vec::with_capacity(8)));
        let f = Fixture::with_budget(
            ObservationBudget::for_task_attempt(),
            false,
            Some(Trace {
                key: StreamKey {
                    node_execution: node,
                    generation: request.generation,
                },
                history: HistoryCapture::new(4096),
                capture: Capture::default(),
            }),
            Some(capture.clone()),
            false,
        );
        f.clock.1.set(Instant::now()).unwrap();
        let source = SubscriptionSource::from_parent(node, &role.scope, f.input.clone()).unwrap();
        let worker = node.worker_process_id();
        let client = match proxy {
            Some(address) => Client::for_endpoint(
                address,
                novarocks_rpc_codec::rpc::RpcEndpointDomain::WorkerData,
                worker,
                role.calls.clone(),
            ),
            None => Client::for_backend(role.peer.descriptor(worker), role.calls.clone()),
        };
        role.peer.expect_covered_frames_then_hold(vec![]);
        let job = start_generation_on(&f, &source, request.clone(), client, &role.host);
        let mut live = Self {
            f,
            capture,
            source,
            driver,
            opening,
            request,
            root,
            scans,
            job,
            last_resume: None,
        };
        live.wait_open(role, index).await;
        live
    }

    fn snapshot(&self) -> ReadStateSnapshot {
        self.f
            .input
            .read_state(
                StreamKey {
                    node_execution: self.request.node_execution,
                    generation: self.request.generation,
                },
                token(10),
                self.f.clock.now(),
            )
            .unwrap()
    }

    async fn wait_open(&mut self, role: &Role, index: usize) {
        timeout(WATCHDOG, async {
            while self.snapshot().opened_at.is_none() {
                assert!(self.consume().is_empty());
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert!(self.consume().is_empty());
        let requests = role.peer.subscription_requests();
        assert_eq!(requests.len(), index + 1);
        let physical =
            decode_revision_status_subscription(&requests[index], FieldPath::root("subscription"))
                .unwrap();
        assert_eq!(physical.node_execution, self.request.node_execution);
        assert_eq!(physical.generation, self.request.generation);
        assert_eq!(physical.resume_revision, self.request.resume);
    }

    fn consume(&mut self) -> Vec<ReceivedObservation> {
        let mut observations = Vec::new();
        let driver = &mut self.driver;
        let last_resume = &mut self.last_resume;
        let f = &self.f;
        consume_with(
            f,
            &self.capture,
            &[&self.job.phase],
            &mut observations,
            |envelope, input| {
                let now = f.clock.now();
                if let AttemptInput::Executor(ExecutorFact::ReadProgress(progress)) = input {
                    *last_resume = Some(*progress);
                }
                let effects =
                    if matches!(input, AttemptInput::Executor(ExecutorFact::Observations(_))) {
                        driver.input(now, envelope, input.clone())
                    } else {
                        // The fixture's phase and progress reservations have separate
                        // authors. The attempt receives both on its subscription port.
                        let step =
                            driver.synthetic(now, driver.sources.subscription, input.clone());
                        driver.finish_round(now, step)
                    };
                assert!(
                    effects.is_empty(),
                    "unexpected attempt effects: {effects:?}"
                );
            },
        );
        observations
    }

    fn status(&self, revision: u64) -> TaskStatus {
        let progress: Arc<[_]> = self
            .scans
            .iter()
            .map(|&plan_node_id| SplitProgress {
                plan_node_id,
                received_through: None,
                dequeued_through: None,
                queued_items: 0,
                queued_bytes: 0,
                window_bytes: 64 << 20,
                closed: false,
            })
            .collect();
        TaskStatus::try_new(
            self.root,
            TaskStatusVersion::new(revision + 1).unwrap(),
            TaskState::Running,
            None,
            TaskOutputFacts::default(),
        )
        .unwrap()
        .with_split_progress(progress)
    }

    fn batch(&self, revision: u64) -> Vec<proto::TaskStatusStreamEvent> {
        let generation = self.request.generation.get();
        let status = self.status(revision);
        let mut frames = vec![event(
            CoveredStatusStreamFact::Status(status),
            (revision > 1).then_some(revision),
        )];
        if revision == 1 {
            frames.push(event(
                CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                    generation,
                    initial_cut: revision,
                }),
                None,
            ));
        }
        frames.push(event(
            CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
                generation,
                sequence: revision,
                covered_prefix: revision,
                source_cut: revision,
            }),
            None,
        ));
        frames
    }

    async fn receive(&mut self, revision: u64) {
        let count = if revision == 1 { 3 } else { 2 };
        // The first preread opens the stream. Each received frame reserves
        // the next credit. Its progress hint can arrive after the frame.
        let expected_resume = if revision == 1 {
            1
        } else {
            self.last_resume.unwrap().resume_revision.get()
        } + count as u64;
        let rows = timeout(COVERED_LIVENESS_BUDGET, async {
            let mut rows = self.consume();
            while rows.len() < count
                || self
                    .last_resume
                    .is_none_or(|progress| progress.resume_revision.get() < expected_resume)
            {
                sleep(Duration::from_millis(1)).await;
                rows.extend(self.consume());
            }
            rows
        })
        .await
        .unwrap();
        assert_eq!(rows.len(), count);
        assert!(
            rows.iter()
                .all(|row| row.generation == self.request.generation
                    && row.node_execution == self.request.node_execution)
        );
        assert_eq!(
            rows[0].event,
            ObservationEvent::Fact {
                source_revision: (revision > 1).then_some(revision),
                fact: ObservationFact::Status(self.status(revision)),
            }
        );
        if revision == 1 {
            assert_eq!(
                rows[1].event,
                ObservationEvent::Fact {
                    source_revision: None,
                    fact: ObservationFact::CatchUpComplete {
                        generation: self.request.generation.get(),
                        initial_cut: revision
                    },
                }
            );
        }
        assert_eq!(rows[count - 1].event, bookmark(self.f.key, revision));
        let snapshot = self.snapshot();
        assert!(snapshot.had_liveness && !snapshot.closed && !snapshot.reading_paused);
        // reserve_read brackets even an immediately available credit with
        // pause/resume. Observe actual capacity waits separately and bound
        // the recorded interval by the last bookmark and the next preread.
        let resume = self.last_resume.unwrap();
        assert_eq!(resume.generation, self.request.generation);
        assert_eq!(snapshot.resume_revision, expected_resume);
        assert_eq!(resume.resume_revision.get(), expected_resume);
        assert!(!self.f.bank.state.lock().unwrap().read_waited_for_capacity);
        assert!(
            snapshot.pauses.paused
                <= resume
                    .resumed_at
                    .saturating_duration_since(snapshot.last_liveness_at)
        );
        assert_eq!(snapshot.last_liveness_at, rows[count - 1].received_at);
        assert_eq!(
            self.driver.core.next_deadline(),
            Some(
                snapshot
                    .last_liveness_at
                    .saturating_add(COVERED_LIVENESS_BUDGET)
            )
        );
        assert!(self.driver.timer(self.f.clock.now()).is_empty());
        assert_eq!(*self.job.result.lock().unwrap(), None);
    }

    async fn retire(&mut self) {
        let generation = self.request.generation;
        self.source.close_generation(generation).unwrap();
        timeout(
            WATCHDOG,
            poll_fn(|cx| self.job.role.poll_shared_completion(cx)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            *self.job.result.lock().unwrap(),
            Some(SubscriptionEnd::CoreClosed)
        );
        assert!(self.consume().is_empty());
        self.f.clear_progress_debts_after_publishers_exit();
        retire_actual_work(&self.f, &self.job);
        assert!(Arc::ptr_eq(
            &self.source.reap_generation(generation).unwrap(),
            &self.request
        ));
    }

    async fn finish(mut self) {
        self.retire().await;
        let child = self.source.scope().unwrap();
        self.source.close_new_jobs();
        self.source.close_after_jobs().unwrap();
        timeout(WATCHDOG, child.wait_released()).await.unwrap();
        drop((child, self.source, self.job));
        self.f.finish();
    }
}

#[test]
fn existing_and_new_streams_keep_applying_beyond_the_silence_budget_with_data_frozen() {
    exercise(async |role| {
        let mut existing = Live::open(role, 0, 0, None).await;
        role.peer.publish_covered_batch(0, existing.batch(1));
        existing.receive(1).await;

        let frozen = Frozen::enter(role.calls.handle());
        let started = Instant::now();
        let mut new = Live::open(role, 1, 0, None).await;
        for revision in 1..=12 {
            role.peer
                .publish_covered_batch(0, existing.batch(revision + 1));
            role.peer.publish_covered_batch(1, new.batch(revision));
            tokio::join!(existing.receive(revision + 1), new.receive(revision));
            if revision < 12 {
                sleep(COVERED_LIVENESS_BUDGET / 10).await;
            }
        }
        let elapsed = started.elapsed();
        assert!(elapsed > COVERED_LIVENESS_BUDGET);
        assert_eq!(role.peer.subscription_requests().len(), 2);
        assert_eq!(role.peer.open_covered_subscriptions(), 2);
        assert!(role.peer.applied_requests().is_empty());
        eprintln!(
            "data_stall={elapsed:?} live_streams=2 generations={:?}/{:?} applied=1..13/0..12 reopens=0",
            existing.request.generation, new.request.generation,
        );
        frozen.release().await;
        existing.finish().await;
        new.finish().await;
    });
}

async fn control_probes(role: &Role, target: NodeExecutionRef) {
    // Match the default discovery interval from server app_config.rs. The
    // control send uses its actual encoded operation's own wait cap.
    let interval = Duration::from_secs(1);
    let worker = role.peer.expect_control_probes(&role.calls, target);
    let address = worker.control_endpoint().rpc_endpoint().clone();
    let generation = HeartbeatChannelGeneration::new();
    role.calls.register_heartbeat_channel(&address, &generation);
    let client = Client::for_backend(worker.clone(), role.calls.clone());
    let abort = AbortNodeExecution::new(
        novarocks_execution_types::testkit::task_operation_id(),
        target,
        AbortCause::QueryFailed,
    );
    let intent = OperationIntent::AbortNodeExecution(abort);
    let sent = wire::SentOperation::from(&intent);
    let batch = wire::encode_apply_batch(&[intent], role.calls.transport_budget()).unwrap();
    let budget = batch.deadline;
    let calls = role.calls.clone();
    let begin = Instant::now();
    let heartbeat_job = role.calls.control_executor().spawn_owned(async move {
        let reply = heartbeat(
            &calls,
            address,
            generation,
            interval,
            worker.node_version(),
            false,
        )
        .await;
        let HeartbeatOutcome::Ok { descriptor, .. } = reply.outcome.expect("local heartbeat")
        else {
            panic!("missing heartbeat reply during status catch-up");
        };
        assert_eq!(descriptor, worker);
        Instant::now()
    });
    let abort_job = role.calls.control_executor().spawn_owned(async move {
        let deadline = tokio::time::Instant::from_std(begin + budget);
        let call = client
            .ready_apply(wire::apply_method(true), deadline)
            .await
            .unwrap();
        let response = call
            .submit(batch.request, batch.items, deadline, || {})
            .await
            .unwrap();
        let mut receipts = response.project(&[sent]);
        assert_eq!(receipts.len(), 1);
        let result = wire::project_receipt(receipts.pop().unwrap());
        assert!(!result.reply_contract_violation);
        let receipt = result.acknowledgement;
        assert_eq!(receipt.operation_id(), abort.envelope().operation_id());
        assert_eq!(receipt.worker_outcome(), Some(OperationOutcome::Accepted));
        assert!(matches!(receipt.payload(), AckPayload::NodeExecution(ack)
            if ack.node_execution() == target && ack.state() == NodeExecutionState::Aborting));
        Instant::now()
    });
    let (heartbeat_reply, abort_reply) = tokio::join!(heartbeat_job, abort_job);
    let (heartbeat_at, abort_at) = role.peer.control_arrivals();
    for (kind, arrived, replied, deadline) in [
        (
            "heartbeat",
            heartbeat_at,
            heartbeat_reply.unwrap(),
            interval,
        ),
        ("abort", abort_at, abort_reply.unwrap(), budget),
    ] {
        eprintln!(
            "control={kind} peer_arrival={:?} reply={:?} budget={deadline:?}",
            arrived.duration_since(begin),
            replied.duration_since(begin)
        );
        assert!(begin <= arrived && arrived <= replied && replied <= begin + deadline);
    }
}

#[test]
fn simultaneous_full_scan_snapshots_preserve_bookmarks_heartbeat_and_abort() {
    exercise(async |role| {
        let mut streams = Vec::new();
        for index in 0..4 {
            streams.push(Live::open(role, index, MAX_SPLIT_PROGRESS_NODES, None).await);
        }
        // Distinct query on this worker. Its Abort must not invalidate one
        // of the very subscriptions that must still catch up.
        let first = streams[0].request.node_execution;
        let target = NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(29, 100), AttemptId::new(1).unwrap()).unwrap(),
            first.coordinator_process_id(),
            first.worker_process_id(),
        );
        let frames: Vec<_> = streams.iter().map(|stream| stream.batch(1)).collect();
        for (index, batch) in frames.iter().enumerate() {
            let bytes: Vec<_> = batch.iter().map(Message::encoded_len).collect();
            eprintln!("stream={index} scans={MAX_SPLIT_PROGRESS_NODES} frame_bytes={bytes:?}");
        }
        let start = Instant::now();
        for (index, batch) in frames.into_iter().enumerate() {
            role.peer.publish_covered_batch(index, batch);
        }
        let consumers =
            futures::future::join_all(streams.iter_mut().map(|stream| stream.receive(1)));
        tokio::join!(control_probes(role, target), consumers);
        assert_eq!(role.peer.subscription_requests().len(), streams.len());
        assert_eq!(role.peer.open_covered_subscriptions(), streams.len());
        eprintln!(
            "streams={} applied_prefix=0..1 total_elapsed={:?}",
            streams.len(),
            start.elapsed()
        );
        for stream in streams {
            stream.finish().await;
        }
    });
}

impl Live {
    async fn confirm_silence(&mut self) {
        let f = &self.f;
        let until = self.driver.core.next_deadline().unwrap();
        // No response bytes can reach the consumer while the proxy is held.
        // Wait for exactly the original active silence budget, excluding
        // only the already measured final preread of this generation.
        let credit_time = self.snapshot().pauses.paused;
        let active_until = until.saturating_add(credit_time);
        sleep(active_until.saturating_duration_since(f.clock.now())).await;
        let now = f.clock.now();
        assert!(now >= active_until);
        let actions = self.driver.timer(now);
        let [
            EffectBody::ConfirmReadState {
                node_execution,
                generation,
                token,
                requested_at,
            },
        ] = actions.as_slice()
        else {
            panic!("silence requires an original read confirmation: {actions:?}")
        };
        assert_eq!(
            (*node_execution, *generation),
            (f.key.node_execution, f.key.generation)
        );
        let mut result = f.confirmation();
        let id = f
            .input
            .confirm(f.key, *token, *requested_at, &mut result)
            .await
            .unwrap_or_else(|_| panic!("original confirmation must be available"));
        assert!(f.runtime.poll_one(Tick(1)).unwrap());
        let (envelope, input) = self.capture.lock().unwrap().pop().unwrap();
        assert_eq!(envelope.input, id);
        let AttemptInput::Executor(ExecutorFact::ReadState(snapshot)) = &input else {
            panic!("missing confirmation");
        };
        assert!(snapshot.had_liveness && !snapshot.closed && !snapshot.reading_paused);
        assert_eq!(snapshot.pauses.paused, credit_time);
        assert_eq!(
            snapshot.resume_revision,
            self.last_resume.unwrap().resume_revision.get()
        );
        assert!(
            snapshot
                .snapshot_at
                .saturating_duration_since(snapshot.last_liveness_at)
                .checked_sub(snapshot.pauses.paused)
                .unwrap()
                >= COVERED_LIVENESS_BUDGET
        );
        assert_eq!(
            snapshot.received_through_snapshot,
            ReceptionCoverage::Complete
        );
        assert_eq!(
            snapshot
                .last_liveness_at
                .saturating_add(COVERED_LIVENESS_BUDGET),
            until
        );
        let decisions = self.driver.input(f.clock.now(), envelope, input);
        f.runtime.retire_input(actor(), id).unwrap();
        result.close_after_exit().unwrap();
        // A single silent observation closes this stream, without reporting
        // Worker process loss or ending the attempt.
        assert!(
            matches!(decisions.as_slice(),
            [EffectBody::CloseSubscription { node_execution, generation }]
                if (*node_execution, *generation) == (f.key.node_execution, f.key.generation)),
            "{decisions:?}"
        );
    }

    async fn resume(&mut self, role: &Role, address: novarocks_cluster_types::RpcEndpoint) {
        let now = self.f.clock.now();
        let step = self.driver.synthetic(
            now,
            self.driver.sources.subscription,
            AttemptInput::Executor(ExecutorFact::SubscriptionExited {
                effect: self.opening,
                node_execution: self.request.node_execution,
                generation: self.request.generation,
            }),
        );
        let mut effects = self.driver.finish_round(now, step);
        if effects.is_empty() {
            let at = self.driver.core.next_deadline().unwrap();
            sleep(at.saturating_duration_since(self.f.clock.now())).await;
            effects = self.driver.timer(self.f.clock.now());
        }
        let [EffectBody::OpenSubscription(successor)] = effects.as_slice() else {
            panic!("the attempt should recover this stream: {effects:?}");
        };
        assert_eq!(successor.node_execution, self.request.node_execution);
        assert_eq!(
            successor.generation.get(),
            self.request.generation.get() + 1
        );
        assert_eq!(
            successor.resume, 1,
            "the withheld bookmark must not advance the cursor"
        );
        let client = Client::for_endpoint(
            address,
            novarocks_rpc_codec::rpc::RpcEndpointDomain::WorkerData,
            self.request.node_execution.worker_process_id(),
            role.calls.clone(),
        );
        self.request = successor.clone();
        self.last_resume = None;
        self.job =
            start_generation_on(&self.f, &self.source, successor.clone(), client, &role.host);
        self.wait_open(role, 1).await;
        eprintln!(
            "confirmed_silence={COVERED_LIVENESS_BUDGET:?} successor={} resume={}",
            successor.generation, successor.resume
        );
    }
}

#[test]
fn blocked_status_bytes_retire_the_stream_then_resume_at_the_applied_bookmark() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, copy},
        net::{TcpListener, TcpStream},
        sync::oneshot,
    };

    exercise(async |role| {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address =
            novarocks_cluster_types::RpcEndpoint::from_socket_addr(listener.local_addr().unwrap());
        let peer = role
            .peer
            .descriptor(key().node_execution.worker_process_id());
        let destination = peer.endpoint().rpc_endpoint().as_host_port();
        let (stop, stopped) = oneshot::channel();
        let (paused, pause) = oneshot::channel();
        let (blocked, proof) = oneshot::channel();
        let (retired, retirement) = oneshot::channel();
        let (done, finish) = oneshot::channel();
        // Physically stop forwarding the first H2 response. Both FE runtimes
        // and the peer stay scheduled, and the peer still sends revision 2.
        let proxy = tokio::spawn(async move {
            let (mut downstream, _) = listener.accept().await.unwrap();
            let mut upstream = TcpStream::connect(&destination).await.unwrap();
            let (mut requests, mut replies) = downstream.split();
            let (mut worker_replies, mut worker_requests) = upstream.split();
            let pause_response = async {
                let mut stopped = stopped;
                let mut buffer = [0; 8192];
                loop {
                    tokio::select! {
                        bytes = &mut stopped => {
                            let Ok(bytes) = bytes else { return };
                            let _ = paused.send(());
                            let mut original = vec![0; bytes];
                            worker_replies.read_exact(&mut original).await.unwrap();
                            let _ = blocked.send(());
                            if retirement.await.is_err() { return; }
                            // A closed stream does not retire its entire pooled
                            // channel. Restore its exact bytes and keep serving
                            // the successor on this same HTTP/2 connection.
                            replies.write_all(&original).await.unwrap();
                            copy(&mut worker_replies, &mut replies).await.unwrap();
                            return;
                        }
                        read = worker_replies.read(&mut buffer) => {
                            let bytes = read.unwrap();
                            assert_ne!(bytes, 0);
                            replies.write_all(&buffer[..bytes]).await.unwrap();
                        }
                    }
                }
            };
            tokio::select! {
                _ = finish => {},
                _ = pause_response => {},
                exit = copy(&mut requests, &mut worker_requests) => panic!("early exit: {exit:?}"),
            }
        });
        timeout(WATCHDOG, async {
            let mut stream = Live::open(role, 0, 0, Some(address.clone())).await;
            role.peer.publish_covered_batch(0, stream.batch(1));
            stream.receive(1).await;
            let withheld = stream.batch(2);
            stop.send(withheld.iter().map(Message::encoded_len).sum())
                .unwrap();
            pause.await.unwrap();
            role.peer.publish_covered_batch(0, withheld);
            proof.await.unwrap();
            stream.confirm_silence().await;
            stream.retire().await;
            assert_eq!(role.peer.subscription_requests().len(), 1);
            retired.send(()).unwrap();
            stream.resume(role, address).await;
            stream.finish().await;
            done.send(()).unwrap();
            proxy.await.unwrap();
        })
        .await
        .unwrap();
    });
}
