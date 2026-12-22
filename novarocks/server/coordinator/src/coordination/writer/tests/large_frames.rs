// SPDX-License-Identifier: Apache-2.0

//! Four simultaneous full status snapshots on the same coordination runtime as control traffic.

use super::{
    ExecutorFact, Inbox, Message as Input, Reception,
    fixtures::{Logical, Script},
};
use crate::{
    rpc::{
        data_runtime::{CoordinatorDataRuntime, HeartbeatChannelGeneration},
        task_transport::{tests::Loopback, wire},
        transport::{Client, heartbeat},
    },
    task_execution::{
        clock::ProcessMonotonicClock,
        intent::{AckPayload, OperationIntent},
        subscription::read_record::{FrameContent, SubscriptionEvent},
        tests::start,
    },
};
use novarocks_attempt::{
    effect::EffectBody,
    input::{ObservationEvent, ObservationFact},
    observation::SubscriptionRequest,
};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_coordination_types::{AttemptActivationIdentity, MonotonicClock};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, AttemptId, MAX_SPLIT_PROGRESS_NODES, NodeExecutionRef,
    NodeExecutionState, OperationOutcome, PlanNodeId, QueryExecutionId, QueryId, SplitProgress,
    TaskIdentity, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
};
use novarocks_proto::novarocks as proto;
use novarocks_query::api::HeartbeatOutcome;
use novarocks_rpc_codec::{
    TransportBudget,
    operation::{
        CoveredCatchUpComplete, CoveredObservationBookmark, CoveredStatusStreamEvent,
        CoveredStatusStreamFact, encode_revision_status_event,
    },
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{runtime::Builder, time::timeout};

const WATCHDOG: Duration = Duration::from_secs(15);
struct Role {
    calls: CoordinatorDataRuntime,
    peer: Loopback,
}
struct Live {
    script: Script,
    request: Arc<SubscriptionRequest>,
    root: TaskIdentity,
    scans: Box<[PlanNodeId]>,
    inbox: Inbox,
    reception: Arc<Reception>,
    clock: Arc<ProcessMonotonicClock>,
    job: tokio::task::JoinHandle<()>,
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
    async fn open(role: &Role, index: usize, nodes: usize) -> Self {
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
        let script = Script::new(start);
        let (id, request) = script
            .effects
            .iter()
            .find_map(|effect| match &effect.body {
                EffectBody::OpenSubscription(r) => Some((effect.id, r.clone())),
                _ => None,
            })
            .unwrap();
        let inbox = Inbox::default();
        let sender = inbox.sender.clone();
        let clock = Arc::new(ProcessMonotonicClock::new());
        let reception = Reception::new(clock.clone(), move |e| sender.emit(Input::Subscription(e)));
        let client = Client::for_backend(
            role.peer.descriptor(node.worker_process_id()),
            role.calls.clone(),
        );
        role.peer.expect_covered_frames_then_hold(Vec::new());
        let reader = reception.prepare(id, &request);
        let job = role
            .calls
            .control_executor()
            .spawn_owned(reader.run(client));
        while role.peer.open_covered_subscriptions() <= index {
            tokio::task::yield_now().await;
        }
        Self {
            script,
            request,
            root,
            scans,
            inbox,
            reception,
            clock,
            job,
        }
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
        let mut frames = 0;
        let key = self.script.stream(self.root);
        while frames < 3 {
            self.inbox.ready().await;
            self.inbox.mark_batch();
            while let Some(Input::Subscription(event)) = self.inbox.next_in_batch() {
                self.script.now = self.clock.now();
                match event {
                    SubscriptionEvent::Progress(phase) => {
                        self.script.fact(ExecutorFact::SubscriptionProgress(phase))
                    }
                    SubscriptionEvent::Position(key) => self.inbox.position(key),
                    SubscriptionEvent::Content(frame) => self.inbox.fill(frame),
                    SubscriptionEvent::RootControl(_) => unreachable!(),
                }
                while let Some(received) = self.inbox.next_received() {
                    let super::super::super::message::Received::Frame(frame) = received else {
                        unreachable!()
                    };
                    let FrameContent::Observation {
                        observation,
                        permit: Some(permit),
                        ..
                    } = *frame
                    else {
                        panic!("lost reader")
                    };
                    match &observation.event {
                        ObservationEvent::Fact {
                            fact: ObservationFact::Status(_),
                            ..
                        } => assert_eq!(frames, 0),
                        ObservationEvent::Fact {
                            fact: ObservationFact::CatchUpComplete { initial_cut, .. },
                            ..
                        } => assert_eq!((*initial_cut, frames), (revision, 1)),
                        ObservationEvent::Fact {
                            fact: ObservationFact::Bookmark { covered_prefix, .. },
                            ..
                        } => assert_eq!((*covered_prefix, frames), (revision, 2)),
                        other => panic!("unexpected subscription event: {other:?}"),
                    }
                    self.script.frame(observation);
                    self.script.drive();
                    assert!(self.script.terminal().is_none(), "{:?}", self.script.ports);
                    self.script.now = self.clock.now();
                    self.script
                        .fact(ExecutorFact::ReadProgress(self.reception.resume(key)));
                    self.script.drive();
                    permit.release();
                    frames += 1;
                }
            }
        }
    }
    async fn finish(self) {
        self.reception.close_all();
        self.job.await.unwrap();
    }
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
fn simultaneous_full_scan_snapshots_preserve_bookmarks_heartbeat_abort_and_sibling_cancellation() {
    let runtime = || {
        Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    };
    let data = runtime();
    let control = runtime();
    let peer = runtime();
    let executor = CoordinationExecutor::for_test(control.handle().clone()).transport();
    peer.block_on(async {
        let mut role = Role {
            calls: CoordinatorDataRuntime::new_with_executors(
                data.handle().clone(),
                executor,
                TransportBudget::DEFAULT,
            ),
            peer: Loopback::start().await,
        };
        timeout(WATCHDOG, async {
            let role = &role;
            let mut streams = Vec::new();
            for index in 0..4 {
                streams.push(Live::open(role, index, MAX_SPLIT_PROGRESS_NODES).await);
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
                let bytes: Vec<_> = batch.iter().map(prost::Message::encoded_len).collect();
                eprintln!("stream={index} scans={MAX_SPLIT_PROGRESS_NODES} frame_bytes={bytes:?}");
            }
            let start = Instant::now();
            let mut reads = Vec::new();
            for (index, (mut stream, batch)) in streams.into_iter().zip(frames).enumerate() {
                role.peer.publish_covered_batch(index, batch);
                reads.push(role.calls.control_executor().spawn_owned(async move {
                    stream.receive(1).await;
                    stream
                }));
            }
            let sibling = role.calls.control_executor().spawn_owned(async move {
                let mut logical = Logical::new(false);
                logical.cancel();
                assert!(logical.core.facts().failure().is_some());
                Instant::now()
            });
            let (_, cancelled, done) = tokio::join!(
                control_probes(role, target),
                sibling,
                futures::future::join_all(reads)
            );
            assert!(cancelled.unwrap() <= start + Duration::from_secs(1));
            assert_eq!(role.peer.subscription_requests().len(), 4);
            assert_eq!(role.peer.open_covered_subscriptions(), 4);
            for stream in done {
                stream.unwrap().finish().await;
            }
            role.peer.close_held_subscriptions();
        })
        .await
        .unwrap();
        let until = Instant::now() + WATCHDOG;
        role.calls.drain_original_apply_until(until).await.unwrap();
        role.calls.drain_original_rpc_until(until).await.unwrap();
        role.calls.shutdown_connector_io_until(until).await.unwrap();
        assert!(role.peer.settle().await);
    });
}
