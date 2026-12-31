// SPDX-License-Identifier: Apache-2.0

//! Four simultaneous full status snapshots on the same coordination runtime as control traffic.

use crate::{
    coordination::supervision::tests::{Case, Retired, Rig},
    rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback},
};
use novarocks_attempt::input::{ObservationEvent, ObservationFact};
use novarocks_coordination::intent::{AckPayload, OperationIntent};
use novarocks_coordination::{HeartbeatOutcome, topology::HeartbeatChannelGeneration};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_coordinator_rpc::membership::heartbeat;
use novarocks_coordinator_rpc::transport::Client;
use novarocks_coordinator_rpc::wire;
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, AttemptId, MAX_SPLIT_PROGRESS_NODES, NodeExecutionRef,
    NodeExecutionState, OperationOutcome, PlanNodeId, QueryExecutionId, QueryId, SplitProgress,
};
use novarocks_result_types::RootOutputKind;
use novarocks_rpc_codec::TransportBudget;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{runtime::Builder, sync::mpsc, time::timeout};
const WATCHDOG: Duration = Duration::from_secs(15);
struct Role {
    calls: CoordinatorDataRuntime,
    peer: Loopback,
}

struct Live {
    execution: Case,
    peer: Loopback,
    progress: Arc<[SplitProgress]>,
    events: mpsc::UnboundedReceiver<ObservationEvent>,
}

impl Live {
    async fn open(rig: &mut Rig, peer: Loopback) -> Self {
        let scans: Box<[_]> = (1..=MAX_SPLIT_PROGRESS_NODES)
            .map(|n| PlanNodeId::new(n as i32).unwrap())
            .collect();
        let progress: Arc<[_]> = scans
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
        let execution = rig.status_query(&peer, scans).await;
        let (tx, events) = mpsc::unbounded_channel();
        execution.slot().slot.probe.applied.set(tx).unwrap();
        peer.enable_single_root_lifecycle(execution.root(), RootOutputKind::CountOnly);
        peer.defer_single_root_terminal().unwrap();
        peer.hold_initial_scan_snapshot(progress.clone());
        execution.launch();
        while !peer.initial_snapshot_ready() {
            tokio::task::yield_now().await;
        }
        Self {
            execution,
            peer,
            progress,
            events,
        }
    }

    async fn catch_up(&mut self) {
        // The writer emits each observation only after its application to
        // the original attempt. A wire read alone cannot satisfy this test.
        for ordinal in 0..3 {
            let event = self.events.recv().await.unwrap();
            let ObservationEvent::Fact { fact, .. } = event else {
                panic!("lost original stream")
            };
            match (ordinal, fact) {
                (0, ObservationFact::Status(status)) => {
                    assert_eq!(status.identity(), self.execution.root());
                    assert_eq!(status.split_progress(), &self.progress);
                }
                (1, ObservationFact::CatchUpComplete { initial_cut: 1, .. }) => {}
                (
                    2,
                    ObservationFact::Bookmark {
                        covered_prefix: 1,
                        source_cut: 1,
                        ..
                    },
                ) => {}
                (ordinal, _) => panic!("unexpected catch-up event at {ordinal}"),
            }
        }
        assert_eq!(self.peer.subscription_requests().len(), 1);
        assert_eq!(self.peer.open_covered_subscriptions(), 1);
    }
    async fn finish(mut self, rig: &mut Rig) {
        self.peer.publish_single_root_terminal(None).unwrap();
        self.execution.response().await.unwrap();
        rig.finish(self.execution, Retired::ByWriter).await;
        assert!(self.peer.single_root_release_observed());
        assert!(self.peer.settle().await);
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
    let client = Client::for_backend(worker.clone(), role.calls.calls.clone());
    let abort = AbortNodeExecution::new(
        novarocks_execution_types::testkit::task_operation_id(),
        target,
        AbortCause::QueryFailed,
        novarocks_execution_types::testkit::protocol_retention(),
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

    let (original, mut role) = peer.block_on(async {
        let original = CoordinatorDataRuntime::new_with_executors(
            data.handle().clone(),
            executor,
            TransportBudget::DEFAULT,
        );
        let role = Role {
            calls: original.clone(),
            peer: Loopback::start().await,
        };
        (original, role)
    });
    let peers = peer.block_on(async {
        let mut peers = Vec::new();
        for _ in 0..5 {
            peers.push(Loopback::start().await);
        }
        peers
    });
    control.block_on(async {
        timeout(WATCHDOG, catch_up_and_cancel(original, &role, peers))
            .await
            .unwrap();
        assert!(role.peer.settle().await);
    });
}

async fn catch_up_and_cancel(
    original: CoordinatorDataRuntime,
    role: &Role,
    mut peers: Vec<Loopback>,
) {
    use novarocks_coordination_types::QueryExecutionErrorKind;
    let mut rig = Rig::from_parts(original, peers.pop().unwrap());
    let mut streams = Vec::new();
    for peer in peers {
        streams.push(Live::open(&mut rig, peer).await);
    }
    assert_eq!(streams.len(), 4);
    let mut sibling = rig.start(None).await;
    rig.worker(&sibling);
    rig.peer.defer_single_root_first_reply().unwrap();
    rig.peer.close_original_stopped_roster_on_abort().unwrap();
    sibling.launch();
    while !rig.peer.single_root_first_reply_waiting() {
        tokio::task::yield_now().await;
    }
    let target = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(29, 100), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let begin = Instant::now();
    for stream in &streams {
        stream.peer.release_single_root_first_subscription();
    }
    let cancel = async {
        sibling.cancel();
        let error = sibling.response().await.unwrap_err();
        assert_eq!(error.kind(), QueryExecutionErrorKind::Cancelled);
        Instant::now()
    };
    let (_, at, _) = tokio::join!(
        control_probes(role, target),
        cancel,
        futures::future::join_all(streams.iter_mut().map(Live::catch_up))
    );
    eprintln!(
        "scans_per_writer={MAX_SPLIT_PROGRESS_NODES} sibling_cancel={:?}",
        at.duration_since(begin)
    );
    assert!(at <= begin + Duration::from_secs(1));
    rig.finish(sibling, Retired::ByWriter).await;
    assert!(rig.peer.single_root_abort_observed());
    for stream in streams {
        stream.finish(&mut rig).await;
    }
    rig.drain(false).await;
}
