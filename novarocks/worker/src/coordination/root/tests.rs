// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! The writer in these tests runs only when a test drives it, so every read
//! below completes without it.

use super::*;
use crate::{
    MonotonicInstant, WorkerDrainState, WorkerTaskControl,
    coordination::{
        message::RequestKind,
        worker_control::Front,
        writer::tests::{Fixture, node, task},
    },
};
use novarocks_execution::runtime::{
    execution_health::ExecutionHealth, query_memory::QueryMemoryBinding,
    task::io::RootResultWriteSpec,
};
use novarocks_execution_types::{
    StageId, TaskId, TaskState,
    root_result::{RootReadOutcome, RootResultData},
    testkit::task_operation_id,
};
use novarocks_result_types::{
    FrozenRootOutput, InternalResultDomain, RootOutputContract, RootProfileId,
};
use novarocks_worker_decisions::node_execution::{NodeExecutionAbortOrigin, NodeExecutionClose};
use std::{num::NonZeroU64, sync::atomic::Ordering, time::Duration};

const CLIENT_TIMEOUT: Duration = Duration::from_secs(30);

fn seconds(value: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(value))
}
fn channel(memory: Option<&QueryMemoryBinding>) -> Arc<RootResultChannel> {
    RootResultChannel::try_open_with_memory(
        RootResultWriteSpec {
            task: task(1),
            contract: Arc::new(RootOutputContract::new(
                RootProfileId::V1,
                FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1),
            )),
        },
        32 << 20,
        Arc::new(ExecutionHealth::default()),
        memory,
    )
    .unwrap()
}
fn publish(channel: &Arc<RootResultChannel>, body: &[u8], end: bool) {
    let mut segment = channel.try_segment().unwrap().unwrap();
    segment.output_at(0).unwrap()[..body.len()].copy_from_slice(body);
    channel.publish_segment(segment, body.len(), end).unwrap();
}
/// Publish the given segments, the last one with the End.
fn produce(channel: &Arc<RootResultChannel>, bodies: &[&[u8]]) {
    let producer = channel.start_producer().unwrap();
    for (index, body) in bodies.iter().enumerate() {
        let last = index + 1 == bodies.len();
        if last {
            channel.request_finish().unwrap();
        }
        publish(channel, body, last);
    }
    assert!(producer.finish_encoder().is_none());
}
fn read_for(
    task: TaskIdentity,
    wanted: Option<u64>,
    consumed: u64,
    wait: Duration,
) -> RootResultRead {
    RootResultRead::try_new(
        task,
        RootProfileId::V1,
        RootOutputKind::InternalFacts(InternalResultDomain::StatisticsArtifactV1),
        wanted.map(|sequence| NonZeroU64::new(sequence).unwrap()),
        consumed,
        wait,
    )
    .unwrap()
}
fn read(wanted: Option<u64>, consumed: u64) -> RootResultRead {
    read_for(task(1), wanted, consumed, Duration::from_millis(1))
}
fn data(delivery: &RootResultDelivery) -> &RootResultData {
    let RootReadOutcome::Data(data) = &delivery.reply().outcome else {
        panic!("expected Data, got {:?}", delivery.reply().outcome)
    };
    data
}
fn control(fixture: &Fixture) -> WorkerTaskControl {
    let (tx, _) = tokio::sync::mpsc::unbounded_channel();
    let inventory = tokio::sync::watch::channel(Default::default()).1;
    WorkerTaskControl::new(Arc::new(Front {
        backend: node().worker_process_id(),
        clock: fixture.clock.clone(),
        serving: Arc::new(WorkerDrainState::default()),
        routes: fixture.directory.reader(),
        tx,
        queue: fixture.pool.queue.clone(),
        workers: 1,
        requests: Default::default(),
        root_deliveries: Default::default(),
        inventory,
        wake: Arc::default(),
    }))
}
fn begin(
    control: &WorkerTaskControl,
    request: &RootResultRead,
) -> Result<WorkerRootRead, WorkerRootReadError> {
    control.begin_root_read(node(), task_operation_id(), seconds(200), request)
}
fn last_access(fixture: &Fixture) -> MonotonicInstant {
    fixture.writer.route.access.load()
}
async fn succeed(fixture: &mut Fixture) {
    fixture.host.finish();
    fixture.until(|writer| writer.business.is_empty()).await;
    let status = fixture
        .writer
        .route
        .published
        .binding(task(1))
        .unwrap()
        .snapshot()
        .unwrap()
        .status
        .state();
    assert_eq!(status, TaskState::Finished);
}

#[tokio::test(start_paused = true)]
async fn reads_and_acknowledgements_finish_while_the_node_writer_is_parked() {
    let root = channel(None);
    let mut fixture = Fixture::active_with(root.clone()).await;
    fixture.running().await;
    produce(&root, &[b"one", b"two"]);
    let control = control(&fixture);
    assert_eq!(fixture.writer.inbox.sender.snapshot().messages, 0);

    let first = begin(&control, &read(Some(1), 0)).unwrap();
    let first = first.read().await.unwrap();
    assert_eq!(data(&first).body().as_ref(), b"one");
    let second = begin(&control, &read(Some(2), 1)).unwrap();
    assert_eq!(second.apply_consumed().unwrap(), 1);
    let second = second.read().await.unwrap();
    assert_eq!(data(&second).body().as_ref(), b"two");
    assert!(data(&second).end_after_data().is_some());
    // Both positions are taken. A further read is asked to retry.
    assert!(matches!(
        begin(&control, &read(None, 3)),
        Err(WorkerRootReadError::Busy(_))
    ));
    drop(first);
    let end = begin(&control, &read(None, 3)).unwrap();
    assert_eq!(end.apply_consumed().unwrap(), 3);
    assert_eq!(
        end.read().await.unwrap().reply().outcome,
        RootReadOutcome::AckOnly
    );
    drop(second);
    assert_eq!(root.snapshot().consumed_through, 3);
    assert_eq!(
        fixture.writer.inbox.sender.snapshot().messages,
        0,
        "no read reaches the node writer"
    );
    // The Task's conclusion is independent of the acknowledged End.
    succeed(&mut fixture).await;
    fixture.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn node_release_leaves_a_held_response_to_its_transport() {
    let execution = node().query_execution_id();
    let query = execution.query_id();
    let manager = novarocks_memory::LocalMemoryManager::for_worker(32 << 20, 0, 32 << 20).unwrap();
    let scope = manager
        .open_query(
            novarocks_memory::ExternalRef::new(query.high() as u64, query.low() as u64),
            None,
        )
        .unwrap()
        .open_memory_context(
            &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            novarocks_memory::MemoryConsumer::Stage(task(1).stage_id().get()),
        )
        .unwrap();
    let memory = QueryMemoryBinding::for_worker_context(execution, &manager, scope).unwrap();
    let root = channel(Some(&memory));
    drop(memory);
    let mut fixture = Fixture::active_with(root.clone()).await;
    fixture.running().await;
    produce(&root, &[b"held", b"never read"]);
    succeed(&mut fixture).await;
    let control = control(&fixture);
    let held = begin(&control, &read(Some(1), 0)).unwrap();
    let (reply, position) = held.read().await.unwrap().into_parts();
    let deliveries = || control.try_execution_quiescence_snapshot().unwrap();
    assert_eq!(deliveries().root_deliveries, 1);
    assert_eq!(deliveries().root_channels, 1);

    let release = fixture.enqueue(task_operation_id(), RequestKind::Release, 200);
    fixture
        .until(|writer| {
            writer.release_published && writer.business.is_empty() && writer.cleanup.is_empty()
        })
        .await;
    assert!(release.await.is_ok());
    assert!(
        fixture
            .writer
            .route
            .published
            .retired
            .load(Ordering::Acquire)
    );
    assert!(fixture.writer.route.published.final_info.borrow().is_some());
    assert_eq!(deliveries().root_channels, 0);
    assert_eq!(deliveries().root_deliveries, 1);
    let RootReadOutcome::Data(held) = &reply.outcome else {
        panic!("expected Data")
    };
    assert_eq!(held.body().as_ref(), b"held");
    assert_eq!(root.queue_snapshot().1, 0, "the unread tail is gone");
    assert_eq!(manager.live_queries(), 1);

    drop(root);
    let host = fixture.host.clone();
    fixture.shutdown().await;
    drop(host);
    drop(position);
    assert_eq!(deliveries().root_deliveries, 1, "the body is still held");
    drop(reply);
    assert_eq!(deliveries().root_deliveries, 0);
    assert_eq!(manager.live_queries(), 0);
}

#[tokio::test(start_paused = true)]
async fn continued_reads_defer_abandonment_until_they_stop() {
    let mut fixture = Fixture::active_with(channel(None)).await;
    fixture.running().await;
    let control = control(&fixture);
    // There is no status subscription in this test.
    for _ in 0..5 {
        fixture
            .clock
            .advance(CLIENT_TIMEOUT - Duration::from_secs(1));
        let reply = begin(&control, &read(Some(1), 0)).unwrap().read().await;
        assert_eq!(reply.unwrap().reply().outcome, RootReadOutcome::NotReady);
        fixture.writer.turn().unwrap();
        assert!(fixture.writer.route.published.closed.get().is_none());
    }
    let stopped = last_access(&fixture);
    fixture
        .clock
        .advance(CLIENT_TIMEOUT - Duration::from_secs(1));
    fixture.writer.turn().unwrap();
    assert!(fixture.writer.route.published.closed.get().is_none());
    fixture.clock.advance(Duration::from_secs(1));
    fixture.writer.turn().unwrap();
    assert_eq!(last_access(&fixture), stopped);
    assert!(matches!(
        fixture.writer.route.published.closed.get(),
        Some(NodeExecutionClose::Abort(
            NodeExecutionAbortOrigin::LocalAbandonment
        ))
    ));
    fixture.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn deferred_reads_keep_a_preparing_task_from_being_abandoned() {
    let mut fixture = Fixture::active_with(channel(None)).await;
    let create = fixture.create(1, 200);
    fixture.writer.turn().unwrap();
    assert!(create.await.is_ok());
    fixture.host.entered.notified().await;
    let control = control(&fixture);
    for _ in 0..3 {
        fixture
            .clock
            .advance(CLIENT_TIMEOUT - Duration::from_secs(1));
        let refusal = begin(&control, &read(Some(1), 0)).err().unwrap();
        assert_eq!(refusal.deferral(), Some(RootReadDeferral::Preparing));
        assert_eq!(last_access(&fixture), control.now());
        fixture.writer.turn().unwrap();
        assert!(fixture.writer.route.published.closed.get().is_none());
    }
    fixture.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_long_poll_records_its_arrival_and_foreign_identities_record_nothing() {
    let mut fixture = Fixture::active_with(channel(None)).await;
    fixture.running().await;
    let control = control(&fixture);
    fixture.clock.advance(Duration::from_secs(5));
    let request = read_for(task(1), Some(1), 0, Duration::from_millis(500));
    let poll = begin(&control, &request).unwrap().read();
    tokio::pin!(poll);
    assert!(futures::poll!(&mut poll).is_pending());
    fixture.clock.advance(Duration::from_secs(7));
    assert_eq!(
        poll.await.unwrap().reply().outcome,
        RootReadOutcome::NotReady
    );
    assert_eq!(last_access(&fixture), seconds(5));

    let foreign_process = TaskIdentity::new(
        node().query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let foreign_execution = novarocks_execution_types::NodeExecutionRef::new(
        node().query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        node().worker_process_id(),
    );
    let foreign = read_for(foreign_process, Some(1), 0, Duration::from_millis(1));
    assert!(matches!(
        begin(&control, &foreign),
        Err(WorkerRootReadError::ForeignProcess)
    ));
    assert!(matches!(
        control.begin_task_root_read(task_operation_id(), seconds(200), &foreign),
        Err(WorkerRootReadError::ForeignProcess)
    ));
    assert!(matches!(
        control.begin_root_read(
            foreign_execution,
            task_operation_id(),
            seconds(200),
            &read(Some(1), 0),
        ),
        Err(WorkerRootReadError::UnknownNodeExecution)
    ));
    assert_eq!(last_access(&fixture), seconds(5));
    // The adapter's arrival wins over the time this lookup ran.
    drop(
        control
            .at_arrival(seconds(9))
            .begin_root_read(node(), task_operation_id(), seconds(200), &read(Some(1), 0))
            .unwrap(),
    );
    assert_eq!(last_access(&fixture), seconds(9));
    fixture.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_read_that_loses_to_the_seal_gets_the_sealed_prefix_before_and_after_removal() {
    let root = channel(None);
    let mut fixture = Fixture::active_with(root.clone()).await;
    fixture.running().await;
    produce(&root, &[b"one", b"two"]);
    let control = control(&fixture);
    let first = begin(&control, &read(Some(1), 0)).unwrap().read().await;
    drop(first.unwrap());
    let ack = begin(&control, &read(None, 1)).unwrap();
    assert_eq!(ack.apply_consumed().unwrap(), 1);
    drop(ack);
    // One read is already waiting, the other found the channel before the
    // seal and asks after it.
    let request = read_for(task(1), Some(3), 1, Duration::from_secs(1));
    let waiting = begin(&control, &request).unwrap().read();
    tokio::pin!(waiting);
    let late = begin(&control, &read(Some(2), 1)).unwrap();
    let abort = fixture.abort();
    fixture.writer.turn().unwrap();
    assert!(abort.await.is_ok());
    for reply in [waiting.await.unwrap(), late.read().await.unwrap()] {
        assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
        assert_eq!(reply.reply().accepted_consumed, 1);
    }
    let answer = |request| begin(&control, &request).err().unwrap().closed_frontier();
    assert_eq!(answer(read(Some(2), 1)), Some(1));
    fixture.until(|writer| writer.release_published).await;
    assert_eq!(answer(read(Some(2), 1)), Some(1));
    // The terminal information expires.
    fixture.clock.advance(Duration::from_secs(61));
    fixture
        .until(|writer| writer.removing && writer.business.is_empty() && writer.cleanup.is_empty())
        .await;
    assert_eq!(answer(read(Some(2), 1)), Some(1));
    assert_eq!(answer(read(Some(3), 2)), Some(1));
    fixture.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn retained_segments_stay_readable_long_after_the_task_finished() {
    let root = channel(None);
    let mut fixture = Fixture::active_with(root.clone()).await;
    fixture.running().await;
    produce(&root, &[b"kept"]);
    succeed(&mut fixture).await;
    let control = control(&fixture);
    for _ in 0..6 {
        // Three information horizons pass in all. Only reads arrive.
        fixture
            .clock
            .advance(CLIENT_TIMEOUT - Duration::from_secs(1));
        let reply = begin(&control, &read(Some(1), 0)).unwrap().read().await;
        let reply = reply.unwrap();
        assert_eq!(data(&reply).body().as_ref(), b"kept");
        assert_eq!(reply.reply().accepted_consumed, 0);
        fixture.writer.turn().unwrap();
        assert!(fixture.writer.route.published.closed.get().is_none());
    }
    let ack = begin(&control, &read(None, 2)).unwrap().read().await;
    assert_eq!(ack.unwrap().reply().outcome, RootReadOutcome::AckOnly);
    fixture.shutdown().await;
}

/// Retiring an acknowledged segment notifies its writer, and that callback may
/// close the node. The same read must then report the applied frontier.
#[tokio::test]
async fn a_seal_during_acknowledgement_reports_the_applied_frontier() {
    let root = channel(None);
    let roots = Arc::new(RootCustody::default());
    let deliveries = RootDeliveries::default();
    assert!(roots.adopt(root.clone()).unwrap().is_none());
    // The next segment is not there yet, so the read asks again after the ACK.
    let _producer = root.start_producer().unwrap();
    publish(&root, b"one", false);
    let first = roots.begin(&read(Some(1), 0), None, &deliveries).unwrap();
    drop(first.read().await.unwrap());
    let sealing = roots.clone();
    let subscription = root.writable_observable().subscribe(Arc::new(move || {
        for seal in sealing.seal(RootRetentionClose::NodeExecutionReleased) {
            seal.finish();
        }
    }));
    let original = roots.begin(&read(Some(2), 1), None, &deliveries).unwrap();
    let reply = original.read().await.unwrap();
    assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
    assert_eq!(reply.reply().accepted_consumed, 1);
    drop(subscription);
    roots.retire();
    assert_eq!(deliveries.live(), 1);
    drop(reply);
    assert_eq!(deliveries.live(), 0);
}
