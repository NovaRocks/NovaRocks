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

use super::*;
use crate::data::tests::{node, task};
use novarocks_execution::runtime::{
    query_memory::QueryMemoryBinding, task::io::RootResultWriteSpec,
};
use novarocks_execution_types::root_result::{RootReadOutcome, RootResultData};
use novarocks_result_types::{FrozenRootOutput, InternalResultDomain, RootOutputContract};
use std::{num::NonZeroU64, time::Duration};
fn channel(memory: Option<&QueryMemoryBinding>) -> Arc<RootResultChannel> {
    channel_with(32 << 20, memory)
}
fn channel_with(watermark: usize, memory: Option<&QueryMemoryBinding>) -> Arc<RootResultChannel> {
    RootResultChannel::try_open_with_memory(
        RootResultWriteSpec {
            task: task(1),
            contract: Arc::new(RootOutputContract::new(
                RootProfileId::V1,
                FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1),
            )),
        },
        watermark,
        memory,
    )
    .unwrap()
}
/// One segment, or the last one together with the End. Tests that need two
/// segments read the first one before they publish the second.
fn publish(channel: &RootResultChannel, body: &[u8], end: bool) {
    channel
        .publish(&mut body.to_vec(), end.then_some(1))
        .unwrap();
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

#[derive(Default)]
struct Reader {
    roots: RootCustody,
    deliveries: RootDeliveries,
}
impl Reader {
    fn new(root: Arc<RootResultChannel>) -> Self {
        let reader = Self::default();
        assert!(reader.roots.adopt(root).unwrap().is_none());
        reader
    }
    fn seal(&self, reason: RootRetentionClose) {
        for seal in self.roots.seal(reason) {
            (seal.finish)();
        }
    }
}
fn begin(reader: &Reader, request: &RootResultRead) -> Result<WorkerRootRead, WorkerRootReadError> {
    reader.roots.begin(request, None, &reader.deliveries)
}
#[test]
fn a_missing_channel_defers_only_for_an_uninstalled_nonterminal_task() {
    use WorkerRootReadErrorKind::{NoRoot, TaskNotReady, UnknownTask};
    use novarocks_execution_types::TaskState;

    let reader = Reader::default();
    let request = read(Some(1), 0);
    let refusal = |status| {
        reader
            .roots
            .begin(&request, status, &reader.deliveries)
            .err()
            .expect("no channel installed")
            .kind()
    };
    assert_eq!(refusal(None), UnknownTask);
    for (state, installed, expected) in [
        (TaskState::Planned, false, TaskNotReady),
        (TaskState::Planned, true, NoRoot),
        (TaskState::Failed, false, NoRoot),
        (TaskState::Finished, true, NoRoot),
    ] {
        assert_eq!(refusal(Some(RootTaskStatus { installed, state })), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn reads_and_acknowledgements_use_the_original_channel_and_busy_ack_does_not_advance() {
    let root = channel(None);
    let control = Reader::new(root.clone());
    publish(&root, b"one", false);

    let first = begin(&control, &read(Some(1), 0)).unwrap();
    let first = first.read().await.unwrap();
    assert_eq!(data(&first).body().as_ref(), b"one");
    publish(&root, b"two", true);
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
    assert_eq!(root.snapshot().consumed_through, 1);
    drop(first);
    let end = begin(&control, &read(None, 3)).unwrap();
    assert_eq!(end.apply_consumed().unwrap(), 3);
    assert_eq!(
        end.read().await.unwrap().reply().outcome,
        RootReadOutcome::AckOnly
    );
    drop(second);
    assert_eq!(root.snapshot().consumed_through, 3);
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
    let control = Reader::new(root.clone());
    publish(&root, b"held", false);
    let held = begin(&control, &read(Some(1), 0)).unwrap();
    let (reply, position) = held.read().await.unwrap().into_parts();
    publish(&root, b"never read", true);
    let channels = || control.roots.try_snapshot(|_| Some(true)).unwrap().channels;
    assert_eq!(channels(), 1);
    assert_eq!(control.deliveries.live(), 1);
    control.seal(RootRetentionClose::NodeExecutionReleased);
    control.roots.retire();
    assert_eq!(channels(), 0);
    assert_eq!(control.deliveries.live(), 1);
    let RootReadOutcome::Data(held) = &reply.outcome else {
        panic!("expected Data")
    };
    assert_eq!(held.body().as_ref(), b"held");
    assert_eq!(root.queue_snapshot().1, 0, "the unread tail is gone");
    assert_eq!(manager.live_queries(), 1);

    drop(root);
    drop(position);
    assert_eq!(control.deliveries.live(), 1, "the body is still held");
    drop(reply);
    assert_eq!(control.deliveries.live(), 0);
    assert_eq!(manager.live_queries(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_read_that_loses_to_the_seal_gets_the_sealed_prefix_before_and_after_removal() {
    let root = channel(None);
    let control = Reader::new(root.clone());
    publish(&root, b"one", false);
    let first = begin(&control, &read(Some(1), 0)).unwrap().read().await;
    drop(first.unwrap());
    publish(&root, b"two", true);
    let ack = begin(&control, &read(None, 1)).unwrap();
    assert_eq!(ack.apply_consumed().unwrap(), 1);
    drop(ack);
    // One read is already waiting, the other found the channel before the
    // seal and asks after it.
    let request = read_for(task(1), Some(3), 1, Duration::from_secs(1));
    let waiting = begin(&control, &request).unwrap().read();
    tokio::pin!(waiting);
    let late = begin(&control, &read(Some(2), 1)).unwrap();
    control.seal(RootRetentionClose::NodeExecutionAborted);
    for reply in [waiting.await.unwrap(), late.read().await.unwrap()] {
        assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
        assert_eq!(reply.reply().accepted_consumed, 1);
    }
    let answer = |request| begin(&control, &request).err().unwrap().closed_frontier();
    assert_eq!(answer(read(Some(2), 1)), Some(1));
    control.roots.retire();
    assert_eq!(answer(read(Some(2), 1)), Some(1));
    assert_eq!(answer(read(Some(3), 2)), Some(1));
}

#[tokio::test(start_paused = true)]
async fn retained_segments_stay_readable_until_acknowledged() {
    let root = channel(None);
    let control = Reader::new(root.clone());
    publish(&root, b"kept", true);
    for _ in 0..6 {
        tokio::time::advance(Duration::from_secs(29)).await;
        let reply = begin(&control, &read(Some(1), 0)).unwrap().read().await;
        let reply = reply.unwrap();
        assert_eq!(data(&reply).body().as_ref(), b"kept");
        assert_eq!(reply.reply().accepted_consumed, 0);
    }
    let ack = begin(&control, &read(None, 2)).unwrap().read().await;
    assert_eq!(ack.unwrap().reply().outcome, RootReadOutcome::AckOnly);
}

/// Retiring an acknowledged segment notifies its writer, and that callback may
/// close the node. The same read must then report the applied frontier.
#[tokio::test]
async fn a_seal_during_acknowledgement_reports_the_applied_frontier() {
    let root = channel_with(1, None);
    let roots = Arc::new(RootCustody::default());
    let deliveries = RootDeliveries::default();
    assert!(roots.adopt(root.clone()).unwrap().is_none());
    publish(&root, b"one", false);
    let first = roots.begin(&read(Some(1), 0), None, &deliveries).unwrap();
    drop(first.read().await.unwrap());
    assert!(!root.below_watermark());
    let sealing = roots.clone();
    let subscription = root.writable_observable().subscribe(Arc::new(move || {
        for seal in sealing.seal(RootRetentionClose::NodeExecutionReleased) {
            (seal.finish)();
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
