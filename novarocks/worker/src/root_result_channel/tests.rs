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

mod window;
use super::*;
use novarocks_execution_types::TaskIdentity;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_result_types::{
    FrozenRootOutput, InternalResultDomain, RootOutputContract, RootProfileId,
};

use std::time::Duration;

#[test]
fn closed_channel_is_a_stop_observation_not_an_originating_task_failure() {
    use novarocks_execution_types::failure::{FailureClass, FailureEvidence, FailureProjection};
    let error = RootChannelError::Closed;
    let fact = error.failure_fact();
    assert_eq!(fact.class(), FailureClass::Control);
    assert_eq!(fact.evidence(), FailureEvidence::StopObservation);
    assert_eq!(fact.reason().code(), 46);
    assert_eq!(fact.resource(), None);
    assert_eq!(error.into_execution().failure_fact(), fact);
}

#[test]
fn ownership_snapshot_busy_poison_and_overflow_are_not_zero_usage() {
    let channel = channel(facts());
    let guard = channel.state.lock().unwrap();
    assert_eq!(channel.try_ownership_snapshot().unwrap(), None);
    drop(guard);
    let poison = Arc::clone(&channel);
    assert!(
        std::thread::spawn(move || {
            let _guard = poison.state.lock().unwrap();
            panic!("poison actual root channel");
        })
        .join()
        .is_err()
    );
    assert_eq!(
        channel.try_ownership_snapshot(),
        Err(RootOwnershipSnapshotError::ChannelPoisoned)
    );
    let mut saturated = RootOwnershipSnapshot {
        segments: usize::MAX,
        ..Default::default()
    };
    assert!(
        saturated
            .try_add(RootOwnershipSnapshot {
                segments: 1,
                ..Default::default()
            })
            .is_none()
    );
}

fn task() -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}
fn channel(output: FrozenRootOutput) -> Arc<RootResultChannel> {
    with_watermark(output, 32 << 20)
}
fn with_watermark(output: FrozenRootOutput, watermark: usize) -> Arc<RootResultChannel> {
    RootResultChannel::try_open(
        RootResultWriteSpec {
            task: task(),
            contract: Arc::new(RootOutputContract::new(RootProfileId::V1, output)),
        },
        watermark,
    )
    .unwrap()
}

fn facts() -> FrozenRootOutput {
    FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1)
}
fn read(channel: &RootResultChannel, wanted: Option<u64>, consumed: u64) -> RootResultRead {
    RootResultRead::try_new(
        channel.spec.task,
        channel.spec.contract.profile(),
        channel.spec.contract.kind(),
        wanted.map(|n| NonZeroU64::new(n).unwrap()),
        consumed,
        Duration::from_millis(1),
    )
    .unwrap()
}
/// `end` is the row total published together with the bytes.
fn publish(channel: &RootResultChannel, body: &[u8], end: Option<u64>) {
    channel.publish(&mut body.to_vec(), end).unwrap();
}
fn data(delivery: &RootResultDelivery) -> &RootResultData {
    let RootReadOutcome::Data(data) = &delivery.reply().outcome else {
        panic!("expected Data");
    };
    data
}
#[tokio::test]
async fn publication_wakes_a_waiting_read_but_not_the_sink() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    let writable = channel.writable_observable();
    let waiting = {
        let channel = Arc::clone(&channel);
        let spec = channel.spec();
        let patient = RootResultRead::try_new(
            spec.task,
            spec.contract.profile(),
            spec.contract.kind(),
            NonZeroU64::new(1),
            0,
            Duration::from_secs(1),
        )
        .unwrap();
        tokio::spawn(async move { channel.read(&patient).await })
    };
    tokio::task::yield_now().await;
    channel.publish(&mut b"abc".to_vec(), None).unwrap();
    let first = waiting.await.unwrap().unwrap();
    assert_eq!(data(&first).body().as_ref(), b"abc");
    drop(first);
    let published = writable.generation();
    channel.publish(&mut b"de".to_vec(), None).unwrap();
    assert_eq!(writable.generation(), published);
    channel.read(&read(&channel, None, 1)).await.unwrap();
    assert_ne!(writable.generation(), published, "an ACK frees the Sink");
    let acknowledged = writable.generation();
    channel.stop_production();
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert_ne!(writable.generation(), acknowledged, "a seal frees the Sink");
}

#[test]
fn an_extended_tail_accounts_its_actual_allocation_within_one_segment() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    let writable = channel.writable_observable().generation();
    let piece = vec![7_u8; 100 << 10];
    let mut expected = 0;
    for published in 1..=30_usize {
        let mut segment = piece.clone();
        channel.publish(&mut segment, None).unwrap();
        assert!(segment.is_empty());
        expected += piece.len();
        let (stream, queued) = channel.queue_snapshot();
        assert_eq!(stream.payload_bytes, expected);
        // Ten pieces of 100 KiB fit one segment.
        assert_eq!(stream.data_positions, published.div_ceil(10));
        assert!(queued >= expected);
        assert!(queued <= stream.data_positions * RootProfileV1::SEGMENT_BYTES);
    }
    assert_eq!(
        channel.writable_observable().generation(),
        writable,
        "the Sink is not interrupted by its own segments"
    );
}

#[tokio::test]
async fn immutable_replay_and_atomic_end_ignore_consumer_ack() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"abc", Some(7));
    let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let replay = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    assert_eq!(first.reply(), replay.reply());
    assert_eq!(data(&first).sequence().get(), 1);
    assert_eq!(data(&first).end_after_data().unwrap().sequence.get(), 2);
    assert_eq!(data(&first).end_after_data().unwrap().output_rows, 7);
    // Closing is legal without any final ACK.
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert_eq!(channel.snapshot().consumed_through, 0);
    assert_ne!(channel.deliveries(), 0);
    drop(first);
    drop(replay);
    assert_eq!(channel.deliveries(), 0);
    drop(channel);
}
#[tokio::test]
async fn applied_ack_survives_not_ready_and_lost_reply_with_backing_held() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"a", None);
    let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let alias = data(&first).body().clone();
    drop(first);
    let lost = channel.read(&read(&channel, Some(2), 1)).await.unwrap();
    assert_eq!(lost.reply().accepted_consumed, 1);
    assert_eq!(lost.reply().outcome, RootReadOutcome::NotReady);
    assert_eq!(channel.snapshot().data_positions, 0);
    assert_eq!(channel.deliveries(), 2, "an ACK is not physical release");
    assert_eq!(alias.as_ref(), b"a");
    drop(lost);
    let retry = channel.read(&read(&channel, Some(1), 1)).await.unwrap();
    assert_eq!(retry.reply().outcome, RootReadOutcome::Retired);
    assert_eq!(retry.reply().accepted_consumed, 1);
    drop(retry);
    drop(alias);
    assert_eq!(channel.deliveries(), 0);
}

fn saturated_after_one() -> Arc<RootResultChannel> {
    let channel = with_watermark(facts(), 1);
    channel.mark_node_execution_owned().unwrap();
    channel
}

#[tokio::test]
async fn fetch_ack_retires_backing_before_offering_next_payload() {
    let channel = saturated_after_one();
    publish(&channel, b"a", None);
    drop(channel.read(&read(&channel, Some(1), 0)).await.unwrap());
    let admitted = channel
        .begin_read(&read(&channel, Some(2), 1), &RootDeliveries::default())
        .unwrap();
    assert!(!channel.below_watermark());
    assert_eq!(channel.snapshot().consumed_through, 0);
    assert_eq!(admitted.apply_consumed().unwrap(), 1);
    assert_eq!(
        admitted.apply_consumed().unwrap(),
        1,
        "ACK replay is idempotent"
    );
    assert_eq!(channel.snapshot().data_positions, 0);
    assert_eq!(channel.deliveries(), 1);
    let reply = admitted.read().await.unwrap();
    assert_eq!(reply.reply().accepted_consumed, 1);
    assert_eq!(reply.reply().outcome, RootReadOutcome::NotReady);
    drop(reply);
    assert_eq!(channel.deliveries(), 0);
}

#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn root_queue_observes_data_and_actual_removal_once_on_both_ack_routes() {
    #[derive(Debug, Default)]
    struct Observer(Mutex<Vec<String>>);
    impl novarocks_execution::runtime::exchange::TestEventObserver for Observer {
        fn is_active(&self) -> bool {
            true
        }
        fn observe(&self, event: &str) {
            self.0.lock().unwrap().push(event.to_owned());
        }
    }
    for wanted in [None, Some(2)] {
        let channel = saturated_after_one();
        let observer = Arc::new(Observer::default());
        channel.observe_queue(observer.clone(), std::time::Instant::now());
        publish(&channel, b"a", None);
        publish(&channel, b"b", None);
        drop(channel.read(&read(&channel, Some(1), 0)).await.unwrap());
        let ack = read(&channel, wanted, 1);
        let admitted = channel
            .begin_read(&ack, &RootDeliveries::default())
            .unwrap();
        assert_eq!(admitted.apply_consumed().unwrap(), 1);
        drop(admitted.read().await.unwrap());
        drop(channel.read(&ack).await.unwrap());
        let events = observer.0.lock().unwrap();
        let log = events
            .iter()
            .filter(|line| line.starts_with(novarocks_observation_markers::ROOT_QUEUE_PROGRESS))
            .collect::<Vec<_>>();
        assert_eq!(log.len(), 3);
        assert!(log[0].contains("event=published sequence=1 accepted_consumed=0"));
        assert!(log[1].contains("event=extended sequence=1 accepted_consumed=0"));
        let route = if wanted.is_some() {
            "fetch_ack"
        } else {
            "ack_only"
        };
        assert!(log[2].contains(&format!("event={route} sequence=1 accepted_consumed=1")));
        assert_eq!(channel.snapshot().data_positions, 0);
    }
}

#[tokio::test]
async fn ack_reopens_the_queue_with_a_live_segment_alias() {
    let channel = saturated_after_one();
    publish(&channel, b"a", None);
    let offered = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let alias = data(&offered).body().clone();
    drop(offered);
    assert!(!channel.below_watermark());
    let admitted = channel
        .begin_read(&read(&channel, Some(2), 1), &RootDeliveries::default())
        .unwrap();
    assert_eq!(admitted.apply_consumed().unwrap(), 1);
    assert_eq!(channel.snapshot().data_positions, 0);
    assert_eq!(channel.queue_snapshot().1, 0);
    assert!(channel.below_watermark());
    assert_eq!(alias.as_ref(), b"a");
    drop(alias);
    assert_eq!(admitted.accepted_consumed(), 1);
    drop(admitted);
    assert_eq!(channel.deliveries(), 0);
}

#[tokio::test]
async fn seal_before_ack_preserves_the_applied_frontier() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"a", None);
    drop(channel.read(&read(&channel, Some(1), 0)).await.unwrap());
    let admitted = channel
        .begin_read(&read(&channel, None, 1), &RootDeliveries::default())
        .unwrap();
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert_eq!(admitted.apply_consumed(), Err(RootChannelError::Closed));
    assert_eq!(admitted.accepted_consumed(), 0);
    let reply = admitted.read().await.unwrap();
    assert_eq!(reply.reply().accepted_consumed, 0);
    assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
    drop(reply);
    assert_eq!(channel.deliveries(), 0);
}

#[test]
fn ack_pregrant_refuses_unoffered_data_without_retiring_it() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"a", None);
    let retained = channel.queue_snapshot().1;
    let admitted = channel
        .begin_read(&read(&channel, None, 1), &RootDeliveries::default())
        .unwrap();
    assert_eq!(
        admitted.apply_consumed(),
        Err(RootChannelError::Stream(
            StreamError::AcknowledgementBeyondOffered
        ))
    );
    assert_eq!(channel.snapshot().consumed_through, 0);
    assert_eq!(channel.snapshot().data_positions, 1);
    assert_eq!(channel.queue_snapshot().1, retained);
}
#[tokio::test]
async fn aliases_hold_delivery_positions_after_handler_and_ack() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"a", None);
    let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let alias = data(&first).body().clone();
    drop(first);
    drop(channel.read(&read(&channel, None, 1)).await.unwrap());
    publish(&channel, b"b", None);
    let second = channel.read(&read(&channel, Some(2), 1)).await.unwrap();
    let other_alias = data(&second).body().clone();
    drop(second);
    assert!(matches!(
        channel.read(&read(&channel, None, 2)).await,
        Err(RootChannelError::Capacity(_))
    ));
    assert_eq!(channel.deliveries(), 2);
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert_eq!(
        channel.try_ownership_snapshot().unwrap().unwrap().segments,
        0
    );
    assert_eq!(
        (alias.as_ref(), other_alias.as_ref()),
        (&b"a"[..], &b"b"[..])
    );
    assert_ne!(channel.deliveries(), 0);
    drop(alias);
    drop(other_alias);
    assert_eq!(channel.deliveries(), 0);
}
#[tokio::test]
async fn a_full_window_still_takes_a_standalone_end_and_rejects_bad_ack_gaps() {
    let channel = with_watermark(facts(), 2 * RootProfileV1::SEGMENT_BYTES);
    channel.mark_node_execution_owned().unwrap();
    let full = vec![7; RootProfileV1::SEGMENT_BYTES];
    publish(&channel, &full, None);
    publish(&channel, &full, None);
    assert!(!channel.below_watermark());
    assert!(matches!(
        channel.read(&read(&channel, Some(2), 0)).await,
        Err(RootChannelError::Stream(StreamError::OfferGap))
    ));
    assert!(matches!(
        channel.read(&read(&channel, None, 1)).await,
        Err(RootChannelError::Stream(
            StreamError::AcknowledgementBeyondOffered
        ))
    ));
    let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    assert!(data(&first).end_after_data().is_none());
    let second = channel.read(&read(&channel, Some(2), 0)).await.unwrap();
    assert!(data(&second).end_after_data().is_none());
    drop((first, second));
    // The offered tail can no longer carry End, and the window is full.
    publish(&channel, b"", Some(0));
    assert_eq!(channel.snapshot().end_sequence, Some(3));
    let end = channel.read(&read(&channel, Some(3), 2)).await.unwrap();
    assert!(matches!(
        end.reply().outcome,
        RootReadOutcome::End(RootResultEnd { output_rows: 0, .. })
    ));
}
#[tokio::test]
async fn node_execution_seal_wakes_long_poll_and_waits_actual_guard_exit() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    let request = RootResultRead::try_new(
        channel.spec.task,
        channel.spec.contract.profile(),
        channel.spec.contract.kind(),
        NonZeroU64::new(1),
        0,
        Duration::from_millis(1000),
    )
    .unwrap();
    let reader = Arc::clone(&channel);
    let job = tokio::spawn(async move { reader.read(&request).await.unwrap() });
    tokio::task::yield_now().await;
    assert_eq!(channel.deliveries(), 1);
    channel.close(RootRetentionClose::Abandoned);
    let delivery = tokio::time::timeout(Duration::from_millis(100), job)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        delivery.reply().outcome,
        RootReadOutcome::AwaitTerminalControl
    );
    assert_ne!(channel.deliveries(), 0);
    drop(delivery);
    assert_eq!(channel.deliveries(), 0);
}
#[tokio::test]
async fn provisional_channel_and_mismatched_kind_are_never_routes() {
    let channel = channel(facts());
    assert!(matches!(
        channel.read(&read(&channel, Some(1), 0)).await,
        Err(RootChannelError::Identity)
    ));
    channel.mark_node_execution_owned().unwrap();
    let mismatch = RootResultRead::try_new(
        channel.spec.task,
        RootProfileId::V1,
        RootOutputKind::CountOnly,
        NonZeroU64::new(1),
        0,
        Duration::from_millis(1),
    )
    .unwrap();
    assert!(matches!(
        channel.read(&mismatch).await,
        Err(RootChannelError::Identity)
    ));
    assert_eq!(channel.deliveries(), 0);
}

#[tokio::test]
async fn a_response_alias_outlives_its_channel_and_returns_both_positions() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"x", None);
    let deliveries = RootDeliveries::default();
    let delivery = channel
        .begin_read(&read(&channel, Some(1), 0), &deliveries)
        .unwrap()
        .read()
        .await
        .unwrap();
    let alias = data(&delivery).body().clone();
    drop(delivery);
    channel.close(RootRetentionClose::NodeExecutionReleased);
    let owner = Arc::downgrade(&channel);
    drop(channel);
    assert_eq!(owner.upgrade().unwrap().deliveries(), 1);
    assert_eq!(deliveries.live(), 1);
    assert_eq!(alias.as_ref(), b"x");
    drop(alias);
    assert!(owner.upgrade().is_none());
    assert_eq!(deliveries.live(), 0);
}

#[test]
fn repeated_seals_wake_the_waiters_once() {
    let channel = channel(facts());
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    channel
        .writable_observable()
        .add_observer(Arc::new(move || {
            counted.fetch_add(1, Ordering::AcqRel);
        }));
    let first = channel.seal_reads(RootRetentionClose::NodeExecutionReleased);
    let second = channel.seal_reads(RootRetentionClose::NodeExecutionAborted);
    assert_eq!(calls.load(Ordering::Acquire), 0, "a seal only detaches");
    channel.finish_seal(second);
    assert_eq!(calls.load(Ordering::Acquire), 0);
    channel.finish_seal(first);
    channel.close(RootRetentionClose::NodeExecutionAborted);
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(
        channel.state.lock().unwrap().closed,
        Some(RootRetentionClose::NodeExecutionReleased)
    );
}

#[tokio::test]
async fn ownership_snapshot_distinguishes_ack_from_last_alias() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"abc", Some(1));
    let offered = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let alias = data(&offered).body().clone();
    drop(offered);
    let snapshot = || channel.try_ownership_snapshot().unwrap().unwrap();
    let expected = RootOwnershipSnapshot {
        channels: 1,
        ends_published: 1,
        data_positions: 1,
        payload_bytes: 3,
        segments: 1,
        deliveries: 1,
        queued_bytes: 3,
        watermark_bytes: 32 << 20,
        ..Default::default()
    };
    assert_eq!(snapshot(), expected);
    // End has sequence 2; ACK-only retires logical Data and End together.
    drop(channel.read(&read(&channel, None, 2)).await.unwrap());
    let acknowledged = RootOwnershipSnapshot {
        ends_acknowledged: 1,
        data_positions: 0,
        payload_bytes: 0,
        segments: 0,
        queued_bytes: 0,
        ..expected
    };
    assert_eq!(snapshot(), acknowledged);
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert_eq!(
        snapshot(),
        RootOwnershipSnapshot {
            sealed: 1,
            ..acknowledged
        }
    );
    drop(alias);
    assert_eq!(snapshot().deliveries, 0);
}

#[tokio::test]
async fn count_only_output_carries_its_total_in_end_and_no_bytes() {
    for rows in [0, u64::MAX] {
        let channel = channel(FrozenRootOutput::CountOnly);
        channel.mark_node_execution_owned().unwrap();
        assert_eq!(
            channel.publish(&mut b"x".to_vec(), None),
            Err(RootChannelError::Payload)
        );
        publish(&channel, b"", Some(rows));
        let end = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        assert!(matches!(
            end.reply().outcome,
            RootReadOutcome::End(RootResultEnd { output_rows, .. }) if output_rows == rows
        ));
    }
}

#[tokio::test]
async fn nothing_follows_an_end_or_a_stopped_writer() {
    for ended in [true, false] {
        let channel = channel(facts());
        channel.mark_node_execution_owned().unwrap();
        publish(&channel, b"a", ended.then_some(1));
        if !ended {
            channel.stop_production();
        }
        let before = channel.snapshot();
        for end in [None, Some(2)] {
            let mut late = b"b".to_vec();
            assert_eq!(
                channel.publish(&mut late, end),
                Err(RootChannelError::Payload)
            );
            assert_eq!(late, b"b", "a refused segment stays with its writer");
        }
        assert_eq!(channel.snapshot(), before);
        // What was published stays readable.
        let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        assert_eq!(data(&first).body().as_ref(), b"a");
        assert_eq!(data(&first).end_after_data().is_some(), ended);
        drop(first);
        if !ended {
            let reply = channel.read(&read(&channel, Some(2), 1)).await.unwrap();
            assert_eq!(reply.reply().accepted_consumed, 1);
            assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
        }
    }
}

#[tokio::test]
async fn a_panicking_sink_observer_cannot_fail_an_ack_or_a_seal() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    channel
        .writable_observable()
        .add_observer(Arc::new(|| panic!("a broken Sink observer")));
    publish(&channel, b"a", None);
    drop(channel.read(&read(&channel, Some(1), 0)).await.unwrap());
    let ack = channel.read(&read(&channel, None, 1)).await.unwrap();
    assert_eq!(ack.reply().accepted_consumed, 1);
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert!(channel.is_closed());
}

#[test]
fn writer_side_refusals_keep_their_exact_facts() {
    use novarocks_execution_types::failure::{
        FailureClass, FailureProjection, RepresentationBoundary, domain,
    };
    let fact = RootChannelError::row_count(u64::MAX, 1)
        .into_execution()
        .failure_fact();
    assert_eq!(fact.class(), FailureClass::Representation);
    assert_eq!(fact.reason().domain(), domain::WORKER.get());
    assert_eq!(fact.reason().code(), 10);
    let extent = fact.representation().unwrap();
    assert_eq!(extent.required, None);
    assert_eq!(extent.extent_limit, Some(u64::MAX));
    assert_eq!(extent.boundary, RepresentationBoundary::MinimumUnit);
    assert_eq!(extent.representable_prefix, None);
    assert!(fact.resource().is_none());

    let refused = Vec::<u8>::new().try_reserve(usize::MAX).unwrap_err();
    let cause = RootChannelError::segment_backing(usize::MAX, refused);
    let fact = cause.failure_fact();
    assert_eq!(fact.class(), FailureClass::Resource);
    assert_eq!(fact.reason().code(), 38);
    assert_eq!(
        fact.resource().unwrap().requested,
        u64::try_from(usize::MAX).ok()
    );
    assert_eq!(fact.representation(), None);
    let mut source = std::error::Error::source(&cause);
    let mut kept = false;
    while let Some(error) = source {
        kept |= error.is::<std::collections::TryReserveError>();
        source = error.source();
    }
    assert!(kept, "the library's refusal remains the local source");
}
