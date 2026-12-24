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

fn notification_checkpoint(
    channel: &Arc<RootResultChannel>,
    point: RootNotificationTestPoint,
) -> (
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::SyncSender<()>,
) {
    let (entered, observed) = std::sync::mpsc::sync_channel(1);
    let (resume, released) = std::sync::mpsc::sync_channel(1);
    let released = Mutex::new(released);
    let once = AtomicBool::new(true);
    assert!(
        channel
            .physical
            .test_checkpoint
            .set(Arc::new(move |seen| {
                if seen == point && once.swap(false, Ordering::AcqRel) {
                    let _ = entered.send(());
                    let _ = released.lock().unwrap().recv();
                }
            }))
            .is_ok()
    );
    (observed, resume)
}

#[test]
fn last_producer_holder_exit_hands_off_before_a_zero_owner_snapshot() {
    let channel = channel(facts());
    let holder = channel.hold_producer().unwrap();
    channel.close(RootRetentionClose::NodeExecutionReleased);
    let (entered, resume) =
        notification_checkpoint(&channel, RootNotificationTestPoint::OwnerExitCommitted);
    let exit = std::thread::spawn(move || drop(holder));
    let observed = entered.recv_timeout(Duration::from_secs(5));
    let owners = channel.physical.producer_holders.load(Ordering::Acquire);
    let idle = channel.physical_idle();
    let joined = channel.try_join_physical();
    // Join real threads before asserting, even if the regression returned
    // a false idle observation. No test failure strands the barrier.
    let _ = resume.send(());
    let exited = exit.join();
    assert!(observed.is_ok());
    assert!(exited.is_ok());
    assert_eq!(owners, 0);
    assert!(!idle, "last owner has handed off real notification work");
    assert!(!joined);
    assert!(channel.try_join_physical());
}

#[test]
fn pending_notification_pass_has_no_physical_idle_gap() {
    let channel = channel(facts());
    channel.close(RootRetentionClose::NodeExecutionReleased);
    let weak = Arc::downgrade(&channel.physical);
    let once = AtomicBool::new(true);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    channel
        .writable_observable()
        .try_add_observer(Arc::new(move || {
            counted.fetch_add(1, Ordering::AcqRel);
            if once.swap(false, Ordering::AcqRel) {
                weak.upgrade().unwrap().wake();
            }
        }))
        .unwrap();
    let (entered, resume) = notification_checkpoint(
        &channel,
        RootNotificationTestPoint::NotificationPassReturned,
    );
    let physical = channel.physical.clone();
    let notification = std::thread::spawn(move || physical.wake());
    let observed = entered.recv_timeout(Duration::from_secs(5));
    let idle = channel.physical_idle();
    let joined = channel.try_join_physical();
    let _ = resume.send(());
    let exited = notification.join();
    assert!(observed.is_ok());
    assert!(exited.is_ok());
    assert!(
        !idle,
        "a pending second pass keeps the original physical owner"
    );
    assert!(!joined);
    assert_eq!(calls.load(Ordering::Acquire), 2);
    assert!(channel.try_join_physical());
}

#[test]
fn sealed_empty_batch_and_late_wakes_obey_the_join_cut() {
    let channel = channel(facts());
    channel.seal_reads(RootRetentionClose::NodeExecutionReleased);
    channel.seal_reads(RootRetentionClose::NodeExecutionReleased);
    assert!(
        !channel.physical_idle(),
        "the first empty seal still has real finish work"
    );
    assert!(!channel.try_join_physical());
    channel.finish_seal();
    assert!(channel.physical_idle());
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    channel
        .writable_observable()
        .try_add_observer(Arc::new(move || {
            counted.fetch_add(1, Ordering::AcqRel);
        }))
        .unwrap();
    // These public repeated seal calls must not manufacture another empty
    // retirement or call a foreign observer, even before the join cut.
    channel.finish_seal();
    channel.seal_reads(RootRetentionClose::NodeExecutionAborted);
    channel.finish_seal();
    assert_eq!(calls.load(Ordering::Acquire), 0);
    assert!(channel.try_join_physical());
    channel.physical.wake();
    assert!(channel.physical_idle());
    assert_eq!(
        calls.load(Ordering::Acquire),
        0,
        "joined notification admission cannot reopen"
    );
}

#[test]
fn active_builder_tail_exits_before_the_last_segment_position() {
    let channel = channel(facts());
    let builder = channel.try_segment().unwrap().unwrap();
    let weak = Arc::downgrade(&channel);
    let late_active = Arc::new(AtomicBool::new(false));
    let observed = late_active.clone();
    channel
        .writable_observable()
        .try_add_observer(Arc::new(move || {
            let root = weak.upgrade().unwrap();
            if root.physical.segments.load(Ordering::Acquire) == 0 {
                observed.fetch_or(root.state.lock().unwrap().active_builder, Ordering::AcqRel);
            }
        }))
        .unwrap();
    drop(builder);
    assert!(!late_active.load(Ordering::Acquire));
    assert_eq!(channel.physical.segments.load(Ordering::Acquire), 0);
}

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

#[tokio::test]
async fn ownership_snapshot_distinguishes_ack_from_last_alias_and_producer_exit() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    let producer = channel.start_producer().unwrap();
    channel.request_finish().unwrap();
    publish(&channel, b"abc", true);
    let offered = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let alias = data(&offered).body().clone();
    let before = channel.try_ownership_snapshot().unwrap().unwrap();
    assert_eq!(
        (
            before.channels,
            before.producers_running,
            before.producers_exited
        ),
        (1, 1, 0)
    );
    assert_eq!(
        (
            before.ends_published,
            before.ends_acknowledged,
            before.data_positions
        ),
        (1, 0, 1)
    );
    assert_eq!((before.segments, before.deliveries), (1, 1));
    drop(offered);
    assert!(producer.finish_encoder().is_none());
    // End has sequence 2; ACK-only retires logical Data and End together.
    let ack = channel.read(&read(&channel, None, 2)).await.unwrap();
    drop(ack);
    let acknowledged = channel.try_ownership_snapshot().unwrap().unwrap();
    assert_eq!(
        (
            acknowledged.producers_running,
            acknowledged.producers_exited
        ),
        (0, 1)
    );
    assert_eq!(
        (
            acknowledged.ends_acknowledged,
            acknowledged.data_positions,
            acknowledged.payload_bytes
        ),
        (1, 0, 0)
    );
    // The original offered body alias also keeps its read/delivery guard.
    assert_eq!((acknowledged.segments, acknowledged.deliveries), (1, 1));
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert_eq!(channel.try_ownership_snapshot().unwrap().unwrap().sealed, 1);
    assert!(!channel.physical_idle());
    drop(alias);
    let exited = channel.try_ownership_snapshot().unwrap().unwrap();
    assert_eq!((exited.segments, exited.deliveries), (0, 0));
    assert!(channel.physical_idle());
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
        Arc::new(ExecutionHealth::default()),
    )
    .unwrap()
}
struct ExitWake(std::sync::mpsc::Sender<()>);

impl std::task::Wake for ExitWake {
    fn wake(self: Arc<Self>) {
        self.0.send(()).unwrap();
    }
}

fn bind_exit(channel: &RootResultChannel) -> std::sync::mpsc::Receiver<()> {
    let (send, recv) = std::sync::mpsc::channel();
    channel
        .bind_exit_waker(Arc::new(ExitWake(send)).into())
        .unwrap();
    recv
}

#[test]
fn notification_exit_wakes_after_an_early_physical_idle_check() {
    let channel = channel(FrozenRootOutput::CountOnly);
    let wake = bind_exit(&channel);
    let (entered, callback_entered) = std::sync::mpsc::sync_channel(0);
    let (release, callback_release) = std::sync::mpsc::sync_channel(0);
    let callback_release = Mutex::new(callback_release);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let checked = Arc::downgrade(&channel);
    let subscription = channel.writable_observable().subscribe(Arc::new(move || {
        let root = checked.upgrade().unwrap();
        assert!(root.state.try_lock().is_ok());
        assert!(root.physical.notification.try_lock().is_ok());
        seen.fetch_add(1, Ordering::SeqCst);
        entered.send(()).unwrap();
        callback_release.lock().unwrap().recv().unwrap();
    }));
    std::thread::scope(|scope| {
        let notification = scope.spawn(|| channel.physical.wake());
        callback_entered.recv().unwrap();
        // The real custodian ran while the callback still held its batch.
        // Its check cannot claim idle, and no unrelated owner will wake it.
        assert!(!channel.physical_idle());
        release.send(()).unwrap();
        wake.recv_timeout(Duration::from_secs(2)).unwrap();
        let idle_before_join = channel.physical_idle();
        notification.join().unwrap();
        assert!(
            idle_before_join,
            "recheck must precede joining the notifier"
        );
    });
    assert_eq!(calls.load(Ordering::SeqCst), 1, "no new callback batch");
    drop(subscription);
}

#[test]
fn notification_exit_before_wait_retains_its_readiness() {
    let channel = channel(FrozenRootOutput::CountOnly);
    let wake = bind_exit(&channel);
    let (entered, callback_entered) = std::sync::mpsc::sync_channel(0);
    let (release, callback_release) = std::sync::mpsc::sync_channel(0);
    let callback_release = Mutex::new(callback_release);
    let subscription = channel.writable_observable().subscribe(Arc::new(move || {
        entered.send(()).unwrap();
        callback_release.lock().unwrap().recv().unwrap();
    }));
    let (finished, batch_finished) = std::sync::mpsc::sync_channel(0);
    std::thread::scope(|scope| {
        let notification = scope.spawn(|| {
            channel.physical.wake();
            finished.send(()).unwrap();
        });
        callback_entered.recv().unwrap();
        assert!(!channel.physical_idle());
        release.send(()).unwrap();
        batch_finished.recv().unwrap();
        wake.try_recv().expect("callback retired before enrollment");
        assert!(channel.physical_idle());
        notification.join().unwrap();
    });
    drop(subscription);
}

#[test]
fn unresolved_notification_does_not_publish_positive_exit_readiness() {
    let channel = channel(FrozenRootOutput::CountOnly);
    let wake = bind_exit(&channel);
    let subscription = channel.writable_observable().subscribe(Arc::new(|| {
        panic!("original notification callback has unknown exit");
    }));
    channel.physical.wake();
    assert!(matches!(
        wake.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));
    assert!(!channel.physical_idle());
    assert!(!channel.physical.health.is_healthy());
    drop(subscription);
}

#[test]
fn healthy_writable_epochs_reuse_original_slots_without_retaining_metadata() {
    let channel = channel(FrozenRootOutput::CountOnly);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    channel
        .writable_observable()
        .try_add_observer(Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        }))
        .unwrap();
    let identity = Arc::as_ptr(&channel.physical.writable);
    let generation = channel.physical.writable.generation();
    for epoch in 1..=2 {
        channel.physical.wake();
        assert_eq!(calls.load(Ordering::SeqCst), epoch);
        assert_eq!(channel.physical.producer_holders.load(Ordering::Acquire), 0);
        assert!(
            !channel
                .physical
                .metadata_notification_held
                .load(Ordering::Acquire)
        );
        assert_eq!(Arc::as_ptr(&channel.physical.writable), identity);
        assert_eq!(
            channel.physical.writable.generation(),
            generation + epoch as u64
        );
        let slot = channel.physical.notification.lock().unwrap();
        assert!(slot.self_pin.is_none() && !slot.failed);
        let work = slot.work.as_ref().unwrap();
        assert!(work.batch.is_empty());
        assert!(
            work.phases
                .iter()
                .all(|p| *p == RootMetadataPhase::NotStarted)
        );
        assert!(
            work.faults
                .iter()
                .all(|p| p.primary.is_none() && p.secondary.is_none())
        );
    }
    assert!(channel.physical.health.is_healthy());
    drop(channel);
}

#[test]
fn encoder_notification_unwind_keeps_original_health_and_safe_sibling_progress() {
    struct Gate {
        open: Mutex<bool>,
        changed: std::sync::Condvar,
    }
    impl Gate {
        fn release(&self) {
            *self.open.lock().unwrap() = true;
            self.changed.notify_all();
        }
    }
    struct Release(Arc<Gate>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    struct Secondary {
        _bytes: Vec<u8>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Secondary {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct Payload {
        gate: Arc<Gate>,
        entered: std::sync::mpsc::SyncSender<()>,
        drops: Arc<AtomicUsize>,
        secondary_drops: Arc<AtomicUsize>,
        secondary: bool,
    }
    impl Drop for Payload {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
            self.entered.send(()).unwrap();
            let mut open = self.gate.open.lock().unwrap();
            while !*open {
                open = self.gate.changed.wait(open).unwrap();
            }
            drop(open); // the intentional payload panic must not poison the test gate
            if self.secondary {
                std::panic::panic_any(Secondary {
                    _bytes: vec![0x5a; 32],
                    drops: self.secondary_drops.clone(),
                });
            }
        }
    }
    for secondary in [false, true] {
        let channel = channel(FrozenRootOutput::CountOnly);
        let health = channel.physical.health.clone();
        channel.mark_node_execution_owned().unwrap();
        let producer = channel.start_producer().unwrap();
        channel.request_finish().unwrap();
        channel.publish_end().unwrap();
        // Admit both encoder owners before the health fault. This actual
        // sibling shares the same runtime and exact backend identity.
        let parent = channel.spec.task;
        let sibling = RootResultChannel::try_open(
            RootResultWriteSpec {
                task: TaskIdentity::new(
                    parent.query_execution_id(),
                    parent.stage_id(),
                    TaskId::new(2).unwrap(),
                    parent.worker_process_id(),
                ),
                contract: Arc::new(RootOutputContract::new(
                    RootProfileId::V1,
                    FrozenRootOutput::CountOnly,
                )),
            },
            32 << 20,
            health.clone(),
        )
        .unwrap();
        sibling.mark_node_execution_owned().unwrap();
        let sibling_producer = sibling.start_producer().unwrap();
        let gate = Arc::new(Gate {
            open: Mutex::new(false),
            changed: std::sync::Condvar::new(),
        });
        let _release = Release(gate.clone());
        let drops = Arc::new(AtomicUsize::new(0));
        let secondary_drops = Arc::new(AtomicUsize::new(0));
        let (entered, receiver) = std::sync::mpsc::sync_channel(1);
        let once = AtomicBool::new(true);
        let callback_gate = gate.clone();
        let callback_drops = drops.clone();
        let callback_secondary_drops = secondary_drops.clone();
        channel
            .writable_observable()
            .try_add_observer(Arc::new(move || {
                if once.swap(false, Ordering::AcqRel) {
                    std::panic::panic_any(Payload {
                        gate: callback_gate.clone(),
                        entered: entered.clone(),
                        drops: callback_drops.clone(),
                        secondary_drops: callback_secondary_drops.clone(),
                        secondary,
                    });
                }
            }))
            .unwrap();
        let second_calls = Arc::new(AtomicUsize::new(0));
        let counted = second_calls.clone();
        let subscription = channel
            .writable_observable()
            .try_subscribe(Arc::new(move || {
                counted.fetch_add(1, Ordering::SeqCst);
            }))
            .unwrap();
        let callback_thread = std::thread::spawn(move || producer.finish_encoder());
        if let Err(error) = receiver.recv_timeout(Duration::from_secs(5)) {
            gate.release();
            assert!(callback_thread.join().unwrap().is_none());
            panic!("the actual payload Drop did not enter: {error}");
        }
        // Collect while the real destructor is blocked. Assert only after
        // releasing and joining it so a failed oracle strands no thread.
        let fault = health.failure();
        let encoder_state = channel.producer_state();
        let original_idle = channel.physical_idle();
        // The independent already accepted encoder remains safe while
        // the first owner's actual opaque destructor is blocked.
        sibling.request_finish().unwrap();
        sibling.publish_end().unwrap();
        assert!(sibling_producer.finish_encoder().is_none());
        let sibling_exited = sibling.physical_idle();
        let sibling_state = sibling.producer_state();
        gate.release();
        assert!(callback_thread.join().unwrap().is_none());
        let fault = fault.expect("health was published before foreign payload Drop");
        assert_eq!(
            fault.origin(),
            ExecutionExitOrigin::Task {
                identity: channel.spec.task,
                phase: novarocks_execution_types::TaskFailurePhase::Execution,
            }
        );
        assert_eq!(fault.fact().reason().code(), 163);
        assert_eq!(encoder_state, RootProducerState::NodeExecutionHeld);
        assert!(!original_idle);
        assert!(sibling_exited);
        assert_eq!(sibling_state, RootProducerState::NodeExecutionHeld);
        assert_eq!(health.failure(), Some(fault));
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert_eq!(secondary_drops.load(Ordering::SeqCst), 0);
        assert_eq!(second_calls.load(Ordering::SeqCst), 1);
        let held = channel.physical.notification.lock().unwrap();
        assert!(held.failed && held.self_pin.is_some());
        // The opaque invocation payload owns its own destructor failure;
        // its custody is independent of callback/registration layout.
        let retained_secondary = held
            .work
            .as_ref()
            .unwrap()
            .faults
            .iter()
            .filter(|fault| fault.secondary.is_some())
            .count();
        assert_eq!(retained_secondary, usize::from(secondary));
        drop(held);
        drop(subscription);
        assert!(!channel.physical_idle());
    }
}

#[test]
fn readiness_fault_does_not_replace_the_exact_originating_channel_failure() {
    let channel = channel(FrozenRootOutput::CountOnly);
    let producer = channel.start_producer().unwrap();
    channel.note_rows(u64::MAX).unwrap();
    let RootChannelError::Execution(original) = channel.note_rows(1).unwrap_err() else {
        panic!("real row-count author retains its original failure");
    };
    channel
        .writable_observable()
        .try_add_observer(Arc::new(|| {
            panic!("metadata fault after the original row-count failure");
        }))
        .unwrap();
    assert!(producer.finish_encoder().is_none());
    let RootProducerState::Failed(observed) = channel.producer_state() else {
        panic!("metadata cannot replace the domain failure");
    };
    use novarocks_execution_types::failure::FailureProjection;
    assert_eq!(original.failure_fact(), observed.fact());
    assert_eq!(
        channel
            .physical
            .health
            .failure()
            .unwrap()
            .fact()
            .reason()
            .code(),
        163
    );
    assert!(channel.physical.producer_exited.load(Ordering::Acquire));
    assert!(!channel.physical_idle());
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
fn publish(channel: &Arc<RootResultChannel>, body: &[u8], end: bool) {
    let mut builder = channel.try_segment().unwrap().unwrap();
    builder.output_at(0).unwrap()[..body.len()].copy_from_slice(body);
    channel.publish_segment(builder, body.len(), end).unwrap();
}
fn data(delivery: &RootResultDelivery) -> &RootResultData {
    let RootReadOutcome::Data(data) = &delivery.reply().outcome else {
        panic!("expected Data");
    };
    data
}
#[test]
fn allocation_failure_releases_owners_without_a_callback_under_channel_lock() {
    let channel = channel(facts());
    let observed = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&observed);
    let weak = Arc::downgrade(&channel);
    let _registration = channel.writable_observable().subscribe(Arc::new(move || {
        let channel = weak.upgrade().unwrap();
        let _ = channel.snapshot();
        let _ = channel.producer_state();
        counted.fetch_add(1, Ordering::SeqCst);
    }));
    let mut builder = channel.first_segment().unwrap();
    let cause = builder.reserve_output(usize::MAX).unwrap_err();
    drop(builder);
    use novarocks_execution_types::failure::{FailureClass, FailureProjection};
    let fact = cause.failure_fact();
    assert_eq!(fact.class(), FailureClass::Resource);
    assert_eq!(fact.reason().code(), 38);
    assert_eq!(
        fact.resource().unwrap().requested,
        u64::try_from(usize::MAX).ok()
    );
    assert_eq!(fact.representation(), None);
    let mut source = std::error::Error::source(&cause);
    let mut saw_sdk = false;
    while let Some(error) = source {
        saw_sdk |= error
            .downcast_ref::<std::collections::TryReserveError>()
            .is_some();
        source = error.source();
    }
    assert!(saw_sdk, "actual reserve refusal remains the local source");
    assert!(observed.load(Ordering::SeqCst) > 0);
    assert!(channel.physical_idle());
    let builder = channel
        .try_segment()
        .unwrap()
        .expect("failed allocation returned its position");
    drop(builder);
    assert!(channel.physical_idle());
}
#[tokio::test]
async fn immutable_replay_atomic_end_and_finish_ignore_consumer_ack() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    let producer = channel.start_producer().unwrap();
    channel.note_rows(7).unwrap();
    channel.request_finish().unwrap();
    publish(&channel, b"abc", true);
    assert_eq!(channel.producer_state(), RootProducerState::Finishing);
    assert!(producer.finish_encoder().is_none());
    assert_eq!(
        channel.producer_state(),
        RootProducerState::NodeExecutionHeld
    );
    let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let replay = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    assert_eq!(first.reply(), replay.reply());
    assert_eq!(data(&first).sequence().get(), 1);
    assert_eq!(data(&first).end_after_data().unwrap().sequence.get(), 2);
    assert_eq!(data(&first).end_after_data().unwrap().output_rows, 7);
    // Closing is legal without any final ACK and cannot erase RootFinished.
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert_eq!(channel.snapshot().consumed_through, 0);
    assert!(!channel.physical_idle());
    drop(first);
    drop(replay);
    assert!(channel.physical_idle());
    drop(channel);
}
#[tokio::test]
async fn applied_ack_survives_not_ready_and_lost_reply_with_backing_held() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"a", false);
    let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let alias = data(&first).body().clone();
    drop(first);
    let held = channel.physical.segments.load(Ordering::Acquire);
    let lost = channel.read(&read(&channel, Some(2), 1)).await.unwrap();
    assert_eq!(lost.reply().accepted_consumed, 1);
    assert_eq!(lost.reply().outcome, RootReadOutcome::NotReady);
    assert_eq!(channel.snapshot().data_positions, 0);
    assert_eq!(
        channel.physical.segments.load(Ordering::Acquire),
        held,
        "ACK is not physical release"
    );
    drop(lost);
    let retry = channel.read(&read(&channel, Some(1), 1)).await.unwrap();
    assert_eq!(retry.reply().outcome, RootReadOutcome::Retired);
    assert_eq!(retry.reply().accepted_consumed, 1);
    drop(retry);
    drop(alias);
    assert!(channel.physical_idle());
}

fn saturated_after_one() -> Arc<RootResultChannel> {
    let channel = with_watermark(facts(), 1);
    channel.mark_node_execution_owned().unwrap();
    channel
}

#[tokio::test]
async fn fetch_ack_retires_backing_before_offering_next_payload() {
    let channel = saturated_after_one();
    publish(&channel, b"a", false);
    drop(channel.read(&read(&channel, Some(1), 0)).await.unwrap());
    let admitted = channel.begin_read(&read(&channel, Some(2), 1)).unwrap();
    assert!(channel.try_segment().unwrap().is_none());
    assert_eq!(channel.snapshot().consumed_through, 0);
    assert_eq!(admitted.apply_consumed().unwrap(), 1);
    assert_eq!(
        admitted.apply_consumed().unwrap(),
        1,
        "ACK replay is idempotent"
    );
    assert_eq!(channel.snapshot().data_positions, 0);
    assert_eq!(channel.physical.deliveries.load(Ordering::Acquire), 1);
    let reply = admitted.read().await.unwrap();
    assert_eq!(reply.reply().accepted_consumed, 1);
    assert_eq!(reply.reply().outcome, RootReadOutcome::NotReady);
    drop(reply);
    assert!(channel.physical_idle());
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
        publish(&channel, b"a", false);
        drop(channel.read(&read(&channel, Some(1), 0)).await.unwrap());
        let ack = read(&channel, wanted, 1);
        let admitted = channel.begin_read(&ack).unwrap();
        assert_eq!(admitted.apply_consumed().unwrap(), 1);
        drop(admitted.read().await.unwrap());
        drop(channel.read(&ack).await.unwrap());
        let events = observer.0.lock().unwrap();
        let log = events
            .iter()
            .filter(|line| line.starts_with(novarocks_observation_markers::ROOT_QUEUE_PROGRESS))
            .collect::<Vec<_>>();
        assert_eq!(log.len(), 2);
        assert!(log[0].contains("event=published sequence=1 accepted_consumed=0"));
        let route = if wanted.is_some() {
            "fetch_ack"
        } else {
            "ack_only"
        };
        assert!(log[1].contains(&format!("event={route} sequence=1 accepted_consumed=1")));
        assert_eq!(channel.snapshot().data_positions, 0);
    }
}

#[tokio::test]
async fn ack_reopens_the_queue_with_a_live_segment_alias() {
    let channel = saturated_after_one();
    publish(&channel, b"a", false);
    let offered = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let alias = data(&offered).body().clone();
    drop(offered);
    assert!(channel.queue_snapshot().1 > 1);
    let admitted = channel.begin_read(&read(&channel, Some(2), 1)).unwrap();
    assert_eq!(admitted.apply_consumed().unwrap(), 1);
    assert_eq!(channel.snapshot().data_positions, 0);
    assert_eq!(channel.queue_snapshot().1, 0);
    assert_eq!(channel.physical.segments.load(Ordering::Acquire), 1);
    assert!(channel.try_segment().unwrap().is_some());
    drop(alias);
    assert_eq!(admitted.accepted_consumed(), 1);
    drop(admitted);
    assert!(channel.physical_idle());
}

#[tokio::test]
async fn seal_before_ack_preserves_the_applied_frontier() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"a", false);
    drop(channel.read(&read(&channel, Some(1), 0)).await.unwrap());
    let admitted = channel.begin_read(&read(&channel, None, 1)).unwrap();
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert_eq!(admitted.apply_consumed(), Err(RootChannelError::Closed));
    assert_eq!(admitted.accepted_consumed(), 0);
    let reply = admitted.read().await.unwrap();
    assert_eq!(reply.reply().accepted_consumed, 0);
    assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
    drop(reply);
    assert!(channel.physical_idle());
}

#[test]
fn ack_pregrant_refuses_unoffered_data_without_retiring_it() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"a", false);
    let retained = channel.queue_snapshot().1;
    let admitted = channel.begin_read(&read(&channel, None, 1)).unwrap();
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
    publish(&channel, b"a", false);
    let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let alias = data(&first).body().clone();
    drop(first);
    drop(channel.read(&read(&channel, None, 1)).await.unwrap());
    publish(&channel, b"b", false);
    let second = channel.read(&read(&channel, Some(2), 1)).await.unwrap();
    let other_alias = data(&second).body().clone();
    drop(second);
    assert!(matches!(
        channel.read(&read(&channel, None, 2)).await,
        Err(RootChannelError::Capacity(_))
    ));
    assert_eq!(channel.physical.deliveries.load(Ordering::Acquire), 2);
    channel.close(RootRetentionClose::NodeExecutionReleased);
    assert_eq!(channel.physical.segments.load(Ordering::Acquire), 2);
    assert!(!channel.physical_idle());
    drop(alias);
    drop(other_alias);
    assert!(channel.physical_idle());
}
#[tokio::test]
async fn full_window_has_reserved_standalone_end_and_rejects_bad_ack_gap() {
    let channel = with_watermark(facts(), 2 * RootProfileV1::EMIT_BYTES_PER_TURN);
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"a", false);
    publish(&channel, b"b", false);
    assert!(channel.try_segment().unwrap().is_none());
    channel.request_finish().unwrap();
    channel.publish_end().unwrap();
    assert_eq!(channel.snapshot().end_sequence, Some(3));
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
    drop(first);
    let second = channel.read(&read(&channel, Some(2), 1)).await.unwrap();
    assert!(data(&second).end_after_data().is_none());
    drop(second);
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
    assert_eq!(channel.physical.deliveries.load(Ordering::Acquire), 1);
    channel.close(RootRetentionClose::Abandoned);
    let delivery = tokio::time::timeout(Duration::from_millis(100), job)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        delivery.reply().outcome,
        RootReadOutcome::AwaitTerminalControl
    );
    assert!(!channel.physical_idle());
    drop(delivery);
    assert!(channel.physical_idle());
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
    assert_eq!(channel.physical.deliveries.load(Ordering::Acquire), 0);
}
#[tokio::test]
async fn count_zero_overflow_and_actual_producer_exit() {
    let channel = channel(FrozenRootOutput::CountOnly);
    channel.mark_node_execution_owned().unwrap();
    let producer = channel.start_producer().unwrap();
    assert!(matches!(
        channel.try_segment(),
        Err(RootChannelError::Payload)
    ));
    channel.note_rows(u64::MAX).unwrap();
    channel.request_finish().unwrap();
    channel.publish_end().unwrap();
    assert_eq!(channel.producer_state(), RootProducerState::Finishing);
    assert!(producer.finish_encoder().is_none());
    let end = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    assert!(matches!(
        end.reply().outcome,
        RootReadOutcome::End(RootResultEnd {
            output_rows: u64::MAX,
            ..
        })
    ));
    drop(end);
    let empty = super::tests::channel(FrozenRootOutput::CountOnly);
    empty.mark_node_execution_owned().unwrap();
    let producer = empty.start_producer().unwrap();
    empty.request_finish().unwrap();
    empty.publish_end().unwrap();
    assert!(producer.finish_encoder().is_none());
    assert_eq!(empty.producer_state(), RootProducerState::NodeExecutionHeld);
    let end = empty.read(&read(&empty, Some(1), 0)).await.unwrap();
    assert!(matches!(
        end.reply().outcome,
        RootReadOutcome::End(RootResultEnd { output_rows: 0, .. })
    ));
    let overflow = super::tests::channel(FrozenRootOutput::CountOnly);
    overflow.note_rows(u64::MAX).unwrap();
    assert!(
        matches!(overflow.note_rows(1), Err(RootChannelError::Execution(ref cause)) if novarocks_execution_types::failure::FailureProjection::failure_fact(cause).reason().code() == 10)
    );
    overflow.request_finish().unwrap();
    assert_eq!(overflow.publish_end(), Err(RootChannelError::Producer));
    assert!(matches!(
        overflow.producer_state(),
        RootProducerState::Failed(_)
    ));
}
#[test]
fn unused_builder_returns_capacity_only_after_actual_backing_drop() {
    let channel = channel(facts());
    let mut builder = channel.first_segment().unwrap();
    assert_eq!(builder.capacity_bytes(), 0);
    let first = builder.output_at(0).unwrap().len();
    let initial = builder.capacity_bytes();
    assert!(initial < RootProfileV1::SEGMENT_BYTES);
    builder.output_at(first).unwrap();
    assert!(builder.capacity_bytes() > initial);
    assert!(channel.try_segment().unwrap().is_none());
    drop(builder);
    assert_eq!(channel.physical.segments.load(Ordering::Acquire), 0);
    assert!(channel.try_segment().unwrap().is_some());
}
#[tokio::test]
async fn encoder_finish_without_end_records_failure_and_cannot_publish_success() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    let producer = channel.start_producer().unwrap();
    assert!(!channel.physical_idle());
    let original = producer
        .finish_encoder()
        .expect("the actual missing-End source");
    use novarocks_execution_types::failure::FailureProjection;
    assert_eq!(original.failure_fact().reason().code(), 11);
    assert!(matches!(
        channel.producer_state(),
        RootProducerState::Failed(_)
    ));
    let reply = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
    drop(reply);
    assert!(channel.physical_idle());
}
#[tokio::test]
async fn a_builder_admitted_before_failure_cannot_publish_data_or_end() {
    for with_end in [false, true] {
        let channel = channel(facts());
        channel.mark_node_execution_owned().unwrap();
        let producer = channel.start_producer().unwrap();
        let mut builder = channel.try_segment().unwrap().unwrap();
        builder.output_at(0).unwrap()[0] = b'x';
        channel.note_rows(u64::MAX).unwrap();
        assert!(
            matches!(channel.note_rows(1), Err(RootChannelError::Execution(ref cause)) if novarocks_execution_types::failure::FailureProjection::failure_fact(cause).reason().code() == 10)
        );
        channel.request_finish().unwrap();
        assert_eq!(
            channel.publish_segment(builder, 1, with_end),
            Err(RootChannelError::Producer)
        );
        assert!(channel.snapshot().end_sequence.is_none());
        assert!(producer.finish_encoder().is_none());
        assert!(!channel.state.lock().unwrap().lifetime.root_finished());
        let reply = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
    }
}

#[tokio::test]
async fn physical_owners_follow_last_response_body_alias() {
    let channel = channel(facts());
    channel.mark_node_execution_owned().unwrap();
    publish(&channel, b"x", false);
    let delivery = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
    let alias = data(&delivery).body().clone();
    drop(delivery);
    channel.close(RootRetentionClose::NodeExecutionReleased);
    let owners = Arc::downgrade(&channel.physical);
    drop(channel);
    assert!(owners.upgrade().is_some());
    drop(alias);
    assert!(owners.upgrade().is_none());
}

#[test]
fn producer_failure_retains_exact_count_cause_across_the_actual_exit() {
    use novarocks_execution_types::failure::{
        FailureClass, FailureProjection, RepresentationBoundary, domain,
    };
    let root = channel(FrozenRootOutput::CountOnly);
    let producer = root.start_producer().unwrap();
    root.note_rows(u64::MAX).unwrap();
    assert!(
        matches!(root.note_rows(1), Err(RootChannelError::Execution(ref cause)) if novarocks_execution_types::failure::FailureProjection::failure_fact(cause).reason().code() == 10)
    );
    let RootProducerState::Failed(original) = root.producer_state() else {
        panic!("actual counter refusal is visible before producer exit")
    };
    let fact = original.fact();
    assert_eq!(fact.class(), FailureClass::Representation);
    assert_eq!(fact.reason().domain(), domain::WORKER.get());
    assert_eq!(fact.reason().code(), 10);
    let extent = fact.representation().unwrap();
    assert_eq!(extent.required, None);
    assert_eq!(extent.extent_limit, Some(u64::MAX));
    assert_eq!(extent.boundary, RepresentationBoundary::MinimumUnit);
    assert_eq!(extent.representable_prefix, None);
    assert!(fact.resource().is_none());
    assert!(!root.physical.producer_exited.load(Ordering::Acquire));
    assert!(producer.finish_encoder().is_none());
    assert!(root.physical.producer_exited.load(Ordering::Acquire));
    assert_eq!(root.producer_state(), RootProducerState::Failed(original));
    let root = channel(FrozenRootOutput::CountOnly);
    let source = root
        .start_producer()
        .unwrap()
        .finish_encoder()
        .expect("the first missing-End cause is returned to its real owner");
    let RootProducerState::Failed(error) = root.producer_state() else {
        panic!("exit alone cannot publish success")
    };
    assert_eq!(error.fact().class(), FailureClass::Invariant);
    assert_eq!(error.fact().reason().code(), 11);
    assert_eq!(source.failure_fact(), error.fact());
}

#[test]
fn retained_root_metadata_does_not_hold_the_originating_failure_occurrence() {
    use novarocks_execution_types::failure::FailureProjection;
    #[derive(Debug)]
    struct SourceExit(Arc<AtomicUsize>);
    impl novarocks_execution_types::SourceRetentionCapability for SourceExit {}
    impl Drop for SourceExit {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let root = channel(FrozenRootOutput::CountOnly);
    let producer = root.start_producer().unwrap();
    root.note_rows(u64::MAX).unwrap();
    let source = root.note_rows(1).unwrap_err().into_execution();
    let exits = Arc::new(AtomicUsize::new(0));
    source.retain_source_lifetime(Box::new(SourceExit(exits.clone())));
    let live_caller = source.clone();
    let first_fact = source.failure_fact();
    assert!(matches!(root.note_rows(1), Err(RootChannelError::Closed)));
    assert!(producer.finish_encoder().is_none());
    assert!(
        matches!(root.producer_state(), RootProducerState::Failed(ref observation) if observation.fact() == first_fact)
    );
    drop(source);
    assert_eq!(exits.load(Ordering::SeqCst), 0);
    drop(live_caller);
    assert_eq!(exits.load(Ordering::SeqCst), 1);
    // A retained route and arbitrarily many neutral observations retain
    // the first fact, without pinning or recreating its original source.
    for _ in 0..3 {
        assert!(
            matches!(root.producer_state(), RootProducerState::Failed(ref observation) if observation.fact() == first_fact)
        );
    }
    root.close(RootRetentionClose::NodeExecutionAborted);
    assert!(root.physical_idle());
    assert_eq!(exits.load(Ordering::SeqCst), 1);
}

#[test]
fn ordinary_producer_token_drop_never_proves_encoder_exit_or_node_execution_handoff() {
    for with_end in [false, true] {
        let root = channel(FrozenRootOutput::CountOnly);
        root.mark_node_execution_owned().unwrap();
        let references = Arc::strong_count(&root);
        let producer = root.start_producer().unwrap();
        assert_eq!(Arc::strong_count(&root), references + 1);
        if with_end {
            root.request_finish().unwrap();
            root.publish_end().unwrap();
        }
        drop(producer);
        // Dropping this token really releases its one Arc. It establishes
        // no encoder-exit fact, even with an already published End.
        assert_eq!(Arc::strong_count(&root), references);
        let state = root.state.lock().unwrap();
        assert!(!root.physical.producer_exited.load(Ordering::Acquire));
        assert!(!state.lifetime.root_finished());
        assert!(state.failed.is_none(), "token loss is not a producer exit");
        assert_eq!(
                state.lifetime.validate_task_retirement(),
                Err(novarocks_execution_types::root_lifetime::RootLifetimeError::NodeExecutionNotHolding)
            );
        drop(state);
        let snapshot = root.try_ownership_snapshot().unwrap().unwrap();
        assert_eq!(
            (snapshot.producers_running, snapshot.producers_exited),
            (1, 0)
        );
        assert_ne!(root.producer_state(), RootProducerState::NodeExecutionHeld);
        assert!(!root.physical_idle());
    }
}

#[test]
fn explicit_encoder_finish_follows_actual_builder_drop_and_allows_exact_node_execution_handoff() {
    for node_execution_first in [false, true] {
        let root = channel(facts());
        if node_execution_first {
            root.mark_node_execution_owned().unwrap();
        }
        let producer = root.start_producer().unwrap();
        let builder = root.try_segment().unwrap().unwrap();
        assert_eq!(root.physical.segments.load(Ordering::Acquire), 1);
        root.request_finish().unwrap();
        assert_eq!(root.producer_state(), RootProducerState::Finishing);
        assert!(!root.physical.producer_exited.load(Ordering::Acquire));
        // This is a real original builder/backing exit, not an intent,
        // status flag, ACK or deadline standing in for destruction.
        drop(builder);
        assert_eq!(root.physical.segments.load(Ordering::Acquire), 0);
        // The channel author requires all builders to retire before an
        // empty End; that fact alone still cannot hand off the encoder.
        root.publish_end().unwrap();
        assert!(!root.physical.producer_exited.load(Ordering::Acquire));
        assert!(producer.finish_encoder().is_none());
        assert!(root.physical.producer_exited.load(Ordering::Acquire));
        if !node_execution_first {
            assert_eq!(root.producer_state(), RootProducerState::Finishing);
            root.mark_node_execution_owned().unwrap();
        }
        assert_eq!(root.producer_state(), RootProducerState::NodeExecutionHeld);
        assert!(root.state.lock().unwrap().lifetime.root_finished());
        assert!(
            root.state
                .lock()
                .unwrap()
                .lifetime
                .validate_task_retirement()
                .is_ok()
        );
        let snapshot = root.try_ownership_snapshot().unwrap().unwrap();
        assert_eq!(
            (snapshot.producers_running, snapshot.producers_exited),
            (0, 1)
        );
        root.close(RootRetentionClose::NodeExecutionReleased);
        assert!(root.physical_idle());
        drop(root);
    }
}

#[test]
fn node_execution_cancellation_does_not_replace_explicit_encoder_exit() {
    let root = channel(FrozenRootOutput::CountOnly);
    root.mark_node_execution_owned().unwrap();
    let producer = root.start_producer().unwrap();
    root.request_finish().unwrap();
    root.publish_end().unwrap();
    root.close(RootRetentionClose::NodeExecutionAborted);
    assert!(root.is_closed());
    assert!(!root.physical.producer_exited.load(Ordering::Acquire));
    assert!(!root.state.lock().unwrap().lifetime.root_finished());
    assert_ne!(root.producer_state(), RootProducerState::NodeExecutionHeld);
    assert!(!root.physical_idle());
    let snapshot = root.try_ownership_snapshot().unwrap().unwrap();
    assert_eq!(
        (snapshot.producers_running, snapshot.producers_exited),
        (1, 0)
    );
    // A cancelled encoder still must actually relinquish its inputs and
    // then explicitly finish. Closed retention never grants NodeExecutionHeld.
    assert!(producer.finish_encoder().is_none());
    assert!(root.physical.producer_exited.load(Ordering::Acquire));
    assert!(!root.state.lock().unwrap().lifetime.root_finished());
    assert_ne!(root.producer_state(), RootProducerState::NodeExecutionHeld);
    let snapshot = root.try_ownership_snapshot().unwrap().unwrap();
    assert_eq!(
        (snapshot.producers_running, snapshot.producers_exited),
        (0, 1)
    );
    assert!(root.physical_idle());
}

#[tokio::test]
async fn installed_root_keeps_the_end_and_commits_ack_even_if_the_observer_leaves() {
    use crate::coordination::{
        message::{Inbox, NodeMessage},
        root::RootCustody,
    };
    use novarocks_worker_decisions::node_execution::RootDrainVerdict;
    let mut inbox = Inbox::default();
    let roots = RootCustody::default();
    let channel = channel(FrozenRootOutput::CountOnly);
    let task = channel.spec().task;
    let producer = channel.start_producer().unwrap();
    assert!(roots.adopt(channel.clone()).unwrap().is_none());
    channel.request_finish().unwrap();
    channel.publish_end().unwrap();
    assert!(producer.finish_encoder().is_none());
    let end = read(&channel, Some(1), 0);
    let ack = read(&channel, None, 1);
    let weak = Arc::downgrade(&channel);
    drop(channel);
    let held = roots
        .begin(&end, None, &inbox.sender)
        .unwrap()
        .read()
        .await
        .unwrap();
    assert!(matches!(held.reply().outcome, RootReadOutcome::End(_)));
    let snapshot = roots.try_snapshot(|t| Some(t == task)).unwrap();
    assert_eq!(snapshot.terminal_task_records, 1);
    assert_eq!(snapshot.ends_published, 1);
    assert_eq!(snapshot.ends_acknowledged, 0);
    let original = roots.begin(&ack, None, &inbox.sender).unwrap();
    assert!(matches!(
        roots.begin(&ack, None, &inbox.sender),
        Err(crate::coordination::root::WorkerRootReadError::Busy(_))
    ));
    assert_eq!(original.apply_consumed().unwrap(), 1);
    drop(original);
    inbox.mark_batch();
    let Some(NodeMessage::RootEndAcknowledged {
        task: identity,
        reply,
    }) = inbox.next_in_batch()
    else {
        panic!("missing original end acknowledgement")
    };
    assert_eq!(identity, task);
    assert!(
        reply
            .commit(RootDrainVerdict::AlreadyTerminal(
                novarocks_execution_types::TaskState::Finished
            ))
            .is_err()
    );
    assert!(inbox.next_in_batch().is_none());
    let mut seals = roots.seal(RootRetentionClose::NodeExecutionReleased);
    assert_eq!(seals.len(), 1);
    let seal = seals.pop().unwrap();
    assert_eq!(seal.task(), task);
    seal.finish();
    assert!(
        roots
            .seal(RootRetentionClose::NodeExecutionAborted)
            .is_empty()
    );
    let release = roots.wait_for_exit();
    tokio::pin!(release);
    assert!(futures::poll!(&mut release).is_pending());
    drop(held);
    release.await;
    assert!(weak.upgrade().is_none());
    assert_eq!(
        roots
            .begin(&ack, None, &inbox.sender)
            .err()
            .unwrap()
            .closed_frontier(),
        Some(1)
    );
}

#[tokio::test]
async fn end_ack_observes_the_writer_reply_independently_of_its_read_deadline() {
    use crate::coordination::{
        message::{Inbox, NodeMessage},
        root::RootCustody,
    };
    use novarocks_execution_types::TaskState;
    use novarocks_worker_decisions::node_execution::RootDrainVerdict;
    let roots = RootCustody::default();
    let mut inbox = Inbox::default();
    let channel = channel(FrozenRootOutput::CountOnly);
    let producer = channel.start_producer().unwrap();
    roots.adopt(channel.clone()).unwrap();
    channel.request_finish().unwrap();
    channel.publish_end().unwrap();
    assert!(producer.finish_encoder().is_none());
    let end = roots
        .begin(&read(&channel, Some(1), 0), None, &inbox.sender)
        .unwrap()
        .read()
        .await
        .unwrap();
    assert!(matches!(end.reply().outcome, RootReadOutcome::End(_)));
    drop(end);
    let original = roots
        .begin(&read(&channel, None, 1), None, &inbox.sender)
        .unwrap();
    original.apply_consumed().unwrap();
    let mut delivery = original.read().await.unwrap();
    let mut response = delivery.take_drain_permit().unwrap().submit();
    assert!(futures::poll!(&mut response).is_pending());
    inbox.mark_batch();
    let Some(NodeMessage::RootEndAcknowledged { reply, .. }) = inbox.next_in_batch() else {
        panic!("missing end acknowledgement")
    };
    reply
        .commit(RootDrainVerdict::AlreadyTerminal(TaskState::Finished))
        .unwrap();
    assert!(matches!(
        response.await,
        crate::TaskRootDrainOutcome::AlreadyTerminal {
            state: TaskState::Finished
        }
    ));
    assert!(inbox.next_in_batch().is_none());
    drop(delivery);
    for seal in roots.seal(RootRetentionClose::NodeExecutionReleased) {
        seal.finish()
    }
    roots.wait_for_exit().await;
}
