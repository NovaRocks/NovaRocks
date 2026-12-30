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

//! Observe original stream custody, retry timers and what a stopped stream still sends.

#[cfg(novarocks_dev_controls)]
use super::super::exchange::ExchangeSendTestHold;
use super::*;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::io::exchange_edge::{ExchangeDestinationKey, ExchangeEdgeGates};
use crate::runtime::task::io::exchange_sender_group::ExchangeSenderGroup;
use crate::runtime::task::io::exchange_unit::{
    ExchangeAdmissionVerdict, ExchangeDeliveryCallback, ExchangeDemandCallback, ExchangeGrantWake,
    ExchangeUnitReceipt,
};
use crate::task_execution::domain::ExchangeEdgeId;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{ExchangeSource, FragmentNodeId, TaskFailurePhase, TaskIdentity};
use novarocks_resource_api::stop::StopToken;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

type Retry = Box<dyn FnOnce() + Send + 'static>;
struct Call {
    frame: ExchangeUnitFrame,
    stop: StopToken,
    activity: ExchangeCallActivity,
    done: ExchangeDeliveryCallback,
}
impl Call {
    fn complete(self, custody: u64) {
        (self.done)(ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
            request_range: self.frame.receiver.request_range().unwrap(),
            verdict: ExchangeAdmissionVerdict::Applied,
            facts: ExchangeStreamFacts {
                custody_through: custody,
                observed_end_sequence: self.frame.receiver.terminal_end.map(|end| end.sequence),
                ..Default::default()
            },
        }));
        drop(self.activity);
    }
}
struct ControlCall {
    entries: Vec<ExchangeDemandEntry>,
    activity: ExchangeCallActivity,
    done: ExchangeDemandCallback,
}
#[derive(Default)]
struct Scripted {
    grant: AtomicBool,
    target_bytes: AtomicUsize,
    hold_controls: AtomicBool,
    /// Push the full grant to the watch before the demand call returns.
    push_grant_first: AtomicBool,
    refuse_watch: AtomicBool,
    /// A reconnect reported while the watch is being installed.
    resynchronize_on_watch: AtomicBool,
    refuse_retry: AtomicBool,
    panic_register: AtomicBool,
    panic_data: AtomicBool,
    panic_retry: AtomicBool,
    installing: Mutex<Option<(Arc<std::sync::Barrier>, Arc<std::sync::Barrier>)>>,
    control_calls: Mutex<VecDeque<ControlCall>>,
    calls: Mutex<VecDeque<Call>>,
    demands: Mutex<Vec<ExchangeDemandEntry>>,
    watches: Arc<Mutex<HashMap<ExchangeStreamIdentity, ExchangeGrantWake>>>,
    retries: Mutex<VecDeque<Retry>>,
    /// Every call that can reach the network: deliveries, demands and watches.
    wire_requests: AtomicUsize,
    demand_replies: Mutex<VecDeque<ExchangeDemandCallOutcome>>,
    normal_closes: Mutex<Vec<ExchangeNormalCloseAccepted>>,
    normal_close_reentry: Mutex<Option<Weak<ExchangeStreamSender>>>,
    #[cfg(novarocks_dev_controls)]
    hold_send: AtomicBool,
    #[cfg(novarocks_dev_controls)]
    release_send: Arc<Mutex<Option<Retry>>>,
    #[cfg(novarocks_dev_controls)]
    sealed_backlogs: Mutex<Vec<(ExchangeStreamIdentity, usize, usize)>>,
}
impl Scripted {
    fn granting() -> Arc<Self> {
        Arc::new(Self {
            grant: AtomicBool::new(true),
            ..Default::default()
        })
    }
    fn take(&self) -> Call {
        self.calls
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted active call")
    }
    fn queued(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
    fn wire_requests(&self) -> usize {
        self.wire_requests.load(Ordering::Acquire)
    }
    fn notice(&self, stream: ExchangeStreamIdentity, notice: ExchangeGrantNotice) {
        let wake = self
            .watches
            .lock()
            .unwrap()
            .get(&stream)
            .cloned()
            .expect("watched stream");
        wake.deliver(notice);
    }
    fn retry(&self) {
        let retry = self
            .retries
            .lock()
            .unwrap()
            .pop_front()
            .expect("scheduled retry");
        retry();
    }
}
impl ExchangeFrameTransmitter for Scripted {
    fn exchange_delivery_fits(&self, request: ExchangeDeliverySizing<'_>) -> bool {
        (request
            .units
            .iter()
            .map(|item| item.wire_bytes as usize + 1)
            .sum::<usize>()
            + usize::from(request.terminal_end.is_some())
            + request
                .backlog
                .map_or(0, |backlog| 1 + backlog.following_wire_lengths.len()))
            <= request.target_bytes
    }

    fn exchange_backlog_fits(&self, _: ExchangeStreamIdentity, _: &ExchangeBacklog) -> bool {
        true
    }

    #[cfg(novarocks_dev_controls)]
    fn test_send_hold(
        &self,
        _: ExchangeStreamIdentity,
        phase: ExchangeSendTestPhase,
    ) -> Result<Option<Box<dyn ExchangeSendTestHold>>, FailureFact> {
        Ok(
            (phase == ExchangeSendTestPhase::BeforeDemand
                && self.hold_send.load(Ordering::Acquire))
            .then(|| {
                Box::new(ScriptedSendHold(self.release_send.clone()))
                    as Box<dyn ExchangeSendTestHold>
            }),
        )
    }

    #[cfg(novarocks_dev_controls)]
    fn test_send_backlog_sealed(&self, stream: ExchangeStreamIdentity, units: usize, bytes: usize) {
        self.sealed_backlogs
            .lock()
            .unwrap()
            .push((stream, units, bytes));
    }

    fn normal_close_accepted(&self, notice: ExchangeNormalCloseAccepted) {
        if let Some(sender) = self
            .normal_close_reentry
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
        {
            assert!(
                sender.state.try_lock().is_ok(),
                "normal close observation runs outside the sender lock"
            );
            assert_ne!(
                sender.snapshot().status,
                ExchangeStreamSenderStatus::Open,
                "the close is recorded before it is reported"
            );
            assert_eq!(notice.stream, sender.config.stream);
            assert_eq!(notice.sender_count, sender.config.sender_count);
        }
        self.normal_closes.lock().unwrap().push(notice);
    }
    fn deliver_unit(
        &self,
        frame: ExchangeUnitFrame,
        stop: StopToken,
        activity: ExchangeCallActivity,
        done: ExchangeDeliveryCallback,
    ) {
        self.wire_requests.fetch_add(1, Ordering::AcqRel);
        assert!(
            !self.panic_data.swap(false, Ordering::AcqRel),
            "DATA startup failed"
        );
        self.calls.lock().unwrap().push_back(Call {
            frame,
            stop,
            activity,
            done,
        });
    }
    fn register_unit_demands(
        &self,
        _destination: RuntimeEndpoint,
        entries: Vec<ExchangeDemandEntry>,
        _stop: StopToken,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        done: ExchangeDemandCallback,
    ) {
        self.wire_requests.fetch_add(1, Ordering::AcqRel);
        assert!(
            !self.panic_register.swap(false, Ordering::AcqRel),
            "Register startup failed"
        );
        self.demands.lock().unwrap().extend(entries.iter().cloned());
        if self.push_grant_first.load(Ordering::Acquire) {
            for entry in &entries {
                if let ExchangeDemandOperation::Register(backlog) = &entry.operation {
                    let ranges = backlog.checked_ranges().unwrap();
                    self.notice(
                        entry.stream,
                        ExchangeGrantNotice::Facts(ExchangeStreamFacts {
                            credit_end_offset: ranges.last().unwrap().end_offset().unwrap(),
                            ..Default::default()
                        }),
                    );
                }
            }
        }
        if self.hold_controls.load(Ordering::Acquire) {
            self.control_calls.lock().unwrap().push_back(ControlCall {
                entries,
                activity,
                done,
            });
            return;
        }
        if entries
            .iter()
            .all(|entry| matches!(entry.operation, ExchangeDemandOperation::Register(_)))
        {
            let reply = self.demand_replies.lock().unwrap().pop_front();
            if let Some(reply) = reply {
                done(reply);
                return;
            }
        }
        let facts = entries
            .into_iter()
            .map(|entry| {
                let facts = match entry.operation {
                    ExchangeDemandOperation::Register(backlog) => ExchangeStreamFacts {
                        credit_end_offset: if self.grant.load(Ordering::Relaxed) {
                            backlog
                                .checked_ranges()
                                .unwrap()
                                .last()
                                .unwrap()
                                .end_offset()
                                .unwrap()
                        } else {
                            0
                        },
                        ..Default::default()
                    },
                    ExchangeDemandOperation::TerminalEnd(end) => ExchangeStreamFacts {
                        custody_through: u64::from(end.sequence == ExchangeUnitSequence::FIRST),
                        observed_end_sequence: Some(end.sequence),
                        ..Default::default()
                    },
                };
                (entry.stream, Ok(facts))
            })
            .collect();
        let target = std::num::NonZeroUsize::new(self.target_bytes.load(Ordering::Relaxed))
            .unwrap_or(std::num::NonZeroUsize::MAX);
        done(ExchangeDemandCallOutcome::Observed(target, facts));
    }
    fn watch_unit_facts(
        &self,
        _destination: RuntimeEndpoint,
        stream: ExchangeStreamIdentity,
        wake: ExchangeGrantWake,
    ) -> Result<crate::runtime::task::io::exchange_unit::ExchangeGrantRegistration, FailureFact>
    {
        self.wire_requests.fetch_add(1, Ordering::AcqRel);
        if self.refuse_watch.load(Ordering::Acquire) {
            return Err(contract_failure());
        }
        let installing = self.installing.lock().unwrap().take();
        if let Some((ready, resume)) = installing {
            ready.wait();
            resume.wait();
        }
        self.watches.lock().unwrap().insert(stream, wake.clone());
        if self.resynchronize_on_watch.load(Ordering::Acquire) {
            self.notice(stream, ExchangeGrantNotice::Resynchronize);
        }
        let watches = self.watches.clone();
        Ok(
            crate::runtime::task::io::exchange_unit::ExchangeGrantRegistration::new(move || {
                let mut table = watches.lock().unwrap();
                if table
                    .get(&stream)
                    .is_some_and(|entry| entry.same_watch(&wake))
                {
                    table.remove(&stream);
                }
            }),
        )
    }
    fn schedule_unit_retry(
        &self,
        _delay: Duration,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        retry: crate::runtime::task::io::exchange_unit::ExchangeRetryCallback,
    ) {
        assert!(
            !self.panic_retry.swap(false, Ordering::AcqRel),
            "retry startup failed"
        );
        if self.refuse_retry.load(Ordering::Acquire) {
            retry(Err(contract_failure()));
            return;
        }
        self.retries.lock().unwrap().push_back(Box::new(move || {
            retry(Ok(()));
            drop(activity);
        }));
    }
}

#[cfg(novarocks_dev_controls)]
struct ScriptedSendHold(Arc<Mutex<Option<Retry>>>);

#[cfg(novarocks_dev_controls)]
impl ExchangeSendTestHold for ScriptedSendHold {
    fn run(
        self: Box<Self>,
        _: StopToken,
        activity: ExchangeCallActivity,
        release: Box<dyn FnOnce(Result<(), FailureFact>) + Send>,
    ) {
        assert!(
            self.0
                .lock()
                .unwrap()
                .replace(Box::new(move || {
                    release(Ok(()));
                    drop(activity);
                }))
                .is_none()
        );
    }
}
fn stream_in_query(ordinal: u32, query: i64) -> ExchangeStreamIdentity {
    static PEER: OnceLock<WorkerProcessId> = OnceLock::new();
    stream_in_query_at_peer(
        ordinal,
        query,
        *PEER.get_or_init(novarocks_cluster_types::testkit::worker_process_id),
    )
}
fn stream_in_query_at_peer(
    ordinal: u32,
    query: i64,
    peer: WorkerProcessId,
) -> ExchangeStreamIdentity {
    let execution =
        QueryExecutionId::new(QueryId::new(query, 2), AttemptId::new(1).unwrap()).unwrap();
    let task = |n, process| {
        TaskIdentity::new(
            execution,
            StageId::new(n).unwrap(),
            TaskId::new(n).unwrap(),
            process,
        )
    };
    ExchangeStreamIdentity::try_new(
        ExchangeSource::new(
            task(1, novarocks_cluster_types::testkit::worker_process_id()),
            ordinal,
        ),
        task(2, peer),
        FragmentNodeId::new(7),
    )
    .unwrap()
}
fn sender(
    transport: Arc<Scripted>,
    scheduler: Arc<ExchangeUnitSendScheduler>,
    ordinal: u32,
    delivery: ExchangeDeliveryRequirement,
) -> Arc<ExchangeStreamSender> {
    sender_in_query(transport, scheduler, ordinal, delivery, 1, None)
}
fn sender_in_query(
    transport: Arc<Scripted>,
    scheduler: Arc<ExchangeUnitSendScheduler>,
    ordinal: u32,
    delivery: ExchangeDeliveryRequirement,
    query: i64,
    observation: Option<novarocks_memory::lane::LaneShards>,
) -> Arc<ExchangeStreamSender> {
    ExchangeStreamSender::try_new(
        ExchangeStreamSenderConfig {
            stream: stream_in_query(ordinal, query),
            destination: RuntimeEndpoint::new("127.0.0.1", 9000).unwrap(),
            sender_count: 16,
            delivery,
            retry_delay: Duration::from_millis(1),
        },
        transport,
        scheduler,
        Arc::new(Observable::new()),
        observation,
    )
    .unwrap()
}
fn scheduler(calls: usize) -> Arc<ExchangeUnitSendScheduler> {
    ExchangeUnitSendScheduler::try_new(calls, None).unwrap()
}

#[test]
fn publisher_assigns_a_sequence_before_the_peer_checks_a_wide_unit() {
    let transport = Arc::new(Scripted::default());
    let sender = sender(
        transport.clone(),
        scheduler(4),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    let payload = Bytes::from(vec![7u8; 65 * 1024 * 1024]);
    assert_eq!(
        sender.publish(&payload, false).unwrap().data_sequence,
        Some(1)
    );
    assert_eq!(transport.queued(), 0);
    sender.stop();
}
fn publish(
    sender: &Arc<ExchangeStreamSender>,
    bytes: &'static [u8],
    end: bool,
) -> PublishedStreamRange {
    sender.publish(&Bytes::from_static(bytes), end).unwrap()
}

#[test]
fn credit_before_target_sends_single_units_then_packs_the_unsent_suffix() {
    let transport = Arc::new(Scripted::default());
    transport.hold_controls.store(true, Ordering::Release);
    let sender = sender(
        transport.clone(),
        scheduler(4),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    let stream = sender.config.stream;
    publish(&sender, b"one", false);
    let first = transport.control_calls.lock().unwrap().pop_front().unwrap();
    // The receiver can only grant what has already been advertised.
    transport.hold_controls.store(false, Ordering::Release);
    (first.done)(ExchangeDemandCallOutcome::Unknown("lost".into()));
    drop(first.activity);
    publish(&sender, b"two", false);
    publish(&sender, b"tri", false);
    publish(&sender, b"end", true);
    transport.hold_controls.store(true, Ordering::Release);
    transport.retry();
    let demand = transport.control_calls.lock().unwrap().pop_front().unwrap();
    let grant = |credit_end_offset| {
        transport.notice(
            stream,
            ExchangeGrantNotice::Facts(ExchangeStreamFacts {
                credit_end_offset,
                ..Default::default()
            }),
        )
    };
    grant(6);
    for sequence in 1..=2 {
        let call = transport.take();
        let batch = &call.frame.receiver;
        assert_eq!(batch.units.len(), 1);
        assert_eq!(batch.units[0].range.sequence.get(), sequence);
        assert!(batch.terminal_end.is_none() && batch.backlog.is_none());
        call.complete(sequence);
    }
    assert_eq!(transport.queued(), 0);
    transport.hold_controls.store(false, Ordering::Release);
    (demand.done)(ExchangeDemandCallOutcome::Observed(
        std::num::NonZeroUsize::new(9).unwrap(),
        vec![(stream, Ok(ExchangeStreamFacts::default()))],
    ));
    drop(demand.activity);
    grant(12);
    let suffix = transport.take();
    assert_eq!(suffix.frame.receiver.units.len(), 2);
    assert_eq!(suffix.frame.receiver.units[0].range.sequence.get(), 3);
    assert_eq!(
        suffix.frame.receiver.terminal_end.unwrap().sequence.get(),
        5
    );
    suffix.complete(5);
    assert_eq!(transport.queued(), 0);
}

#[test]
fn a_grant_pushed_before_the_first_demand_returns_is_used_without_a_reconnect() {
    let transport = Arc::new(Scripted::default());
    transport.push_grant_first.store(true, Ordering::Release);
    transport.hold_controls.store(true, Ordering::Release);
    let sender = sender(
        transport.clone(),
        scheduler(4),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&sender, b"one", true);
    assert_eq!(transport.control_calls.lock().unwrap().len(), 1);
    let call = transport.take();
    assert_eq!(call.frame.receiver.units.len(), 1);
    call.complete(1);
    let demand = transport.control_calls.lock().unwrap().pop_front().unwrap();
    (demand.done)(ExchangeDemandCallOutcome::Observed(
        std::num::NonZeroUsize::MAX,
        vec![(
            sender.config.stream,
            Ok(ExchangeStreamFacts {
                credit_end_offset: 3,
                ..Default::default()
            }),
        )],
    ));
    drop(demand.activity);
    let registrations = transport
        .demands
        .lock()
        .unwrap()
        .iter()
        .filter(|entry| matches!(entry.operation, ExchangeDemandOperation::Register(_)))
        .count();
    assert_eq!(registrations, 1);
    assert_eq!(sender.failure(), None);
    sender.stop();
}

#[test]
fn a_refused_watch_fails_the_stream_before_any_demand() {
    let transport = Scripted::granting();
    transport.refuse_watch.store(true, Ordering::Release);
    let sender = sender(
        transport.clone(),
        scheduler(4),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    let _ = sender.publish(&Bytes::from_static(b"one"), false);
    assert_eq!(sender.failure(), Some(contract_failure()));
    assert!(transport.demands.lock().unwrap().is_empty());
    assert_eq!(transport.queued(), 0);
    assert_eq!(sender.snapshot().active_control_calls, 0);
    assert!(!sender.try_diagnostic_snapshot().unwrap().demand_active);
}

#[test]
fn a_reconnect_around_the_first_demand_registers_again_and_sends_each_unit_once() {
    // The connection can be rebuilt before the first demand or after it.
    for reconnect_before_demand in [true, false] {
        let transport = Arc::new(Scripted::default());
        transport
            .resynchronize_on_watch
            .store(reconnect_before_demand, Ordering::Release);
        let sender = sender(
            transport.clone(),
            scheduler(4),
            1,
            ExchangeDeliveryRequirement::DemandDriven,
        );
        let stream = sender.config.stream;
        publish(&sender, b"one", false);
        if !reconnect_before_demand {
            transport.notice(stream, ExchangeGrantNotice::Resynchronize);
        }
        let demands = transport.demands.lock().unwrap().clone();
        assert_eq!(demands.len(), if reconnect_before_demand { 1 } else { 2 });
        assert!(demands.iter().all(|entry| *entry == demands[0]));
        // Both answers carry the same grant, which is spent once.
        for _ in 0..2 {
            transport.notice(
                stream,
                ExchangeGrantNotice::Facts(ExchangeStreamFacts {
                    credit_end_offset: 3,
                    ..Default::default()
                }),
            );
        }
        let call = transport.take();
        assert_eq!(call.frame.receiver.units.len(), 1);
        assert_eq!(transport.queued(), 0);
        call.complete(1);
        assert_eq!(transport.queued(), 0);
        assert_eq!(sender.failure(), None);
        sender.stop();
    }
}

#[test]
fn blocked_data_slot_only_defers_registration_when_next_packet_can_carry_demand() {
    // A three-byte Unit costs four bytes in this fixture. Each announced
    // length adds one, including lengths of intervening credited Units.
    for (target, credited, attach) in [
        (3, 1, false),
        (4, 1, false),
        (5, 1, true),
        (5, 2, false),
        (6, 2, true),
    ] {
        let transport = Arc::new(Scripted::default());
        transport.target_bytes.store(target, Ordering::Relaxed);
        let scheduler = scheduler(1);
        let blocker = sender(
            transport.clone(),
            scheduler.clone(),
            1,
            ExchangeDeliveryRequirement::DemandDriven,
        );
        let waiting = sender(
            transport.clone(),
            scheduler,
            2,
            ExchangeDeliveryRequirement::DemandDriven,
        );
        let grant = |sender: &ExchangeStreamSender, credit_end_offset| {
            transport.notice(
                sender.config.stream,
                ExchangeGrantNotice::Facts(ExchangeStreamFacts {
                    credit_end_offset,
                    ..Default::default()
                }),
            )
        };
        publish(&blocker, b"abc", false);
        grant(&blocker, 3);
        let call = transport.take();
        publish(&waiting, b"one", false);
        if credited == 2 {
            publish(&waiting, b"two", false);
        }
        grant(&waiting, 3 * credited as u64);
        publish(&waiting, b"new", false);
        grant(&waiting, 3 * credited as u64);
        assert_eq!(transport.queued(), 0);
        let count = || {
            transport
                .demands
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.stream == waiting.config.stream)
                .count()
        };
        assert_eq!(count(), credited + usize::from(!attach));
        call.complete(1);
        let data = transport.take();
        assert_eq!(data.frame.receiver.backlog.is_some(), attach);
        assert_eq!(count(), credited + usize::from(!attach));
        data.complete(1);
        if credited == 2 {
            transport.take().complete(2);
        }
        assert_eq!(count(), credited + usize::from(!attach));
        blocker.stop();
        waiting.stop();
    }
}

#[test]
fn publishes_several_units_before_grant_and_offers_only_complete_credited_ranges() {
    let transport = Arc::new(Scripted::default());
    let scheduler = scheduler(16);
    let sender = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    let mut invalid = sender.config.clone();
    invalid.retry_delay = Duration::ZERO;
    assert!(matches!(
        ExchangeStreamSender::try_new(
            invalid,
            transport.clone(),
            scheduler.clone(),
            Arc::new(Observable::new()),
            None,
        ),
        Err(ExchangeUnitSenderError::InvalidLimits)
    ));
    assert_eq!(publish(&sender, b"one", false).data_sequence, Some(1));
    assert_eq!(publish(&sender, b"second", false).data_sequence, Some(2));
    assert_eq!(sender.snapshot().retention.produced_through, 2);
    assert_eq!(sender.snapshot().retention.offered_through, 0);
    assert_eq!(scheduler.snapshot().bytes, 0);
    transport.notice(
        sender.config.stream,
        ExchangeGrantNotice::Facts(ExchangeStreamFacts {
            credit_end_offset: 3,
            ..Default::default()
        }),
    );
    let first = transport.take();
    let ranges = first.frame.receiver.request_range().unwrap();
    assert_eq!((ranges.first.get(), ranges.last.get()), (1, 1));
    assert_eq!(
        first.frame.receiver.backlog.as_ref().unwrap().start_offset,
        3
    );
    assert_eq!(sender.snapshot().retention.offered_through, 1);
    first.complete(1);
    sender.stop();
}

#[test]
fn sender_task_limit_refuses_data_and_end_before_sequence_publication() {
    use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::ptr::NonNull;

    struct Payload {
        allocator: Arc<AttributingAllocator<System>>,
        data: NonNull<u8>,
        layout: Layout,
    }
    // SAFETY: the allocation is moved into Bytes, shared only immutably, and
    // released by its sole owner on the thread dropping the last alias.
    unsafe impl Send for Payload {}
    impl AsRef<[u8]> for Payload {
        fn as_ref(&self) -> &[u8] {
            // SAFETY: the live, initialized allocation spans this exact slice.
            unsafe { std::slice::from_raw_parts(self.data.as_ptr(), self.layout.size()) }
        }
    }
    impl Drop for Payload {
        fn drop(&mut self) {
            // SAFETY: release the successful allocation with its original layout.
            unsafe { self.allocator.dealloc(self.data.as_ptr(), self.layout) };
        }
    }

    let limit = 16 * 1024 * 1024;
    let manager = LocalMemoryManager::for_worker(64 << 20, 0, limit).unwrap();
    let query = manager.open_query(ExternalRef::new(2, 3), None).unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let transport = Scripted::granting();
    let sender = ExchangeStreamSender::try_new_with_memory(
        ExchangeStreamSenderConfig {
            stream: stream_in_query(1, 1),
            destination: RuntimeEndpoint::new("127.0.0.1", 9000).unwrap(),
            sender_count: 16,
            delivery: ExchangeDeliveryRequirement::DemandDriven,
            retry_delay: Duration::from_millis(1),
        },
        transport.clone(),
        scheduler(4096),
        Arc::new(Observable::new()),
        None,
        Some(ExchangeCallMemory {
            context: scope.clone(),
            control: Arc::new(RuntimeErrorState::default()),
        }),
        None,
    )
    .unwrap();
    let first = Bytes::from_static(b"existing");
    let range = sender.publish(&first, false).unwrap();
    assert_eq!(range.data_sequence, Some(1));

    let mut prior = scope.growth();
    prior.set_bytes(limit).unwrap();
    let layout = Layout::from_size_align(1024, 8).unwrap();
    let allocator = Arc::new(AttributingAllocator::new(System));
    let payload = scope
        .run(|| {
            // SAFETY: initialize all bytes; Payload takes the sole release.
            let data = NonNull::new(unsafe { allocator.alloc_zeroed(layout) }).unwrap();
            Bytes::from_owner(Payload {
                allocator: allocator.clone(),
                data,
                layout,
            })
        })
        .unwrap();
    let in_flight = transport.take();
    let before = sender.snapshot();
    let refusal = sender.publish(&payload, true).unwrap_err();
    let ExchangeUnitSenderError::TaskMemory(refusal) = refusal else {
        panic!("the original Task memory check must refuse publication");
    };
    assert_eq!(sender.snapshot(), before);
    let refusal_fact = refusal.failure_fact();
    let bytes = refusal_fact.resource().unwrap();
    assert_eq!(bytes.committed, Some(limit));
    assert_eq!(
        bytes.requested,
        Some((1024 + ATTRIBUTION_TOKEN_BYTES) as u64)
    );
    let end = sender.finish().unwrap_err();
    assert_eq!(end.failure_fact(), refusal_fact);
    assert_eq!(sender.snapshot(), before);
    assert_eq!(transport.queued(), 0);
    drop(payload);
    assert_eq!(allocator.snapshot().live_bytes, 0);
    drop(prior);
    assert_eq!(query.accounted_bytes(), 0);
    in_flight.complete(1);
    sender.stop();
}

#[test]
fn unknown_retains_bytes_but_actual_exit_unblocks_a_healthy_peer() {
    let transport = Scripted::granting();
    let scheduler = scheduler(1);
    let dead = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    let healthy = sender(
        transport.clone(),
        scheduler.clone(),
        2,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&dead, b"one", false);
    publish(&healthy, b"two", false);
    assert_eq!(transport.queued(), 1);
    let first = transport.take();
    let pointer = first.frame.receiver.units[0].payload.as_ptr();
    (first.done)(ExchangeCallOutcome::Unknown("lost reply".into()));
    assert_eq!(scheduler.snapshot().bytes, 3);
    assert_eq!(dead.snapshot().retention.data_positions, 1);
    drop(first.activity);
    let healthy_call = transport.take();
    assert_eq!(healthy_call.frame.receiver.stream, healthy.config.stream);
    transport.retry();
    assert_eq!(transport.queued(), 0);
    healthy_call.complete(1);
    let replay = transport.take();
    assert_eq!(replay.frame.receiver.stream, dead.config.stream);
    assert_eq!(replay.frame.receiver.units[0].range.sequence.get(), 1);
    assert_eq!(replay.frame.receiver.units[0].payload.as_ptr(), pointer);
    replay.complete(1);
    assert_eq!(scheduler.snapshot().bytes, 0);
    dead.stop();
    healthy.stop();
}

#[test]
fn out_of_order_admission_waits_for_the_custody_prefix_without_replay() {
    let transport = Scripted::granting();
    let scheduler = scheduler(16);
    let sender = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&sender, b"one", false);
    let first = transport.take();
    assert_eq!(first.frame.receiver.request_range().unwrap().first.get(), 1);
    publish(&sender, b"two", false);
    let later = transport.take();
    assert_eq!(later.frame.receiver.request_range().unwrap().first.get(), 2);
    assert_eq!(scheduler.snapshot().calls, 2);

    // The first request stays in flight while the receiver accepts Unit 2.
    later.complete(0);
    assert_eq!(scheduler.snapshot().calls, 1);
    assert_eq!(scheduler.snapshot().bytes, 3);
    assert_eq!(sender.snapshot().retention.consumed_through, 0);
    assert_eq!(sender.snapshot().retention.data_positions, 2);
    assert_eq!(sender.snapshot().retention.payload_bytes, 6);
    assert!(transport.retries.lock().unwrap().is_empty());
    assert_eq!(transport.queued(), 0);
    assert!(sender.snapshot().watching);

    transport.notice(
        sender.config.stream,
        ExchangeGrantNotice::Facts(ExchangeStreamFacts {
            custody_through: 2,
            credit_end_offset: 6,
            ..Default::default()
        }),
    );
    assert_eq!(sender.snapshot().retention.data_positions, 0);
    first.complete(2);
    assert_eq!(scheduler.snapshot().calls, 0);
    assert!(transport.retries.lock().unwrap().is_empty());
    sender.stop();
}

#[test]
fn stop_preserves_actual_call_activity_until_its_real_exit() {
    let transport = Scripted::granting();
    let scheduler = scheduler(16);
    let sender = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&sender, b"one", false);
    sender.stop();
    sender.stop();
    let call = transport.take();
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::Stopped
    );
    assert_eq!(sender.snapshot().active_calls, 1);
    assert_eq!(scheduler.snapshot().bytes, 3);
    assert_eq!(call.frame.receiver.units[0].payload.as_ref(), b"one");
    (call.done)(ExchangeCallOutcome::NotProcessed("cancelled".into()));
    assert_eq!(scheduler.snapshot().bytes, 3);
    drop(call.activity);
    assert_eq!(scheduler.snapshot().calls, 0);
    assert_eq!(sender.snapshot().active_calls, 0);
}

#[test]
fn concurrent_publishers_share_one_contiguous_sequence_domain() {
    let transport = Scripted::granting();
    let scheduler = scheduler(1024);
    let sender = sender(
        transport.clone(),
        scheduler,
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let handles = (0..8)
        .map(|_| {
            let sender = sender.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let payload = Bytes::from_static(b"x");
                barrier.wait();
                sender
                    .publish(&payload, false)
                    .unwrap()
                    .data_sequence
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
    let mut sequences = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect::<Vec<_>>();
    sequences.sort_unstable();
    assert_eq!(sequences, (1..=8).collect::<Vec<_>>());
    assert_eq!(sender.snapshot().retention.produced_through, 8);
    sender.stop();
    while transport.queued() > 0 {
        let call = transport.take();
        drop(call);
    }
}

#[test]
fn empty_stream_end_needs_no_grant_and_custody_is_not_consumption() {
    let transport = Arc::new(Scripted::default());
    let scheduler = scheduler(16);
    let sender = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    assert_eq!(sender.finish().unwrap().end_sequence, Some(1));
    assert_eq!(transport.queued(), 0);
    assert!(matches!(
        transport.demands.lock().unwrap().as_slice(),
        [ExchangeDemandEntry { operation: ExchangeDemandOperation::TerminalEnd(end), .. }]
            if end.sequence == ExchangeUnitSequence::FIRST && end.end_offset == 0
    ));
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::CustodyComplete
    );
    assert_eq!(scheduler.snapshot().calls, 0);
}

#[test]
fn unit_and_end_can_be_offered_before_earlier_custody() {
    let transport = Scripted::granting();
    let scheduler = scheduler(16);
    let sender = sender(
        transport.clone(),
        scheduler,
        1,
        ExchangeDeliveryRequirement::MustDrain,
    );
    publish(&sender, b"one", false);
    assert_eq!(publish(&sender, b"two", true).end_sequence, Some(3));
    let first = transport.take();
    let last = transport.take();
    assert_eq!(last.frame.receiver.terminal_end.unwrap().sequence.get(), 3);
    last.complete(0);
    assert_eq!(sender.snapshot().retention.consumed_through, 0);
    first.complete(3);
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::CustodyComplete
    );
}

#[test]
fn saturated_data_message_falls_back_to_registering_the_same_end() {
    let transport = Scripted::granting();
    transport.target_bytes.store(4, Ordering::Relaxed);
    let scheduler = scheduler(1);
    let sender = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::MustDrain,
    );
    assert_eq!(publish(&sender, b"one", true).end_sequence, Some(2));
    let call = transport.take();
    assert!(call.frame.receiver.terminal_end.is_none());
    assert!(transport.demands.lock().unwrap().iter().any(|entry| {
        matches!(entry.operation, ExchangeDemandOperation::TerminalEnd(end)
            if end.sequence.get() == 2 && end.end_offset == 3)
    }));
    assert_eq!(scheduler.snapshot().calls, 1);
    assert_eq!(scheduler.snapshot().counters.standalone_ends, 1);
    assert_eq!(sender.snapshot().retention.consumed_through, 0);
    call.complete(2);
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::CustodyComplete
    );
    assert_eq!(scheduler.snapshot().calls, 0);
}

#[test]
fn receiver_withdrawal_obeys_delivery_requirement_and_consumed_requires_exact_end() {
    // A receiver may withdraw before it grants any Unit. Demand replies and
    // grant subscriptions share the same committed fact author as delivery.
    for through_demand in [true, false] {
        let transport = Arc::new(Scripted::default());
        let sender = sender(
            transport.clone(),
            scheduler(16),
            1,
            ExchangeDeliveryRequirement::DemandDriven,
        );
        *transport.normal_close_reentry.lock().unwrap() = Some(Arc::downgrade(&sender));
        let facts = ExchangeStreamFacts {
            receiver_closed: Some(ExchangeUnitCloseDisposition::Withdrawn),
            ..Default::default()
        };
        if through_demand {
            transport.demand_replies.lock().unwrap().push_back(
                ExchangeDemandCallOutcome::Observed(
                    std::num::NonZeroUsize::new(16 * 1024 * 1024).unwrap(),
                    vec![(sender.config.stream, Ok(facts))],
                ),
            );
        }
        publish(&sender, b"one", false);
        if !through_demand {
            transport.notice(sender.config.stream, ExchangeGrantNotice::Facts(facts));
        }
        assert_eq!(sender.snapshot().first_offer_rows, 0);
        assert_eq!(
            transport.queued(),
            0,
            "close before grant never delivers a Unit"
        );
        assert_eq!(
            sender.snapshot().status,
            ExchangeStreamSenderStatus::Withdrawn
        );
        assert_eq!(
            *transport.normal_closes.lock().unwrap(),
            vec![ExchangeNormalCloseAccepted {
                stream: sender.config.stream,
                sender_count: sender.config.sender_count,
                facts,
            }]
        );
    }
    for delivery in [
        ExchangeDeliveryRequirement::DemandDriven,
        ExchangeDeliveryRequirement::MustDrain,
    ] {
        let transport = Scripted::granting();
        let scheduler = scheduler(16);
        let sender = sender(transport.clone(), scheduler, 1, delivery);
        publish(&sender, b"one", false);
        let call = transport.take();
        (call.done)(ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
            request_range: call.frame.receiver.request_range().unwrap(),
            verdict: ExchangeAdmissionVerdict::Idempotent,
            facts: ExchangeStreamFacts {
                receiver_closed: Some(ExchangeUnitCloseDisposition::Withdrawn),
                ..Default::default()
            },
        }));
        assert_eq!(
            sender.failure().is_some(),
            delivery == ExchangeDeliveryRequirement::MustDrain
        );
        assert_eq!(
            transport.normal_closes.lock().unwrap().len(),
            usize::from(delivery == ExchangeDeliveryRequirement::DemandDriven)
        );
        if delivery == ExchangeDeliveryRequirement::DemandDriven {
            assert_eq!(
                transport.normal_closes.lock().unwrap()[0]
                    .facts
                    .credit_end_offset,
                3
            );
        }
        drop(call.activity);
        assert_eq!(sender.snapshot().retention.data_positions, 0);
    }
    let transport = Scripted::granting();
    let sender = sender(
        transport.clone(),
        scheduler(16),
        1,
        ExchangeDeliveryRequirement::MustDrain,
    );
    publish(&sender, b"one", true);
    let call = transport.take();
    (call.done)(ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
        request_range: call.frame.receiver.request_range().unwrap(),
        verdict: ExchangeAdmissionVerdict::Applied,
        facts: ExchangeStreamFacts {
            custody_through: 2,
            credit_end_offset: 3,
            receiver_closed: Some(ExchangeUnitCloseDisposition::Consumed {
                final_sequence: ExchangeUnitSequence::try_new(1).unwrap(),
            }),
            ..Default::default()
        },
    }));
    assert!(sender.failure().is_some());
    assert!(
        transport.normal_closes.lock().unwrap().is_empty(),
        "an invalid End cannot publish a normal-close observation"
    );
    drop(call.activity);
}

#[test]
fn omitted_snapshot_stream_replays_original_demand_and_retained_item() {
    let transport = Arc::new(Scripted::default());
    let scheduler = scheduler(16);
    let sender = sender(
        transport.clone(),
        scheduler,
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&sender, b"one", false);
    transport.notice(sender.config.stream, ExchangeGrantNotice::Resynchronize);
    assert_eq!(transport.demands.lock().unwrap().len(), 2);
    transport.notice(
        sender.config.stream,
        ExchangeGrantNotice::Facts(ExchangeStreamFacts {
            credit_end_offset: 3,
            ..Default::default()
        }),
    );
    let first = transport.take();
    let bytes = first.frame.receiver.units[0].payload.clone();
    first.complete(0);
    transport.notice(sender.config.stream, ExchangeGrantNotice::Resynchronize);
    let replay = transport.take();
    assert_eq!(replay.frame.receiver.units[0].payload, bytes);
    assert_eq!(replay.frame.receiver.units[0].range.sequence.get(), 1);
    assert_eq!(sender.snapshot().retention.consumed_through, 0);
    replay.complete(1);
    sender.stop();
}

#[test]
fn byte_credit_sends_the_longest_complete_message_and_replays_only_the_unacknowledged_suffix() {
    for failure in [
        ExchangeCallOutcome::Unknown("lost batch reply".into()),
        ExchangeCallOutcome::NotProcessed("busy".into()),
    ] {
        replay_suffix(failure);
    }
}

#[test]
fn a_retry_can_include_newly_credited_rows_in_the_same_message() {
    let transport = Arc::new(Scripted::default());
    transport.target_bytes.store(16, Ordering::Relaxed);
    let scheduler = scheduler(1);
    let sender = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::MustDrain,
    );
    sender
        .publish_bytes(&Bytes::from_static(b"one"), 5, None, false)
        .unwrap();
    sender
        .publish_bytes(&Bytes::from_static(b"two"), 7, None, true)
        .unwrap();
    let grant = |credit_end_offset| {
        transport.notice(
            sender.config.stream,
            ExchangeGrantNotice::Facts(ExchangeStreamFacts {
                credit_end_offset,
                ..Default::default()
            }),
        )
    };
    grant(3);
    let first = transport.take();
    assert_eq!(sender.snapshot().first_offer_rows, 5);
    (first.done)(ExchangeCallOutcome::Unknown("lost first reply".into()));
    // Keep the sole permit until both the retry and the new grant are ready.
    transport.retry();
    grant(6);
    assert_eq!(transport.queued(), 0);
    drop(first.activity);
    let mixed = transport.take();
    assert_eq!(mixed.frame.receiver.units.len(), 2);
    assert_eq!(mixed.frame.receiver.units[0].range.sequence.get(), 1);
    assert_eq!(mixed.frame.receiver.units[1].range.sequence.get(), 2);
    assert_eq!(sender.snapshot().first_offer_rows, 12);
    let counters = scheduler.snapshot().counters;
    assert_eq!((counters.data_units, counters.replay_units), (3, 1));
    mixed.complete(3);
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::CustodyComplete
    );
}

fn replay_suffix(failure: ExchangeCallOutcome) {
    let transport = Arc::new(Scripted::default());
    transport.target_bytes.store(8, Ordering::Relaxed);
    let scheduler = scheduler(1);
    // Observe the cumulative counters before each call returns a verdict.
    let send_totals = || {
        let counters = scheduler.snapshot().counters;
        (
            counters.data_rpcs,
            counters.data_units,
            counters.replay_units,
            counters.data_wire_bytes,
            counters.replay_wire_bytes,
        )
    };
    let sender = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::MustDrain,
    );
    sender
        .publish_bytes(&Bytes::from_static(b"one"), 5, None, false)
        .unwrap();
    sender
        .publish_bytes(&Bytes::from_static(b"two"), 7, None, false)
        .unwrap();
    sender
        .publish_bytes(&Bytes::from_static(b"end"), 11, None, true)
        .unwrap();
    assert_eq!(sender.snapshot().first_offer_rows, 0);
    transport.notice(
        sender.config.stream,
        ExchangeGrantNotice::Facts(ExchangeStreamFacts {
            credit_end_offset: 9,
            ..Default::default()
        }),
    );
    let first = transport.take();
    assert_eq!(sender.snapshot().first_offer_rows, 12);
    assert_eq!(send_totals(), (1, 2, 0, 6, 0));
    assert_eq!(first.frame.receiver.units.len(), 2);
    assert_eq!(first.frame.receiver.units[0].range.start_offset, 0);
    assert_eq!(first.frame.receiver.units[1].range.start_offset, 3);
    assert!(first.frame.receiver.terminal_end.is_none());
    let unreleased = first.frame.receiver.units[1].payload.as_ptr();
    transport.notice(
        sender.config.stream,
        ExchangeGrantNotice::Facts(ExchangeStreamFacts {
            custody_through: 1,
            ..Default::default()
        }),
    );
    (first.done)(failure);
    drop(first.activity);
    assert_eq!(sender.snapshot().retention.payload_bytes, 6);
    transport.retry();
    let last = transport.take();
    assert_eq!(sender.snapshot().first_offer_rows, 23);
    assert_eq!(send_totals(), (2, 3, 0, 9, 0));
    assert_eq!(last.frame.receiver.units[0].range.sequence.get(), 3);
    assert_eq!(last.frame.receiver.terminal_end.unwrap().sequence.get(), 4);
    last.complete(1);
    let replay = transport.take();
    assert_eq!(sender.snapshot().first_offer_rows, 23);
    assert_eq!(send_totals(), (3, 4, 1, 12, 3));
    assert_eq!(replay.frame.receiver.units[0].range.sequence.get(), 2);
    assert_eq!(replay.frame.receiver.units[0].payload.as_ptr(), unreleased);
    replay.complete(4);
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::CustodyComplete
    );
    assert_eq!(scheduler.snapshot().calls, 0);
}

#[cfg(novarocks_dev_controls)]
#[test]
fn demand_driven_probe_releases_a_real_sealed_backlog_in_one_batch() {
    let transport = Scripted::granting();
    transport.hold_send.store(true, Ordering::Release);
    let sender = sender(
        transport.clone(),
        scheduler(16),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&sender, b"one", false);
    publish(&sender, b"two", false);
    assert_eq!(transport.queued(), 0);
    assert!(transport.demands.lock().unwrap().is_empty());
    assert!(transport.sealed_backlogs.lock().unwrap().is_empty());

    assert_eq!(sender.finish().unwrap().end_sequence, Some(3));
    assert_eq!(
        transport.sealed_backlogs.lock().unwrap().as_slice(),
        &[(sender.config.stream, 2, 6)]
    );
    assert!(transport.demands.lock().unwrap().is_empty());
    // Force the subscription to win the race with the Register response.
    // The replay probe must still see the sealed backlog in a single RPC.
    transport.hold_controls.store(true, Ordering::Release);
    let release = transport.release_send.lock().unwrap().take().unwrap();
    release();
    let register = transport.control_calls.lock().unwrap().pop_front().unwrap();
    let facts = ExchangeStreamFacts {
        credit_end_offset: 6,
        ..Default::default()
    };
    transport.notice(sender.config.stream, ExchangeGrantNotice::Facts(facts));
    assert_eq!(transport.queued(), 0);
    transport.hold_controls.store(false, Ordering::Release);
    (register.done)(ExchangeDemandCallOutcome::Observed(
        std::num::NonZeroUsize::new(1024).unwrap(),
        vec![(sender.config.stream, Ok(facts))],
    ));
    drop(register.activity);
    let call = transport.take();
    assert_eq!(call.frame.receiver.units.len(), 2);
    assert_eq!(call.frame.receiver.terminal_end.unwrap().sequence.get(), 3);
    call.complete(3);
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::CustodyComplete
    );
}

#[test]
fn contract_failures_keep_prior_custody_and_are_never_retried() {
    for fail_demand in [false, true] {
        let transport = Scripted::granting();
        let sender = sender(
            transport.clone(),
            scheduler(1),
            1,
            ExchangeDeliveryRequirement::DemandDriven,
        );
        let failure = contract_failure();
        if fail_demand {
            transport
                .demand_replies
                .lock()
                .unwrap()
                .push_back(ExchangeDemandCallOutcome::Refused(failure));
            publish(&sender, b"one", false);
        } else {
            publish(&sender, b"one", false);
            transport.take().complete(1);
            publish(&sender, b"two", false);
            let call = transport.take();
            (call.done)(ExchangeCallOutcome::Refused(failure));
            drop(call.activity);
        }
        assert_eq!(sender.failure(), Some(failure));
        assert_eq!(
            sender.snapshot().retention.consumed_through,
            if fail_demand { 0 } else { 1 }
        );
        assert!(transport.retries.lock().unwrap().is_empty());
        assert_eq!(transport.queued(), 0);
    }
}

// Keep the original sender's private retry queue and the shared buffer's
// generation visible while replaying a real granted range.
#[test]
fn granted_busy_reuses_the_unit_without_releasing_shared_pressure() {
    use super::super::exchange_retained_payload::ExchangeSendBuffer;
    let transport = Scripted::granting();
    let sender = sender(
        transport.clone(),
        scheduler(1),
        1,
        ExchangeDeliveryRequirement::MustDrain,
    );
    let buffer = Arc::new(ExchangeSendBuffer::new(3, Arc::new(AtomicUsize::new(0))));
    let mut payload = ExchangeRetainedPayload::new(b"one".to_vec());
    assert!(payload.charge_send_buffer(&buffer));
    sender.publish_retained(&payload, 1).unwrap();
    drop(payload);
    let first = transport.take();
    let original = first.frame.receiver.units[0].clone();
    assert_eq!(original.range.sequence.get(), 1);
    assert_eq!(sender.snapshot().credit_end_offset, 3);
    let generation = buffer.observable().generation();
    (first.done)(ExchangeCallOutcome::NotProcessed("data jobs full".into()));
    drop(first.activity);
    assert_eq!(sender.snapshot().retention.consumed_through, 0);
    assert_eq!(buffer.snapshot(), (3, 3));
    assert!(!buffer.writable(1, "input_wait"));
    assert_eq!(buffer.observable().generation(), generation);

    transport.retry();
    let retry = transport.take();
    let [unit] = retry.frame.receiver.units.as_slice() else {
        panic!("retry one unit")
    };
    assert_eq!(unit.range, original.range);
    assert_eq!(unit.payload.as_ptr(), original.payload.as_ptr());
    assert_eq!(buffer.observable().generation(), generation);
    assert_eq!(buffer.snapshot(), (3, 3));
    retry.complete(1);
    assert_eq!(sender.snapshot().retention.consumed_through, 1);
    assert_eq!(buffer.snapshot(), (0, 3));
    assert_ne!(buffer.observable().generation(), generation);
    assert_eq!(original.payload.as_ref(), b"one");
    assert_eq!(transport.queued(), 0);
    sender.stop();
}

#[test]
fn repeated_busy_on_distinct_granted_ranges_cannot_restart_stopped_data() {
    let transport = Scripted::granting();
    let sender = sender(
        transport.clone(),
        scheduler(2),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&sender, b"one", false);
    publish(&sender, b"two", false);
    assert_eq!(transport.queued(), 2);
    for _ in 0..2 {
        let call = transport.take();
        (call.done)(ExchangeCallOutcome::NotProcessed("busy".into()));
        drop(call.activity);
    }
    assert_eq!(sender.snapshot().retention.consumed_through, 0);
    assert_eq!(sender.snapshot().retention.payload_bytes, 6);
    assert_eq!(transport.retries.lock().unwrap().len(), 2);
    sender.stop();
    transport.retry();
    transport.retry();
    assert_eq!(transport.queued(), 0);
    assert!(transport.retries.lock().unwrap().is_empty());
}

#[test]
fn subscription_refusal_is_originating_and_never_retried() {
    let transport = Scripted::granting();
    let scheduler = scheduler(16);
    let sender = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::MustDrain,
    );
    publish(&sender, b"one", false);
    let call = transport.take();
    let failure = contract_failure();
    transport.notice(sender.config.stream, ExchangeGrantNotice::Refused(failure));
    assert_eq!(sender.failure(), Some(failure));
    assert_eq!(sender.snapshot().retention.data_positions, 0);
    assert_eq!(scheduler.snapshot().bytes, 3);
    assert!(transport.retries.lock().unwrap().is_empty());
    (call.done)(ExchangeCallOutcome::Unknown(
        "late transport timeout".into(),
    ));
    assert!(transport.retries.lock().unwrap().is_empty());
    drop(call.activity);
    assert_eq!(scheduler.snapshot().calls, 0);
    assert_eq!(sender.snapshot().active_calls, 0);
}

#[test]
fn exact_consumed_proof_covers_its_end_even_with_an_older_custody_snapshot() {
    let transport = Scripted::granting();
    let sender = sender(
        transport.clone(),
        scheduler(16),
        1,
        ExchangeDeliveryRequirement::MustDrain,
    );
    publish(&sender, b"one", true);
    let call = transport.take();
    (call.done)(ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
        request_range: call.frame.receiver.request_range().unwrap(),
        verdict: ExchangeAdmissionVerdict::Idempotent,
        facts: ExchangeStreamFacts {
            custody_through: 1,
            credit_end_offset: 3,
            receiver_closed: Some(ExchangeUnitCloseDisposition::Consumed {
                final_sequence: ExchangeUnitSequence::try_new(2).unwrap(),
            }),
            ..Default::default()
        },
    }));
    drop(call.activity);
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::CustodyComplete
    );
    assert_eq!(sender.snapshot().retention.consumed_through, 2);
}

#[test]
fn a_many_stream_query_does_not_take_the_single_stream_querys_turn() {
    let transport = Scripted::granting();
    let scheduler = scheduler(1);
    let active = sender_in_query(
        transport.clone(),
        scheduler.clone(),
        0,
        ExchangeDeliveryRequirement::DemandDriven,
        1,
        None,
    );
    publish(&active, b"one", false);
    let many = (1..=6)
        .map(|ordinal| {
            sender_in_query(
                transport.clone(),
                scheduler.clone(),
                ordinal,
                ExchangeDeliveryRequirement::DemandDriven,
                1,
                None,
            )
        })
        .collect::<Vec<_>>();
    for stream in &many {
        publish(stream, b"one", false);
    }
    let single = sender_in_query(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
        2,
        None,
    );
    publish(&single, b"two", false);
    assert_eq!(transport.queued(), 1);
    transport.take().complete(1);
    let first_a = transport.take();
    assert_eq!(
        first_a
            .frame
            .receiver
            .stream
            .source()
            .task()
            .query_execution_id(),
        active.config.stream.source().task().query_execution_id()
    );
    first_a.complete(1);
    let first_b = transport.take();
    assert_eq!(first_b.frame.receiver.stream, single.config.stream);
    assert!(
        many.iter()
            .filter(|sender| sender.snapshot().retention.consumed_through == 0)
            .count()
            >= 5
    );
    first_b.complete(1);
    active.stop();
    single.stop();
    for stream in &many {
        stream.stop();
    }
    while transport.queued() > 0 {
        drop(transport.take());
    }
    assert_eq!(scheduler.snapshot().calls, 0);
}

#[test]
fn shared_scheduler_sends_for_the_next_query_under_its_own_observation() {
    use novarocks_memory::attribution::AttributingAllocator;
    use novarocks_memory::lane::RecordRef;
    use std::alloc::{GlobalAlloc, Layout, System};

    let manager = crate::runtime::execution_runtime::test_memory_manager();
    let first_owner = manager.create_service_observation();
    let next_owner = manager.create_service_observation();
    let expected = next_owner.explicit_owner().reference().unwrap();
    let transport = Scripted::granting();
    let service = manager.create_service_observation();
    let scheduler = ExchangeUnitSendScheduler::try_new(1, Some(service.clone())).unwrap();
    let service_origin = first_owner.run(|| {
        scheduler.update_state(|_| crate::runtime::execution_services::test_attributed_allocation())
    });
    assert_eq!(
        service_origin,
        service.explicit_owner().reference().unwrap()
    );
    let manager = novarocks_memory::LocalMemoryManager::for_worker(8192, 0, 4096).unwrap();
    let query = manager
        .open_query(novarocks_memory::ExternalRef::new(0, 1), None)
        .unwrap();
    let attempt = Arc::new(novarocks_memory::AttemptMemoryLimit::new());
    let task = query
        .open_memory_context(&attempt, novarocks_memory::MemoryConsumer::Stage(1))
        .unwrap();
    task.run(|| {
        use crate::runtime::execution_services::test_attributed_allocation;
        let scheduler_origin = scheduler.update_state(|_| test_attributed_allocation());
        assert_eq!(scheduler_origin, service_origin);
        assert_eq!(test_attributed_allocation(), task.record_ref());
    })
    .unwrap();
    let first = sender_in_query(
        transport.clone(),
        scheduler.clone(),
        0,
        ExchangeDeliveryRequirement::DemandDriven,
        1,
        Some(first_owner.clone()),
    );
    let next = sender_in_query(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
        2,
        Some(next_owner),
    );
    publish(&first, b"one", false);
    publish(&next, b"two", false);
    assert_eq!(transport.queued(), 1);
    assert_eq!(next.snapshot().active_calls, 0);

    let origin = Arc::new(Mutex::new(None));
    let sample = origin.clone();
    next.observable().add_observer(Arc::new(move || {
        let mut sample = sample.lock().unwrap();
        if sample.is_none() {
            let allocator = AttributingAllocator::new(System);
            let layout = Layout::from_size_align(1024, 8).unwrap();
            // SAFETY: valid tagged layout, exact address and paired release.
            let block = unsafe { allocator.alloc(layout) };
            assert!(!block.is_null());
            // SAFETY: the tagged wrapper initialized the 8-byte source tail.
            *sample = Some(unsafe { RecordRef::read(block.add(layout.size())) });
            // SAFETY: release the same block with the same allocator and layout.
            unsafe { allocator.dealloc(block, layout) };
        }
    }));
    first_owner.run(|| transport.take().complete(1));
    let call = transport.take();
    assert_eq!(call.frame.receiver.stream, next.config.stream);
    assert_eq!(*origin.lock().unwrap(), Some(expected));
    call.complete(1);
    assert_eq!(scheduler.snapshot().calls, 0);
}

#[test]
fn final_owner_exit_removes_watch_and_does_not_restart_queued_retries() {
    let transport = Arc::new(Scripted::default());
    let sender = sender(
        transport.clone(),
        scheduler(16),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    let stream = sender.config.stream;
    let data_stop = sender.stop.view();
    publish(&sender, b"one", false);
    assert!(transport.watches.lock().unwrap().contains_key(&stream));
    transport
        .demand_replies
        .lock()
        .unwrap()
        .push_back(ExchangeDemandCallOutcome::Unknown(
            "lost demand reply".into(),
        ));
    transport.notice(stream, ExchangeGrantNotice::Resynchronize);
    let sent = transport.demands.lock().unwrap().len();
    let weak = Arc::downgrade(&sender);
    drop(sender);
    assert!(weak.upgrade().is_none());
    assert!(transport.watches.lock().unwrap().is_empty());
    assert!(data_stop.is_stopped());
    transport.retry();
    assert_eq!(transport.demands.lock().unwrap().len(), sent);
}

#[test]
fn peer_blocked_large_unit_does_not_block_a_healthy_peer() {
    let transport = Scripted::granting();
    let scheduler = ExchangeUnitSendScheduler::try_new(1, None).unwrap();
    let first = sender_in_query(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
        1,
        None,
    );
    let stream = first.config.stream;
    let mut config = first.config.clone();
    config.stream = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(stream.source().task(), 2),
        stream.destination(),
        stream.destination_node(),
    )
    .unwrap();
    let blocked = ExchangeStreamSender::try_new(
        config,
        transport.clone(),
        scheduler.clone(),
        Arc::new(Observable::new()),
        None,
    )
    .unwrap();
    let mut healthy_config = first.config.clone();
    healthy_config.stream =
        stream_in_query_at_peer(1, 2, novarocks_cluster_types::testkit::worker_process_id());
    let healthy = ExchangeStreamSender::try_new(
        healthy_config,
        transport.clone(),
        scheduler.clone(),
        Arc::new(Observable::new()),
        None,
    )
    .unwrap();
    publish(&first, b"one", false);
    publish(&blocked, b"12345678", false);
    publish(&healthy, b"x", false);
    assert_eq!(scheduler.snapshot().bytes, 4);
    assert_eq!(transport.queued(), 2);
    let first_call = transport.take();
    let healthy_call = transport.take();
    assert_eq!(healthy_call.frame.receiver.stream, healthy.config.stream);
    healthy_call.complete(1);
    assert_eq!(transport.queued(), 0);
    first_call.complete(1);
    let blocked_call = transport.take();
    assert_eq!(blocked_call.frame.receiver.stream, blocked.config.stream);
    blocked_call.complete(1);
    first.stop();
    blocked.stop();
    healthy.stop();
}

#[test]
fn a_normal_close_reported_by_the_peer_never_forges_a_local_exit() {
    let proofs = [
        ExchangeStreamFacts {
            receiver_closed: Some(ExchangeUnitCloseDisposition::Withdrawn),
            ..Default::default()
        },
        ExchangeStreamFacts {
            custody_through: 1,
            credit_end_offset: 3,
            receiver_closed: Some(ExchangeUnitCloseDisposition::Consumed {
                final_sequence: ExchangeUnitSequence::try_new(2).unwrap(),
            }),
            ..Default::default()
        },
    ];
    for facts in proofs {
        let transport = Scripted::granting();
        let scheduler = scheduler(16);
        let sender = sender(
            transport.clone(),
            scheduler.clone(),
            1,
            if matches!(
                facts.receiver_closed,
                Some(ExchangeUnitCloseDisposition::Consumed { .. })
            ) {
                ExchangeDeliveryRequirement::MustDrain
            } else {
                ExchangeDeliveryRequirement::DemandDriven
            },
        );
        publish(&sender, b"one", true);
        let call = transport.take();
        (call.done)(ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
            request_range: call.frame.receiver.request_range().unwrap(),
            verdict: ExchangeAdmissionVerdict::Idempotent,
            facts,
        }));
        assert_eq!(transport.normal_closes.lock().unwrap().len(), 1);
        assert_eq!(sender.snapshot().active_calls, 1);
        assert_eq!(scheduler.snapshot().bytes, 3);
        assert_eq!(
            sender.snapshot().retention.consumed_through,
            if matches!(
                facts.receiver_closed,
                Some(ExchangeUnitCloseDisposition::Consumed { .. })
            ) {
                2
            } else {
                0
            },
        );
        sender.stop();
        assert!(transport.retries.lock().unwrap().is_empty());
        assert_eq!(sender.snapshot().active_calls, 1);
        drop(call.activity);
        assert_eq!(sender.snapshot().active_calls, 0);
        assert_eq!(scheduler.snapshot().calls, 0);
    }
}

fn invalid_peer_facts() -> [ExchangeStreamFacts; 3] {
    [
        ExchangeStreamFacts {
            receiver_closed: Some(ExchangeUnitCloseDisposition::Withdrawn),
            ..Default::default()
        },
        ExchangeStreamFacts {
            custody_through: 1,
            credit_end_offset: 3,
            receiver_closed: Some(ExchangeUnitCloseDisposition::Consumed {
                final_sequence: ExchangeUnitSequence::try_new(1).unwrap(),
            }),
            ..Default::default()
        },
        ExchangeStreamFacts {
            custody_through: 3,
            credit_end_offset: 30,
            ..Default::default()
        },
    ]
}

#[test]
fn invalid_late_peer_facts_fail_without_reviving_the_sealed_stream() {
    for facts in invalid_peer_facts() {
        let transport = Scripted::granting();
        let scheduler = scheduler(16);
        let sender = sender(
            transport.clone(),
            scheduler.clone(),
            1,
            ExchangeDeliveryRequirement::MustDrain,
        );
        publish(&sender, b"one", true);
        let call = transport.take();
        sender.stop();
        let stopped = sender.snapshot();
        (call.done)(ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
            request_range: call.frame.receiver.request_range().unwrap(),
            verdict: ExchangeAdmissionVerdict::Idempotent,
            facts,
        }));
        assert_eq!(sender.failure(), Some(contract_failure()));
        assert_eq!(sender.snapshot().retention, stopped.retention);
        assert_eq!(sender.snapshot().active_calls, 1);
        assert_eq!(scheduler.snapshot().bytes, 3);
        drop(call.activity);
        assert_eq!(sender.snapshot().active_calls, 0);
    }
}

#[test]
fn a_correlated_route_failure_parks_strict_delivery_until_task_stop() {
    let transport = Scripted::granting();
    let scheduler = scheduler(16);
    let sender = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::MustDrain,
    );
    publish(&sender, b"one", true);
    let call = transport.take();
    (call.done)(ExchangeCallOutcome::Refused(EXCHANGE_ROUTE_FAILURE_STOP));
    let parked = sender.snapshot();
    assert_eq!(parked.status, ExchangeStreamSenderStatus::AwaitingTaskStop);
    assert_eq!(parked.active_calls, 1);
    assert_eq!(scheduler.snapshot().bytes, 3);
    assert_eq!(parked.retention.consumed_through, 0);
    assert!(sender.failure().is_none());

    sender.observe(ExchangeGrantNotice::Facts(ExchangeStreamFacts {
        credit_end_offset: 3,
        custody_through: 2,
        ..Default::default()
    }));
    sender.observe(ExchangeGrantNotice::Resynchronize);
    assert_eq!(sender.snapshot(), parked);
    assert!(matches!(
        sender.finish(),
        Err(ExchangeUnitSenderError::Stopped)
    ));
    assert!(matches!(
        sender.publish(&Bytes::from_static(b"two"), false),
        Err(ExchangeUnitSenderError::Stopped)
    ));
    assert!(transport.calls.lock().unwrap().is_empty());
    sender.stop();
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::Stopped
    );
    assert_eq!(sender.snapshot().active_calls, 1);
    drop(call.activity);
    assert_eq!(sender.snapshot().active_calls, 0);
    assert_eq!(scheduler.snapshot().bytes, 0);
    assert!(transport.normal_closes.lock().unwrap().is_empty());
}

#[test]
fn a_route_failure_reply_to_a_demand_parks_the_stream_until_task_stop() {
    let transport = Scripted::granting();
    let sender = sender(
        transport.clone(),
        scheduler(16),
        1,
        ExchangeDeliveryRequirement::MustDrain,
    );
    transport
        .demand_replies
        .lock()
        .unwrap()
        .push_back(ExchangeDemandCallOutcome::Observed(
            std::num::NonZeroUsize::new(16 * 1024 * 1024).unwrap(),
            vec![(sender.config.stream, Err(EXCHANGE_ROUTE_FAILURE_STOP))],
        ));
    publish(&sender, b"one", false);
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::AwaitingTaskStop
    );
    sender.stop();
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::Stopped
    );
    assert_eq!(sender.snapshot().retention.consumed_through, 0);
    assert!(sender.failure().is_none());
}

#[test]
fn invalid_active_peer_facts_fail_the_stream_without_moving_custody() {
    for facts in invalid_peer_facts() {
        let transport = Scripted::granting();
        let scheduler = scheduler(16);
        let sender = sender(
            transport.clone(),
            scheduler.clone(),
            1,
            ExchangeDeliveryRequirement::MustDrain,
        );
        publish(&sender, b"one", true);
        let call = transport.take();
        (call.done)(ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
            request_range: call.frame.receiver.request_range().unwrap(),
            verdict: ExchangeAdmissionVerdict::Idempotent,
            facts,
        }));
        assert_eq!(sender.failure(), Some(contract_failure()));
        assert_eq!(sender.snapshot().retention.consumed_through, 0);
        assert_eq!(sender.snapshot().retention.data_positions, 0);
        assert_eq!(sender.snapshot().active_calls, 1);
        assert_eq!(scheduler.snapshot().bytes, 3);
        drop(call.activity);
        assert_eq!(sender.snapshot().active_calls, 0);
    }
}

#[test]
fn a_stream_stopped_before_its_first_contact_starts_no_wire_request() {
    #[derive(Clone, Copy, Debug)]
    enum Stop {
        Idle,
        WhilePublishingData,
        WhilePublishingEnd,
    }
    for stop in [
        Stop::Idle,
        Stop::WhilePublishingData,
        Stop::WhilePublishingEnd,
    ] {
        let transport = Scripted::granting();
        let scheduler = scheduler(16);
        let sender = sender(
            transport.clone(),
            scheduler.clone(),
            1,
            ExchangeDeliveryRequirement::DemandDriven,
        );
        let weak = Arc::downgrade(&sender);
        let stopped = Arc::new(AtomicBool::new(false));
        let stopped_in_callback = stopped.clone();
        // Publication notifies before it contacts the peer.
        sender.observable().add_observer(Arc::new(move || {
            if !stopped_in_callback.swap(true, Ordering::AcqRel) {
                weak.upgrade().expect("publication owner is live").stop();
            }
        }));
        match stop {
            Stop::Idle => sender.stop(),
            Stop::WhilePublishingData => {
                assert_eq!(publish(&sender, b"one", true).end_sequence, Some(2));
            }
            Stop::WhilePublishingEnd => {
                assert_eq!(sender.finish().unwrap().end_sequence, Some(1));
            }
        }
        assert!(stopped.load(Ordering::Acquire));
        let snapshot = sender.snapshot();
        assert_eq!(snapshot.status, ExchangeStreamSenderStatus::Stopped);
        assert_eq!(snapshot.retention.offered_through, 0);
        assert_eq!(snapshot.retention.consumed_through, 0);
        assert_eq!(snapshot.retention.payload_bytes, 0);
        assert_eq!(snapshot.active_calls, 0);
        assert_eq!(sender.failure(), None);
        assert_eq!(
            sender.publish(&Bytes::from_static(b"late"), false),
            Err(ExchangeUnitSenderError::Stopped)
        );
        assert_eq!(sender.finish(), Err(ExchangeUnitSenderError::Stopped));
        assert_eq!(transport.wire_requests(), 0, "{stop:?}");
        assert!(transport.retries.lock().unwrap().is_empty());
        assert_eq!(scheduler.snapshot().calls, 0);
    }
}

#[test]
fn an_unknown_demand_reply_cannot_reopen_a_stopped_stream() {
    let transport = Scripted::granting();
    let sender = sender(
        transport.clone(),
        scheduler(16),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    transport
        .demand_replies
        .lock()
        .unwrap()
        .push_back(ExchangeDemandCallOutcome::Unknown(
            "first demand reply lost".into(),
        ));
    publish(&sender, b"one", false);
    assert_eq!(sender.snapshot().active_calls, 0);
    assert_eq!(sender.snapshot().retention.offered_through, 0);
    assert_eq!(transport.queued(), 0);
    sender.stop();
    transport.retry();
    sender.stop();
    assert_eq!(transport.demands.lock().unwrap().len(), 1);
    assert_eq!(sender.snapshot().active_control_calls, 0);
    assert!(transport.retries.lock().unwrap().is_empty());
    assert_eq!(transport.queued(), 0);
}

#[test]
fn control_callback_and_stop_preserve_the_actual_request_captures() {
    let transport = Scripted::granting();
    transport.hold_controls.store(true, Ordering::Release);
    let scheduler = scheduler(16);
    let sender = sender(
        transport.clone(),
        scheduler.clone(),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&sender, b"one", false);
    let demand = transport.control_calls.lock().unwrap().pop_front().unwrap();
    assert!(matches!(
        demand.entries[0].operation,
        ExchangeDemandOperation::Register(_)
    ));
    assert_eq!(sender.snapshot().active_control_calls, 1);
    assert_eq!(sender.snapshot().active_calls, 0);
    (demand.done)(ExchangeDemandCallOutcome::Unknown(
        "original demand reply lost".into(),
    ));
    assert!(!sender.try_diagnostic_snapshot().unwrap().demand_active);
    assert_eq!(sender.snapshot().active_control_calls, 2);
    sender.stop();
    assert_eq!(
        sender.snapshot().active_control_calls,
        2,
        "stopping adds no local activity"
    );
    assert_eq!(scheduler.snapshot().calls, 0);
    assert_eq!(scheduler.snapshot().bytes, 0);
    drop(demand.activity);
    assert_eq!(sender.snapshot().active_control_calls, 1);
    transport.retry();
    assert_eq!(sender.snapshot().active_control_calls, 0);
}

fn destination_key(stream: ExchangeStreamIdentity) -> ExchangeDestinationKey {
    ExchangeDestinationKey::new(stream.destination(), stream.destination_node().get())
}

/// One demand-driven group of streams from the same source Task, with every
/// destination already open.
fn open_group(
    streams: &[ExchangeStreamIdentity],
    transport: Arc<Scripted>,
    task_memory: Option<&novarocks_memory::MemoryTrackingContext>,
) -> (Arc<ExchangeSenderGroup>, Arc<ExchangeEdgeGates>) {
    let task_owner =
        crate::runtime::task_control::test_support::owner_for(streams[0].source().task());
    let control = Arc::new(RuntimeErrorState::for_task(Arc::new(
        task_owner.view(TaskFailurePhase::Execution),
    )));
    let edge = ExchangeEdgeId::new(1).unwrap();
    let gates = ExchangeEdgeGates::try_new([(
        edge,
        streams.iter().copied().map(destination_key).collect(),
    )])
    .unwrap();
    gates.open(&[edge]).unwrap();
    let group = ExchangeSenderGroup::new();
    group
        .bind_with_memory(
            control,
            streams
                .iter()
                .map(|stream| ExchangeStreamSenderConfig {
                    stream: *stream,
                    destination: RuntimeEndpoint::new("127.0.0.1", 9000).unwrap(),
                    sender_count: 16,
                    delivery: ExchangeDeliveryRequirement::DemandDriven,
                    retry_delay: Duration::from_millis(1),
                })
                .collect(),
            transport,
            scheduler(16),
            gates.clone(),
            None,
            task_memory,
            None,
        )
        .unwrap();
    (group, gates)
}

// Correctness of query-owned retries: group idleness is the actual join gate;
// the scripted carrier lets us hold the timer without relying on wall time.
#[test]
fn a_demand_retry_keeps_the_sender_group_live_until_the_timer_exits() {
    let transport = Scripted::granting();
    transport
        .demand_replies
        .lock()
        .unwrap()
        .push_back(ExchangeDemandCallOutcome::Unknown(
            "demand reply lost".into(),
        ));
    let stream = stream_in_query(1, 1);
    let (group, _) = open_group(&[stream], transport.clone(), None);
    group
        .publish(stream, &ExchangeRetainedPayload::new(b"one".to_vec()), 1)
        .unwrap();
    assert_eq!(transport.retries.lock().unwrap().len(), 1);
    group.cancel();
    assert!(
        !group.is_idle(),
        "sleeping retry remains owned after cancellation"
    );
    transport.retry();
    assert!(
        group.is_idle(),
        "the final timer exit releases the join gate"
    );
}

#[test]
fn a_stopped_stream_starts_no_wire_request_while_its_local_call_exits() {
    for demand_in_flight in [true, false] {
        let transport = Scripted::granting();
        transport
            .hold_controls
            .store(demand_in_flight, Ordering::Release);
        let stream = stream_in_query(1, 1);
        let (group, _) = open_group(&[stream], transport.clone(), None);
        group
            .publish(stream, &ExchangeRetainedPayload::new(b"one".to_vec()), 1)
            .unwrap();
        let started = transport.wire_requests();
        assert!(started > 0, "the peer has been contacted");

        group.cancel();
        assert_eq!(transport.wire_requests(), started);
        assert!(!group.is_idle(), "the original call has not exited");
        if demand_in_flight {
            let demand = transport.control_calls.lock().unwrap().pop_front().unwrap();
            (demand.done)(ExchangeDemandCallOutcome::Unknown("cancelled".into()));
            drop(demand.activity);
        } else {
            let call = transport.take();
            (call.done)(ExchangeCallOutcome::Unknown("cancelled".into()));
            drop(call.activity);
        }
        assert!(group.is_idle());
        assert!(group.failure().is_none());
        assert!(transport.retries.lock().unwrap().is_empty());
        assert_eq!(transport.wire_requests(), started);
    }
}

#[test]
fn a_stopped_group_waits_only_for_its_local_call_whatever_the_peer_does() {
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};

    #[derive(Clone, Copy, Debug)]
    enum Peer {
        NeverAnswers,
        Refuses,
        AnswersLate,
    }
    for peer in [Peer::NeverAnswers, Peer::Refuses, Peer::AnswersLate] {
        let manager = LocalMemoryManager::for_worker(64 << 20, 0, 16 << 20).unwrap();
        let query = manager.open_query(ExternalRef::new(5, 7), None).unwrap();
        let scope = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let transport = Scripted::granting();
        let stream = stream_in_query(1, 1);
        let (group, gates) = open_group(&[stream], transport.clone(), Some(&scope));
        group
            .publish(stream, &ExchangeRetainedPayload::new(b"one".to_vec()), 1)
            .unwrap();
        assert_eq!(transport.queued(), 1);

        group.cancel();
        group.cancel();
        assert!(!group.is_idle(), "the original call has not exited");
        let call = transport.take();
        (call.done)(match peer {
            Peer::NeverAnswers => ExchangeCallOutcome::Unknown("cancelled locally".into()),
            Peer::Refuses => ExchangeCallOutcome::Refused(EXCHANGE_ROUTE_FAILURE_STOP),
            Peer::AnswersLate => ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
                request_range: call.frame.receiver.request_range().unwrap(),
                verdict: ExchangeAdmissionVerdict::Idempotent,
                facts: ExchangeStreamFacts {
                    receiver_closed: Some(ExchangeUnitCloseDisposition::Withdrawn),
                    ..Default::default()
                },
            }),
        });
        assert!(!group.is_idle(), "a reply is not the call's exit");
        drop(call.activity);
        assert!(group.is_idle(), "{peer:?}");
        assert!(group.failure().is_none(), "{peer:?}");
        assert!(transport.retries.lock().unwrap().is_empty());

        drop((call.frame, group, gates, scope, query));
        assert_eq!(
            manager.live_queries(),
            0,
            "an exited group retains no Task memory context"
        );
    }
}

#[test]
fn withdrawing_one_stream_lets_another_deliver_its_final_batch_and_end() {
    let transport = Scripted::granting();
    let withdrawn = stream_in_query(1, 1);
    let other = withdrawn.destination();
    let healthy = ExchangeStreamIdentity::try_new(
        withdrawn.source(),
        TaskIdentity::new(
            other.query_execution_id(),
            other.stage_id(),
            TaskId::new(3).unwrap(),
            other.worker_process_id(),
        ),
        withdrawn.destination_node(),
    )
    .unwrap();
    let (group, gates) = open_group(&[withdrawn, healthy], transport.clone(), None);
    group
        .publish(withdrawn, &ExchangeRetainedPayload::new(b"one".to_vec()), 1)
        .unwrap();
    let pending = transport.watches.lock().unwrap()[&withdrawn].clone();
    gates
        .close_destination_normally(destination_key(withdrawn))
        .unwrap();
    pending.deliver(ExchangeGrantNotice::Refused(contract_failure()));
    pending.fail(contract_failure());
    assert!(!transport.watches.lock().unwrap().contains_key(&withdrawn));
    assert!(group.failure().is_none());
    assert!(transport.calls.lock().unwrap()[0].stop.is_stopped());
    let demands_of_withdrawn = |transport: &Scripted| {
        let demands = transport.demands.lock().unwrap();
        demands
            .iter()
            .filter(|entry| entry.stream == withdrawn)
            .count()
    };
    assert_eq!(demands_of_withdrawn(&transport), 1);

    group
        .publish(healthy, &ExchangeRetainedPayload::new(b"last".to_vec()), 1)
        .unwrap();
    group.finish(healthy).unwrap();
    let cancelled = transport.take();
    assert_eq!(cancelled.frame.receiver.stream, withdrawn);
    (cancelled.done)(ExchangeCallOutcome::NotProcessed("cancelled".into()));
    drop(cancelled.activity);
    assert!(!group.is_idle(), "the healthy stream still delivers");
    let last = transport.take();
    assert_eq!(last.frame.receiver.stream, healthy);
    assert_eq!(last.frame.receiver.units[0].payload.as_ref(), b"last");
    last.complete(2);
    assert!(transport.demands.lock().unwrap().iter().any(|entry| {
        entry.stream == healthy
            && matches!(
                entry.operation,
                ExchangeDemandOperation::TerminalEnd(end) if end.sequence.get() == 2
            )
    }));

    assert!(group.is_idle());
    assert!(group.failure().is_none());
    assert!(transport.retries.lock().unwrap().is_empty());
    assert_eq!(demands_of_withdrawn(&transport), 1);
}

#[test]
fn retry_submission_refusal_releases_its_control_activity() {
    let transport = Scripted::granting();
    transport.refuse_retry.store(true, Ordering::Release);
    transport
        .demand_replies
        .lock()
        .unwrap()
        .push_back(ExchangeDemandCallOutcome::Unknown(
            "demand reply lost".into(),
        ));
    let sender = sender(
        transport.clone(),
        scheduler(16),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&sender, b"one", false);
    assert!(matches!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::Failed(_)
    ));
    assert_eq!(sender.snapshot().active_control_calls, 0);
    assert!(transport.retries.lock().unwrap().is_empty());
}

#[test]
fn dropping_a_retry_after_its_sender_exits_does_not_retain_or_decrement_it() {
    let transport = Scripted::granting();
    transport
        .demand_replies
        .lock()
        .unwrap()
        .push_back(ExchangeDemandCallOutcome::Unknown(
            "demand reply lost".into(),
        ));
    let sender = sender(
        transport.clone(),
        scheduler(16),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&sender, b"one", false);
    assert_eq!(sender.snapshot().active_control_calls, 1);
    let retry = transport.retries.lock().unwrap().pop_front().unwrap();
    let weak = Arc::downgrade(&sender);
    drop(sender);
    assert!(
        weak.upgrade().is_none(),
        "retry activity only holds a weak sender"
    );
    drop(retry);
    assert!(weak.upgrade().is_none());
}

#[test]
fn register_panic_without_credit_reports_the_original_group_immediately() {
    let transport = Arc::new(Scripted::default());
    transport.panic_register.store(true, Ordering::Release);
    let stream = stream_in_query(1, 1);
    let (group, _) = open_group(&[stream], transport.clone(), None);
    group
        .publish(stream, &ExchangeRetainedPayload::new(b"one".to_vec()), 1)
        .unwrap();
    assert!(!transport.panic_register.load(Ordering::Acquire));
    assert!(group.failure().is_some());
    assert!(group.is_idle());
    assert!(transport.watches.lock().unwrap().is_empty());
    assert_eq!(transport.queued(), 0);
}

#[test]
fn losing_register_or_end_callback_ends_the_wait_before_transport_exit() {
    for end in [false, true] {
        let transport = Scripted::granting();
        transport.hold_controls.store(true, Ordering::Release);
        let sender = sender(
            transport.clone(),
            scheduler(1),
            1,
            ExchangeDeliveryRequirement::DemandDriven,
        );
        if end {
            sender.finish().unwrap();
        } else {
            publish(&sender, b"one", false);
        }
        let call = transport.control_calls.lock().unwrap().pop_front().unwrap();
        assert!(sender.state.lock().unwrap().demand_active);
        drop(call.done);
        assert!(sender.failure().is_some());
        assert!(!sender.state.lock().unwrap().demand_active);
        assert_eq!(sender.snapshot().active_control_calls, 1);
        drop(call.activity);
        assert_eq!(sender.snapshot().active_control_calls, 0);
        assert_eq!(sender.snapshot().retention.consumed_through, 0);
        assert_eq!(transport.queued(), 0);
    }
}

#[test]
fn failed_data_keeps_the_original_activity_and_permit_until_capture_exit() {
    for refused in [false, true] {
        let transport = Scripted::granting();
        let scheduler = scheduler(1);
        let sender = sender(
            transport.clone(),
            scheduler.clone(),
            1,
            ExchangeDeliveryRequirement::DemandDriven,
        );
        publish(&sender, b"one", false);
        let call = transport.take();
        if refused {
            (call.done)(ExchangeCallOutcome::Refused(contract_failure()));
        } else {
            drop(call.done);
        }
        assert!(sender.failure().is_some());
        assert_eq!(sender.snapshot().retention.consumed_through, 0);
        assert_eq!(sender.snapshot().active_calls, 1);
        assert_eq!(scheduler.snapshot().calls, 1);
        assert_eq!(scheduler.snapshot().bytes, 3);
        drop(call.frame);
        drop(call.activity);
        assert_eq!(sender.snapshot().active_calls, 0);
        assert_eq!(scheduler.snapshot().calls, 0);
        assert_eq!(scheduler.snapshot().bytes, 0);
    }
}

#[test]
fn permit_return_isolates_another_querys_synchronous_data_startup_failure() {
    let scheduler = scheduler(1);
    let new_query = |query| {
        let transport = Scripted::granting();
        let sender = sender_in_query(
            transport.clone(),
            scheduler.clone(),
            1,
            ExchangeDeliveryRequirement::DemandDriven,
            query,
            None,
        );
        publish(&sender, b"one", false);
        (sender, transport)
    };
    let (first, first_io) = new_query(1);
    let (second, second_io) = new_query(2);
    let (third, third_io) = new_query(3);
    assert_eq!(scheduler.snapshot().waiting_streams, 2);
    second_io.panic_data.store(true, Ordering::Release);
    // Q1's activity destructor drives Q2 on the same stack.
    first_io.take().complete(1);
    assert!(!second_io.panic_data.load(Ordering::Acquire));
    assert!(second.failure().is_some());
    assert_eq!(second.snapshot().active_calls, 0);
    assert_eq!(second.snapshot().retention.consumed_through, 0);
    assert_eq!(second_io.queued(), 0);
    third_io.take().complete(1);
    publish(&first, b"two", false);
    first_io.take().complete(2);
    assert!(first.failure().is_none() && third.failure().is_none());
    assert_eq!(first.snapshot().retention.consumed_through, 2);
    assert_eq!(third.snapshot().retention.consumed_through, 1);
    assert_eq!(scheduler.snapshot().waiting_streams, 0);
    assert_eq!(scheduler.snapshot().calls, 0);
    assert_eq!(scheduler.snapshot().bytes, 0);
    assert!(!scheduler.state.lock().unwrap().driving);
}

#[test]
fn refused_cancelled_and_panicking_retry_timers_clear_the_original_wait() {
    enum Exit {
        Refused,
        Cancelled,
        Panic,
    }
    for data in [false, true] {
        for exit in [Exit::Refused, Exit::Cancelled, Exit::Panic] {
            let transport = Scripted::granting();
            match exit {
                Exit::Refused => transport.refuse_retry.store(true, Ordering::Release),
                Exit::Panic => transport.panic_retry.store(true, Ordering::Release),
                Exit::Cancelled => {}
            }
            if !data {
                transport.demand_replies.lock().unwrap().push_back(
                    ExchangeDemandCallOutcome::Unknown("Register reply lost".into()),
                );
            }
            let sender = sender(
                transport.clone(),
                scheduler(1),
                1,
                ExchangeDeliveryRequirement::DemandDriven,
            );
            publish(&sender, b"one", false);
            if data {
                let call = transport.take();
                (call.done)(ExchangeCallOutcome::Unknown("DATA reply lost".into()));
                drop(call.activity);
            }
            if matches!(exit, Exit::Cancelled) {
                let timer = transport.retries.lock().unwrap().pop_front().unwrap();
                assert_eq!(sender.snapshot().active_control_calls, 1);
                drop(timer);
            }
            assert!(sender.failure().is_some());
            assert_eq!(sender.snapshot().active_control_calls, 0);
            assert_eq!(sender.snapshot().active_calls, 0);
            assert_eq!(sender.snapshot().retention.consumed_through, 0);
            let state = sender.state.lock().unwrap();
            assert!(!state.demand_retry_waiting && !state.demand_active);
            assert!(state.retry_pending.is_empty());
        }
    }
}

#[test]
fn stopping_during_installation_revokes_the_late_watch() {
    let transport = Scripted::granting();
    let ready = Arc::new(std::sync::Barrier::new(2));
    let resume = Arc::new(std::sync::Barrier::new(2));
    *transport.installing.lock().unwrap() = Some((ready.clone(), resume.clone()));
    let sender = sender(
        transport.clone(),
        scheduler(1),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    std::thread::scope(|scope| {
        scope.spawn(|| publish(&sender, b"one", false));
        ready.wait();
        sender.stop();
        resume.wait();
    });
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::Stopped
    );
    assert!(!sender.snapshot().watching);
    assert!(transport.watches.lock().unwrap().is_empty());
    assert!(transport.demands.lock().unwrap().is_empty());
}

#[test]
fn a_copied_watch_cannot_deliver_after_withdrawal() {
    let transport = Arc::new(Scripted::default());
    let sender = sender(
        transport.clone(),
        scheduler(1),
        1,
        ExchangeDeliveryRequirement::DemandDriven,
    );
    publish(&sender, b"one", false);
    let wake = transport.watches.lock().unwrap()[&sender.config.stream].clone();
    sender.stop();
    wake.deliver(ExchangeGrantNotice::Refused(contract_failure()));
    wake.fail(contract_failure());
    assert_eq!(
        sender.snapshot().status,
        ExchangeStreamSenderStatus::Stopped
    );
    assert!(transport.watches.lock().unwrap().is_empty());
}

#[test]
fn a_normal_gate_withdrawal_during_installation_keeps_the_original_task_healthy() {
    let transport = Scripted::granting();
    let ready = Arc::new(std::sync::Barrier::new(2));
    let resume = Arc::new(std::sync::Barrier::new(2));
    *transport.installing.lock().unwrap() = Some((ready.clone(), resume.clone()));
    let stream = stream_in_query(1, 1);
    let (group, gates) = open_group(&[stream], transport.clone(), None);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            group
                .publish(stream, &ExchangeRetainedPayload::new(b"one".to_vec()), 1)
                .unwrap();
        });
        ready.wait();
        gates
            .close_destination_normally(destination_key(stream))
            .unwrap();
        resume.wait();
    });
    assert!(group.failure().is_none());
    assert!(group.is_idle());
    assert!(transport.watches.lock().unwrap().is_empty());
    assert!(transport.demands.lock().unwrap().is_empty());
}
