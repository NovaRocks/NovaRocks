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

use super::*;

mod late_abort_core;
use crate::rpc::{
    data_runtime::CoordinatorDataRuntime,
    task_transport::{RpcCallSource, RpcPhysicalOffer},
    transport::{Client, RpcChannelSource, RpcDialAttempt},
    transport_capacity::{RpcTransportCapacity, TOTAL_BYTES, TOTAL_ITEMS},
};
use crate::task_execution::host::{
    custody::{
        self, OriginalDisposalObligation, OriginalTransportJoinObligation,
        PhysicalInputRetirementObligation,
    },
    transport::{self, ReturnedQuota, SourceLayouts},
};
use crate::task_execution::intent::OperationIntent;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::{
    completion::ReportSlot,
    exit_custody::{ExitCustody, ExitObligation},
    exit_work::{GatedWork, HandoffCell, PanicSink},
    obligation::{ReservationObligation, StepRegistration},
    reported_work::ReportedWork,
    transaction::{RuntimeLedger, ScopeHandle},
};
use novarocks_control_runtime_core::{
    capacity::{ReservationResources, ResourceVector},
    completion::ConsumerKind,
    identity::{ConsumerId, Generation, ReservationId, WorkId},
    owned_storage::OwnedSlotNeed,
    scope::{WorkAdmission, WorkKind},
};
use novarocks_execution_types::{
    AttemptId, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
};
use novarocks_rpc_codec::rpc::{RpcEndpointDomain, RpcMethod};
use novarocks_workload_control::{
    ControlStorageConfig, ResultCapacityConfig, ResultWindowClass, WorkClass, WorkRequest,
    WorkloadConfig, WorkloadControl,
    joint_admission::{
        JointLane, JointProgress, JointProgressDriver, ResponsibilityConfig,
        RpcAsyncActionAuthority, RpcQueuedInputGrant, RpcQueuedInputQuote,
    },
};
use std::{
    alloc::Layout,
    collections::{BTreeMap, VecDeque},
    future::{Future, poll_fn, ready},
    num::{NonZeroU64, NonZeroUsize},
    pin::Pin,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};
use tokio::runtime::Handle;

mod ordinary_mass;

fn drive(driver: &mut JointProgressDriver) {
    for _ in 0..100_000 {
        if matches!(driver.step(), JointProgress::Idle(_)) {
            return;
        }
    }
    panic!("original finite WC proposal did not settle");
}
struct Governed {
    control: WorkloadControl,
    driver: JointProgressDriver,
    root: novarocks_workload_control::RootWork,
    window: novarocks_workload_control::ResultWindowGrant,
    listener: std::net::TcpListener,
    origin: novarocks_resource_api::SharedDependency,
}
impl Governed {
    fn new() -> Self {
        Self::for_rpc_origin(None)
    }

    fn for_rpc_origin(peer_endpoint: Option<&novarocks_execution_types::RuntimeEndpoint>) -> Self {
        // Use the existing Original author's actual proposal-observer geometry;
        // this fixture creates no alternate WC grant or process quota wallet.
        let source =
            crate::rpc::task_transport::RpcTaskOperationSink::proposal_wait_source_geometry(
                novarocks_rpc_codec::TransportBudget::DEFAULT,
            )
            .unwrap();
        let backing = Layout::array::<u8>(source.resident_bytes().unwrap()).unwrap();
        let storage = ControlStorageConfig::new(8, &[]).with_process_source_backing(
            novarocks_workload_control::PollRoleSourceBacking::from_layouts(&[], &[backing])
                .unwrap(),
        );
        let control = WorkloadControl::try_new_counted(WorkloadConfig {
            root_limit: 8,
            business_limit: 8,
            query_concurrency_limit: 8,
            scope_records_limit: 8,
            ..WorkloadConfig::default()
        })
        .unwrap()
        .owner;
        let (_, mut driver) = control
            .configure_responsibility(ResponsibilityConfig {
                work_per_turn: NonZeroUsize::new(31).unwrap(),
            })
            .unwrap();
        control.configure_control_storage(storage).unwrap();
        let capacity = control
            .configure_result_capacity(ResultCapacityConfig::V1)
            .unwrap();
        control.mark_ready().unwrap();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = root.owner.scope();
        // A first control binding must contain the actual source dependency.
        // Use the same Original origin author as governed_wire; the listener
        // retains this exact fixture endpoint through its real cleanup.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = novarocks_execution_types::RuntimeEndpoint::from_socket_addr(
            listener.local_addr().unwrap(),
        );
        let origin = novarocks_native_adapter::CoordinatorRpcTransport::plaintext()
            .selected_network_origin(peer_endpoint.unwrap_or(&endpoint).rpc_endpoint())
            .unwrap()
            .into_owned();
        let origin = novarocks_resource_api::SharedDependency::Network(origin);
        let mut binding = scope.begin_control_binding().unwrap();
        binding.push_dependency(&origin).unwrap();
        binding.end_change().unwrap();
        let mut pending = binding.submit().unwrap();
        drive(&mut driver);
        let mut ready = match Pin::new(&mut pending).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(ready)) => ready,
            _ => panic!("original selected Original dependency binding grants"),
        };
        ready
            .adjustment
            .as_mut()
            .unwrap()
            .install_control_scope_in(&scope)
            .unwrap()
            .notify();
        drop((ready, pending));
        drive(&mut driver);
        let window = capacity
            .try_acquire(&scope, ResultWindowClass::Client)
            .unwrap();
        Self {
            control,
            driver,
            root,
            window,
            listener,
            origin,
        }
    }
    fn pending_rebinding(
        &mut self,
    ) -> novarocks_workload_control::joint_admission::JointAdjustmentReceipt {
        use novarocks_workload_control::joint_admission::JointTryBegin;
        let scope = self.root.owner.scope();
        let JointTryBegin::Started(mut binding) = scope.try_begin_control_binding().unwrap() else {
            panic!("no proposal position")
        };
        binding.push_dependency(&self.origin).unwrap();
        binding.end_change().unwrap();
        let mut pending = binding.submit().unwrap();
        drive(&mut self.driver);
        match Pin::new(&mut pending).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(mut grant)) => grant.adjustment.take().unwrap(),
            _ => panic!("expected the same active network origin to grant"),
        }
    }
    fn authority(&self) -> RpcAsyncActionAuthority {
        self.window
            .retain_alias()
            .backend_action_authority()
            .unwrap()
    }
    fn admit(&mut self, quote: RpcQueuedInputQuote) -> RpcQueuedInputGrant {
        let mut pending = self
            .authority()
            .begin_queued_input_when_available(JointLane::Foreground, quote)
            .unwrap();
        for _ in 0..100_000 {
            match pending
                .poll_with_slot_observer(&mut Context::from_waker(Waker::noop()), &mut |_, _| {
                    Poll::Pending
                }) {
                Poll::Pending => drive(&mut self.driver),
                Poll::Ready(Err(error)) => panic!("original WC input: {:?}", error.error),
                Poll::Ready(Ok(mut ready)) => {
                    let mut grant = None;
                    ready.install_in(&mut grant).unwrap().notify();
                    return grant.unwrap();
                }
            }
        }
        panic!("original WC input did not grant");
    }
    fn finish(self) -> bool {
        let Self {
            control,
            mut driver,
            root,
            window,
            listener,
            origin: _,
        } = self;
        drop((window, listener));
        root.owner.complete_after_terminal_cancel_settled();
        root.business.release();
        control.close_admission();
        drive(&mut driver);
        control.shutdown().is_ok()
    }
}
fn generation() -> Generation {
    Generation::new(1).unwrap()
}
fn observer() -> ConsumerId {
    ConsumerId::new(1).unwrap()
}
fn role_slots() -> OwnedSlotNeed {
    OwnedSlotNeed {
        work_headers: 1,
        completions: 1,
        captures: 1,
        ..Default::default()
    }
}
struct Roles {
    ledger: RuntimeLedger,
    scope: ScopeHandle,
    layout: RpcTransportCapacity,
}
impl Roles {
    fn new() -> Self {
        Self::with_history(None)
    }

    fn with_history(history: Option<novarocks_control_runtime::history::HistoryCapture>) -> Self {
        let layout = RpcTransportCapacity::from_transport(TransportBudget::DEFAULT).unwrap();
        let ledger = RuntimeLedger::with_keyed_families_and_observation(
            layout.process_limits(),
            layout.keyed_families(),
            [],
            history,
            Default::default(),
        )
        .unwrap();
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        Self {
            ledger,
            scope,
            layout,
        }
    }
    fn parent(
        &self,
        backend: WorkerProcessId,
        bytes: usize,
    ) -> (ReportedWork, transport::QueueWindow, ReservationId) {
        self.parent_with_items(backend, 1, bytes)
    }
    fn parent_with_items(
        &self,
        backend: WorkerProcessId,
        items: usize,
        bytes: usize,
    ) -> (ReportedWork, transport::QueueWindow, ReservationId) {
        let mut resources = self.layout.queue_resources(backend, items, bytes).unwrap();
        resources.owned_slots = role_slots();
        let guard = self
            .scope
            .reserve_next(
                generation(),
                resources,
                WorkKind::Cleanup,
                WorkAdmission::External,
            )
            .unwrap();
        let (work, mut capacity) = guard.bind(WorkKind::Cleanup).unwrap();
        let principal = capacity.id();
        let queue = transport::QueueWindow::split(
            &mut capacity,
            self.layout.clone(),
            backend,
            items,
            bytes,
        )
        .unwrap();
        let report = ReportSlot::reserve_next(
            &mut capacity,
            generation(),
            1,
            [(observer(), ConsumerKind::Observer)],
        )
        .unwrap();
        (
            ReportedWork::try_new(work, capacity, report).unwrap(),
            queue,
            principal,
        )
    }
    fn cleanup(&self, parent: WorkId) -> ReportedWork {
        let guard = self
            .scope
            .reserve_next(
                generation(),
                ReservationResources::new(ResourceVector::default(), role_slots()),
                WorkKind::Cleanup,
                WorkAdmission::Derived(parent),
            )
            .unwrap();
        let (work, mut capacity) = guard.bind(WorkKind::Cleanup).unwrap();
        let report = ReportSlot::reserve_next(
            &mut capacity,
            generation(),
            1,
            [(observer(), ConsumerKind::Observer)],
        )
        .unwrap();
        ReportedWork::try_new(work, capacity, report).unwrap()
    }
    fn encoding(
        &self,
        parent: ReservationId,
        backend: WorkerProcessId,
        bytes: usize,
        kind: WorkKind,
    ) -> StepRegistration {
        let mut resources = self.layout.encoding_resources(backend, bytes).unwrap();
        resources.owned_slots = role_slots();
        self.scope
            .reserve_child_next(generation(), parent, resources, kind)
            .unwrap()
    }
    fn finish(self) {
        self.ledger.reap_scope_ready(self.scope.id(), 128).unwrap();
        self.scope.close_external().unwrap();
        self.ledger.remove_scope(self.scope.id()).unwrap();
        assert!(self.ledger.is_empty());
    }
}
#[derive(Clone, Copy)]
enum Mode {
    Encoded,
    InlineEncoded { fail_scope: bool },
    Unused,
}
struct EncodingChild {
    custody: ExitCustody,
    exit: ExitObligation,
    quota: ReservationObligation,
}
struct Captures {
    preparation: SharedApplyPreparation,
    mode: Mode,
    encoded: Arc<Mutex<Option<EncodingChild>>>,
    inline: Option<(custody::TransportJoinRegistration, custody::EncodingBinding)>,
    fail_scope: Option<ScopeHandle>,
    _queue: Option<transport::QueueCustody>,
    panic: PanicSink,
}
fn transport_factory(
    exit: ExitObligation,
    captures: Captures,
    panic: PanicSink,
    actor_result: Option<custody::TransportJoinRegistration>,
) -> impl Future<Output = ()> {
    let handoff = Arc::new(HandoffCell::new());
    if matches!(captures.mode, Mode::Unused) {
        handoff.withdraw();
    }
    let work = GatedWork::new(exit, captures, handoff, panic);
    let future = work.run(generation(), ready(()), fixture_body);
    async move {
        future.await.unwrap();
        if let Some(actor_result) = actor_result {
            assert!(
                actor_result
                    .stage_actor_outcome(transport::BodyOutcome::ReceiptsRecorded)
                    .is_ok()
            );
        }
    }
}
#[expect(
    clippy::manual_async_fn,
    reason = "The fixture quotes this disjoint-capture future and releases its unused queue capture at construction."
)]
fn fixture_body(captures: Captures, (): ()) -> impl Future<Output = ()> {
    async move {
        if let Some((source, binding)) = captures.inline {
            let guard = captures.preparation.take_encoding().unwrap();
            let job = source.bind_encoding(guard, binding).unwrap();
            let encoding = transport::EncodingCustody::new(job.window, job.returned);
            novarocks_control_runtime::exit_work::run_future(
                job.exit,
                inline_encoding_body(encoding, captures.fail_scope),
                captures.panic,
            )
            .await
            .unwrap();
            return;
        }
        if matches!(captures.mode, Mode::Encoded) {
            let (work, mut capacity) = captures
                .preparation
                .take_encoding()
                .unwrap()
                .bind(WorkKind::Cleanup)
                .unwrap();
            let resources = capacity.resources().unwrap();
            let quota = capacity
                .split_next(&ReservationResources {
                    quota: resources.quota,
                    keyed: resources.keyed,
                    owned_slots: Default::default(),
                })
                .unwrap();
            let report = ReportSlot::reserve_next(
                &mut capacity,
                generation(),
                1,
                [(observer(), ConsumerKind::Observer)],
            )
            .unwrap();
            let (custody, exit) =
                ExitCustody::from_admitted(ReportedWork::try_new(work, capacity, report).unwrap());
            *captures.encoded.lock().unwrap() = Some(EncodingChild {
                custody,
                exit,
                quota,
            });
        }
    }
}
fn inline_encoding_body(
    mut encoding: transport::EncodingCustody,
    mut fail_scope: Option<ScopeHandle>,
) -> impl Future<Output = ()> {
    poll_fn(move |_| {
        // A business child must have actually started to own the returned
        // partition during a concurrent failure of its parent.
        if let Some(scope) = fail_scope.take() {
            assert_ne!(scope.fail().unwrap(), generation());
        }
        encoding.shrink_to(1).unwrap();
        Poll::Ready(())
    })
}
fn inline_encoding_layout<F: Future<Output = ()>>(
    _: fn(transport::EncodingCustody, Option<ScopeHandle>) -> F,
) -> Layout {
    Layout::new::<F>()
}
fn actual_gated_backing<F: Future<Output = ()>>(body: fn(Captures, ()) -> F) -> [Layout; 4] {
    GatedWork::<Captures>::backing_layouts::<std::future::Ready<()>, F>(body)
}
fn actual_future_layout<F: Future<Output = ()>>(
    _: fn(ExitObligation, Captures, PanicSink, Option<custody::TransportJoinRegistration>) -> F,
) -> Layout {
    Layout::new::<F>()
}
fn source_layouts() -> Vec<Layout> {
    let source = custody::storage_layouts().unwrap();
    let apply_layouts = shared_apply_layouts().unwrap();
    let mut layouts = vec![
        source.transport_record,
        source.transport_registration,
        source.exit_custody,
        source.panic_sink,
        apply_layouts.origin,
        apply_layouts.physical_return_cell,
        apply_layouts.reply_backing,
        apply_layouts.disposal_input,
        // Transition constructs next input before dropping previous/completion.
        apply_layouts.disposal_input,
        apply_layouts.rpc_value,
        apply_layouts.physical_value,
        apply_layouts.action_value,
        apply_layouts.reply_value,
        novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<
            Mutex<Option<EncodingChild>>,
        >())
        .unwrap(),
        novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<DropGate>())
            .unwrap(),
        Layout::new::<AfterOriginalDrop>(),
        Layout::new::<Row>(),
        custody::TransportRetirement::wake_layout(),
        Layout::array::<ReportedWork>(4).unwrap(),
        Layout::array::<OriginalDisposalObligation>(4).unwrap(),
    ];
    // Keep every completed real cleanup holder in this canonical fixture row.
    // Inline role/retirement/settlement handles are already part of Row.
    for _ in 0..4 {
        layouts.extend([
            source.disposal_record,
            source.exit_custody,
            source.panic_sink,
            source.disposal_carrier,
        ]);
    }
    layouts.extend(actual_gated_backing(fixture_body));
    layouts
}
fn ordinary_request(backend: WorkerProcessId) -> OperationIntent {
    use novarocks_execution_types::{
        AcquireParticipationAdmissionTicket, AdmissionEpochCapability, LeaseValidFor,
        ParticipationRef,
    };
    let execution =
        QueryExecutionId::new(QueryId::new(0x7a5c, 6), AttemptId::new(1).unwrap()).unwrap();
    OperationIntent::AcquireParticipationAdmissionTicket(AcquireParticipationAdmissionTicket::new(
        novarocks_execution_types::testkit::task_operation_id(),
        ParticipationRef::new(
            execution,
            novarocks_cluster_types::testkit::coordinator_process_id(),
            backend,
        ),
        LeaseValidFor::new(Duration::from_secs(10)).unwrap(),
        AdmissionEpochCapability::try_from_bytes([0x58; 16]).unwrap(),
    ))
}
fn send_key(operation: &OperationIntent) -> transport::SendKey {
    use novarocks_attempt::input::SendGeneration;
    use novarocks_coordination_types::AttemptActionId;
    transport::SendKey {
        operation: operation.operation_id(),
        generation: SendGeneration::new(AttemptActionId::new(NonZeroU64::MIN)),
    }
}
struct Row {
    source: OriginalTransportJoinObligation,
    retirement: SharedApplyRetirement,
    child: Option<(ExitCustody, ExitObligation)>,
    publisher: Option<OriginalReplyPublisher>,
    cleanup: VecDeque<ReportedWork>,
    completed: Vec<OriginalDisposalObligation>,
    settlement: Option<PhysicalInputRetirementObligation>,
}
struct PendingRow {
    source: OriginalTransportJoinObligation,
    publisher: OriginalReplyPublisher,
    reply_input: Option<novarocks_control_runtime_core::identity::InputId>,
    cleanup: VecDeque<ReportedWork>,
    legacy_queue: Option<ReservationObligation>,
    encoded: Arc<Mutex<Option<EncodingChild>>>,
}
fn pending_row(
    roles: &Roles,
    runtime: &CoordinatorDataRuntime,
    wc: &mut Governed,
    mode: Mode,
    actor: Option<&custody::tests::WithdrawalInbox>,
) -> PendingRow {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let operation = ordinary_request(backend);
    let mut layouts = source_layouts();
    if matches!(mode, Mode::InlineEncoded { .. }) {
        layouts.extend(custody::encoding_owned_layouts().unwrap());
        layouts.push(inline_encoding_layout(inline_encoding_body));
    }
    if actor.is_some() {
        layouts.extend(transport::actor_send_report_layouts(1, 0, 0).unwrap());
        layouts.push(Layout::new::<custody::TransportRetirement>());
    }
    let (quote, plan) = transport::original_run_for_factory(
        std::slice::from_ref(&operation),
        TransportBudget::DEFAULT,
        actual_future_layout(transport_factory),
        SourceLayouts { original: &layouts },
    )
    .unwrap();
    // This fixture's queue author stores the actual raw holder in its one-item
    // Original Vec. It does not fabricate a production OriginalQueuedInput.
    let input_quote = RpcQueuedInputQuote::for_original_rpc_input(
        std::num::NonZeroU64::new(Layout::array::<RpcQueuedInputGrant>(1).unwrap().size() as u64)
            .unwrap(),
        0,
    );
    let input = wc.admit(input_quote);
    let (parent, queue, principal) = roles.parent(backend, operation.queued_bytes());
    let positions = actor.map(|inbox| {
        (
            inbox.reserve(&parent),
            inbox.reserve_standing(parent.work()),
            inbox.reserve_backend_receipt(parent.work(), send_key(&operation), operation.kind()),
        )
    });
    let parent_id = parent.work().id();
    let cleanup = (0..4).map(|_| roles.cleanup(parent_id)).collect();
    let mut action = wc
        .authority()
        .action_source(JointLane::Foreground, quote)
        .unwrap()
        .begin_when_available()
        .unwrap_or_else(|e| panic!("{:?}", e.error));
    drive(&mut wc.driver);
    let mut offer = match action
        .poll_local_offer(&mut Context::from_waker(Waker::noop()), &mut |_, _| {
            Poll::Pending
        }) {
        Poll::Ready(Ok(offer)) => offer,
        _ => panic!("original Action offer"),
    };
    let encoding_kind = if matches!(mode, Mode::InlineEncoded { .. }) {
        WorkKind::Business
    } else {
        WorkKind::Cleanup
    };
    let encoding = roles.encoding(principal, backend, plan.protobuf_bytes(), encoding_kind);
    let slot = runtime.apply_send_port().reserve_shared_slot(1).unwrap();
    let panic = PanicSink::new();
    let inner = panic.clone();
    let (mut source, exit, launch) =
        OriginalTransportJoinObligation::prepare(parent, observer(), panic)
            .unwrap_or_else(|e| panic!("{}", e.error));
    let registration = source.registration();
    let (queue_capture, legacy_queue) = if !matches!(mode, Mode::Encoded) {
        (
            Some(transport::QueueCustody::new(
                queue,
                registration.clone(),
                Arc::from([send_key(&operation)]),
            )),
            None,
        )
    } else {
        (None, Some(queue.into_original()))
    };
    let encoding_id = encoding.reservation_id();
    let (slot, encoding) = match registration.attach_shared(slot, Vec::new(), encoding) {
        Err((RegistrationFailure::MissingOriginalCharge, slot, inputs, guard)) => {
            assert!(inputs.is_empty());
            assert_eq!(guard.reservation_id(), encoding_id);
            (slot, guard)
        }
        _ => panic!("the actual attachment requires the original paid input"),
    };
    let preparation = registration
        .attach_shared(slot, vec![input], encoding)
        .unwrap_or_else(|_| panic!("same original Shared preparation"));
    let endpoint =
        novarocks_cluster_types::RpcEndpoint::from_socket_addr(wc.listener.local_addr().unwrap());
    let client = Client::for_endpoint(
        endpoint,
        RpcEndpointDomain::WorkerData,
        backend,
        runtime.clone(),
    );
    let mut selected = Some(
        client
            .prepare_channel_source(RpcMethod::ApplyTaskOperations)
            .unwrap(),
    );
    let mut handoff = None;
    assert!(matches!(
        RpcChannelSource::try_reserve_in(&mut selected, &mut handoff).unwrap(),
        RpcDialAttempt::Installed
    ));
    let mut physical = Some(RpcPhysicalOffer {
        encoding: None,
        call: Some(RpcCallSource::Cold(handoff.take().unwrap())),
    });
    preparation
        .accept_rpc_in(&mut offer, &mut physical)
        .unwrap()
        .notify();
    drop(offer);
    let (publisher, a, r) = preparation.prepare_rpc_in(&action, 1).unwrap();
    a.notify();
    r.notify();
    drop(action);
    let reply_input = positions.map(|(result, start, mut receipt)| {
        use crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope;
        use crate::task_execution::intent::OperationAcknowledgement;
        use novarocks_attempt::{
            capacity::ReservationToken,
            effect::{AttemptEffect, DispatchBatch, EffectBody, EffectClass},
            input::QueuedInputGrantRef,
        };
        use novarocks_coordination_types::{AttemptActionId, MonotonicInstant};

        let key = send_key(&operation);
        let OperationIntent::AcquireParticipationAdmissionTicket(original) = &operation else {
            unreachable!()
        };
        let protocol =
            novarocks_attempt::effect::OperationIntent::AcquireParticipationAdmissionTicket(
                *original,
            );
        let id = AttemptActionId::new(NonZeroU64::new(2).unwrap());
        let effect = AttemptEffectEnvelope::new(AttemptEffect {
            id,
            class: EffectClass::Business,
            body: EffectBody::SendBatch {
                batch: DispatchBatch {
                    backend,
                    lane: protocol.lane(),
                    control_progress: false,
                    operations: Box::new([protocol]),
                    queued_bytes: operation.queued_bytes(),
                    queued_at: MonotonicInstant::from_origin(Duration::ZERO),
                    queued_inputs: Box::new([QueuedInputGrantRef::new(
                        NonZeroU64::MIN,
                        key.generation,
                        operation.encoded_protobuf_bytes().unwrap(),
                    )]),
                },
                reservation: Some(ReservationToken(NonZeroU64::new(principal.get()).unwrap())),
            },
        });
        receipt
            .record(
                key,
                publisher.canonicalize(OperationAcknowledgement::transport_unknown(
                    key.operation,
                    operation.kind(),
                )),
                None,
                None,
            )
            .unwrap();
        let input = receipt.submit().unwrap();
        let reports = Arc::new(transport::ActorSendReports::new(
            id,
            transport::SendReportRows {
                started: transport::BackendProgressInput::new(start),
                members: Box::new([transport::SendMemberReport::new(
                    receipt,
                    None,
                    Default::default(),
                    None,
                )]),
            },
        ));
        let author = result.event_author().unwrap();
        assert!(
            launch
                .bind_actor_result(effect, &author, result, Some(reports))
                .is_ok()
        );
        input
    });
    let encoded = Arc::new(Mutex::new(None));
    let cell = Arc::clone(&encoded);
    let inline = matches!(mode, Mode::InlineEncoded { .. }).then(|| custody::EncodingBinding {
        layout: roles.layout.clone(),
        backend,
        quoted_bytes: plan.protobuf_bytes(),
    });
    let fail_scope =
        matches!(mode, Mode::InlineEncoded { fail_scope: true }).then(|| roles.scope.clone());
    assert!(matches!(
        source.take_encoding_return(),
        Err(custody::CustodyError::OriginalAttachmentUnresolved)
    ));
    launch
        .spawn(&Handle::current(), exit, move |exit, source| {
            transport_factory(
                exit,
                Captures {
                    preparation,
                    mode,
                    encoded: cell,
                    inline: inline.map(|binding| (source.clone(), binding)),
                    fail_scope,
                    _queue: queue_capture,
                    panic: inner.clone(),
                },
                inner,
                reply_input.map(|_| source),
            )
        })
        .unwrap();
    PendingRow {
        source,
        publisher,
        reply_input,
        cleanup,
        legacy_queue,
        encoded,
    }
}
async fn row(
    roles: &Roles,
    runtime: &CoordinatorDataRuntime,
    wc: &mut Governed,
    mode: Mode,
) -> Row {
    let PendingRow {
        mut source,
        publisher,
        cleanup,
        legacy_queue,
        encoded,
        ..
    } = pending_row(roles, runtime, wc, mode, None);
    let completion = poll_fn(|cx| source.poll_shared_completion(cx))
        .await
        .unwrap()
        .expect("actual same row Join");
    let bound = encoded.lock().unwrap().take();
    let (retirement, child) = if matches!(mode, Mode::InlineEncoded { .. }) {
        assert!(bound.is_none());
        let SharedApplyFunding::Encoded(mut original) =
            source.take_apply_funding(&completion).unwrap()
        else {
            panic!("inline encoding returns its exact typed funding");
        };
        assert_eq!(
            original
                .encoding
                .resources()
                .unwrap()
                .quota
                .get(TOTAL_BYTES),
            1
        );
        assert!(source.take_apply_funding(&completion).is_err());
        std::mem::swap(&mut original.queue, &mut original.encoding);
        let (completion, funding) =
            match complete_shared_join(completion, SharedApplyFunding::Encoded(original)) {
                Err(original) => original,
                Ok(_) => panic!("same-scope encoding and queue partitions cannot be interchanged"),
            };
        let SharedApplyFunding::Encoded(mut original) = funding else {
            panic!("refusal retains both originals");
        };
        std::mem::swap(&mut original.queue, &mut original.encoding);
        let retirement = complete_shared_join(completion, SharedApplyFunding::Encoded(original))
            .unwrap_or_else(|_| panic!("same source supplies both original partitions"));
        (retirement, None)
    } else if matches!(mode, Mode::Unused) {
        assert!(bound.is_none());
        let funding = source.take_apply_funding(&completion).unwrap();
        assert!(matches!(funding, SharedApplyFunding::UnusedQueue(_)));
        let retirement = complete_shared_join(completion, funding)
            .unwrap_or_else(|_| panic!("same unused queue partition"));
        (retirement, None)
    } else {
        let queue = legacy_queue.expect("legacy disposal fixture owns this queue");
        let original = bound.expect("disposal fixture holds the unexited child");
        let facts = completion.join_facts();
        let queue_id = queue.id();
        let (completion, funds) = match complete_shared_join_with_funding(
            completion,
            SharedApplyFunding::UnusedQueue(queue),
        ) {
            Err(original) => original,
            Ok(_) => panic!("Taken guard rejects unused funding"),
        };
        assert_eq!(completion.join_facts(), facts);
        let SharedApplyFunding::UnusedQueue(queue) = funds else {
            panic!("same funding returned")
        };
        assert_eq!(queue.id(), queue_id);
        let retirement = complete_shared_join_with_funding(
            completion,
            SharedApplyFunding::Encoded(ReturnedQuota {
                queue,
                encoding: original.quota,
            }),
        )
        .unwrap_or_else(|_| panic!("same encoded proof accepted"));
        (retirement, Some((original.custody, original.exit)))
    };
    Row {
        source,
        retirement,
        child,
        publisher: Some(publisher),
        cleanup,
        completed: Vec::with_capacity(4),
        settlement: None,
    }
}
struct DropGate {
    entered: tokio::sync::Notify,
    released: Mutex<bool>,
    changed: Condvar,
}
impl DropGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: tokio::sync::Notify::new(),
            released: Mutex::new(false),
            changed: Condvar::new(),
        })
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}
struct ReleaseOnDrop(Arc<DropGate>);
impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release();
    }
}
struct AfterOriginalDrop {
    original: Option<RawValue>,
    gate: Arc<DropGate>,
}
impl Drop for AfterOriginalDrop {
    fn drop(&mut self) {
        drop(self.original.take());
        self.gate.entered.notify_one();
        let mut released = self.gate.released.lock().unwrap();
        while !*released {
            released = self.gate.changed.wait(released).unwrap();
        }
    }
}
fn hold_after_original_drop(request: &RpcDisposalRequest, gate: &Arc<DropGate>) {
    // Wrap, never clone or replace, the SAME opaque phase object. The wrapper's
    // actual layout was included in the original fixture Source quote.
    let mut value = request.original.value.lock().unwrap();
    let original = value.take().unwrap();
    *value = Some(Box::new(AfterOriginalDrop {
        original: Some(original),
        gate: Arc::clone(gate),
    }));
}
async fn dispose(row: &mut Row, request: RpcDisposalRequest) -> custody::BackendDisposalCompletion {
    let role = row
        .cleanup
        .pop_front()
        .expect("original prepaid cleanup role");
    let mut original =
        OriginalDisposalObligation::start(&Handle::current(), role, observer(), request)
            .unwrap_or_else(|_| panic!("same original paid disposal"));
    let completion = poll_fn(|cx| original.poll_complete(cx)).await.unwrap();
    row.completed.push(original);
    completion
}
// Independent observation of the real WC release notification. Reading the
// original ledger grants no capacity and never participates in job custody.
struct QueueExitWake {
    ledger: RuntimeLedger,
    expected: [u64; 2],
    wakes: AtomicUsize,
    premature: AtomicBool,
}
impl Wake for QueueExitWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        let observed = self
            .ledger
            .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
            .unwrap()
            .unwrap();
        self.wakes.fetch_add(1, Ordering::SeqCst);
        if observed.used != self.expected {
            self.premature.store(true, Ordering::SeqCst);
        }
    }
}
fn original_quota(original: &SharedPhysicalReturn) -> [u64; 2] {
    let mut released = [0_u64; 2];
    let mut add = |leg: &ReservationObligation| {
        let resource = leg.resources().unwrap();
        for (sum, dimension) in released.iter_mut().zip([TOTAL_ITEMS, TOTAL_BYTES]) {
            *sum = sum.checked_add(resource.quota.get(dimension)).unwrap();
        }
    };
    match original.original.financial.as_ref().unwrap() {
        SharedApplyFunding::Encoded(original) => {
            add(&original.encoding);
            add(&original.queue);
        }
        SharedApplyFunding::UnusedQueue(original) => add(original),
    }
    released
}
async fn finish_row(
    mut row: Row,
    roles: &Roles,
    wc: &mut Governed,
    mut oracles: Vec<bool>,
    remaining: &[DisposalPhase],
) -> Vec<bool> {
    // Original, Physical, Action use real run_blocking, report and actual Join.
    for &expected in remaining {
        let request = row
            .retirement
            .take_disposal_request()
            .expect("next original phase");
        oracles.push(request.original.phase == expected);
        let completion = dispose(&mut row, request).await;
        row.retirement
            .complete_disposal(completion)
            .unwrap_or_else(|_| panic!("same original completion"));
    }
    oracles.push(row.retirement.take_disposal_request().is_none());
    let returned = row
        .retirement
        .take_physical_return()
        .expect("actual physical completion");
    let released = original_quota(&returned);
    row.settlement = Some(PhysicalInputRetirementObligation::new(returned));
    // The packet proves Original return. Source separately observes this SAME
    // encoding role's actual body/capture exit before financial settlement.
    oracles.push(!row.source.try_retire().unwrap());
    if let Some((child, exit)) = row.child.take() {
        exit.revoke_unused_and_exit().unwrap();
        oracles.push(child.try_retire().unwrap());
        oracles.push(!row.source.try_retire().unwrap());
    }
    drop(row.publisher.take());
    let reply = row
        .retirement
        .take_disposal_request()
        .expect("last real reply alias exited");
    oracles.push(reply.original.phase == DisposalPhase::Reply);
    let completion = dispose(&mut row, reply).await;
    row.retirement
        .complete_disposal(completion)
        .unwrap_or_else(|_| panic!("same original reply completion"));
    row.retirement
        .try_retire()
        .unwrap_or_else(|_| panic!("actual Original row retired"));
    roles
        .ledger
        .reap_scope_ready(roles.scope.id(), 128)
        .unwrap();
    // All local cleanup roles and the Original row have exited, but the
    // original queue grants and their funding still belong to the Source.
    oracles.push(!row.source.try_retire().unwrap());
    drive(&mut wc.driver);
    let before = roles
        .ledger
        .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
        .unwrap()
        .unwrap();
    let wake = Arc::new(QueueExitWake {
        ledger: roles.ledger.clone(),
        expected: [
            before.used[0].checked_sub(released[0]).unwrap(),
            before.used[1].checked_sub(released[1]).unwrap(),
        ],
        wakes: AtomicUsize::new(0),
        premature: AtomicBool::new(false),
    });
    let waker = Waker::from(Arc::clone(&wake));
    let wait = wc.control.wait_progress(wc.control.progress_revision());
    let mut wait = std::pin::pin!(wait);
    let armed = wait
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending();
    oracles.push(row.settlement.as_mut().unwrap().finish_one().unwrap());
    oracles.push(
        armed && wake.wakes.load(Ordering::SeqCst) > 0 && !wake.premature.load(Ordering::SeqCst),
    );
    oracles.push(row.source.try_retire().unwrap());
    drop(row.source);
    drop(row.completed);
    drop(row.settlement);
    oracles
}
#[tokio::test(flavor = "multi_thread")]
async fn unused_shared_row_disposes_same_guard_then_returns_funds_before_wc_queue_exit() {
    shared_row_releases_funds_before_wc_queue_exit(Mode::Unused).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn inline_encoding_returns_its_typed_partition_after_the_original_join() {
    shared_row_releases_funds_before_wc_queue_exit(Mode::InlineEncoded { fail_scope: false }).await;
    shared_row_releases_funds_before_wc_queue_exit(Mode::InlineEncoded { fail_scope: true }).await;
}
async fn shared_row_releases_funds_before_wc_queue_exit(mode: Mode) {
    let roles = Roles::new();
    let mut wc = Governed::new();
    let mut runtime = CoordinatorDataRuntime::new(Handle::current());
    let original = row(&roles, &runtime, &mut wc, mode).await;
    roles.scope.close_external().unwrap();
    let before = roles
        .ledger
        .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
        .unwrap()
        .unwrap();
    let oracles = finish_row(
        original,
        &roles,
        &mut wc,
        vec![before.used[0] == 1, before.used[1] > 0],
        &[
            DisposalPhase::Original,
            DisposalPhase::Physical,
            DisposalPhase::Action,
        ],
    )
    .await;
    let after = roles
        .ledger
        .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
        .unwrap()
        .unwrap();
    runtime
        .drain_original_apply_until(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    runtime.close_rpc_outgoing().unwrap();
    runtime
        .drain_rpc_outgoing_until(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    roles.finish();
    let wc_closed = wc.finish();
    assert!(oracles.into_iter().all(|value| value));
    assert_eq!(after.used, [0, 0]);
    assert!(wc_closed);
}

#[tokio::test(flavor = "multi_thread")]
async fn encoded_local_join_precedes_child_exit_and_foreign_disposal_keeps_same_proof() {
    let roles = Roles::new();
    let mut wc = Governed::new();
    let mut runtime = CoordinatorDataRuntime::new(Handle::current());
    let mut encoded = row(&roles, &runtime, &mut wc, Mode::Encoded).await;
    // The local Source Join completed while this same original encoding
    // child and its financial objects remain live.
    let mut oracles = vec![
        encoded.child.is_some(),
        !encoded.source.try_retire().unwrap(),
    ];
    let request = encoded.retirement.take_disposal_request().unwrap();
    let completion = dispose(&mut encoded, request).await;
    // The first cold reservation has now actually exited. Reuse this same
    // endpoint only afterward: its earlier follower cannot elect a new dial.
    let mut other = row(&roles, &runtime, &mut wc, Mode::Unused).await;
    roles.scope.close_external().unwrap();
    let completion = match other.retirement.complete_disposal(completion) {
        Err(same) => {
            oracles.push(true);
            same
        }
        Ok(()) => panic!("foreign row consumed another original completion"),
    };
    encoded
        .retirement
        .complete_disposal(completion)
        .unwrap_or_else(|_| panic!("same proof correct-row resubmission"));
    let physical = encoded.retirement.take_disposal_request().unwrap();
    oracles.push(physical.original.phase == DisposalPhase::Physical);
    let gate = DropGate::new();
    let release = ReleaseOnDrop(Arc::clone(&gate));
    hold_after_original_drop(&physical, &gate);
    let role = encoded.cleanup.pop_front().unwrap();
    let mut disposal =
        OriginalDisposalObligation::start(&Handle::current(), role, observer(), physical)
            .unwrap_or_else(|_| panic!("same paid physical disposal"));
    gate.entered.notified().await;
    // The real physical carrier has returned its exact objects into the row,
    // but this actual callback/capture/Join is still held by the RAII gate.
    let packet_staged = {
        let state = encoded.retirement.core.state.lock().unwrap();
        let record = state.records[encoded.retirement.index].as_ref().unwrap();
        let OriginalState::Shared(shared) = &record.state else {
            panic!("same Shared phase")
        };
        shared.returned.lock().unwrap().is_some()
    };
    oracles.push(packet_staged);
    oracles.push(encoded.retirement.take_physical_return().is_none());
    oracles.push(
        disposal
            .poll_complete(&mut Context::from_waker(Waker::noop()))
            .is_pending(),
    );
    let during = roles
        .ledger
        .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
        .unwrap()
        .unwrap();
    oracles.push(during.used[0] == 2 && during.used[1] > 0);
    gate.release();
    drop(release);
    let completion = poll_fn(|cx| disposal.poll_complete(cx)).await.unwrap();
    encoded.completed.push(disposal);
    encoded
        .retirement
        .complete_disposal(completion)
        .unwrap_or_else(|_| panic!("actual physical completion"));
    oracles.push(encoded.retirement.take_physical_return().is_none());
    let oracles = finish_row(encoded, &roles, &mut wc, oracles, &[DisposalPhase::Action]).await;
    let oracles = finish_row(
        other,
        &roles,
        &mut wc,
        oracles,
        &[
            DisposalPhase::Original,
            DisposalPhase::Physical,
            DisposalPhase::Action,
        ],
    )
    .await;
    let after = roles
        .ledger
        .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
        .unwrap()
        .unwrap();
    runtime
        .drain_original_apply_until(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    runtime.close_rpc_outgoing().unwrap();
    runtime
        .drain_rpc_outgoing_until(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    roles.finish();
    let wc_closed = wc.finish();
    assert!(oracles.into_iter().all(|value| value));
    assert_eq!(after.used, [0, 0]);
    assert!(wc_closed);
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_attachment_survives_withdrawal_and_releases_only_after_join() {
    use crate::rpc::apply_send_owner::{ApplySendOwner, DrainObservation};
    use novarocks_control_runtime::exit_work::{GatedNotStarted, GatedOutcome, Withdrawal};
    let roles = Roles::new();
    let mut wc = Governed::new();
    let (mut apply, port) =
        ApplySendOwner::new(Handle::current(), TransportBudget::DEFAULT).unwrap();
    apply.open_shared_bank().unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let operation = ordinary_request(backend);
    let (parent, queue, principal) = roles.parent(backend, operation.queued_bytes());
    let encoding = roles.encoding(principal, backend, 64, WorkKind::Cleanup);
    let input = wc.admit(RpcQueuedInputQuote::for_original_rpc_input(
        NonZeroU64::new(Layout::new::<RpcQueuedInputGrant>().size() as u64).unwrap(),
        0,
    ));
    let slot = port.reserve_shared_slot(1).unwrap();
    apply.close();
    let panic = PanicSink::new();
    let inner = panic.clone();
    let (mut source, exit, launch) =
        OriginalTransportJoinObligation::prepare(parent, observer(), panic)
            .unwrap_or_else(|error| panic!("{}", error.error));
    let queue = transport::QueueCustody::new(
        queue,
        source.registration(),
        Arc::from([send_key(&operation)]),
    );
    let withdrawal = Arc::new(HandoffCell::new());
    let arbitration = withdrawal.clone();
    let (entered, refusal_observed) = tokio::sync::oneshot::channel();
    launch
        .spawn(
            &Handle::current(),
            exit,
            move |exit, registration| async move {
                let before_handoff = async move {
                    assert!(matches!(
                        registration.attach_send(slot, vec![input], encoding),
                        Err(RegistrationFailure::Closed)
                    ));
                    entered.send(()).unwrap();
                    std::future::pending::<()>().await;
                };
                let outcome = GatedWork::new(exit, queue, arbitration, inner)
                    .run(generation(), before_handoff, |_, ()| ready(()))
                    .await
                    .unwrap();
                assert_eq!(
                    outcome,
                    GatedOutcome::NotStarted(GatedNotStarted::Withdrawn)
                );
            },
        )
        .unwrap();
    refusal_observed.await.unwrap();
    assert!(source.take_unattached_retirement().unwrap().is_none());
    assert!(!source.try_retire().unwrap());
    assert_eq!(withdrawal.withdraw(), Withdrawal::Withdrawn);
    assert!(
        poll_fn(|cx| source.poll_shared_completion(cx))
            .await
            .unwrap()
            .is_none()
    );
    assert!(!source.try_retire().unwrap());
    let (error, mut retirement) = source
        .take_unattached_retirement()
        .unwrap()
        .expect("joined original refusal retains the same partition");
    assert_eq!(error, Some(RegistrationFailure::Closed));
    assert!(!source.try_retire().unwrap());
    assert!(matches!(
        apply
            .drain_until(Instant::now() + Duration::from_secs(2))
            .await,
        DrainObservation::Complete
    ));

    drive(&mut wc.driver);
    let wake = Arc::new(QueueExitWake {
        ledger: roles.ledger.clone(),
        expected: [0, 0],
        wakes: AtomicUsize::new(0),
        premature: AtomicBool::new(false),
    });
    let waker = Waker::from(wake.clone());
    {
        let wait = wc.control.wait_progress(wc.control.progress_revision());
        let mut wait = std::pin::pin!(wait);
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(retirement.finish_one().unwrap());
    }
    assert!(wake.wakes.load(Ordering::SeqCst) > 0);
    assert!(!wake.premature.load(Ordering::SeqCst));
    roles.ledger.reap_scope_ready(roles.scope.id(), 8).unwrap();
    assert!(source.try_retire().unwrap());
    roles.finish();
    assert!(wc.finish());
}

#[tokio::test(flavor = "multi_thread")]
async fn withdrawn_send_before_apply_retires_its_original_loan_after_join() {
    use crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope;
    use novarocks_attempt::{
        effect::{
            AttemptEffect, DispatchBatch, EffectBody, EffectClass,
            OperationIntent as ProtocolIntent,
        },
        input::{ExecutorFact, QueuedInputGrantRef, WithdrawalOutcome},
    };
    use novarocks_control_runtime::exit_work::{GatedNotStarted, GatedOutcome, Withdrawal};
    use novarocks_coordination_types::{AttemptActionId, MonotonicInstant};

    let roles = Roles::new();
    let inbox = custody::tests::WithdrawalInbox::new(&roles.scope);
    let mut wc = transport::GovernedQueuedInputFixture::new();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let operations = [ordinary_request(backend), ordinary_request(backend)];
    let keys = [
        send_key(&operations[0]),
        transport::SendKey {
            operation: operations[1].operation_id(),
            generation: novarocks_attempt::input::SendGeneration::new(AttemptActionId::new(
                NonZeroU64::new(2).unwrap(),
            )),
        },
    ];
    let references = [
        QueuedInputGrantRef::new(
            NonZeroU64::MIN,
            keys[0].generation,
            operations[0].encoded_protobuf_bytes().unwrap(),
        ),
        QueuedInputGrantRef::new(
            NonZeroU64::new(2).unwrap(),
            keys[1].generation,
            operations[1].encoded_protobuf_bytes().unwrap(),
        ),
    ];
    let mut inputs = transport::GrantedInputs::default();
    inputs.install(references[0], wc.admit(keys[0], 0));
    let queued_bytes = operations.iter().map(OperationIntent::queued_bytes).sum();
    let (parent, queue, principal) = roles.parent_with_items(backend, 2, queued_bytes);
    let result = inbox.reserve(&parent);
    let author = result.event_author().unwrap();
    let protocol = operations.each_ref().map(|operation| {
        let OperationIntent::AcquireParticipationAdmissionTicket(cancel) = operation else {
            unreachable!()
        };
        ProtocolIntent::AcquireParticipationAdmissionTicket(*cancel)
    });
    let effect_id = AttemptActionId::new(NonZeroU64::new(3).unwrap());
    let effect = AttemptEffectEnvelope::new(AttemptEffect {
        id: effect_id,
        class: EffectClass::Business,
        body: EffectBody::SendBatch {
            batch: DispatchBatch {
                backend,
                lane: protocol[0].lane(),
                control_progress: false,
                operations: Box::new(protocol),
                queued_bytes,
                queued_at: MonotonicInstant::from_origin(Duration::ZERO),
                queued_inputs: Box::new(references),
            },
            reservation: Some(novarocks_attempt::capacity::ReservationToken(
                NonZeroU64::new(principal.get()).unwrap(),
            )),
        },
    });
    let requests = transport::FrozenSendRequests::default();
    let prepared = transport::PreparedSendBatch::resolve(effect.clone(), &requests).unwrap();
    assert_eq!(prepared.operations().len(), 2);
    let withdrawal = effect.handoff().unwrap().clone();
    let panic = PanicSink::new();
    let inner = panic.clone();
    let (mut source, exit, launch) =
        OriginalTransportJoinObligation::prepare(parent, observer(), panic)
            .unwrap_or_else(|error| panic!("{}", error.error));
    assert!(
        launch
            .bind_actor_result(effect, &author, result, None)
            .is_ok()
    );
    let registration = source.registration();
    let refused = match prepared.bind(&mut inputs, queue, registration.clone()) {
        Err(refused) => refused,
        Ok(_) => panic!("missing tail must not consume the available prefix"),
    };
    assert_eq!(refused.error, transport::SendBindingError::MissingGrant);
    assert!(inputs.contains(references[0]));
    inputs.install(references[1], wc.admit(keys[1], 0));
    let (queue, resolved) = refused
        .batch
        .bind(&mut inputs, refused.window, registration.clone())
        .unwrap_or_else(|_| panic!("the same complete original batch must bind"));
    assert!(references.iter().all(|grant| !inputs.contains(*grant)));
    let (keys, loans) = resolved.into_parts();
    assert!(!registration.claim_input(0, keys[0]));
    let arbitration = withdrawal.clone();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    launch
        .spawn(
            &Handle::current(),
            exit,
            move |exit, registration| async move {
                assert!(queue.matches_send(&registration, &keys));
                for (index, loan) in loans.iter().enumerate() {
                    assert!(loan.matches_send(&registration, index, keys[index]));
                }
                let before_handoff = async move {
                    entered.send(()).unwrap();
                    std::future::pending::<()>().await;
                    drop(loans);
                };
                let outcome = GatedWork::new(exit, queue, arbitration, inner)
                    .run(generation(), before_handoff, |_, ()| ready(()))
                    .await
                    .unwrap();
                assert_eq!(
                    outcome,
                    GatedOutcome::NotStarted(GatedNotStarted::Withdrawn)
                );
                assert!(
                    registration
                        .stage_actor_outcome(transport::BodyOutcome::Unused(
                            GatedNotStarted::Withdrawn
                        ))
                        .is_ok()
                );
            },
        )
        .unwrap();
    waiting.await.unwrap();
    assert!(source.take_unattached_retirement().unwrap().is_none());
    assert!(source.take_actor_result().is_none());
    inbox.assert_no_result();
    assert_eq!(withdrawal.withdraw(), Withdrawal::Withdrawn);
    assert!(
        poll_fn(|cx| source.poll_shared_completion(cx))
            .await
            .unwrap()
            .is_none()
    );
    let (error, mut retirement) = source
        .take_unattached_retirement()
        .unwrap()
        .expect("actual Join and original loan return qualify retirement");
    assert!(error.is_none());
    assert!(source.take_actor_result().is_none());
    inbox.assert_no_result();
    assert!(!source.try_retire().unwrap());
    assert_eq!(
        roles
            .ledger
            .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
            .unwrap()
            .unwrap()
            .used[0],
        2
    );
    assert!(!retirement.finish_one().unwrap());
    assert!(source.take_actor_result().is_none());
    inbox.assert_no_result();
    assert!(retirement.finish_one().unwrap());
    let mut result = source
        .take_actor_result()
        .expect("actual queue exit releases original result");
    let input = result
        .withdrawal
        .take()
        .unwrap()
        .unwrap_or_else(|failure| panic!("{}", failure.error));
    assert!(matches!(inbox.consume(input),
        ExecutorFact::Withdrawn { effect, outcome: WithdrawalOutcome::DefinitelyUnsent }
            if effect == effect_id
    ));
    assert!(source.take_actor_result().is_none());
    result.original.close_after_exit().unwrap();
    assert!(source.try_retire().unwrap());
    assert_eq!(
        roles
            .ledger
            .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
            .unwrap()
            .unwrap()
            .used,
        [0, 0]
    );
    roles.scope.close_external().unwrap();
    roles
        .ledger
        .reap_scope_ready(roles.scope.id(), 128)
        .unwrap();
    inbox.finish();
    roles.finish();
    assert!(wc.finish());
}

#[tokio::test(flavor = "multi_thread")]
async fn transport_reaper_releases_physical_funding_before_waiting_for_reply_aliases() {
    use custody::{TransportRetirement, TransportRetirementStep};
    use novarocks_attempt::input::ExecutorFact;

    #[derive(Default)]
    struct ReplyWake(AtomicUsize);
    impl Wake for ReplyWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let roles = Roles::new();
    let inbox = custody::tests::WithdrawalInbox::new(&roles.scope);
    let mut wc = Governed::new();
    let mut runtime = CoordinatorDataRuntime::new(Handle::current());
    let PendingRow {
        source,
        publisher,
        reply_input,
        cleanup,
        legacy_queue,
        encoded,
    } = pending_row(
        &roles,
        &runtime,
        &mut wc,
        Mode::InlineEncoded { fail_scope: false },
        Some(&inbox),
    );
    assert!(legacy_queue.is_none());
    drop(publisher);
    let mut reaper = TransportRetirement::new(source, cleanup, observer());
    let handle = Handle::current();
    let used = || async {
        loop {
            if let Some(capacity) = roles
                .ledger
                .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
                .unwrap()
            {
                break capacity.used;
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        assert_eq!(used().await[0], 1);
        while used().await != [0, 0] {
            let step = poll_fn(|cx| reaper.poll_step(&handle, cx))
                .await
                .unwrap_or_else(|_| panic!("original Cleanup must advance"));
            assert!(matches!(step, TransportRetirementStep::Advanced));
        }
    })
    .await
    .unwrap();
    assert!(encoded.lock().unwrap().is_none());
    let mut returned = reaper
        .take_actor_result()
        .unwrap_or_else(|_| panic!("same report ledger has exited the actual job"))
        .expect("WC queue exit makes the original actor result available");
    assert!(matches!(
        returned.outcome,
        Some(transport::BodyOutcome::ReceiptsRecorded)
    ));
    assert!(returned.close_result_after_exit().unwrap());
    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(
        reaper.poll_step(&handle, &mut context),
        Poll::Ready(Ok(TransportRetirementStep::Advanced))
    ));
    assert!(matches!(
        reaper.poll_step(&handle, &mut context),
        Poll::Ready(Ok(TransportRetirementStep::Scanned))
    ));
    assert!(reaper.poll_step(&handle, &mut context).is_pending());
    let fact = inbox.commit(reply_input.unwrap());
    let ExecutorFact::Operation(observed) = fact else {
        panic!("the committed original acknowledgement");
    };
    let reply = loop {
        match reaper.poll_step(&handle, &mut context) {
            Poll::Ready(Ok(TransportRetirementStep::Report(
                transport::SendReportReturn::Receipt {
                    key,
                    delivery_error: None,
                    receipt,
                    ..
                },
            ))) => {
                assert_eq!(key.generation, observed.generation);
                assert_eq!(key.operation, observed.reply.operation_id());
                assert!(receipt.unpublished.is_none());
                break receipt.original;
            }
            Poll::Ready(Ok(TransportRetirementStep::Scanned)) => {}
            _ => panic!("the committed exact report can retire"),
        }
    };
    assert!(matches!(
        reaper.poll_step(&handle, &mut context),
        Poll::Ready(Ok(TransportRetirementStep::Advanced))
    ));
    inbox.assert_no_result();
    let wake = Arc::new(ReplyWake::default());
    let waker = Waker::from(wake.clone());
    assert!(
        reaper
            .poll_step(&handle, &mut Context::from_waker(&waker))
            .is_pending()
    );
    let before = wake.0.load(Ordering::SeqCst);
    drop(reply);
    assert!(wake.0.load(Ordering::SeqCst) > before);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let step = poll_fn(|cx| reaper.poll_step(&handle, cx))
                .await
                .unwrap_or_else(|_| panic!("original reply cleanup must advance"));
            if matches!(step, TransportRetirementStep::Retired) {
                break;
            }
        }
    })
    .await
    .unwrap();
    runtime
        .drain_original_apply_until(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    runtime.close_rpc_outgoing().unwrap();
    runtime
        .drain_rpc_outgoing_until(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    roles.scope.close_external().unwrap();
    roles.scope.reap_ready(128).unwrap();
    inbox.finish();
    roles.finish();
    assert!(wc.finish());
}

#[tokio::test]
async fn quiesce_receives_original_fence_while_same_origin_rebinding_is_pending() {
    run_actor_send(ActorSendMode::PendingQuiesce, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn actor_control_withdraws_without_an_ordinary_reservation() {
    run_actor_send(ActorSendMode::Withdraw, None).await;
}

#[tokio::test]
async fn actor_control_delivers_the_original_receipt_without_an_apply_row() {
    run_actor_send(ActorSendMode::Send, None).await;
}

#[tokio::test]
async fn actor_identity_mismatch_retires_only_the_replying_channel_generation() {
    for replace_pending_channel in [false, true] {
        run_actor_send(
            ActorSendMode::IdentityMismatch {
                replace_pending_channel,
            },
            None,
        )
        .await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn actor_send_wakes_when_its_first_warm_sdk_wait_is_retired() {
    run_actor_send(ActorSendMode::RetireWarmPreparation, None).await;
}

#[tokio::test]
async fn actor_send_failure_after_control_exit_keeps_the_original_participation() {
    run_actor_send(
        ActorSendMode::Send,
        Some(novarocks_execution_types::OperationOutcome::Accepted),
    )
    .await;
}

#[tokio::test]
async fn actor_send_failure_retains_worker_owner_failure_and_unknown_residual() {
    run_actor_send(
        ActorSendMode::Send,
        Some(novarocks_execution_types::OperationOutcome::OwnerFailed),
    )
    .await;
}

#[tokio::test]
async fn actor_release_retires_the_exact_wc_grant_without_starting_a_send() {
    run_actor_send(ActorSendMode::Release, None).await;
}

#[tokio::test]
async fn control_replay_preserves_the_same_rpc_and_retires_both_sends() {
    run_actor_send(ActorSendMode::Replay, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn actor_withdraws_a_fresh_replay_after_host_handoff_and_before_send_start() {
    run_actor_send(ActorSendMode::WithdrawReplay, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn actor_replays_same_create_without_charging_payload_bytes_twice() {
    run_actor_send(ActorSendMode::CreateReplay, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn late_owner_failed_abort_withdraws_the_original_control_replay() {
    run_actor_send(ActorSendMode::LateOwnerFailed, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn late_terminal_abort_withdraws_the_original_control_replay() {
    run_actor_send(ActorSendMode::LateTerminal, None).await;
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ActorSendMode {
    PendingQuiesce,
    Send,
    IdentityMismatch { replace_pending_channel: bool },
    RetireWarmPreparation,
    Replay,
    CreateReplay,
    LateOwnerFailed,
    LateTerminal,
    WithdrawReplay,
    Withdraw,
    Release,
}

async fn run_actor_send(
    mode: ActorSendMode,
    failure_verdict: Option<novarocks_execution_types::OperationOutcome>,
) {
    use crate::control_runtime::{
        actor::{CoordinatorActor, CoordinatorActorKind, CoordinatorEffect, CoordinatorInput},
        host::{
            CoordinatorLanePolicy, EffectExecutor, EffectSource, HostBinding, HostRegistry,
            PendingHandoff, PreparedEffectJob, SourceProgress,
        },
        metrics::CoordinatorHostObservations,
        transport_withdrawal::AttemptEffectEnvelope,
    };
    use crate::task_execution::host::failure_lifecycle::FailureLifecycle;
    use crate::task_execution::host::failure_publication::{FailureContext, FailurePublications};
    use crate::task_execution::host::failure_supervisor::{
        FailureCleanupRequest, FailureSupervisor,
    };
    use crate::task_execution::host::{
        port::{
            AttemptPortEndpoints,
            abort::{AbortIngressRetirementProgress, AttemptAbortIngress},
            control::{ControlBinding, ControlPositions, SourcePublishedSlot},
            facts::AttemptFactBank,
            local_exit::LocalExitInputObligation,
            requests::AttemptRequests,
            root_control::{RootControlBinding, RootControlRequests},
        },
        startup::AttemptStartupSource,
    };
    use crate::task_execution::{
        clock::ProcessMonotonicClock,
        creation::{
            PricedTaskCreation, creation_owner_header_bytes, tests::original_creation_seed,
        },
    };
    use novarocks_attempt::{
        capacity::ReservationToken,
        effect::{
            AttemptEffect, DispatchBatch, EffectBody, EffectClass,
            OperationIntent as ProtocolIntent, QueuedInputPayload,
        },
        input::{ExecutorFact, QueuedInputGrantRef, SendGeneration, WithdrawalOutcome},
        start::PayloadRef,
    };
    use novarocks_control_runtime::{
        actor::ActorConfig,
        actor_turn::{ActorHostTurn, ActorRuntime, EffectTicket, ProcessClock},
        causal_input::CausalInputObligation,
        obligation::WorkObligation,
        transaction::RuntimeError,
    };
    use novarocks_control_runtime_core::{identity::Tick, mailbox::InputClass, scope::ScopeError};
    use novarocks_coordination_types::{
        AttemptActionId, AttemptActivationIdentity, MonotonicInstant,
    };
    use novarocks_execution_types::{
        AbortCause, AbortParticipation, OperationEnvelope, OperationKind, OperationOutcome,
        ParticipationRef, RuntimeEndpoint,
    };

    let late_verdict = match mode {
        ActorSendMode::LateOwnerFailed => Some(OperationOutcome::OwnerFailed),
        ActorSendMode::LateTerminal => Some(OperationOutcome::ParticipationTerminalReceipt),
        _ => None,
    };
    let withdraw_replay = mode == ActorSendMode::WithdrawReplay || late_verdict.is_some();
    let create_replay = mode == ActorSendMode::CreateReplay;
    let replay = mode == ActorSendMode::Replay || withdraw_replay || create_replay;
    let retire_warm_preparation = mode == ActorSendMode::RetireWarmPreparation;
    let history = (replay || retire_warm_preparation)
        .then(|| novarocks_control_runtime::history::HistoryCapture::new(4096));
    let roles = Roles::with_history(history.clone());
    let fail_core = failure_verdict.is_some();
    let identity_mismatch = match mode {
        ActorSendMode::IdentityMismatch {
            replace_pending_channel,
        } => Some(replace_pending_channel),
        _ => None,
    };
    let expected_receipt = if identity_mismatch.is_some() {
        OperationOutcome::IdentityMismatch
    } else {
        OperationOutcome::Accepted
    };
    let quiesce = mode == ActorSendMode::PendingQuiesce;
    let sends = quiesce
        || mode == ActorSendMode::Send
        || replay
        || identity_mismatch.is_some()
        || retire_warm_preparation;
    let withdraw = mode == ActorSendMode::Withdraw;
    let release = mode == ActorSendMode::Release;
    let mut peer = if sends {
        Some(crate::rpc::task_transport::tests::Loopback::start().await)
    } else {
        None
    };
    let creation_seed = create_replay.then(original_creation_seed);
    let frozen = late_verdict.map(|_| crate::task_execution::host::adapter::tests::start());
    let frozen_participation = frozen
        .as_ref()
        .map(|start| *start.plan.establish_material.keys().next().unwrap());
    let backend = creation_seed
        .as_ref()
        .map(|seed| seed.identity().worker_process_id())
        .or_else(|| frozen_participation.map(ParticipationRef::worker_process_id))
        .unwrap_or_else(novarocks_cluster_types::testkit::worker_process_id);
    let peer_endpoint = peer.as_ref().map(|peer| {
        if create_replay {
            peer.descriptor(backend).endpoint().clone()
        } else {
            peer.control_endpoint.clone()
        }
    });
    let mut wc = Governed::for_rpc_origin(peer_endpoint.as_ref());
    let handle = Handle::current();
    let mut runtime = CoordinatorDataRuntime::new(handle.clone());
    let held_mismatch = if let Some(replace_pending_channel) = identity_mismatch {
        let method = RpcMethod::ApplyTaskControlOperations;
        let client = Client::for_endpoint(
            peer_endpoint.as_ref().unwrap().rpc_endpoint().clone(),
            method.contract().endpoint,
            backend,
            runtime.clone(),
        );
        // The lifecycle lane has one slot, so the original actor send must
        // borrow this exact warm generation.
        let (_, original) = client.grpc_with_channel_identity(method).await.unwrap();
        let release = Arc::new(tokio::sync::Notify::new());
        peer.as_ref()
            .unwrap()
            .reject_identity_mismatch_after(release.clone());
        Some((replace_pending_channel, client, method, original, release))
    } else {
        None
    };
    let warm_preparation = if retire_warm_preparation {
        let method = RpcMethod::ApplyTaskControlOperations;
        let client = Client::for_endpoint(
            peer_endpoint.as_ref().unwrap().rpc_endpoint().clone(),
            method.contract().endpoint,
            backend,
            runtime.clone(),
        );
        let (_, original) = client.grpc_with_channel_identity(method).await.unwrap();
        let configured = novarocks_execution_types::result_support::ResultSupportGeometry::V1;
        let sdk_positions =
            usize::try_from(configured.transport_tonic_pending_per_connection).unwrap();
        assert!(sdk_positions < original.channel().stream_limit());
        let mut held = Vec::with_capacity(sdk_positions);
        for _ in 0..sdk_positions {
            let selected = original.channel().select_local_call();
            held.push(
                tokio::time::timeout(
                    Duration::from_secs(2),
                    poll_fn(|cx| selected.try_reserve(cx)),
                )
                .await
                .expect("each original SDK position is available")
                .unwrap(),
            );
        }
        assert_eq!(
            original.channel().available_streams(),
            original.channel().stream_limit() - sdk_positions
        );
        let mut selected = original.channel().select_local_call();
        assert!(
            selected
                .poll_sdk_ready(&mut Context::from_waker(Waker::noop()))
                .is_pending(),
            "the exact original Tonic Buffer is full"
        );
        drop(selected);
        Some((client, method, original, held))
    } else {
        None
    };
    let (parent, payer) = roles
        .scope
        .reserve_next(
            generation(),
            ReservationResources::work_only(),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    let participation = creation_seed
        .as_ref()
        .map(|seed| seed.participation())
        .or(frozen_participation)
        .unwrap_or_else(|| {
            ParticipationRef::new(
                QueryExecutionId::new(QueryId::new(0x7a5c, 6), AttemptId::new(1).unwrap()).unwrap(),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                backend,
            )
        });
    let execution = participation.query_execution_id();
    let activation = AttemptActivationIdentity::from_parts(1, execution, 1);
    let fence = novarocks_execution_types::QuiesceParticipationReceipt::new_with_fence(
        participation,
        NonZeroU64::new(17).unwrap(),
        1,
        novarocks_execution_types::ParticipationState::Quiescing,
    );
    let lifecycle = FailureLifecycle::freeze([participation].into_iter());
    let starts = lifecycle.starts();
    if let Some(peer) = &peer {
        if replay {
            peer.expect_transport_unknown();
        }
        if let Some(seed) = creation_seed.as_ref() {
            peer.accept_create(seed.identity());
        } else if quiesce {
            peer.accept_quiesce(&fence);
        } else if !withdraw_replay && identity_mismatch.is_none() {
            peer.accept_abort(participation);
        }
        match failure_verdict {
            Some(OperationOutcome::Accepted) => peer.accept_abort(participation),
            Some(OperationOutcome::OwnerFailed) => peer.fail_abort_owner(),
            None => {}
            Some(other) => panic!("unsupported fixture failure verdict {other:?}"),
        }
    }
    let payload = PayloadRef(NonZeroU64::MIN);
    let operation = novarocks_execution_types::testkit::task_operation_id();
    let creation = creation_seed.map(|seed| PricedTaskCreation::quote(seed, payload).unwrap());
    let creation_task = creation
        .as_ref()
        .map(|(_, original)| original.seed.identity());
    let abort_request = AbortParticipation::new(operation, participation, AbortCause::QueryFailed);
    let mut late_core =
        frozen.map(|start| late_abort_core::LateAbortCore::new(start, activation, abort_request));
    let quiesce_request =
        novarocks_execution_types::QuiesceParticipation::new(operation, participation);
    let release_request = novarocks_execution_types::AcquireParticipationAdmissionTicket::new(
        operation,
        participation,
        novarocks_execution_types::LeaseValidFor::new(Duration::from_secs(10)).unwrap(),
        novarocks_execution_types::AdmissionEpochCapability::try_from_bytes([0x58; 16]).unwrap(),
    );
    let protocol = if release {
        ProtocolIntent::AcquireParticipationAdmissionTicket(release_request)
    } else if quiesce {
        ProtocolIntent::QuiesceParticipation(quiesce_request)
    } else if let Some((quote, original)) = &creation {
        ProtocolIntent::CreateTask {
            envelope: OperationEnvelope::with_default_wait(operation, OperationKind::CreateTask),
            identity: original.seed.identity(),
            creation: payload,
            queued_bytes: quote.queued_bytes,
        }
    } else {
        ProtocolIntent::AbortParticipation(abort_request)
    };
    let encoded_bytes = if release {
        OperationIntent::AcquireParticipationAdmissionTicket(release_request)
            .encoded_protobuf_bytes()
            .unwrap()
    } else if quiesce {
        OperationIntent::QuiesceParticipation(quiesce_request)
            .encoded_protobuf_bytes()
            .unwrap()
    } else if let Some((_, original)) = &creation {
        novarocks_rpc_codec::operation::wire_size::pending_create(
            original.seed.fragment().content().len(),
            original.sizing.lengths.metadata_bytes(),
        )
        .unwrap()
    } else {
        OperationIntent::AbortParticipation(abort_request)
            .encoded_protobuf_bytes()
            .unwrap()
    };
    let control = protocol.requires_control_progress();
    let reference_for = |effect: &AttemptEffect| {
        let EffectBody::AdmitQueuedInput {
            generation,
            operation: exact,
            ..
        } = &effect.body
        else {
            panic!("the original Core queue request");
        };
        let ProtocolIntent::AbortParticipation(exact) = exact else {
            panic!("the original Core Abort");
        };
        assert_eq!(exact.envelope(), abort_request.envelope());
        assert_eq!(exact.participation(), abort_request.participation());
        assert_eq!(exact.cause(), abort_request.cause());
        QueuedInputGrantRef::control(*generation, encoded_bytes)
    };
    let core_admit = late_core.as_mut().map(|core| core.begin(1));
    let reference = core_admit.as_ref().map(reference_for).unwrap_or_else(|| {
        let generation = SendGeneration::new(AttemptActionId::new(NonZeroU64::MIN));
        if control {
            return QueuedInputGrantRef::control(generation, encoded_bytes);
        }
        QueuedInputGrantRef::new(NonZeroU64::MIN, generation, encoded_bytes)
    });
    let key = transport::SendKey {
        operation,
        generation: reference.generation(),
    };
    let (kind, class) = if control {
        (WorkKind::Settlement, EffectClass::Settlement)
    } else {
        (WorkKind::Business, EffectClass::Business)
    };
    let make_admit = |reference: QueuedInputGrantRef| {
        AttemptEffectEnvelope::new(AttemptEffect {
            id: reference.generation().admission_effect(),
            class,
            body: EffectBody::AdmitQueuedInput {
                lane: protocol.lane(),
                operation: protocol.clone(),
                generation: reference.generation(),
                payload: if create_replay && reference.generation() == key.generation {
                    QueuedInputPayload::NewCreation(payload)
                } else {
                    QueuedInputPayload::AlreadyRetained
                },
            },
        })
    };
    let parent_reservation = payer.id();
    let make_queue = || {
        roles
            .scope
            .reserve_child_next(
                generation(),
                parent_reservation,
                transport::send_queue_resources(&roles.layout, backend, 1, protocol.queued_bytes())
                    .unwrap(),
                kind,
            )
            .unwrap()
    };
    let make_send = |id: AttemptActionId, reference: QueuedInputGrantRef| {
        if release {
            return (
                AttemptEffectEnvelope::new(AttemptEffect {
                    id,
                    class: EffectClass::Cleanup,
                    body: EffectBody::ReleaseQueuedInput { grant: reference },
                }),
                None,
            );
        }
        let queue = (!control).then(make_queue);
        let send = AttemptEffectEnvelope::new(AttemptEffect {
            id,
            class,
            body: EffectBody::SendBatch {
                batch: DispatchBatch {
                    backend,
                    lane: protocol.lane(),
                    control_progress: control,
                    operations: Box::new([protocol.clone()]),
                    queued_bytes: protocol.queued_bytes(),
                    queued_at: MonotonicInstant::ORIGIN,
                    queued_inputs: Box::new([reference]),
                },
                reservation: queue.as_ref().map(|guard| {
                    ReservationToken(NonZeroU64::new(guard.reservation_id().get()).unwrap())
                }),
            },
        });
        (send, queue)
    };
    let admit = core_admit
        .map(AttemptEffectEnvelope::new)
        .unwrap_or_else(|| make_admit(reference));
    let prepare_local_convergence = release.then(|| {
        (
            AttemptEffectEnvelope::new(AttemptEffect {
                id: AttemptActionId::new(NonZeroU64::new(2).unwrap()),
                class: EffectClass::Cleanup,
                body: EffectBody::PrepareLocalConvergence,
            }),
            None,
        )
    });
    let scripted_send_id =
        AttemptActionId::new(NonZeroU64::new(if release { 3 } else { 2 }).unwrap());
    let scripted_send = late_core
        .is_none()
        .then(|| make_send(scripted_send_id, reference));
    let scripted_send_custody = scripted_send.as_ref().and_then(|(_, queue)| {
        queue
            .as_ref()
            .map(|queue| (queue.reservation_id(), queue.work_id()))
    });
    let scripted_send_envelope = scripted_send.as_ref().map(|(send, _)| send.clone());
    let replay_generation = SendGeneration::new(AttemptActionId::new(NonZeroU64::new(3).unwrap()));
    let replay_reference = if control {
        QueuedInputGrantRef::control(replay_generation, encoded_bytes)
    } else {
        QueuedInputGrantRef::new(
            NonZeroU64::new(3).unwrap(),
            replay_generation,
            encoded_bytes,
        )
    };
    let replay_send_id = AttemptActionId::new(NonZeroU64::new(4).unwrap());
    let replay_commands = (replay && late_core.is_none()).then(|| {
        let (send, guard) = make_send(replay_send_id, replay_reference);
        let custody = guard
            .as_ref()
            .map(|original| (original.work_id(), original.reservation_id()));
        (
            [(make_admit(replay_reference), None), (send, guard)],
            custody,
        )
    });
    let withdraw_effect = (withdraw_replay && late_core.is_none()).then(|| {
        (
            AttemptEffectEnvelope::new(AttemptEffect {
                id: AttemptActionId::new(NonZeroU64::new(5).unwrap()),
                class: EffectClass::Cleanup,
                body: EffectBody::Withdraw {
                    effect: replay_send_id,
                },
            }),
            None,
        )
    });
    let release_creation_effect = creation_task.map(|task| {
        (
            AttemptEffectEnvelope::new(AttemptEffect {
                id: AttemptActionId::new(NonZeroU64::new(6).unwrap()),
                class: EffectClass::Cleanup,
                body: EffectBody::ReleaseCreationPayload { task, payload },
            }),
            None,
        )
    });
    struct ScopeOwner {
        scope: ScopeHandle,
        parent: Arc<Mutex<WorkObligation>>,
        payer: ReservationObligation,
        closing: bool,
        exited: bool,
        finished: bool,
        receipt: Arc<Mutex<Option<crate::task_execution::intent::OperationAcknowledgement>>>,
        release_parent: Arc<AtomicBool>,
    }
    impl EffectSource for ScopeOwner {
        fn prepay_result(
            &mut self,
            _: &CoordinatorEffect,
        ) -> Option<CausalInputObligation<CoordinatorActor>> {
            unreachable!()
        }
        fn bind_job(
            &mut self,
            _: &ActorRuntime<CoordinatorActor>,
            _: &ActorHostTurn<CoordinatorActor>,
            _: &EffectTicket<CoordinatorEffect>,
            _: CausalInputObligation<CoordinatorActor>,
        ) -> PreparedEffectJob {
            unreachable!()
        }
        fn return_unclaimed_result(&mut self, _: CausalInputObligation<CoordinatorActor>) {
            unreachable!()
        }
        fn core_consumed(&mut self, _: &[novarocks_control_runtime_core::identity::InputId]) {}
        fn retain_transport_failure(&mut self, original: Box<dyn std::any::Any + Send>) {
            use crate::task_execution::host::failure_supervisor::FailureSupervisorError;
            if let Some((error, panic)) =
                original.downcast_ref::<(FailureSupervisorError, PanicSink)>()
            {
                eprintln!("Failure supervisor test observed {error:?}");
                if let Some(raw) = panic.take() {
                    eprintln!(
                        "Failure supervisor raw payload: {:?} {:?}",
                        raw.downcast_ref::<String>(),
                        raw.downcast_ref::<&str>()
                    );
                }
            }
            std::panic::resume_unwind(original);
        }
        fn retain_transport_release(&mut self, original: Box<dyn std::any::Any + Send>) {
            let report = original
                .downcast::<transport::SendReportReturn>()
                .unwrap_or_else(|original| std::panic::resume_unwind(original));
            match *report {
                transport::SendReportReturn::Receipt {
                    key,
                    delivery_error: None,
                    receipt,
                    ..
                } => {
                    assert_eq!(key.operation, receipt.original.operation_id());
                    assert!(receipt.unpublished.is_none());
                    assert!(
                        self.receipt
                            .lock()
                            .unwrap()
                            .replace(receipt.original)
                            .is_none()
                    );
                }
                original => std::panic::resume_unwind(Box::new(original)),
            }
        }
        fn owner_failed_pending(&mut self, original: PendingHandoff) {
            std::panic::resume_unwind(Box::new(original));
        }
        fn close_external(&mut self) {
            self.closing = true;
            self.scope.close_external().unwrap();
        }
        fn result_admission_closed(&self) -> bool {
            self.closing
        }
        fn progress_retirement(
            &mut self,
            _: &ActorRuntime<CoordinatorActor>,
            _: &ActorHostTurn<CoordinatorActor>,
            _: Tick,
            budget: usize,
        ) -> SourceProgress {
            let mut units = 0;
            if self.closing && budget != 0 && self.release_parent.load(Ordering::Acquire) {
                if !self.exited {
                    let mut parent = self.parent.lock().unwrap();
                    parent.body_exited().unwrap();
                    parent.captures_exited().unwrap();
                    self.exited = true;
                    units += 1;
                }
                units += self.scope.reap_ready(budget - units).unwrap();
                if !self.finished && units < budget {
                    match self.payer.finish() {
                        Ok(()) => {
                            self.finished = true;
                            units += 1;
                        }
                        Err(RuntimeError::Capacity(
                            novarocks_control_runtime_core::capacity::CapacityError::Scope(
                                ScopeError::ChildrenRemain,
                            ),
                        )) => {}
                        Err(error) => panic!("{error:?}"),
                    }
                }
            }
            let retired = self.finished && self.scope.join_ready().unwrap();
            SourceProgress {
                units,
                progressed: units != 0,
                more: units != 0 && !retired,
                retired,
            }
        }
    }
    struct OtherExecutor;
    impl EffectExecutor for OtherExecutor {
        fn handoff(&self, original: PreparedEffectJob) -> Result<(), PreparedEffectJob> {
            Err(original)
        }
    }

    #[derive(Default)]
    struct CleanupState {
        transferred: bool,
        dropped: bool,
        // The SAME original raw panic, publication result and actual Original
        // attempts remain in this slot until the controlled failure F consumes it.
        original: Option<(FailureCleanupRequest, Vec<transport::FailureAbortAttempt>)>,
        release: bool,
        changed: Arc<tokio::sync::Notify>,
    }
    struct CleanupPort(Arc<Mutex<CleanupState>>);
    impl transport::FailureResidualPort for CleanupPort {
        fn finish(
            self: Box<Self>,
            original: FailureCleanupRequest,
            attempts: Vec<transport::FailureAbortAttempt>,
        ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            Box::pin(async move {
                let changed = {
                    let mut state = self.0.lock().unwrap_or_else(|poison| poison.into_inner());
                    assert!(state.original.replace((original, attempts)).is_none());
                    state.transferred = true;
                    state.changed.clone()
                };
                loop {
                    let notified = changed.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self
                        .0
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .release
                    {
                        break;
                    }
                    notified.await;
                }
                let original = self
                    .0
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .original
                    .take()
                    .unwrap();
                // Foreign raw/error destructors run in this SAME controlled
                // failure Work, outside every Source/registry/kernel mutex.
                drop(original);
            })
        }
    }
    impl Drop for CleanupPort {
        fn drop(&mut self) {
            self.0
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .dropped = true;
        }
    }

    struct CleanupRelease(Arc<Mutex<CleanupState>>);
    impl Drop for CleanupRelease {
        fn drop(&mut self) {
            let changed = {
                let mut state = self.0.lock().unwrap_or_else(|poison| poison.into_inner());
                if state.release {
                    None
                } else {
                    state.release = true;
                    Some(state.changed.clone())
                }
            };
            if let Some(changed) = changed {
                changed.notify_waiters();
            }
        }
    }

    struct LogicalReceiver {
        attempt: novarocks_control_runtime_core::identity::ActorId,
        seen: Arc<Mutex<Vec<novarocks_coordination_types::logical_port::AttemptToLogical>>>,
    }
    impl crate::control_runtime::actor::TestActor for LogicalReceiver {
        fn handle(
            &mut self,
            _: Tick,
            envelope: novarocks_control_runtime_core::mailbox::InputEnvelope,
            input: CoordinatorInput,
            step: &mut novarocks_control_runtime::actor::ActorStep<'_, CoordinatorEffect>,
        ) {
            assert!(step.charge(1));
            assert_eq!(envelope.source, self.attempt);
            assert_eq!(envelope.class, InputClass::Lifecycle);
            let CoordinatorInput::Logical(input) = input else {
                panic!("same original LP fact receiver")
            };
            let novarocks_logical_execution::input::LogicalInput::AttemptPort(message) = *input
            else {
                panic!("only the original passive attempt fact enters LP");
            };
            self.seen.lock().unwrap().push(*message);
        }
    }
    struct LogicalReceivingSource {
        scope: ScopeHandle,
        closing: bool,
    }
    impl EffectSource for LogicalReceivingSource {
        fn prepay_result(
            &mut self,
            _: &CoordinatorEffect,
        ) -> Option<CausalInputObligation<CoordinatorActor>> {
            unreachable!("passive receiver emits no effects")
        }
        fn bind_job(
            &mut self,
            _: &ActorRuntime<CoordinatorActor>,
            _: &ActorHostTurn<CoordinatorActor>,
            _: &EffectTicket<CoordinatorEffect>,
            _: CausalInputObligation<CoordinatorActor>,
        ) -> PreparedEffectJob {
            unreachable!("no receiver job")
        }
        fn return_unclaimed_result(&mut self, _: CausalInputObligation<CoordinatorActor>) {
            unreachable!("no receiver loan")
        }
        fn core_consumed(&mut self, _: &[novarocks_control_runtime_core::identity::InputId]) {}
        fn owner_failed_pending(&mut self, _: PendingHandoff) {
            unreachable!("receiver remains healthy")
        }
        fn close_external(&mut self) {
            self.closing = true;
            self.scope.close_external().unwrap();
        }
        fn result_admission_closed(&self) -> bool {
            self.closing
        }
        fn progress_retirement(
            &mut self,
            runtime: &ActorRuntime<CoordinatorActor>,
            turn: &ActorHostTurn<CoordinatorActor>,
            _: Tick,
            budget: usize,
        ) -> SourceProgress {
            SourceProgress {
                units: usize::from(budget != 0),
                progressed: false,
                more: budget == 0 && self.closing,
                retired: budget != 0
                    && self.closing
                    && runtime
                        .snapshot(turn.registration().actor())
                        .unwrap()
                        .inputs
                        == 0
                    && self.scope.join_ready().unwrap(),
            }
        }
    }

    let (failure_work, failure_capacity, failure_report) = roles.cleanup(parent.id()).into_parts();
    let failure_payer = failure_capacity.id();
    let failure_work =
        ReportedWork::try_new(failure_work, failure_capacity, failure_report).unwrap();
    let failure_financial_work = failure_work.work().reference();
    let replay_custody = replay_commands.as_ref().map(|(_, custody)| *custody);
    let mut mailbox = [8; 4];
    // The final port fixture installs one additional original startup standing.
    // Causal call/result pairs retain both of their existing Lifecycle roles.
    mailbox[InputClass::Lifecycle.index()] += 1;
    if release {
        // The actual convergence command and the original local exit role.
        mailbox[InputClass::Lifecycle.index()] += 2;
    }
    if replay {
        mailbox[InputClass::Lifecycle.index()] += 2 + usize::from(withdraw_replay);
    }
    if create_replay {
        // The original payload release has both its own command and result.
        mailbox[InputClass::Lifecycle.index()] += 2;
    }
    let inbox = custody::tests::WithdrawalInbox::with_failure_work(
        &roles.scope,
        [(admit, None)]
            .into_iter()
            .chain(prepare_local_convergence)
            .chain(scripted_send)
            .chain(
                replay_commands
                    .into_iter()
                    .flat_map(|(commands, _)| commands),
            )
            .chain(withdraw_effect)
            .chain(release_creation_effect),
        mailbox,
        Some(failure_work.work()),
    );
    let admit_command = inbox.reserve_command(&parent);
    let send_command = (!release).then(|| inbox.reserve_command(&parent));
    let replay_commands = replay.then(|| {
        [
            inbox.reserve_command(&parent),
            inbox.reserve_command(&parent),
        ]
    });
    let withdraw_command = withdraw_replay.then(|| inbox.reserve_command(&parent));
    let release_creation = create_replay.then(|| inbox.reserve_command(&parent));
    let mut admission_idle = [VecDeque::new(), VecDeque::new()];
    admission_idle[usize::from(control)].push_back(inbox.reserve_result(&parent));
    let mut admission = transport::AdmissionSource::new(
        &parent,
        &payer,
        generation(),
        observer(),
        wc.authority(),
        admission_idle,
    )
    .unwrap_or_else(|_| panic!("original source payer"));
    let control_works = Arc::new(Mutex::new(Vec::new()));
    let work_trace = control_works.clone();
    admission.control_work_observer =
        Some(Box::new(move |work| work_trace.lock().unwrap().push(work)));
    let create_grants = Arc::new(Mutex::new(Vec::new()));
    let mut expected_payload = None;
    if let Some((_, original)) = creation {
        expected_payload = Some(
            u64::try_from(
                creation_owner_header_bytes().unwrap() + original.sizing.new_backing_bytes,
            )
            .unwrap(),
        );
        admission
            .install_creation(payload, original)
            .unwrap_or_else(|_| panic!("original Create seed"));
        let observed = create_grants.clone();
        admission.observe_create_grants_for_test(move |key, bytes, original| {
            observed.lock().unwrap().push((
                key,
                bytes,
                original.retained_payload_bytes_for_test(),
                original.weak_original_lifetimes(),
            ));
        });
    }
    let mut send_idle = [VecDeque::new(), VecDeque::new()];
    send_idle[usize::from(control)].push_back(inbox.reserve_result(&parent));
    let release_source = (release || create_replay).then(|| {
        transport::AttemptCallSource::new(
            &parent,
            &payer,
            generation(),
            observer(),
            transport::AttemptCallOwner::Release,
            inbox.reserve_result(&parent),
        )
    });
    let report_author = roles.cleanup(parent.id());
    let requests = transport::FrozenSendRequests::default();
    let original_endpoint = peer_endpoint
        .unwrap_or_else(|| RuntimeEndpoint::from_socket_addr(wc.listener.local_addr().unwrap()));
    let endpoint = original_endpoint.rpc_endpoint().clone();
    let domain = if create_replay {
        RpcEndpointDomain::WorkerData
    } else {
        RpcEndpointDomain::WorkerControl
    };
    let context = transport::SendContext {
        registration: inbox.registration().clone(),
        ledger: roles.ledger.clone(),
        scope: roles.scope.clone(),
        layout: roles.layout.clone(),
        transport: TransportBudget::DEFAULT,
        authority: wc.authority(),
        client: Client::for_endpoint(endpoint, domain, backend, runtime.clone()),
        apply: runtime.apply_send_port().clone(),
        clock: Arc::new(ProcessMonotonicClock::default()),
        observer: observer(),
    };
    let actor = inbox.registration().actor();
    let contexts = Arc::new(BTreeMap::from([(backend, context)]));
    let actor_runtime = inbox.runtime();
    let host = HostRegistry::new(
        actor_runtime.clone(),
        roles.ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(Arc::new(
            ProcessClock::default(),
        ))),
    );
    let receipt = Arc::new(Mutex::new(None));
    let publications = Arc::new(FailurePublications::new(
        inbox.registration().clone(),
        activation,
        &roles.scope,
    ));
    let logical_scope = roles.ledger.open_scope_next(None, generation()).unwrap();
    let (mut logical_work, mut logical_payer) = logical_scope
        .reserve_next(
            generation(),
            ReservationResources::work_only(),
            WorkKind::Settlement,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Settlement)
        .unwrap();
    logical_work.start().unwrap();
    let logical_seen = Arc::new(Mutex::new(Vec::new()));
    let logical_config = ActorConfig {
        mailbox: [8; 4],
        max_batches: 4,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 8,
        max_step_work: 1,
    };
    let logical = actor_runtime
        .register_bound(
            novarocks_control_runtime_core::identity::ActorId::new(31).unwrap(),
            logical_scope.clone(),
            CoordinatorActor::Test(Box::new(LogicalReceiver {
                attempt: actor,
                seen: logical_seen.clone(),
            })),
            logical_config,
        )
        .unwrap_or_else(|_| panic!("same runtime independent original LP receiver"));
    let facts = AttemptFactBank::reserve(
        actor_runtime,
        &logical,
        inbox.registration(),
        activation,
        &logical_work,
        Waker::noop().clone(),
        Waker::noop().clone(),
    )
    .unwrap();
    // No Root command is issued by this physical transport fixture. The exact
    // registered root binding is passive endpoint metadata, not a Ready proof.
    let root = creation_task.unwrap_or_else(|| {
        TaskIdentity::new(
            execution,
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            backend,
        )
    });
    let roots = RootControlRequests::new(
        RootControlBinding::for_registered_source(inbox.registration().clone(), activation, root)
            .unwrap(),
    );
    let port_requests = AttemptRequests::new(
        activation,
        inbox.registration().clone(),
        logical.clone(),
        NonZeroUsize::MIN,
        Waker::noop().clone(),
    );
    let standing = |class| {
        actor_runtime
            .reserve_admitted_input_for(inbox.registration(), logical.actor(), class, &parent)
            .unwrap()
            .into_standing_input()
            .unwrap_or_else(|_| panic!("same original unused standing AP role"))
    };
    let ingress = Arc::new(AttemptAbortIngress::new(
        logical.clone(),
        inbox.registration().clone(),
        activation,
        [(participation, standing(InputClass::Control))],
    ));
    let (storage_work, mut storage_payer) = logical_scope
        .reserve_child_next(
            generation(),
            logical_payer.id(),
            ReservationResources::new(
                ResourceVector::default(),
                OwnedSlotNeed {
                    work_headers: 1,
                    completions: 1,
                    captures: 1,
                    ..Default::default()
                },
            ),
            WorkKind::Settlement,
        )
        .unwrap()
        .bind(WorkKind::Settlement)
        .unwrap();
    let control_observer = ConsumerId::new(2).unwrap();
    let storage_report = ReportSlot::reserve_next(
        &mut storage_payer,
        generation(),
        1,
        [(control_observer, ConsumerKind::Observer)],
    )
    .unwrap();
    let (control_slot, mut control_reader) = SourcePublishedSlot::bind(
        actor_runtime,
        ControlBinding {
            lp: logical.clone(),
            ap: inbox.registration().clone(),
            activation,
            positions: ControlPositions {
                stop: standing(InputClass::Control),
                convergence: standing(InputClass::Control),
                changed: standing(InputClass::Ordinary),
            },
            storage: ReportedWork::try_new(storage_work, storage_payer, storage_report).unwrap(),
            observer: control_observer,
            roots: roots.clone(),
        },
    )
    .unwrap_or_else(|_| panic!("same original paid control reader"));
    let (mut startup_source, startup) = AttemptStartupSource::new(
        inbox.registration().clone(),
        standing(InputClass::Lifecycle),
    );
    let endpoints = AttemptPortEndpoints::bind(
        logical.clone(),
        inbox.registration().clone(),
        activation,
        startup,
        port_requests.clone(),
        facts.clone(),
        control_slot,
        ingress,
        roots.clone(),
    )
    .unwrap_or_else(|_| panic!("exact original final port pair"));
    publications.bind_ports(endpoints.clone());
    let cleanup = Arc::new(Mutex::new(CleanupState::default()));
    let _cleanup_release = CleanupRelease(cleanup.clone());
    let release_parent = Arc::new(AtomicBool::new(!fail_core));
    let failure_port = transport::BackendFailureCleanup::new(
        contexts.clone(),
        failure_payer,
        handle.clone(),
        Box::new(CleanupPort(cleanup.clone())),
    );
    let supervisor = FailureSupervisor::new(
        actor_runtime.clone(),
        inbox.registration().clone(),
        failure_work,
        observer(),
        handle.clone(),
    );
    let retirement = custody::TransportRetirements::new(
        actor_runtime.clone(),
        inbox.registration().clone(),
        handle.clone(),
        1,
    );
    let local_exit = release.then(|| {
        let position = actor_runtime
            .reserve_admitted_input_for(inbox.registration(), actor, InputClass::Lifecycle, &parent)
            .unwrap()
            .into_standing_input()
            .unwrap_or_else(|_| panic!("same original local convergence position"));
        LocalExitInputObligation::new(inbox.registration().clone(), position)
    });
    let parent = Arc::new(Mutex::new(parent));
    let exit = host
        .register(HostBinding {
            scope: roles.scope.clone(),
            registration: inbox.registration().clone(),
            kind: CoordinatorActorKind::Test,
            config: ActorConfig {
                mailbox,
                max_batches: 4,
                max_effects_per_step: 1,
                max_dependencies_per_effect: 0,
                turn_budget: 8,
                max_step_work: 1,
            },
            policy: CoordinatorLanePolicy::attempt(1),
            source: Box::new(transport::AttemptTransportSource::new(
                actor_runtime.clone(),
                inbox.registration().clone(),
                inbox.source(),
                roles.scope.clone(),
                admission,
                [None, None, None, None, None, release_source, None, None],
                None,
                transport::AttemptSendSource {
                    closed: crate::task_execution::host::port::abort::ClosedParticipations::new(),
                    requests,
                    contexts,
                    report_author,
                    idle: send_idle,
                },
                (
                    FailureContext {
                        lifecycle,
                        publications: publications.clone(),
                    },
                    transport::AttemptFailureBinding {
                        supervisor,
                        port: Box::new(failure_port),
                    },
                ),
                Box::new(ScopeOwner {
                    scope: roles.scope.clone(),
                    parent: parent.clone(),
                    payer,
                    closing: false,
                    exited: false,
                    finished: false,
                    receipt: receipt.clone(),
                    release_parent: release_parent.clone(),
                }),
            )),
            executor: Arc::new(transport::AttemptTransportExecutor {
                actor_transport: transport::ActorTransportExecutor(handle.clone()),
                other: Arc::new(OtherExecutor),
            }),
            transport: Some(retirement),
            startup: None,
            capacity: None,
            membership: None,
            local_exit,
            ordered_observations: None,
        })
        .unwrap_or_else(|_| panic!("same host registration"));
    let actual_ap_exit = exit.observe_actual_exit();
    let logical_exit = host
        .register(HostBinding {
            scope: logical_scope.clone(),
            registration: logical.clone(),
            kind: CoordinatorActorKind::Test,
            config: logical_config,
            policy: CoordinatorLanePolicy::logical(1),
            source: Box::new(LogicalReceivingSource {
                scope: logical_scope.clone(),
                closing: false,
            }),
            executor: Arc::new(OtherExecutor),
            transport: None,
            startup: None,
            capacity: None,
            membership: None,
            local_exit: None,
            ordered_observations: None,
        })
        .unwrap_or_else(|_| panic!("same actual LP receiving Source"));
    let input_exits = Arc::new(Mutex::new(Vec::new()));
    let advance_host = || {
        let run = || {
            while let Some(turn) = actor_runtime.claim_host_actor() {
                host.drive(Tick(1), turn);
            }
        };
        if create_replay {
            let ledger = roles.ledger.clone();
            let input_exits = input_exits.clone();
            custody::with_input_exit_observer_for_test(
                move || {
                    let quota = ledger
                        .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
                        .unwrap()
                        .unwrap()
                        .used;
                    input_exits.lock().unwrap().push(quota);
                },
                run,
            );
        } else {
            run();
        }
    };

    let submit = |command: novarocks_control_runtime::actor_turn::ReservedInputObligation<
        CoordinatorActor,
    >| {
        let input = command.fill(CoordinatorInput::Test(1)).unwrap();
        assert!(actor_runtime.poll_one(Tick(1)).unwrap());
        input
    };
    let admit_original = async |wc: &mut Governed, command, expected| {
        let input = submit(command);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                drive(&mut wc.driver);
                advance_host();
                if let Some((_, fact)) = inbox.try_commit_next() {
                    let ExecutorFact::QueuedInputGranted {
                        operation, grant, ..
                    } = fact
                    else {
                        panic!("expected the actual WC admission: {fact:?}");
                    };
                    assert_eq!(operation, key.operation);
                    assert_eq!(grant, expected);
                    actor_runtime.retire_input(actor, input).unwrap();
                    return (grant, fact);
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap()
    };
    let observe_send = async |wc: &mut Governed,
                              effect_id,
                              send_input,
                              send_generation,
                              expect_unknown,
                              expect_withdrawn| {
        let mut started = None;
        let mut original_report = None;
        let observed = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                // The retired-generation wake, not another WC proposal pass,
                // must first drive a send parked on its original SDK.
                if !retire_warm_preparation {
                    drive(&mut wc.driver);
                }
                advance_host();
                if let Some((_, fact)) = inbox.try_commit_next() {
                    match fact {
                        ExecutorFact::Withdrawn { effect, outcome: WithdrawalOutcome::DefinitelyUnsent } if expect_withdrawn => {
                            assert_eq!(effect, effect_id);
                            return;
                        }
                        ExecutorFact::SendStarted { effect, .. } if !expect_withdrawn => {
                            assert_eq!(effect, effect_id);
                            assert!(started.replace(fact).is_none());
                        }
                        ExecutorFact::Operation(ref observed) if !expect_withdrawn => {
                            assert_eq!(
                                started.is_some(),
                                !retire_warm_preparation,
                                "retirement before SDK readiness never starts the send"
                            );
                            assert_eq!(observed.generation, send_generation);
                            assert_eq!(observed.reply.operation_id(), key.operation);
                            if expect_unknown {
                                assert_eq!(observed.reply.dispatch_result(),
                                    novarocks_attempt::operation::OperationDispatchResult::TransportUnknown);
                            } else {
                                assert_eq!(observed.reply.worker_outcome(), Some(expected_receipt));
                            }
                            original_report = Some(fact);
                            break;
                        }
                        other => panic!("unexpected composed send fact: {other:?}"),
                    }
                }
                tokio::task::yield_now().await;
            }
        }).await;
        assert!(
            observed.is_ok(),
            "original send stalled: effect={effect_id:?}, started={}, wire requests={}, actor={:?}, effects={:?}",
            started.is_some(),
            peer.as_ref()
                .map_or(0, |peer| peer.applied_requests().len()),
            actor_runtime.snapshot(actor),
            actor_runtime.effect_inventory(actor, send_input, None, 8),
        );
        if !expect_withdrawn {
            tokio::time::timeout(Duration::from_secs(3), async {
                while receipt.lock().unwrap().is_none() {
                    drive(&mut wc.driver);
                    advance_host();
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        started.zip(original_report)
    };
    let pending = quiesce.then(|| wc.pending_rebinding());
    let (first_grant, first_grant_fact) = admit_original(&mut wc, admit_command, reference).await;
    if release {
        tokio::time::timeout(Duration::from_secs(2), async {
            while actor_runtime.snapshot(actor).unwrap().inputs != 0 {
                drive(&mut wc.driver);
                advance_host();
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let input = submit(inbox.reserve_command(&parent.lock().unwrap()));
        advance_host();
        actor_runtime.retire_input(actor, input).unwrap();
        actor_runtime
            .notify_host_actor(inbox.registration())
            .unwrap();
        advance_host();
        assert!(
            inbox.try_commit_local_convergence_exit().is_none(),
            "retiring the admission result leaves the original queue grant live"
        );
    }
    let (send_id, send_custody) = if let Some(core) = &mut late_core {
        let effect = core.send(first_grant_fact);
        let id = effect.id;
        inbox.push_transport_command(AttemptEffectEnvelope::new(effect), None);
        (id, None)
    } else {
        (scripted_send_id, scripted_send_custody)
    };
    let reservation = send_custody.map(|(reservation, _)| reservation);
    let first_send_work = send_custody.map(|(_, work)| work);
    if withdraw {
        assert_eq!(
            scripted_send_envelope
                .unwrap()
                .handoff()
                .unwrap()
                .withdraw(),
            novarocks_control_runtime::exit_work::Withdrawal::Withdrawn
        );
    }
    if retire_warm_preparation {
        let before_send = history.as_ref().unwrap().drain(4096);
        assert!(before_send.complete && before_send.remaining == 0);
    }
    let send_input =
        submit(send_command.unwrap_or_else(|| inbox.reserve_command(&parent.lock().unwrap())));
    let first_reports = if release {
        advance_host();
        // Handoff completes the effect. The original cleanup Join has its
        // own retirement path, and the Core receives no synthetic send fact.
        actor_runtime.retire_input(actor, send_input).unwrap();
        actor_runtime
            .notify_host_actor(inbox.registration())
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                drive(&mut wc.driver);
                advance_host();
                if inbox.try_commit_local_convergence_exit().is_some() {
                    advance_host();
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(inbox.try_commit_next().is_none());
        None
    } else {
        let reservations = actor_runtime
            .step_reservations(actor, send_input, None, 1)
            .unwrap();
        assert_eq!(reservations.first().map(|row| row.0), reservation);
        let mismatch_channels =
            if let Some((replace_pending_channel, client, method, original, release)) =
                held_mismatch
            {
                tokio::time::timeout(Duration::from_secs(3), async {
                    while peer.as_ref().unwrap().applied_requests().is_empty() {
                        drive(&mut wc.driver);
                        advance_host();
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the original actor started the RPC on the warm generation");
                assert!(!original.is_retired());
                let replacement = if replace_pending_channel {
                    assert!(client.invalidate_channel_if_current(method, &original));
                    let (_, replacement) = client.grpc_with_channel_identity(method).await.unwrap();
                    assert_eq!(original.slot(), replacement.slot());
                    Some(replacement)
                } else {
                    None
                };
                release.notify_one();
                Some((original, replacement))
            } else {
                None
            };
        if let Some((client, method, original, held)) = &warm_preparation {
            tokio::time::timeout(Duration::from_secs(2), async {
                while control_works.lock().unwrap().is_empty() {
                    advance_host();
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("control handoff independent of SDK pressure");
            tokio::task::yield_now().await;
            assert_eq!(
                held.len(),
                original.channel().stream_limit() - original.channel().available_streams()
            );
            assert!(peer.as_ref().unwrap().applied_requests().is_empty());
            assert!(client.invalidate_channel_if_current(*method, original));
            assert!(original.is_retired());
        }
        let reports = observe_send(
            &mut wc,
            send_id,
            send_input,
            key.generation,
            replay || retire_warm_preparation,
            withdraw,
        )
        .await;
        drop(warm_preparation);
        if let Some((original, replacement)) = mismatch_channels {
            assert!(original.is_retired());
            let current = runtime.cached_channel(original.slot());
            if let Some(replacement) = replacement {
                assert!(
                    current.unwrap().same_generation_for_test(&replacement),
                    "the original response leaves the replacement generation cached"
                );
            } else {
                assert!(current.is_none(), "the replying generation is evicted");
            }
        }
        reports
    };
    if let Some(mut pending) = pending {
        let original = receipt.lock().unwrap();
        let ack = original.as_ref().expect("original Quiesce receipt");
        assert_eq!(ack.operation_id(), operation);
        assert!(
            matches!(ack.payload(),crate::task_execution::intent::AckPayload::Quiesce(actual) if actual==&fence)
        );
        assert_eq!(peer.as_ref().unwrap().control_requests(), 1);
        assert_eq!(
            roles
                .ledger
                .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
                .unwrap()
                .unwrap()
                .used,
            [0, 0]
        );
        pending
            .install_control_scope_in(&wc.root.owner.scope())
            .unwrap()
            .notify();
        drop(pending);
        drive(&mut wc.driver);
    }
    // Create reports its exact Task send through the Original receipt path.
    assert_eq!(
        starts.was_started(participation),
        sends && !create_replay && !retire_warm_preparation
    );
    drop(starts);
    if sends {
        let peer = peer.as_ref().unwrap();
        let expected_requests = usize::from(!retire_warm_preparation);
        assert_eq!(peer.applied_requests().len(), expected_requests);
        assert_eq!(
            peer.control_requests(),
            expected_requests * usize::from(control)
        );
    }
    let assert_transport_usage = |expected| {
        assert_eq!(
            roles
                .ledger
                .try_capacity_dimensions([TOTAL_ITEMS, TOTAL_BYTES])
                .unwrap()
                .unwrap()
                .used,
            expected,
        );
    };
    if !release {
        assert!(
            actor_runtime
                .step_reservations(actor, send_input, None, 1)
                .unwrap()
                .is_empty()
        );
        actor_runtime.retire_input(actor, send_input).unwrap();
    }
    if replay {
        let history = history.as_ref().expect("original replay history");
        let original_receipt = receipt
            .lock()
            .unwrap()
            .take()
            .expect("first original receipt");
        assert_eq!(original_receipt.operation_id(), key.operation);
        assert_eq!(
            original_receipt.dispatch_result(),
            crate::task_execution::operation::OperationDispatchResult::TransportUnknown,
        );
        // The script holds the second unbound guard until its command. Only
        // that future send's capacity may remain when the first queue retires.
        assert_transport_usage(if control {
            [0, 0]
        } else {
            [1, u64::try_from(protocol.queued_bytes()).unwrap()]
        });
        let observed = history.drain(4096);
        assert!(
            observed.complete && observed.remaining == 0,
            "{:?}",
            observed.error
        );
        use novarocks_control_runtime_core::history::HistoryFact;
        let split_at = reservation.map(|first_reservation| {
            let (partition, split_at) = observed
                .entries
                .iter()
                .find_map(|entry| match entry.fact {
                    HistoryFact::CapacitySplit { from, to } if from == first_reservation => {
                        Some((to, entry.ordinal))
                    }
                    _ => None,
                })
                .expect("the original send split its queue partition");
            assert!(observed.entries.iter().any(|entry| entry.ordinal > split_at
                && matches!(entry.fact, HistoryFact::ReservationRetired { reservation }
                if reservation == partition)));

            split_at
        });
        drop(original_receipt);
        let [admit_command, send_command] = replay_commands.expect("original replay commands");
        let replay_reference = if let Some(core) = &mut late_core {
            let (started, unknown) = first_reports.expect("original first Result");
            core.observe_first(started, unknown, key.generation);
            let effect = core.begin(2);
            let reference = reference_for(&effect);
            inbox.push_transport_command(AttemptEffectEnvelope::new(effect), None);
            reference
        } else {
            replay_reference
        };
        let replay_generation = replay_reference.generation();
        let (actual, replay_grant_fact) =
            admit_original(&mut wc, admit_command, replay_reference).await;
        assert_ne!(actual.record(), first_grant.record());
        assert_ne!(actual.generation(), first_grant.generation());
        if let Some(bytes) = expected_payload {
            assert!(bytes > 0);
            let observed = create_grants.lock().unwrap();
            let [
                (first, first_bytes, first_retained, first_original),
                (replay, replay_bytes, replay_retained, replay_original),
            ] = observed.as_slice()
            else {
                panic!("the real WC installed both Create generations");
            };
            assert_eq!(*first, key);
            assert_eq!(
                *replay,
                transport::SendKey {
                    operation: key.operation,
                    generation: replay_generation
                }
            );
            assert_eq!((*first_bytes, *replay_bytes), (bytes, 0));
            assert_eq!((*first_retained, *replay_retained), (bytes, bytes));
            assert!(std::sync::Weak::ptr_eq(
                &first_original.0,
                &replay_original.0
            ));
            assert!(std::sync::Weak::ptr_eq(
                &first_original.1,
                &replay_original.1
            ));
        }
        let (replay_send_id, replay_physical) = if let Some(core) = &mut late_core {
            let effect = core.send(replay_grant_fact);
            let id = effect.id;
            inbox.push_transport_command(AttemptEffectEnvelope::new(effect), None);
            (id, None)
        } else {
            (replay_send_id, replay_custody.unwrap())
        };
        let send = submit(send_command);
        if let Some(withdraw_command) = withdraw_command {
            use novarocks_control_runtime::actor_turn::ActorTurnError;

            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    drive(&mut wc.driver);
                    advance_host();
                    match actor_runtime.retire_input(actor, send) {
                        Ok(()) => break,
                        Err(ActorTurnError::EffectsRemain) => tokio::task::yield_now().await,
                        Err(error) => panic!("original replay command: {error:?}"),
                    }
                }
            })
            .await
            .unwrap();

            // On this current-thread runtime the accepted Tokio job cannot
            // poll between the successful handoff above and this Host turn.
            if let Some(core) = &mut late_core {
                assert!(control);
                assert_transport_usage([0, 0]);
                assert_eq!(peer.as_ref().unwrap().applied_requests().len(), 1);
                let effect =
                    core.resolve_older(key.generation, replay_send_id, late_verdict.unwrap());
                inbox.push_transport_command(AttemptEffectEnvelope::new(effect), None);
            }
            let command = submit(withdraw_command);
            advance_host();
            actor_runtime.retire_input(actor, command).unwrap();
        }
        let _ = observe_send(
            &mut wc,
            replay_send_id,
            send,
            replay_generation,
            false,
            withdraw_replay,
        )
        .await;
        let replay_work = replay_physical
            .map(|row| row.0)
            .unwrap_or_else(|| control_works.lock().unwrap()[1]);
        if withdraw_replay {
            tokio::time::timeout(Duration::from_secs(3), async {
                while roles.scope.work_lifecycle(replay_work).unwrap().is_some() {
                    drive(&mut wc.driver);
                    advance_host();
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(receipt.lock().unwrap().is_none());
            assert!(inbox.try_commit_next().is_none());
        } else {
            actor_runtime.retire_input(actor, send).unwrap();
        }
        let requests = peer.as_ref().unwrap().applied_requests();
        assert_eq!(requests.len(), if withdraw_replay { 1 } else { 2 });
        if !withdraw_replay {
            assert_eq!(
                requests[0], requests[1],
                "exact original request crosses both sends"
            );
        }
        let remaining = history.drain(4096);
        assert!(
            remaining.complete && remaining.remaining == 0,
            "{:?}",
            remaining.error
        );
        let recorded = |predicate: fn(&HistoryFact, WorkId) -> bool, work| {
            observed
                .entries
                .iter()
                .chain(&remaining.entries)
                .find(|entry| {
                    matches!(entry.fact,
                    HistoryFact::WorkRetired { scope, .. } | HistoryFact::Started { scope, .. }
                    if scope == roles.scope.id())
                        && predicate(&entry.fact, work)
                })
                .expect("original Work history")
                .ordinal
        };
        let first_retired = recorded(
            |fact, original| matches!(fact, HistoryFact::WorkRetired { work, .. } if *work == original),
            first_send_work.unwrap_or_else(|| control_works.lock().unwrap()[0]),
        );
        // A single paid send result is reused only after the installed
        // Source has retired the first send, including its WC input.
        if let Some(split_at) = split_at {
            assert!(split_at < first_retired);
        }
        if withdraw_replay {
            if let Some((_, replay_reservation)) = replay_physical {
                let (partition, replay_split_at) = remaining
                    .entries
                    .iter()
                    .find_map(|entry| match entry.fact {
                        HistoryFact::CapacitySplit { from, to } if from == replay_reservation => {
                            Some((to, entry.ordinal))
                        }
                        _ => None,
                    })
                    .expect("the replay bound its own physical queue partition");
                let partition_retired = remaining
                .entries
                .iter()
                .find(|entry| matches!(entry.fact, HistoryFact::ReservationRetired { reservation } if reservation == partition))
                .expect("the replay's actual queue partition retired")
                .ordinal;
                let replay_retired = recorded(
                    |fact, original| matches!(fact, HistoryFact::WorkRetired { work, .. } if *work == original),
                    replay_work,
                );
                assert!(first_retired < replay_split_at);
                assert!(replay_split_at < partition_retired && partition_retired < replay_retired);
            } else {
                assert!(remaining.entries.iter().any(|entry|matches!(entry.fact,HistoryFact::WorkRetired{work,..} if work==replay_work)));
            }
            assert!(!remaining.entries.iter().any(|entry| {
                matches!(entry.fact, HistoryFact::Started { scope, work } if scope == roles.scope.id() && work == replay_work)
            }));
        } else {
            let replay_started = recorded(
                |fact, original| matches!(fact, HistoryFact::Started { work, .. } if *work == original),
                replay_work,
            );
            assert!(first_retired < replay_started);
        }
    }
    assert_transport_usage([0, 0]);
    if let Some(command) = release_creation {
        assert_eq!(
            input_exits.lock().unwrap().as_slice(),
            &[[1, u64::try_from(protocol.queued_bytes()).unwrap()], [0, 0]],
            "each WC queue exit follows both original physical quota returns"
        );
        let original = receipt
            .lock()
            .unwrap()
            .take()
            .expect("the replay's exact Create reply");
        assert_eq!(original.operation_id(), key.operation);
        assert_eq!(original.worker_outcome(), Some(OperationOutcome::Accepted));
        assert!(matches!(
            original.payload(),
            crate::task_execution::intent::AckPayload::Create(reply)
                if Some(reply.identity()) == creation_task
        ));
        drop(original);
        let (body, parts) = create_grants.lock().unwrap()[0].3.clone();
        assert!(body.strong_count() > 0 && parts.strong_count() > 0);
        let command = submit(command);
        tokio::time::timeout(Duration::from_secs(3), async {
            while body.strong_count() != 0 || parts.strong_count() != 0 {
                drive(&mut wc.driver);
                advance_host();
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        actor_runtime.retire_input(actor, command).unwrap();
    }
    if fail_core {
        assert!(logical_seen.lock().unwrap().is_empty());
        let failed = actor_runtime
            .reserve_input(actor, actor, InputClass::Lifecycle)
            .unwrap()
            .fill(CoordinatorInput::Test(u64::MAX))
            .unwrap();
        assert!(actor_runtime.poll_one(Tick(2)).unwrap());
        let failure_actions = actor_runtime
            .committed_batches(actor, None, 8)
            .unwrap()
            .into_iter()
            .flat_map(|(_, input)| {
                actor_runtime
                    .effect_inventory(actor, input, None, 8)
                    .unwrap()
            })
            .filter(|(descriptor, _)| descriptor.work == failure_financial_work)
            .map(|(descriptor, _)| descriptor.id)
            .collect::<Vec<_>>();
        let [failure_action] = failure_actions.as_slice() else {
            panic!("same immutable failure Work names exactly one original failure ticket");
        };
        advance_host();
        let lost = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                facts.progress(3, false, false).unwrap();
                while actor_runtime.poll_one(Tick(2)).unwrap() {}
                advance_host();
                if let Some(original) = logical_seen.lock().unwrap().first().cloned() {
                    break original;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(lost.activation, activation);
        assert_eq!(
            lost.action.get(),
            failure_action.get(),
            "same original current failure action"
        );
        assert!(
            matches!(&lost.body,
            novarocks_coordination_types::logical_port::AttemptToLogicalBody::AttemptLost {
                failure, unknown_participations, unresolved_actions,
            } if failure.input() == &novarocks_attempt::port_projection::owner_failure()
                && **unknown_participations == [participation] && unresolved_actions.is_empty()),
            "completed control sends have no live Apply row: {:?}",
            lost.body
        );
        assert_eq!(
            logical_seen.lock().unwrap().len(),
            1,
            "one original kernel-fenced loss fact"
        );
        actor_runtime.retire_input(actor, failed).unwrap();
    }
    // These original control/startup roles were never issued in this
    // transport-only fixture. Their actual owner closes the exact positions;
    // no Root ACK, Ready, normal control or positive remote closure is invented.
    if fail_core {
        let proof = actor_runtime
            .failure_proof_for(inbox.registration())
            .unwrap();
        assert!(
            control_reader
                .close_after_failure(actor_runtime, &proof)
                .unwrap()
        );
    } else {
        assert!(control_reader.close_after_exit(actor_runtime).unwrap());
    }
    let mut abort_roles = endpoints.abort_retirement();
    assert_eq!(
        abort_roles.progress().unwrap(),
        AbortIngressRetirementProgress::Advanced
    );
    assert_eq!(
        abort_roles.progress().unwrap(),
        AbortIngressRetirementProgress::Complete
    );
    startup_source.progress(fail_core, true).unwrap();
    assert!(startup_source.is_closed());
    actor_runtime.close_actor_admission(actor).unwrap();
    actor_runtime.close_timer_source(actor).unwrap();
    host.close_registration();
    advance_host();
    if sends && !withdraw_replay && !create_replay {
        assert_transport_usage([0, 0]);
        let original = receipt.lock().unwrap().take().unwrap();
        if retire_warm_preparation {
            assert_eq!(
                original.dispatch_result(),
                crate::task_execution::operation::OperationDispatchResult::TransportUnknown
            );
            assert!(original.worker_outcome().is_none());
        } else {
            assert_eq!(original.worker_outcome(), Some(expected_receipt));
        }
        drop(original);
    }
    if fail_core {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !cleanup.lock().unwrap().transferred {
                drive(&mut wc.driver);
                advance_host();
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            !*actual_ap_exit.borrow(),
            "original failure F/raw custody and Source parent still live"
        );
        {
            let state = cleanup.lock().unwrap();
            let (residual, attempts) = state.original.as_ref().unwrap();
            let raw = residual
                .core_panic
                .downcast_ref::<String>()
                .expect("same original transport fixture Core assertion allocation");
            assert!(raw.contains("transport fixture Core failure"));
            assert_eq!(&*residual.unknown_participations, &[participation]);
            residual.publication.as_ref().unwrap();
            assert!(residual.root_reply.is_none());
            residual.observation_drain.as_ref().unwrap();
            let [abort] = attempts.as_slice() else {
                panic!("one original frozen failure Abort")
            };
            assert_eq!(abort.request.participation(), participation);
            let outcome = abort
                .result
                .as_ref()
                .unwrap_or_else(|error| panic!("original failure Abort delivery: {error:?}"));
            let receipt = outcome.receipt.as_ref().unwrap();
            assert_eq!(receipt.operation, abort.request.envelope().operation_id());
            assert_ne!(receipt.operation, key.operation);
            assert_eq!(
                receipt.worker.as_ref().unwrap().outcome(),
                failure_verdict.unwrap()
            );
            assert_eq!(
                receipt.participation_state,
                (failure_verdict == Some(OperationOutcome::Accepted))
                    .then_some(novarocks_execution_types::ParticipationState::Aborting)
            );
            assert_eq!(peer.as_ref().unwrap().control_requests(), 2);
        }
        let changed = {
            let mut state = cleanup.lock().unwrap();
            state.release = true;
            state.changed.clone()
        };
        changed.notify_waiters();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !cleanup.lock().unwrap().dropped {
                drive(&mut wc.driver);
                advance_host();
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            cleanup.lock().unwrap().original.is_none(),
            "same controlled failure F consumed raw originals"
        );
        assert!(
            !*actual_ap_exit.borrow(),
            "callback completion still cannot release the held original parent"
        );
        release_parent.store(true, Ordering::Release);
        actor_runtime
            .notify_host_actor(inbox.registration())
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        while !*actual_ap_exit.borrow() {
            drive(&mut wc.driver);
            advance_host();
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(cleanup.lock().unwrap().dropped);
    if !fail_core {
        assert!(!cleanup.lock().unwrap().transferred);
    }
    assert!(
        !host.is_empty(),
        "LP receiver still retains the actual bank/Work until explicit retirement"
    );
    endpoints.original_producer_exited();
    port_requests.close_admission();
    facts.close_admission();
    let mut bank_closed = false;
    for _ in 0..8 {
        while actor_runtime.poll_one(Tick(3)).unwrap() {}
        bank_closed = facts.progress(3, true, false).unwrap().complete;
        if bank_closed {
            break;
        }
    }
    assert!(bank_closed && facts.is_closed());
    drop((
        endpoints,
        control_reader,
        startup_source,
        roots,
        port_requests,
        facts,
        abort_roles,
    ));
    logical_work.body_exited().unwrap();
    logical_work.captures_exited().unwrap();
    logical_payer.finish().unwrap();
    logical_scope.close_external().unwrap();
    roles
        .ledger
        .reap_scope_ready(logical_scope.id(), 8)
        .unwrap();
    logical_exit.request_close().unwrap();
    advance_host();
    assert!(*logical_exit.observe_actual_exit().borrow());
    assert!(host.is_empty() && actor_runtime.is_empty() && roles.ledger.is_empty());
    if withdraw_replay || create_replay {
        let waits = roles
            .ledger
            .try_capacity_waiter_snapshot()
            .unwrap()
            .unwrap();
        assert_eq!((waits.logical_waiters, waits.domain_registrations), (0, 0));
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    runtime.drain_original_apply_until(deadline).await.unwrap();
    runtime.drain_rpc_outgoing_until(deadline).await.unwrap();
    if let Some(peer) = peer.as_mut() {
        assert!(peer.settle().await);
    }
    assert!(wc.finish());
}
