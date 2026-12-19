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

//! Real original-R/source ownership and host barriers. These tests use the
//! fresh, unknown-ticket route only; current-credential replay and runtime M/R
//! are separate obligations, not inferred from successful fingerprinting.
mod materialization;
mod owner_failure;
mod source_loan;
mod source_pools;

use super::*;
use crate::control_runtime::{
    establish_ingress::{EstablishIngressJob, EstablishIngressOutcome},
    host_executor::{HostExecutor, HostExecutorLimits, HostSubmitError},
};
use novarocks_execution_types::{
    CodecOwnedContent, ConfidentialContent, ContentFingerprint, CredentialDomainId,
    CredentialEpoch, CredentialUpdate, NodeExecutionCreationHeader,
};
use std::sync::{
    Barrier,
    atomic::{AtomicUsize, Ordering},
};
use std::thread;

struct Gate {
    entered: Barrier,
    resume: Barrier,
}
impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Barrier::new(2),
            resume: Barrier::new(2),
        })
    }
    fn stop(&self) {
        self.entered.wait();
        self.resume.wait();
    }
}
struct Content {
    getters: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
    getter_gate: Option<Arc<Gate>>,
    drop_gate: Option<Arc<Gate>>,
    panic_drop: bool,
    panic_getter: bool,
}
impl std::fmt::Debug for Content {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        panic!("opaque Debug is never required")
    }
}
impl CodecOwnedContent for Content {
    fn fingerprint(&self) -> ContentFingerprint {
        self.getters.fetch_add(1, Ordering::SeqCst);
        assert!(!self.panic_getter, "owned getter panic");
        if let Some(gate) = &self.getter_gate {
            gate.stop();
        }
        ContentFingerprint::from_bytes([1; 16])
    }
    fn encoded_len(&self) -> usize {
        panic!("this fingerprint-only projection has no size request")
    }
}
impl Drop for Content {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.drop_gate {
            gate.stop();
        }
        assert!(!self.panic_drop, "owned content destructor panic");
    }
}
struct Credential {
    drops: Arc<AtomicUsize>,
    panic_drop: bool,
}
impl ConfidentialContent for Credential {
    fn encoded_len(&self) -> usize {
        panic!("no confidential length is needed by projection")
    }
    fn matches(&self, _: &dyn ConfidentialContent) -> bool {
        panic!("fresh absence is not a comparison")
    }
}
impl Drop for Credential {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        assert!(!self.panic_drop, "owned credential destructor panic");
    }
}
fn fixture() -> Fixture {
    Fixture::with_control_storage(
        2,
        2,
        AdmissionStorage {
            loading: Default::default(),
            accepted: Default::default(),
            node_execution: Default::default(),
        },
        ESTABLISH_REQUEST_STORAGE
            .checked_sub(CONTROL_REQUEST_STORAGE)
            .unwrap()
            .resources()
            .unwrap(),
    )
}
fn request(
    f: &Fixture,
    getter_gate: Option<Arc<Gate>>,
    drop_gate: Option<Arc<Gate>>,
    panic_drop: bool,
) -> (
    NodeExecutionCreationHeader,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
) {
    let getters = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let content = |getter_gate, drop_gate| {
        Arc::new(Content {
            getters: getters.clone(),
            drops: drops.clone(),
            getter_gate,
            drop_gate,
            panic_drop,
            panic_getter: false,
        }) as Arc<dyn CodecOwnedContent>
    };
    (
        NodeExecutionCreationHeader::new(
            operation(),
            f.node_execution,
            content(getter_gate, drop_gate),
            content(None, None),
            content(None, None),
            CredentialUpdate::new(
                CredentialDomainId::new(1),
                CredentialEpoch::new(1).unwrap(),
                Arc::new(Credential {
                    drops: drops.clone(),
                    panic_drop,
                }),
            ),
            novarocks_execution_types::OperationIdentity::Background,
        ),
        getters,
        drops,
    )
}
fn admit(f: &mut Fixture) -> (InputId, ControlRequestHandle) {
    f.root
        .admit_establish_request(
            ActorId::new(2).unwrap(),
            operation(),
            MonotonicInstant::from_origin(Duration::from_secs(100)),
        )
        .unwrap()
}
fn host(job: EstablishIngressJob) {
    let one = NonZeroUsize::new(1).unwrap();
    let executor = HostExecutor::start(
        HostExecutorLimits {
            jobs: one,
            per_group: one,
            workers: one,
        },
        |job: EstablishIngressJob| job.run(),
    )
    .unwrap_or_else(|_| panic!("one bounded getter worker"));
    executor
        .handle()
        .try_submit(job)
        .unwrap_or_else(|_| panic!("one original admitted job"));
    drop(
        executor
            .shutdown()
            .unwrap_or_else(|_| panic!("actual physical getter exit")),
    );
}
fn finish_rpc(
    f: &mut Fixture,
    input: InputId,
    handle: &mut ControlRequestHandle,
) -> crate::control_runtime::establish_ingress::EstablishDisposalJob {
    let projection = match f.root.take_establish_ingress(input).unwrap().unwrap() {
        EstablishIngressOutcome::Projected(projection) => projection,
        _ => panic!("actual host projection returned"),
    };
    assert_eq!(projection.operation, operation());
    assert_eq!(projection.node_execution, f.node_execution);
    f.root
        .submit_request(
            input,
            ControlInput::CreationHeader {
                request: projection.operation,
                node_execution: projection.node_execution,
                payload: projection.payload,
                semantics: projection.semantics,
                // Let the deadline elapse after the original getter returned its paid projection.
                generation: crate::control_runtime::request_endpoint::local_key(generation().get()),
            },
        )
        .unwrap();
    f.runtime.poll_one(Tick(100_000_000_001)).unwrap();
    f.root.index_control_effects(64).unwrap();
    let reply = f.next_control_body();
    let disposal = f
        .root
        .begin_rejected_ingress_disposal(&reply)
        .unwrap()
        .unwrap();
    f.root.publish_request_reply(reply).unwrap();
    let delivery = handle.try_take().unwrap();
    assert_eq!(
        delivery.body(),
        &DirectoryDecision::Reply(ControlReplyBody::Verdict(RequestResult::Outcome(
            OperationOutcome::OperationTimedOut
        )))
    );
    drop(delivery);
    disposal
}

#[test]
fn the_original_paid_rpc_survives_a_blocked_getter_and_a_blocked_raw_destructor() {
    let mut f = fixture();
    let getter = Gate::new();
    let dropping = Gate::new();
    let (raw, getters, drops) = request(&f, Some(getter.clone()), Some(dropping.clone()), false);
    let (input, mut external) = admit(&mut f);
    // Its earlier real Work will precede the child's parent link in the
    // metadata reaper. The original R must stay ready until its own header,
    // rather than merely somebody else's ready header, actually retires.
    let mut bytes = [12; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    let other_operation = TaskOperationId::try_from_bytes(bytes).unwrap();
    let (other, mut other_external) = f
        .root
        .admit_request(
            ActorId::new(3).unwrap(),
            other_operation,
            MonotonicInstant::from_origin(Duration::from_secs(10)),
        )
        .unwrap();
    let work_before = f.root.resources().scope.snapshot().unwrap().work;
    let job = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    assert_eq!(getters.load(Ordering::SeqCst), 0);
    assert_eq!(
        f.root.resources().scope.snapshot().unwrap().work,
        work_before + 1,
        "the original source child adds exactly its parent-link header to R's scope"
    );
    let observed = f.runtime.change_version();
    let worker = thread::spawn(move || host(job));
    getter.entered.wait();
    let projection_waits = f.root.take_establish_ingress(input).unwrap().is_none();
    // Another actual Root RPC progresses while the first foreign getter owns
    // its loan. It does not need that source's lock or physical worker.
    f.root.submit_request(other, f.command()).unwrap();
    f.runtime.poll_one(Tick(1)).unwrap();
    f.root.index_control_effects(64).unwrap();
    let reply = f.next_control_body();
    f.root.publish_request_reply(reply).unwrap();
    let delivery = other_external.try_take().unwrap();
    drop(delivery);
    drop(other_external);
    let other_retired = f.root.reap_ready_requests(8).unwrap();
    getter.resume.wait();
    worker.join().unwrap();
    assert!(projection_waits);
    assert_eq!(other_retired, 1);
    assert_ne!(
        f.runtime.change_version(),
        observed,
        "same original concrete Ready wakes the actor runtime"
    );
    assert_eq!(getters.load(Ordering::SeqCst), 3);
    let disposal = finish_rpc(&mut f, input, &mut external);
    drop(external);
    let cleaner = thread::spawn(move || disposal.run());
    dropping.entered.wait();
    let prematurely_retired = f.root.reap_ready_requests(8).unwrap();
    let held = f.root.request_ready().registered() as u64;
    dropping.resume.wait();
    let source_exited = cleaner.join().unwrap();
    assert_eq!(prematurely_retired, 0);
    assert_eq!(held, 1);
    assert!(source_exited);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
    assert_eq!(f.root.reap_ready_requests(8).unwrap(), 1);
    assert_eq!(f.root.request_ready().registered(), 0);
    f.finish();
}

#[test]
fn an_unstarted_cleanup_child_retires_the_original_raw_request_after_parent_stop() {
    let mut f = fixture();
    let (raw, getters, drops) = request(&f, None, None, false);
    let (input, external) = admit(&mut f);
    f.root.resources().scope.request_stop().unwrap();
    let job = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    assert_eq!(getters.load(Ordering::SeqCst), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    job.cancel_before_start();
    assert!(matches!(
        f.root.take_establish_ingress(input).unwrap(),
        Some(EstablishIngressOutcome::CancelledBeforeStart)
    ));
    drop(external);
    let cleanup = f.root.begin_unsubmitted_withdrawal(input).unwrap().unwrap();
    assert_eq!(f.root.reap_ready_requests(8).unwrap(), 0);
    assert!(thread::spawn(move || cleanup.run()).join().unwrap());
    assert_eq!(getters.load(Ordering::SeqCst), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
    assert_eq!(f.root.reap_ready_requests(8).unwrap(), 1);
    assert!(f.runtime.input_custody(actor(), input).unwrap().is_none());
    assert_eq!(f.root.request_ready().registered() as u64, 0);
    f.finish();
}

#[test]
fn a_physical_queue_refusal_returns_the_same_unstarted_job_and_can_revoke_the_original_rpc() {
    let mut f = fixture();
    let (raw, getters, drops) = request(&f, None, None, false);
    let (input, external) = admit(&mut f);
    let job = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    let one = NonZeroUsize::new(1).unwrap();
    let executor = HostExecutor::start(
        HostExecutorLimits {
            jobs: one,
            per_group: one,
            workers: one,
        },
        |job: EstablishIngressJob| job.run(),
    )
    .unwrap_or_else(|_| panic!("bounded empty host"));
    let queue = executor.handle();
    queue.close_external();
    let (error, original) = queue.try_submit(job).err().unwrap();
    original.cancel_before_start();
    drop(
        executor
            .shutdown()
            .unwrap_or_else(|_| panic!("actually drained host")),
    );
    assert_eq!(error, HostSubmitError::Closed);
    assert!(matches!(
        f.root.take_establish_ingress(input).unwrap(),
        Some(EstablishIngressOutcome::CancelledBeforeStart)
    ));
    drop(external);
    let cleanup = f.root.begin_unsubmitted_withdrawal(input).unwrap().unwrap();
    assert_eq!(f.root.reap_ready_requests(8).unwrap(), 0);
    assert!(thread::spawn(move || cleanup.run()).join().unwrap());
    assert_eq!(f.root.reap_ready_requests(8).unwrap(), 1);
    assert_eq!(getters.load(Ordering::SeqCst), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
    f.finish();
}

#[test]
fn independent_raw_field_panics_never_unwind_through_another_field_or_return_rpc_capacity() {
    let mut f = fixture();
    let mut pools = source_pools::SourcePoolGuard::start(&mut f);
    let (raw, getters, drops) = request(&f, None, None, true);
    let (input, external) = admit(&mut f);
    let job = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    pools.getter(job);
    let projected = matches!(
        source_pools::wait_ingress(&mut f, input),
        EstablishIngressOutcome::Projected(_)
    );
    drop(external);
    let cleanup = f.root.begin_unsubmitted_withdrawal(input).unwrap().unwrap();
    pools.disposal(cleanup);
    let disposition = source_pools::wait_disposal(&f, input);
    let progress = f
        .root
        .advance_ready_requests(pools.handles(), None, 8)
        .unwrap();
    let retired = f.root.reap_ready_requests(8).unwrap();
    let original_still_owned = f.root.resources().requests.contains_key(&input)
        && f.root.request_ready().registered() == 1;
    let held = f.root.request_ready().registered() as u64;
    pools.finish();
    // The original Source child is genuinely unresolved. The healthy R
    // supervisor preserves that custody and charge; no invariant failure,
    // successful raw cleanup or child exit is inferred from its quiet queue.
    std::mem::forget(f);
    assert!(projected);
    assert_eq!(getters.load(Ordering::SeqCst), 3);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
    assert_eq!(disposition, ExitCustodyPhase::Unresolved);
    assert_eq!(progress.retired, 0);
    assert_eq!(retired, 0);
    assert!(original_still_owned);
    assert_eq!(held, 1);
}

#[test]
fn timeout_while_the_original_materialize_effect_is_started_cannot_authorize_raw_disposal() {
    let node_execution_storage = StorageNeed {
        captures: 1,
        work: 1,
        ..StorageNeed::default()
    };
    let additional = ESTABLISH_REQUEST_STORAGE
        .checked_sub(CONTROL_REQUEST_STORAGE)
        .unwrap()
        .resources()
        .unwrap()
        .checked_add(&node_execution_storage.resources().unwrap())
        .unwrap();
    let mut f = Fixture::with_control_storage(
        2,
        2,
        AdmissionStorage {
            loading: Default::default(),
            accepted: Default::default(),
            node_execution: node_execution_storage.resources().unwrap(),
        },
        additional,
    );
    let (raw, getters, drops) = request(&f, None, None, false);
    let (input, mut external) = f
        .root
        .admit_establish_request(
            ActorId::new(2).unwrap(),
            operation(),
            MonotonicInstant::from_origin(Duration::from_secs(1)),
        )
        .unwrap();
    let job = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    host(job);
    let EstablishIngressOutcome::Projected(projection) =
        f.root.take_establish_ingress(input).unwrap().unwrap()
    else {
        panic!("the original getter returned its full neutral projection")
    };
    f.root
        .submit_request(
            input,
            ControlInput::CreationHeader {
                request: projection.operation,
                node_execution: projection.node_execution,
                payload: projection.payload,
                semantics: projection.semantics,
                generation: crate::control_runtime::request_endpoint::local_key(generation().get()),
            },
        )
        .unwrap();
    f.runtime.poll_one(Tick(2)).unwrap();
    f.root.index_control_effects(64).unwrap();
    let materialize = f.next_control_body();
    let reservation = match &materialize.effect {
        WorkerAction::Control {
            effect: ControlEffect::Materialize { reservation, .. },
            ..
        } => *reservation,
        _ => panic!("the exact header elected the actual materialize effect"),
    };
    let (mut node_execution_work, node_execution_capacity) = f
        .runtime
        .take_step_reservation(
            &materialize,
            crate::control_runtime::request_endpoint::runtime_reservation(reservation),
        )
        .unwrap()
        .bind(WorkKind::Business)
        .unwrap();
    node_execution_work.start().unwrap();
    // The elected ticket can lend only this original R's raw captures. The
    // admitted NodeExecution holder above is still separate; borrowing the fields
    // does not acknowledge that holder's physical body or publish Active.
    let loan = f.root.take_materialization_source(&materialize).unwrap();
    assert!(matches!(
        f.root.take_materialization_source(&materialize),
        Err(ControlRequestError::WrongPhase)
    ));
    let borrowed = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let borrowed_host = borrowed.clone();
    let resume_host = resume.clone();
    let expected_node_execution = f.node_execution;
    let host_call = thread::spawn(move || {
        assert_eq!(
            loan.shared_facts().node_execution(),
            expected_node_execution
        );
        borrowed_host.wait();
        resume_host.wait();
        // A borrowed host panic returns the source loan on unwind. The
        // original M holder is intentionally retained below, so this is no
        // fabricated HostReleased/MaterializationFinished or Work exit.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _original_loan = loan;
            panic!("borrowed materialization boundary");
        }))
        .is_err()
    });
    borrowed.wait();
    // This original host responsibility deliberately remains started. No
    // Runtime call or physical exit is fabricated by this controlled fixture.
    let deadline = Tick(1_000_000_000);
    assert_eq!(f.runtime.advance_time(deadline, 1).unwrap(), 1);
    f.runtime.poll_one(deadline).unwrap();
    f.root.index_control_effects(64).unwrap();
    let timeout = f.next_control_body();
    let is_timeout = matches!(&timeout.effect, WorkerAction::ControlReply(reply)
        if reply.request.token == input && reply.result == RequestResult::TimeoutWhileAccepted);
    let (refused_disposal, retained_wrong_disposal) =
        match f.root.begin_rejected_ingress_disposal(&timeout) {
            Err(ControlRequestError::WrongEffect) => (true, None),
            Ok(job) => (false, job.map(std::mem::ManuallyDrop::new)),
            other => panic!("unexpected actual timeout disposition: {:?}", other.err()),
        };
    f.root.publish_request_reply(timeout).unwrap();
    drop(external.try_take().unwrap());
    drop(external);
    let retired = f.root.reap_ready_requests(8).unwrap();
    let fee = f.root.request_ready().registered() as u64;
    let node_execution_still_owned = !node_execution_work.actual_exit_ready().unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    resume.wait();
    assert!(host_call.join().unwrap());
    // The never-returned original host effect and source are intentionally
    // retained. This is a bounded pending/Unknown case, not successful cleanup.
    std::mem::forget((
        f,
        materialize,
        node_execution_work,
        node_execution_capacity,
        retained_wrong_disposal,
    ));
    assert!(is_timeout);
    assert!(refused_disposal);
    assert_eq!(retired, 0);
    assert_eq!(fee, 1);
    assert!(node_execution_still_owned);
    assert_eq!(getters.load(Ordering::SeqCst), 3);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
}

#[test]
fn a_started_getter_can_withdraw_only_after_its_raw_child_really_exits_and_without_core_submission()
{
    let mut f = fixture();
    let (raw, getters, drops) = request(&f, None, None, false);
    let (input, external) = admit(&mut f);
    let job = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    host(job);
    let EstablishIngressOutcome::Projected(projection) =
        f.root.take_establish_ingress(input).unwrap().unwrap()
    else {
        panic!("real projection");
    };
    let mut wrong = projection.semantics;
    wrong.catalog = ContentFingerprint::from_bytes([2; 16]);
    let refused = f
        .root
        .submit_request(
            input,
            ControlInput::CreationHeader {
                request: projection.operation,
                node_execution: projection.node_execution,
                payload: projection.payload,
                semantics: wrong,
                generation: crate::control_runtime::request_endpoint::local_key(generation().get()),
            },
        )
        .unwrap_err();
    assert!(matches!(refused.error, ControlRequestError::WrongRequest));
    assert!(refused.command.is_some());
    assert!(
        !f.runtime.poll_one(Tick(1)).unwrap(),
        "the wrong projection never filled this original input"
    );
    drop(external);
    let cleanup = f.root.begin_unsubmitted_withdrawal(input).unwrap().unwrap();
    assert_eq!(f.root.reap_ready_requests(8).unwrap(), 0);
    assert_eq!(f.root.request_ready().registered() as u64, 1);
    assert!(thread::spawn(move || cleanup.run()).join().unwrap());
    assert_eq!(f.root.reap_ready_requests(8).unwrap(), 1);
    assert!(f.runtime.input_custody(actor(), input).unwrap().is_none());
    assert_eq!(getters.load(Ordering::SeqCst), 3);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
    f.finish();
}

#[test]
fn an_observed_getter_panic_reports_failure_then_retires_after_the_real_raw_exits() {
    let mut f = fixture();
    let getters = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let content = |panic_getter| {
        Arc::new(Content {
            getters: getters.clone(),
            drops: drops.clone(),
            getter_gate: None,
            drop_gate: None,
            panic_drop: false,
            panic_getter,
        }) as Arc<dyn CodecOwnedContent>
    };
    let raw = NodeExecutionCreationHeader::new(
        operation(),
        f.node_execution,
        content(true),
        content(false),
        content(false),
        CredentialUpdate::new(
            CredentialDomainId::new(1),
            CredentialEpoch::new(1).unwrap(),
            Arc::new(Credential {
                drops: drops.clone(),
                panic_drop: false,
            }),
        ),
        novarocks_execution_types::OperationIdentity::Background,
    );
    let (input, mut external) = admit(&mut f);
    let job = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    host(job);
    let panicked = matches!(
        f.root.take_establish_ingress(input).unwrap(),
        Some(EstablishIngressOutcome::GetterPanicked)
    );
    let actor_alive = !f.runtime.snapshot(actor()).unwrap().failed;
    let withdrawal_refused = matches!(
        f.root.begin_unsubmitted_withdrawal(input),
        Err(ControlRequestError::WrongPhase)
    );
    f.root.submit_establish_ingress_failure(input).unwrap();
    f.runtime.poll_one(Tick(1)).unwrap();
    f.root.index_control_effects(64).unwrap();
    let failure_reply = f.next_control_body();
    let disposal = f
        .root
        .begin_rejected_ingress_disposal(&failure_reply)
        .unwrap()
        .unwrap();
    f.root.publish_request_reply(failure_reply).unwrap();
    let delivery = external.try_take().unwrap();
    let owner_failed = delivery.body()
        == &DirectoryDecision::Reply(ControlReplyBody::Verdict(RequestResult::Outcome(
            OperationOutcome::OwnerFailed,
        )));
    drop(delivery);
    drop(external);
    let source_exited = thread::spawn(move || disposal.run()).join().unwrap();
    let retired = f.root.reap_ready_requests(8).unwrap();
    let fee = f.root.request_ready().registered() as u64;
    f.finish();
    assert!(panicked);
    assert!(actor_alive);
    assert!(withdrawal_refused);
    assert!(owner_failed);
    assert!(source_exited);
    assert_eq!(retired, 1);
    assert_eq!(fee, 0);
    assert_eq!(getters.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 4);
}

#[test]
fn a_foreign_root_rejection_cannot_take_the_original_establish_raw_disposal() {
    use crate::control_runtime::process_control::{
        PROCESS_CONTROL_BOOTSTRAP_STORAGE, ProcessControlBinding,
    };

    // Two paid R positions, one Establish aggregate (3 Work / 2 reports /
    // 2 captures), and a second actual Root's original bootstrap vector.
    // No ticket or NodeExecution allocation is needed: both operations truly refuse.
    let additional = ESTABLISH_REQUEST_STORAGE
        .checked_sub(CONTROL_REQUEST_STORAGE)
        .unwrap()
        .resources()
        .unwrap()
        .checked_add(&PROCESS_CONTROL_BOOTSTRAP_STORAGE.resources().unwrap())
        .unwrap();
    let mut f = Fixture::with_control_storage(
        2,
        2,
        AdmissionStorage {
            loading: Default::default(),
            accepted: Default::default(),
            node_execution: Default::default(),
        },
        additional,
    );
    let foreign_actor = ActorId::new(2).unwrap();
    let foreign_core = ControlCore::new(
        f.node_execution.worker_process_id(),
        ControlConfig {
            info_max_age: std::time::Duration::from_secs(60),
        },
        MonotonicInstant::ORIGIN,
    )
    .unwrap();

    let mut foreign = ProcessControlOwner::bootstrap(
        &f.runtime,
        &f.ledger,
        foreign_core,
        ProcessControlBinding {
            actor: foreign_actor,
            generation: generation(),
            actor_config: ActorConfig {
                mailbox: [4, 4, 4, 1],
                max_batches: 8,
                max_effects_per_step: crate::control_runtime::actors::ControlActor::BATCH_SLOTS,
                max_dependencies_per_effect:
                    crate::control_runtime::actors::ControlActor::BATCH_SLOTS,
                turn_budget: crate::control_runtime::actors::ControlActor::TURN_BUDGET,
                max_step_work: crate::control_runtime::actors::ControlActor::BATCH_COST,
            },
            admission_storage: AdmissionStorage {
                loading: Default::default(),
                accepted: Default::default(),
                node_execution: Default::default(),
            },
        },
    )
    .unwrap();

    let deadline = MonotonicInstant::from_origin(Duration::from_secs(100));
    let (raw, getters, drops) = request(&f, None, None, false);
    let (input, mut external) = admit(&mut f);
    let getter = f
        .root
        .begin_establish_ingress(input, raw, PayloadId(1))
        .unwrap();
    host(getter);
    let EstablishIngressOutcome::Projected(projection) =
        f.root.take_establish_ingress(input).unwrap().unwrap()
    else {
        panic!("the original source returned its real projection")
    };
    let getter_count = getters.load(Ordering::SeqCst);
    f.root
        .submit_request(
            input,
            ControlInput::CreationHeader {
                request: projection.operation,
                node_execution: projection.node_execution,
                payload: projection.payload,
                semantics: projection.semantics,
                generation: crate::control_runtime::request_endpoint::local_key(generation().get()),
            },
        )
        .unwrap();
    let (foreign_input, mut foreign_external) = foreign
        .admit_request(ActorId::new(3).unwrap(), operation(), deadline)
        .unwrap();
    foreign.submit_request(foreign_input, f.command()).unwrap();
    for _ in 0..2 {
        f.runtime.poll_one(Tick(100_000_000_001)).unwrap();
    }

    foreign.index_control_effects(64).unwrap();
    let foreign_reply = foreign.take_control_effect(64).unwrap().unwrap();
    let (same_envelope_with_distinct_original_author, foreign_rejection) =
        match &foreign_reply.effect {
            WorkerAction::ControlReply(reply) => (
                reply.request.token == external.request().token
                    && reply.request.operation == external.request().operation
                    && reply.request.deadline == external.request().deadline
                    && reply.request.author != external.request().author,
                matches!(
                    &reply.body,
                    ControlReplyBody::Verdict(RequestResult::Outcome(
                        OperationOutcome::OperationTimedOut
                    ))
                ),
            ),
            _ => (false, false),
        };
    let different_actor_same_local_input = foreign_reply.actor == foreign_actor
        && foreign_actor != actor()
        && foreign_input == input
        && foreign_reply.input == input;

    // Even when testing a broken authorization gate, retain any incorrectly
    // returned original disposal. Do not run or drop it until A's own actual
    // rejected reply has arrived; normal cleanup precedes the safety assert.
    let (refused, wrong_disposal) = match f.root.begin_rejected_ingress_disposal(&foreign_reply) {
        Err(ControlRequestError::WrongRoot) => (true, None),
        Ok(job) => (false, job),
        Err(_) => (false, None),
    };
    let drops_after_foreign_attempt = drops.load(Ordering::SeqCst);
    foreign.publish_request_reply(foreign_reply).unwrap();
    let foreign_delivery = foreign_external.try_take().unwrap();
    drop(foreign_delivery);
    drop(foreign_external);
    let foreign_retired = foreign.reap_ready_requests(8).unwrap();

    f.root.index_control_effects(64).unwrap();
    let own_reply = f.next_control_body();
    let own_disposal = f.root.begin_rejected_ingress_disposal(&own_reply).unwrap();
    // take_disposal is one-shot. A broken foreign gate may already hold that
    // same original job; the correct gate leaves it for this actual reply.
    let disposal = match (wrong_disposal, own_disposal) {
        (Some(original), None) | (None, Some(original)) => original,
        _ => panic!("exactly one original raw-source disposal must remain owned"),
    };
    f.root.publish_request_reply(own_reply).unwrap();
    let own_delivery = external.try_take().unwrap();
    let own_timed_out = own_delivery.body()
        == &DirectoryDecision::Reply(ControlReplyBody::Verdict(RequestResult::Outcome(
            OperationOutcome::OperationTimedOut,
        )));
    drop(own_delivery);
    drop(external);
    let source_exited = thread::spawn(move || disposal.run()).join().unwrap();
    let original_retired = f.root.reap_ready_requests(8).unwrap();
    let raw_fields_dropped = drops.load(Ordering::SeqCst);

    // Fully remove B before Fixture::finish verifies the shared ledger is
    // empty. These are B's actual original metadata holders, not fake ACKs.
    let (service, mut resources) = foreign.into_parts();
    drop(service);
    resources.scope.close_external().unwrap();
    f.runtime.close_actor_admission(foreign_actor).unwrap();
    while let Some(original_host_turn) = f.runtime.claim_host_actor() {
        original_host_turn.release(false).unwrap();
    }
    f.runtime.seal_actor(foreign_actor).unwrap();
    for role in resources.metadata_resources.iter_mut().rev() {
        role.work.body_exited().unwrap();
        role.work.captures_exited().unwrap();
    }
    f.ledger.reap_scope_ready(resources.scope.id(), 32).unwrap();
    drop(f.runtime.remove_actor(foreign_actor).unwrap());
    for role in resources.metadata_resources.iter_mut().rev() {
        role.capacity
            .release_quota(&role.capacity.resources().unwrap().quota)
            .unwrap();
        role.capacity.finish().unwrap();
    }
    f.ledger.remove_scope(resources.scope.id()).unwrap();
    drop(resources);
    f.finish();

    // All target assertions are after two real Roots / RPCs / four raw fields
    // have actually exited. A false authorization is an ordinary test failure,
    // not a leaked active job or a secondary strict-Drop abort.
    assert!(different_actor_same_local_input);
    assert!(same_envelope_with_distinct_original_author);
    assert!(foreign_rejection);
    assert!(refused);
    assert_eq!(drops_after_foreign_attempt, 0);
    assert_eq!(getter_count, 3);
    assert!(own_timed_out);
    assert!(source_exited);
    assert_eq!(foreign_retired, 1);
    assert_eq!(original_retired, 1);
    assert_eq!(raw_fields_dropped, 4);
}

#[test]
fn two_physical_ingress_workers_keep_same_node_execution_rpcs_serial_and_progress_another_node_execution()
 {
    use crate::control_runtime::preparation::{HostFairnessGroup, QueuedPreparation};
    use std::sync::mpsc;

    let delta = ESTABLISH_REQUEST_STORAGE
        .checked_sub(CONTROL_REQUEST_STORAGE)
        .unwrap()
        .resources()
        .unwrap();
    let additional = delta
        .checked_add(&delta)
        .unwrap()
        .checked_add(&delta)
        .unwrap();
    let mut f = Fixture::with_control_storage(
        3,
        3,
        AdmissionStorage {
            loading: Default::default(),
            accepted: Default::default(),
            node_execution: Default::default(),
        },
        additional,
    );
    let original_node_execution = f.node_execution;
    let first_gate = Gate::new();
    let second_gate = Gate::new();
    let other_gate = Gate::new();
    let (first_raw, first_getters, first_drops) =
        request(&f, Some(first_gate.clone()), None, false);
    let (second_raw, second_getters, second_drops) =
        request(&f, Some(second_gate.clone()), None, false);
    let other_node_execution = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(17001, 17002), AttemptId::new(1).unwrap()).unwrap(),
        original_node_execution.coordinator_process_id(),
        original_node_execution.worker_process_id(),
    );
    f.node_execution = other_node_execution;
    let (other_raw, other_getters, other_drops) =
        request(&f, Some(other_gate.clone()), None, false);
    f.node_execution = original_node_execution;

    let (first_input, first_external) = admit(&mut f);
    let (second_input, second_external) = admit(&mut f);
    let (other_input, other_external) = admit(&mut f);
    let first = f
        .root
        .begin_establish_ingress(first_input, first_raw, PayloadId(1))
        .unwrap();
    let second = f
        .root
        .begin_establish_ingress(second_input, second_raw, PayloadId(2))
        .unwrap();
    let other = f
        .root
        .begin_establish_ingress(other_input, other_raw, PayloadId(3))
        .unwrap();
    let keys = [first.queue_key(), second.queue_key(), other.queue_key()];
    let groups = [
        first.fairness_group(keys[0].0),
        second.fairness_group(keys[1].0),
        other.fairness_group(keys[2].0),
    ];
    let metadata_correct = keys[0] != keys[1]
        && keys[0] != keys[2]
        && keys[1] != keys[2]
        && groups[0] == HostFairnessGroup::NodeExecution(original_node_execution)
        && groups[1] == groups[0]
        && groups[2] == HostFairnessGroup::NodeExecution(other_node_execution);

    // Observe entry without blocking the test on a Barrier that the correct
    // implementation must not reach yet. Both observation threads are released
    // unconditionally, including when the old scope grouping occupies workers
    // with the first two same-NodeExecution bodies.
    let (release_second_tx, release_second_rx) = mpsc::channel();
    let second_observer = thread::spawn(move || {
        second_gate.entered.wait();
        release_second_rx.recv().unwrap();
        second_gate.resume.wait();
    });
    let (entered_other_tx, entered_other_rx) = mpsc::channel();
    let (release_other_tx, release_other_rx) = mpsc::channel();
    let other_observer = thread::spawn(move || {
        other_gate.entered.wait();
        entered_other_tx.send(()).unwrap();
        release_other_rx.recv().unwrap();
        other_gate.resume.wait();
    });
    let executor = HostExecutor::start(
        HostExecutorLimits {
            // Three actual source scopes must fit even in the old grouping,
            // so a refusal cannot masquerade as a fairness test result.
            jobs: NonZeroUsize::new(3).unwrap(),
            per_group: NonZeroUsize::new(2).unwrap(),
            workers: NonZeroUsize::new(2).unwrap(),
        },
        |job: EstablishIngressJob| job.run(),
    )
    .unwrap_or_else(|_| panic!("two actual bounded ingress workers"));
    let queue = executor.handle();
    queue
        .try_submit(first)
        .unwrap_or_else(|_| panic!("paid first original getter"));
    first_gate.entered.wait();
    queue
        .try_submit(second)
        .unwrap_or_else(|_| panic!("paid second original getter"));
    queue
        .try_submit(other)
        .unwrap_or_else(|_| panic!("paid other-node-execution getter"));
    let other_progressed = entered_other_rx
        .recv_timeout(Duration::from_secs(5))
        .is_ok();
    let second_getters_before_release = second_getters.load(Ordering::SeqCst);
    let drops_before_release = first_drops.load(Ordering::SeqCst)
        + second_drops.load(Ordering::SeqCst)
        + other_drops.load(Ordering::SeqCst);

    // Never assert a progress failure with blocked physical workers. Signals
    // are buffered even when a late body has not reached its entry Barrier.
    release_second_tx.send(()).unwrap();
    release_other_tx.send(()).unwrap();
    first_gate.resume.wait();
    drop(
        executor
            .shutdown()
            .unwrap_or_else(|_| panic!("real physical ingress drain")),
    );
    second_observer.join().unwrap();
    other_observer.join().unwrap();
    drop(queue);

    let getter_counts = [
        first_getters.load(Ordering::SeqCst),
        second_getters.load(Ordering::SeqCst),
        other_getters.load(Ordering::SeqCst),
    ];
    let mut all_projected = true;
    let mut all_sources_exited = true;
    let mut retired = 0;
    for (input, external) in [
        (first_input, first_external),
        (second_input, second_external),
        (other_input, other_external),
    ] {
        all_projected &= matches!(
            f.root.take_establish_ingress(input).unwrap(),
            Some(EstablishIngressOutcome::Projected(_))
        );
        let disposal = f.root.begin_unsubmitted_withdrawal(input).unwrap().unwrap();
        all_sources_exited &= thread::spawn(move || disposal.run()).join().unwrap();
        drop(external);
        retired += f.root.reap_ready_requests(16).unwrap();
    }
    let drop_counts = [
        first_drops.load(Ordering::SeqCst),
        second_drops.load(Ordering::SeqCst),
        other_drops.load(Ordering::SeqCst),
    ];
    f.finish();

    // The old per-source-Scope grouping may fail these assertions, but both
    // barriers, all workers, all original R roles and all twelve raw fields
    // have first completed their actual cleanup through the normal APIs.
    assert!(other_progressed);
    assert_eq!(second_getters_before_release, 0);
    assert!(metadata_correct);
    assert_eq!(drops_before_release, 0);
    assert_eq!(getter_counts, [3, 3, 3]);
    assert!(all_projected);
    assert!(all_sources_exited);
    assert_eq!(retired, 3);
    assert_eq!(drop_counts, [4, 4, 4]);
}
