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
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::{
    actor::{Actor, ActorConfig, ActorStep},
    actor_turn::{ActorRegistration, ActorRuntime},
    causal_input::CausalInputObligation,
    completion::ReportSlot,
    exit_custody::ExitCustodyPhase,
    exit_work::{PanicSink, run_future},
    obligation::{ReservationObligation, WorkObligation},
    reported_work::ReportedWork,
    transaction::{RuntimeLedger, ScopeHandle},
};
use novarocks_control_runtime_core::{
    capacity::{ReservationResources, ResourceVector},
    completion::ConsumerKind,
    identity::{ActorId, ConsumerId, Generation, ScopeId, Tick},
    mailbox::{InputClass, InputEnvelope},
    owned_storage::OwnedSlotNeed,
    scope::{WorkAdmission, WorkKind},
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    FinalTaskInfoKey, TaskExecutionCounters, TaskFinalCounters, TaskStopVersion,
};
use novarocks_execution_types::{
    OperatorCounter, OperatorStats, SafeDetail, TaskOutputFacts, TaskState, TaskStatus,
    TaskStatusVersion,
};
use std::{
    collections::VecDeque,
    num::NonZeroU64,
    sync::atomic::{AtomicUsize, Ordering},
};

struct OriginalTransport {
    reads: Mutex<VecDeque<(TaskIdentity, Arc<FinalTaskInfo>)>>,
}
impl TaskResultTransport for OriginalTransport {
    fn final_node_execution_info(
        &self,
        _: novarocks_execution_types::NodeExecutionRef,
        _: tokio::time::Instant,
    ) -> futures::future::BoxFuture<
        '_,
        Result<crate::rpc::task_result_transport::FinalNodeExecutionInfoRead, String>,
    > {
        panic!("this task-only fixture has no runtime filter contribution")
    }

    fn final_task_info(
        &self,
        requested: FinalTaskInfoKey,
    ) -> futures::future::BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
        Box::pin(async move {
            let (expected, original) = self.reads.lock().unwrap().pop_front().unwrap();
            assert_eq!(requested, key(expected));
            Ok(FinalTaskInfoRead::Available(original))
        })
    }
}
struct ReadRetention(Arc<AtomicUsize>);
impl Drop for ReadRetention {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[derive(Debug)]
struct Recorder(Arc<Mutex<Vec<FinalTaskInfoProjection>>>);
impl Actor for Recorder {
    type Input = ExecutorFact;
    type Effect = ();
    fn timer_input(_: Tick) -> ExecutorFact {
        unreachable!("no timer")
    }
    fn next_deadline(&self) -> Option<Tick> {
        None
    }
    fn owner_failed(_: ScopeId, _: Generation, _: InputEnvelope, _: &mut ActorStep<'_, ()>) {
        unreachable!("no owner failure")
    }
    fn handle(
        &mut self,
        _: Tick,
        _: InputEnvelope,
        value: ExecutorFact,
        _: &mut ActorStep<'_, ()>,
    ) {
        let ExecutorFact::DiagnosticsFinished {
            result: DiagnosticRead::Available(projection),
            ..
        } = value
        else {
            unreachable!("only actual available diagnostic results")
        };
        self.0.lock().unwrap().push(projection);
    }
}
fn generation() -> Generation {
    Generation::new(1).unwrap()
}
fn actor() -> ActorId {
    ActorId::new(1).unwrap()
}
fn task(id: u32) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(211, 9), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(id).unwrap(),
        WorkerProcessId::try_from_bytes([1, 1, 1, 1, 1, 1, 0x71, 1, 0x81, 1, 1, 1, 1, 1, 1, 1])
            .unwrap(),
    )
}
fn key(task: TaskIdentity) -> FinalTaskInfoKey {
    FinalTaskInfoKey::new(task, TaskStopVersion::FIRST)
}

fn info(task: TaskIdentity) -> Arc<FinalTaskInfo> {
    Arc::new(FinalTaskInfo::try_new(key(task), Vec::new(), false).unwrap())
}
fn large_information(task: TaskIdentity) -> Arc<FinalTaskInfo> {
    let operators = (0..4096)
        .map(|operator| {
            OperatorStats::new(operator, SafeDetail::new("original-scan").unwrap()).with_counters(
                (0..64)
                    .map(|counter| {
                        OperatorCounter::new(SafeDetail::new("original-counter").unwrap(), counter)
                    })
                    .collect(),
            )
        })
        .collect();
    Arc::new(FinalTaskInfo::try_new(key(task), operators, false).unwrap())
}
fn request(id: u64) -> AttemptRequestToken {
    AttemptRequestToken::new(NonZeroU64::new(id).unwrap())
}

struct Fixture {
    ledger: RuntimeLedger,
    scope: ScopeHandle,
    runtime: ActorRuntime<Recorder>,
    registration: ActorRegistration,
    source_work: WorkObligation,
    source_capacity: ReservationObligation,
    records: Arc<DiagnosticRecords>,
    seen: Arc<Mutex<Vec<FinalTaskInfoProjection>>>,
    retired: Arc<AtomicUsize>,
}
impl Fixture {
    fn new(reads: Vec<(TaskIdentity, Arc<FinalTaskInfo>)>) -> Self {
        let ledger = RuntimeLedger::new(ResourceVector::default());
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let (mut source_work, source_capacity) = scope
            .reserve_next(
                generation(),
                ReservationResources::new(
                    ResourceVector::default(),
                    OwnedSlotNeed {
                        work_headers: 1,
                        ..Default::default()
                    },
                ),
                WorkKind::Cleanup,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Cleanup)
            .unwrap();
        source_work.start().unwrap();
        let runtime = ActorRuntime::new();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let registration = runtime
            .register_bound(
                actor(),
                scope.clone(),
                Recorder(seen.clone()),
                ActorConfig {
                    mailbox: [8; 4],
                    max_batches: 8,
                    max_effects_per_step: 1,
                    max_dependencies_per_effect: 0,
                    turn_budget: 8,
                    max_step_work: 1,
                },
            )
            .unwrap();
        let records = DiagnosticRecords::new(Arc::new(OriginalTransport {
            reads: Mutex::new(reads.into()),
        }));
        Self {
            ledger,
            scope,
            runtime,
            registration,
            source_work,
            source_capacity,
            records,
            seen,
            retired: Arc::new(AtomicUsize::new(0)),
        }
    }
    async fn read_and_retire(
        &mut self,
        request: AttemptRequestToken,
        task: TaskIdentity,
    ) -> (FinalTaskInfoProjection, usize, bool) {
        let mut input = CausalInputObligation::reserve_admitted(
            &self.runtime,
            &self.registration,
            ActorId::new(2).unwrap(),
            InputClass::Ordinary,
            &self.source_work,
        )
        .unwrap();
        let (work, mut capacity) = self
            .scope
            .reserve_next(
                generation(),
                ReservationResources::new(
                    ResourceVector::default(),
                    OwnedSlotNeed {
                        work_headers: 1,
                        completions: 1,
                        captures: 1,
                        ..Default::default()
                    },
                ),
                WorkKind::Cleanup,
                WorkAdmission::Derived(self.source_work.id()),
            )
            .unwrap()
            .bind(WorkKind::Cleanup)
            .unwrap();
        let consumer = ConsumerId::new(1).unwrap();
        let report = ReportSlot::reserve_next(
            &mut capacity,
            generation(),
            1,
            [(consumer, ConsumerKind::Observer)],
        )
        .unwrap();
        let (custody, exit) = ExitCustody::from_admitted(
            ReportedWork::try_new(work, capacity, report.clone()).unwrap(),
        );
        self.records
            .register(DiagnosticRegistration {
                request,
                task,
                key: key(task),
                failure: HostFailureRef(NonZeroU64::new(request.get()).unwrap()),
                custody: custody.clone(),
                original_retention: Some(Box::new(ReadRetention(self.retired.clone()))),
            })
            .map_err(|(error, _)| error)
            .unwrap();
        let fact = run_future(
            exit,
            self.records.run_admitted_read(request, task, None),
            PanicSink::new(),
        )
        .await
        .unwrap()
        .unwrap();
        let actual_exit =
            custody.phase() == ExitCustodyPhase::Exited && custody.actual_exit_ready().unwrap();
        let (_, reply) = input
            .fill_with_receipt(None, fact)
            .map_err(|failure| failure.error)
            .unwrap();
        self.records.bind_reply_input(request, reply).unwrap();
        self.runtime.poll_one(Tick(1)).unwrap();
        self.runtime.retire_input(actor(), reply).unwrap();
        self.records.core_consumed(&[reply]);
        input.close_after_exit().unwrap();
        report.consume(consumer).unwrap();
        assert!(custody.try_retire().unwrap());
        let retired = self.records.take_retired();
        let count = retired.len();
        drop(retired);
        self.ledger.reap_scope_ready(self.scope.id(), 32).unwrap();
        let projection = *self.seen.lock().unwrap().last().unwrap();
        (projection, count, actual_exit)
    }
    fn finish(mut self) {
        // Every original read/capture/role header reaps before its Source exits.
        self.records.close_external();
        self.ledger.reap_scope_ready(self.scope.id(), 32).unwrap();
        self.source_work.body_exited().unwrap();
        self.source_work.captures_exited().unwrap();
        self.source_capacity.finish().unwrap();
        self.ledger.reap_scope_ready(self.scope.id(), 32).unwrap();
        self.runtime.close_actor_admission(actor()).unwrap();
        while let Some(turn) = self.runtime.claim_host_actor() {
            turn.release(false).unwrap();
        }
        self.runtime.seal_actor(actor()).unwrap();
        self.scope.close_external().unwrap();
        self.runtime.remove_actor(actor()).unwrap();
        self.ledger.remove_scope(self.scope.id()).unwrap();
        assert!(self.ledger.is_empty());
    }
}

#[tokio::test]
async fn original_information_survives_physical_retirement_and_does_not_occupy_read_slot() {
    let first = large_information(task(1));
    let first_pointer = first.as_ref() as *const FinalTaskInfo as usize;
    let operators_pointer = first.operator_stats().as_ptr() as usize;
    let counters_pointer = first.operator_stats()[0].counters().as_ptr() as usize;
    let second = info(task(1));
    let second_pointer = second.as_ref() as *const FinalTaskInfo as usize;
    let mut f = Fixture::new(vec![(task(1), first), (task(1), second)]);
    let (one, retired_one, exit_one) = f.read_and_retire(request(1), task(1)).await;
    // The prior rich allocation remains retained while the actual physical read
    // slot is reused by a second original admitted job.
    let (two, retired_two, exit_two) = f.read_and_retire(request(2), task(1)).await;
    f.records.close_external();
    let taken_one = f.records.take_information(one.reference).unwrap();
    let taken_two = f.records.take_information(two.reference).unwrap();
    let same_one = taken_one.as_ref() as *const FinalTaskInfo as usize == first_pointer;
    let same_two = taken_two.as_ref() as *const FinalTaskInfo as usize == second_pointer;
    let same_operators = taken_one.operator_stats().as_ptr() as usize == operators_pointer;
    let same_counters =
        taken_one.operator_stats()[0].counters().as_ptr() as usize == counters_pointer;
    let operator_count = taken_one.operator_stats().len();
    let counters_per_operator = taken_one
        .operator_stats()
        .iter()
        .map(|v| v.counters().len())
        .collect::<Vec<_>>();
    let repeated_take = matches!(
        f.records.take_information(one.reference),
        Err(PumpRecordError::MissingRecord)
    );
    let repeated_discard = f
        .records
        .discard_information(one.reference)
        .unwrap()
        .is_none();
    let retained_drops = f.retired.load(Ordering::SeqCst);
    drop((taken_one, taken_two));
    f.finish();
    assert!(exit_one && exit_two);
    assert_eq!((retired_one, retired_two, retained_drops), (1, 1, 2));
    assert!(
        same_one
            && same_two
            && same_operators
            && same_counters
            && repeated_take
            && repeated_discard
    );
    assert_eq!(operator_count, 4096);
    assert_eq!(counters_per_operator, vec![64; 4096]);
}

#[tokio::test]
async fn foreign_status_keeps_requested_reference_and_exact_once_discard() {
    let original = info(task(2));
    let pointer = original.as_ref() as *const FinalTaskInfo as usize;
    let mut f = Fixture::new(vec![(task(1), original)]);
    let (projection, retired, exited) = f.read_and_retire(request(1), task(1)).await;
    let wrong = FinalTaskInfoRef::new(request(1), task(2));
    let unknown = FinalTaskInfoRef::new(request(99), task(1));
    let wrong_take = matches!(
        f.records.take_information(wrong),
        Err(PumpRecordError::WrongIdentity)
    );
    let wrong_discard = matches!(
        f.records.discard_information(wrong),
        Err(PumpRecordError::WrongIdentity)
    );
    let unknown_take = matches!(
        f.records.take_information(unknown),
        Err(PumpRecordError::MissingRecord)
    );
    let unknown_discard = matches!(
        f.records.discard_information(unknown),
        Err(PumpRecordError::MissingRecord)
    );
    f.records.close_external();
    let discarded = f
        .records
        .discard_information(projection.reference)
        .unwrap()
        .unwrap();
    let same = discarded.as_ref() as *const FinalTaskInfo as usize == pointer;
    let actual_status = discarded.key().identity();
    let twice = f
        .records
        .discard_information(projection.reference)
        .unwrap()
        .is_none();
    let wrong_after_consumed = matches!(
        f.records.discard_information(wrong),
        Err(PumpRecordError::WrongIdentity)
    );
    drop(discarded);
    f.finish();
    assert!(exited && same && twice);
    assert_eq!(retired, 1);
    assert_eq!(
        projection.reference,
        FinalTaskInfoRef::new(request(1), task(1))
    );
    assert_eq!(projection.key.identity(), task(2));
    assert_eq!(actual_status, task(2));
    assert!(wrong_take && wrong_discard && unknown_take && unknown_discard && wrong_after_consumed);
}

#[tokio::test]
async fn paid_diagnostic_source_delivers_the_original_result_and_actual_exit_together() {
    for failed in [false, true] {
        pending_summary_at_original_read_exit(failed).await;
    }
}
async fn pending_summary_at_original_read_exit(failed: bool) {
    use crate::{
        control_runtime::transport_withdrawal::AttemptEffectEnvelope,
        task_execution::host::{
            custody::{TransportRetirements, tests::WithdrawalInbox},
            pumps::AttemptPumpSource,
            transport::handoff_actor_transport,
        },
    };
    use novarocks_attempt::effect::{AttemptEffect, EffectBody, EffectClass};
    use novarocks_coordination_types::AttemptActionId;
    use std::time::Duration;
    use tokio::sync::oneshot;

    struct GatedRead {
        original: Mutex<Option<oneshot::Receiver<Arc<FinalTaskInfo>>>>,
        polled: Arc<tokio::sync::Notify>,
    }
    impl TaskResultTransport for GatedRead {
        fn final_node_execution_info(
            &self,
            _: novarocks_execution_types::NodeExecutionRef,
            _: tokio::time::Instant,
        ) -> futures::future::BoxFuture<
            '_,
            Result<crate::rpc::task_result_transport::FinalNodeExecutionInfoRead, String>,
        > {
            panic!("this task-only fixture has no runtime filter contribution")
        }

        fn final_task_info(
            &self,
            _: FinalTaskInfoKey,
        ) -> futures::future::BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
            let original = self.original.lock().unwrap().take().unwrap();
            Box::pin(async move {
                self.polled.notify_one();
                Ok(FinalTaskInfoRead::Available(original.await.unwrap()))
            })
        }
    }

    let ledger = RuntimeLedger::new(ResourceVector::default());
    let scope = ledger.open_scope_next(None, generation()).unwrap();
    let (mut parent, mut payer) = scope
        .reserve_next(
            generation(),
            ReservationResources::work_only(),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    parent.start().unwrap();
    let task = task(1);
    let request = request(1);
    let effect_id = AttemptActionId::new(NonZeroU64::MIN);
    let effect = AttemptEffectEnvelope::new(AttemptEffect {
        id: effect_id,
        class: EffectClass::Settlement,
        body: EffectBody::CollectDiagnostics {
            request,
            task,
            stop_version: TaskStopVersion::FIRST,
            deadline: None,
        },
    });
    let inbox = WithdrawalInbox::with_commands(&scope, [(effect.clone(), None)], [16; 4]);
    let (send, receive) = oneshot::channel();
    let polled = Arc::new(tokio::sync::Notify::new());
    let records = DiagnosticRecords::new(Arc::new(GatedRead {
        original: Mutex::new(Some(receive)),
        polled: polled.clone(),
    }));
    let mut source = AttemptPumpSource::bind(
        inbox.runtime(),
        inbox.registration(),
        inbox.source(),
        &parent,
        &payer,
        ConsumerId::new(1).unwrap(),
        None,
        Some(records.clone()),
        None,
    )
    .unwrap();
    let position = source.prepay(&effect).unwrap().unwrap();
    let ticket = inbox.command(&parent, effect_id);
    let command = ticket.input;
    let handle = tokio::runtime::Handle::current();
    let mut original = source.bind_job(&ticket, position);
    let mut retirement = TransportRetirements::new(
        inbox.runtime().clone(),
        inbox.registration().clone(),
        handle.clone(),
        source.capacity(),
    );
    retirement
        .track(effect, original.transport.take().unwrap())
        .unwrap_or_else(|_| panic!("exact original diagnostic Join"));
    handoff_actor_transport(&handle, original)
        .unwrap_or_else(|_| panic!("original diagnostic handoff"));
    inbox
        .runtime()
        .effect_completed(ticket)
        .unwrap_or_else(|_| panic!("original diagnostic handoff completion"));
    inbox
        .runtime()
        .retire_input(inbox.registration().actor(), command)
        .unwrap();

    fn drive(
        inbox: &WithdrawalInbox,
        source: &mut AttemptPumpSource,
        retirement: &mut TransportRetirements,
        closing: bool,
    ) {
        while let Some(turn) = inbox.runtime().claim_host_actor() {
            let transport = retirement.progress(&turn, 1, |effect, event| {
                source
                    .transport_event(effect, event)
                    .unwrap_or_else(|original| std::panic::resume_unwind(original))
            });
            let source = source.progress(false, closing, closing, 1, true, drop);
            turn.release(transport.more || source.more).unwrap();
        }
    }

    polled.notified().await;
    drive(&inbox, &mut source, &mut retirement, false);
    inbox.assert_no_result();
    let original = info(task);
    let pointer = std::ptr::from_ref(original.as_ref()) as usize;
    send.send(original).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            drive(&inbox, &mut source, &mut retirement, false);
            if let Some((input, fact)) = inbox.try_commit_next() {
                let (exit, exit_fact) = inbox.try_commit_next().unwrap();
                assert!(matches!(exit_fact, ExecutorFact::ActualExit { effect } if effect == effect_id));
                assert!(matches!(fact, ExecutorFact::DiagnosticsFinished {
                    request: actual, task: actual_task,
                    result: DiagnosticRead::Available(FinalTaskInfoProjection { reference, .. }),
                } if actual == request && actual_task == task && reference == FinalTaskInfoRef::new(request, task)));
                inbox.runtime().retire_input(inbox.registration().actor(), exit).unwrap();
                inbox.runtime().retire_input(inbox.registration().actor(), input).unwrap();
                break;
            }
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    // Both normal closure and supervision may retire the finished
    // producer. The already handed-off summary still reads the same row.
    source.set_publication_pending(true);
    inbox
        .runtime()
        .notify_host_actor(inbox.registration())
        .unwrap();
    drive(&inbox, &mut source, &mut retirement, false);
    assert!(retirement.is_empty());
    source.request_retirement_scan();
    while source.progress(false, false, false, 1, true, drop).more {}
    assert_eq!(records.read_count(), 0);
    while source.progress(failed, !failed, true, 1, true, drop).more {}
    assert!(!source.is_drained());
    let recovered = records
        .take_information(FinalTaskInfoRef::new(request, task))
        .unwrap();
    assert_eq!(pointer, std::ptr::from_ref(recovered.as_ref()) as usize);
    drop(recovered);
    source.set_publication_pending(false);

    inbox
        .runtime()
        .notify_host_actor(inbox.registration())
        .unwrap();
    drive(&inbox, &mut source, &mut retirement, true);
    assert!(retirement.is_empty() && source.is_drained());
    parent.body_exited().unwrap();
    parent.captures_exited().unwrap();
    payer.finish().unwrap();
    scope.close_external().unwrap();
    ledger.reap_scope_ready(scope.id(), 32).unwrap();
    assert!(scope.join_ready().unwrap());
    inbox
        .runtime()
        .close_actor_admission(inbox.registration().actor())
        .unwrap();
    while let Some(turn) = inbox.runtime().claim_host_actor() {
        turn.release(false).unwrap();
    }
    inbox
        .runtime()
        .seal_actor(inbox.registration().actor())
        .unwrap();
    inbox.finish();
}

#[tokio::test]
async fn three_node_executions_start_short_reads_before_any_original_reply() {
    use crate::{
        control_runtime::transport_withdrawal::AttemptEffectEnvelope,
        task_execution::host::{
            custody::{TransportRetirements, tests::WithdrawalInbox},
            pumps::AttemptPumpSource,
            transport::handoff_actor_transport,
        },
    };
    use novarocks_attempt::effect::{AttemptEffect, EffectBody, EffectClass};
    use novarocks_coordination_types::AttemptActionId;
    use std::time::Duration;

    use novarocks_execution_types::OperationOutcome;
    struct Concurrent(Arc<tokio::sync::Barrier>);
    impl TaskResultTransport for Concurrent {
        fn final_node_execution_info(
            &self,
            _: NodeExecutionRef,
            _: tokio::time::Instant,
        ) -> futures::future::BoxFuture<'_, Result<FinalNodeExecutionInfoRead, String>> {
            Box::pin(async move {
                self.0.wait().await;
                Ok(FinalNodeExecutionInfoRead::Unavailable(
                    OperationOutcome::Gone,
                ))
            })
        }
        fn final_task_info(
            &self,
            _: FinalTaskInfoKey,
        ) -> futures::future::BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
            panic!("an RF request is never a Task read")
        }
    }
    let mut start = crate::task_execution::host::adapter::tests::start();
    start.observe_lifecycle_diagnostics = true;
    let (part, mut header) = start.plan.headers.pop_first().unwrap();
    header.has_runtime_filter = true;
    let mut addresses = BTreeMap::new();
    let mut expected = BTreeMap::new();
    let mut commands = Vec::new();
    let deadline = MonotonicInstant::from_origin(Duration::from_secs(10));
    for i in 1..=3u64 {
        let p = NodeExecutionRef::new(
            part.query_execution_id(),
            part.coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let id = NonZeroU64::new(i).unwrap();
        let action = AttemptActionId::new(id);
        header.material = PayloadRef(id);
        start.plan.headers.insert(p, header);
        addresses.insert(p, PayloadRef(NonZeroU64::new(i + 10).unwrap()));
        expected.insert(p, (request(i), action));
        commands.push(AttemptEffectEnvelope::new(AttemptEffect {
            id: action,
            class: EffectClass::Settlement,
            body: EffectBody::CollectNodeExecutionInfo {
                request: request(i),
                node_execution: p,
                deadline,
            },
        }));
    }
    let gate = Arc::new(tokio::sync::Barrier::new(commands.len() + 1));
    let records = DiagnosticRecords::new(Arc::new(Concurrent(gate.clone())));
    records.bind(
        Arc::new(crate::task_execution::clock::ManualClock::new()),
        AttemptDiagnosticSources::new(&start, None),
        addresses,
    );
    let ledger = RuntimeLedger::new(ResourceVector::default());
    let scope = ledger.open_scope_next(None, generation()).unwrap();
    let (mut parent, mut payer) = scope
        .reserve_next(
            generation(),
            ReservationResources::work_only(),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    parent.start().unwrap();

    let inbox = WithdrawalInbox::with_commands(
        &scope,
        commands.iter().map(|command| (command.clone(), None)),
        [16; 4],
    );
    let mut source = AttemptPumpSource::bind(
        inbox.runtime(),
        inbox.registration(),
        inbox.source(),
        &parent,
        &payer,
        ConsumerId::new(1).unwrap(),
        None,
        Some(records.clone()),
        None,
    )
    .unwrap();

    let handle = tokio::runtime::Handle::current();
    let mut retirement = TransportRetirements::new(
        inbox.runtime().clone(),
        inbox.registration().clone(),
        handle.clone(),
        source.capacity(),
    );

    for effect in commands {
        let position = source
            .prepay(&effect)
            .unwrap()
            .expect("the original node execution owns its read position");
        let ticket = inbox.command(&parent, effect.protocol.id);
        let command = ticket.input;
        let mut original = source.bind_job(&ticket, position);
        retirement
            .track(effect, original.transport.take().unwrap())
            .unwrap_or_else(|_| panic!("exact original diagnostic Join"));
        handoff_actor_transport(&handle, original)
            .unwrap_or_else(|_| panic!("original diagnostic handoff"));
        inbox
            .runtime()
            .effect_completed(ticket)
            .unwrap_or_else(|_| panic!("original diagnostic handoff completion"));
        inbox
            .runtime()
            .retire_input(inbox.registration().actor(), command)
            .unwrap();
    }
    fn drive(
        inbox: &WithdrawalInbox,
        source: &mut AttemptPumpSource,
        retirement: &mut TransportRetirements,
        closing: bool,
    ) {
        while let Some(turn) = inbox.runtime().claim_host_actor() {
            let transport = retirement.progress(&turn, 1, |effect, event| {
                source
                    .transport_event(effect, event)
                    .unwrap_or_else(|original| std::panic::resume_unwind(original))
            });
            let source = source.progress(false, closing, closing, 1, true, drop);
            turn.release(transport.more || source.more).unwrap();
        }
    }

    tokio::time::timeout(Duration::from_secs(2), gate.wait())
        .await
        .expect("one held short read cannot block another participant");
    let mut exits = expected
        .values()
        .map(|(_, action)| *action)
        .collect::<std::collections::BTreeSet<_>>();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            drive(&inbox, &mut source, &mut retirement, false);
            while let Some((input, fact)) = inbox.try_commit_next() {
                match fact {
                    ExecutorFact::NodeExecutionInfoFinished {
                        node_execution,
                        request,
                        result: Err(DiagnosticReadFailure::Unavailable(OperationOutcome::Gone)),
                    } => {
                        assert_eq!(expected.remove(&node_execution).unwrap().0, request);
                    }
                    ExecutorFact::ActualExit { effect } => assert!(exits.remove(&effect)),
                    other => panic!("foreign short-read effect: {other:?}"),
                }
                inbox
                    .runtime()
                    .retire_input(inbox.registration().actor(), input)
                    .unwrap();
            }
            if expected.is_empty() && exits.is_empty() && retirement.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    inbox
        .runtime()
        .notify_host_actor(inbox.registration())
        .unwrap();
    drive(&inbox, &mut source, &mut retirement, true);
    assert!(retirement.is_empty() && source.is_drained());
    parent.body_exited().unwrap();
    parent.captures_exited().unwrap();
    payer.finish().unwrap();
    scope.close_external().unwrap();
    ledger.reap_scope_ready(scope.id(), 32).unwrap();
    assert!(scope.join_ready().unwrap());
    inbox
        .runtime()
        .close_actor_admission(inbox.registration().actor())
        .unwrap();
    while let Some(turn) = inbox.runtime().claim_host_actor() {
        turn.release(false).unwrap();
    }
    inbox
        .runtime()
        .seal_actor(inbox.registration().actor())
        .unwrap();
    inbox.finish();
}

#[cfg(novarocks_dev_controls)]
async fn drive_original_diagnostic_fixture<F: std::future::Future>(
    fixture: &mut crate::fixtures::CoordinatorFixture,
    clock: &crate::task_execution::clock::ManualClock,
    advance: bool,
    original: F,
) -> F::Output {
    use novarocks_coordination_types::MonotonicClock;
    let mut original = Box::pin(original);
    let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if let std::task::Poll::Ready(value) = futures::poll!(original.as_mut()) {
            return value;
        }
        let progress = fixture
            .progress(
                crate::fixtures::ProgressSelection::All,
                crate::fixtures::ProgressBudget::default(),
            )
            .await;
        if advance
            && progress.actors == 0
            && progress.hosts == 0
            && let Some(next) = fixture.runtime().next_deadline()
            && std::time::Duration::from_nanos(next.0) > clock.now().since_origin()
        {
            clock.advance(std::time::Duration::from_nanos(
                next.0 - u64::try_from(clock.now().since_origin().as_nanos()).unwrap(),
            ));
        }
        assert!(
            std::time::Instant::now() < until,
            "the original diagnostic fixture did not finish"
        );
        tokio::task::yield_now().await;
    }
}

#[cfg(novarocks_dev_controls)]
#[tokio::test(flavor = "current_thread")]
async fn original_ready_publishes_through_the_core_while_paid_diagnostic_read_is_held() {
    use crate::fixtures::recipe::{
        OriginalRecipeContext, OriginalRecipeOperands, PreparedOriginalRecipeProcess, RecipeRoot,
        count_description, install_original_recipe, prepare_original_recipe_process_with_budgets,
    };
    use crate::query_execution::internal_consumer::profile::profile_computation_consumer;
    use crate::rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback};
    use crate::{
        control_runtime::transport_withdrawal::AttemptEffectEnvelope,
        task_execution::{
            host::{
                adapter::tests::start,
                custody::{TransportRetirements, tests::WithdrawalInbox},
                publication::{
                    AttemptDiagnosticSources, AttemptPublicationOwner, PublicationRecord,
                },
                pumps::AttemptPumpSource,
                transport::handoff_actor_transport,
            },
            profile_diagnostics::{
                ProfileDiagnosticClosure, ProfileDiagnosticMissing, ProfileTaskDiagnostic,
            },
            protocol_facts::AttemptProtocolFactsPublisher,
        },
    };
    use novarocks_attempt::port_output::AttemptToLogicalBody;
    use novarocks_attempt::{
        AttemptCore, Core, InputSelection,
        effect::{AttemptEffect, EffectBody, Publication},
        input::{
            AttemptInput, AttemptInputClaim, AttemptInputId, AttemptSourceCut,
            MembershipObservation, ObservationBatch, ObservationEvent, ObservationFact,
            ObservationOpening, PublicationApplied, ReceivedObservation,
        },
        start::{
            FrozenCreation, FrozenExchangeEdge, FrozenHeader, FrozenTask, FrozenTaskGraph,
            PayloadRef,
        },
    };
    use novarocks_coordination_types::{
        AttemptComputationCut, AttemptConvergenceMode, LogicalToAttempt, LogicalToAttemptBody,
        MonotonicClock,
    };

    use novarocks_query::admitted_query_context::QueryResultCapacityBinding;
    use novarocks_workload_control::{ResultWindowClass, WorkClass, WorkRequest};
    use std::time::{Duration, Instant};
    use tokio::sync::{Notify, oneshot};

    struct HeldRead {
        receive: Mutex<Option<oneshot::Receiver<Arc<FinalTaskInfo>>>>,
        polled: Arc<Notify>,
        exited: Arc<AtomicUsize>,
    }
    impl TaskResultTransport for HeldRead {
        fn final_node_execution_info(
            &self,
            _: novarocks_execution_types::NodeExecutionRef,
            _: tokio::time::Instant,
        ) -> futures::future::BoxFuture<
            '_,
            Result<crate::rpc::task_result_transport::FinalNodeExecutionInfoRead, String>,
        > {
            panic!("this task-only fixture has no runtime filter contribution")
        }

        fn final_task_info(
            &self,
            _: FinalTaskInfoKey,
        ) -> futures::future::BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
            let receive = self
                .receive
                .lock()
                .unwrap()
                .take()
                .expect("one original read");
            let polled = self.polled.clone();
            let retention = ReadRetention(self.exited.clone());
            Box::pin(async move {
                let _retention = retention;
                polled.notify_one();
                Ok(FinalTaskInfoRead::Available(receive.await.unwrap()))
            })
        }
    }

    let (send, receive) = oneshot::channel();
    let polled = Arc::new(Notify::new());
    let exited = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(HeldRead {
        receive: Mutex::new(Some(receive)),
        polled: polled.clone(),
        exited: exited.clone(),
    });
    let diagnostic_budget = Duration::from_millis(10);
    let remote_budget = Duration::from_secs(60);
    let mut data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut peer = Loopback::start().await;
    let descriptor = peer.descriptor(novarocks_cluster_types::testkit::worker_process_id());
    let history = novarocks_control_runtime::history::HistoryCapture::new(32_768);
    let PreparedOriginalRecipeProcess {
        mut fixture,
        process,
        clock,
        workload,
        mut supervisor,
        client,
        capacity,
        handle,
        descriptor,
    } = prepare_original_recipe_process_with_budgets(
        &data,
        descriptor,
        history,
        None,
        diagnostic_budget,
        remote_budget,
    );
    let original_root = workload
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let original_scope = original_root.owner.scope();
    let original_business = original_root.business;
    let window = capacity
        .try_acquire(&original_scope, ResultWindowClass::Internal)
        .unwrap();
    let (description, plan) = count_description();
    let (consumer, offers, output) = profile_computation_consumer(&description, plan).unwrap();
    let (mut logical, mut output) = install_original_recipe(
        OriginalRecipeContext {
            fixture: &mut fixture,
            process: &process,
            data: &data,
            clock: &clock,
            handle,
            descriptor,
            client,
        },
        OriginalRecipeOperands {
            owner: original_root.owner,
            binding: QueryResultCapacityBinding::try_new(&original_scope, window.retain_alias())
                .unwrap(),
            description,
            plan,
            root: RecipeRoot::EmptyCountOnly.with_three_task_protocol_chain(plan, [2, 3]),
            consumer,
            offers,
            output,
        },
    );
    logical
        .probe
        .graph_capture_requested
        .store(true, Ordering::Release);
    logical
        .probe
        .profile_capture_requested
        .store(true, Ordering::Release);
    *logical.probe.profile_transport.lock().unwrap() = Some(transport.clone());
    let installed = fixture.activate_attempt(&logical, (), false).await;
    let graph = logical
        .probe
        .graph_capture
        .lock()
        .unwrap()
        .take()
        .expect("same actual frozen graph");
    assert_eq!(graph.plan, plan);
    assert_eq!(
        (graph.tasks.len(), graph.stages.len(), graph.edges.len()),
        (3, 3, 2)
    );
    assert_eq!(graph.fragments, vec![1, 2, 3]);
    let root = graph.root;
    let mut siblings = graph
        .tasks
        .iter()
        .map(|task| task.identity())
        .filter(|&task| task != root);
    let stopped_sibling = siblings
        .next()
        .expect("sibling with an actual-stop receipt");
    let status_only_sibling = siblings.next().expect("sibling with terminal status only");
    let participants = graph.node_executions.clone();
    assert_eq!(participants.len(), 1);
    let node_execution = participants[0];
    let expected_fragments = graph
        .tasks
        .iter()
        .map(|task| (task.identity(), task.fragment_id()))
        .collect::<Vec<_>>();
    let mut profile = logical
        .probe
        .profile_capture
        .lock()
        .unwrap()
        .take()
        .expect("same graph-bound component collector");
    peer.enable_single_root_lifecycle(root, novarocks_result_types::RootOutputKind::CountOnly);
    peer.enable_three_task_roster(
        graph
            .tasks
            .iter()
            .map(|task| task.identity())
            .collect::<Vec<_>>()
            .try_into()
            .unwrap(),
    )
    .unwrap();
    logical.probe.release_activation();
    let mut receiving = drive_original_diagnostic_fixture(
        &mut fixture,
        clock.as_ref(),
        false,
        logical.ready.take().unwrap(),
    )
    .await
    .unwrap();
    let ready = *receiving
        .ready_token()
        .expect("the actual consumer/LP Ready");
    let received = output.take_ready(ready).unwrap();
    let activation = ready.activation();
    let original_cut = clock.now();
    assert_eq!(ready.root(), root);
    assert_eq!(ready.cut(), original_cut);
    assert_eq!(
        ready.diagnostic_deadline(),
        original_cut.saturating_add(diagnostic_budget)
    );
    assert_eq!(
        ready.convergence_deadline(),
        original_cut.saturating_add(remote_budget)
    );
    // These are passive operands of the independent AP decision component,
    // not additional Worker observations or another live attempt.
    let statuses = graph
        .tasks
        .iter()
        .map(|task| {
            TaskStatus::try_new(
                task.identity(),
                TaskStatusVersion::new(3).unwrap(),
                TaskState::Finished,
                None,
                TaskOutputFacts::new(true),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let mut start = start();
    start.initial_now = original_cut;
    start.activation.identity = activation;
    start.activation.policy.retain_diagnostics = true;
    let binding = logical.binding.bound().unwrap();
    start.plan.wait_caps = binding.start.budgets.operation_wait_caps;
    drop(binding);
    start.plan.graph = FrozenTaskGraph {
        root,
        tasks: graph
            .tasks
            .iter()
            .enumerate()
            .map(|(index, task)| {
                (
                    task.task_id(),
                    FrozenTask {
                        initial_splits: Box::new([]),
                        identity: task.identity(),
                        node_execution: task.node_execution(),
                        task_key: task.task_key(),
                        fragment_id: task.fragment_id(),
                        split_plan_nodes: task.split_plan_nodes().into(),
                        // Creation is scripted by the original accepted statuses.
                        creation: FrozenCreation {
                            resource: PayloadRef(NonZeroU64::new(index as u64 + 1).unwrap()),
                            size: novarocks_attempt::start::OperationSize {
                                request: 256,
                                reply: 128,
                            },
                        },
                    },
                )
            })
            .collect(),
        stages: graph
            .stages
            .iter()
            .map(|stage| {
                (
                    stage.stage_id(),
                    stage
                        .tasks()
                        .iter()
                        .map(|&id| {
                            graph
                                .tasks
                                .iter()
                                .find(|task| task.task_id() == id)
                                .unwrap()
                                .identity()
                        })
                        .collect(),
                )
            })
            .collect(),
        edges: graph
            .edges
            .iter()
            .map(|edge| {
                (
                    edge.edge_id(),
                    FrozenExchangeEdge {
                        edge: edge.edge_id(),
                        producer_stage: edge.producer_stage(),
                        consumer_stage: edge.consumer_stage(),
                        destination_node: edge.destination_node_id(),
                        delivery: edge.delivery(),
                        producers: edge.producers().into(),
                        destinations: edge.destinations().into(),
                    },
                )
            })
            .collect(),
    };
    start.plan.headers = [(
        node_execution,
        FrozenHeader {
            has_runtime_filter: true,
            material: PayloadRef(NonZeroU64::new(100).unwrap()),
            size: novarocks_attempt::start::OperationSize {
                request: 256,
                reply: 128,
            },
        },
    )]
    .into();

    let records = DiagnosticRecords::new(transport);
    let observer = profile.enable_profile_observation().unwrap();
    let (protocol, _protocol_facts) = AttemptProtocolFactsPublisher::for_diagnostic_metadata(
        plan,
        root,
        &graph
            .tasks
            .iter()
            .map(|task| task.identity())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let diagnostics = AttemptDiagnosticSources::new(&start, None);
    records.bind(
        clock.clone(),
        diagnostics.clone(),
        [(node_execution, start.plan.headers[&node_execution].material)].into(),
    );
    let sources = start.sources;
    let mut core = <Core as AttemptCore>::new(start).unwrap();
    let mut record =
        PublicationRecord::new(activation, protocol, Some(profile), Some(records.clone()));
    let covered_generation = crate::task_execution::host::adapter::tests::installed_streams(
        &mut core,
        sources,
        original_cut,
        Some(&mut record),
    )[&node_execution];
    let publication = AttemptPublicationOwner::new(record, Some(diagnostics));
    // Bind only passive metadata here; the real Source/HostExit composition is
    // tested separately. Deliberately never poll Backend RecordReady before the
    // Core's actual profile publication below.
    use crate::query_execution::logical_binding::{
        OriginalAttemptObservation, OriginalComputationCutPublisher,
    };
    let observation = OriginalAttemptObservation::new(activation, true, false);
    publication.bind_observation(&observation);
    let unregistered = OriginalAttemptObservation::new(activation, true, false);
    unregistered.bind_publisher(&publication);
    assert!(
        publication
            .register_ready_with(ready, &mut || Err(
                crate::task_execution::host::port::control::PortControlError::Closed
            ))
            .is_err()
    );
    assert_eq!(observation.original_registered_cut(), None);
    publication
        .register_ready_with(ready, &mut || Ok(()))
        .unwrap();
    observation.notify_cut_registered();
    assert_eq!(observation.original_registered_cut(), Some(ready));

    let mut sequence = 0;
    let mut step = |core: &mut Core, now, source, input| {
        sequence += 1;
        let input_id = AttemptInputId(NonZeroU64::new(sequence).unwrap());
        core.handle(
            now,
            AttemptInputClaim {
                source,
                input: input_id,
                backend_cut: Some(AttemptSourceCut {
                    source: sources.backend_source,
                    tail: None,
                }),
                selected_cut: Some(AttemptSourceCut {
                    source: sources.observation,
                    tail: (source == sources.observation).then_some(input_id),
                }),
            },
            input,
        )
        .unwrap()
    };
    let mut observed = step(
        &mut core,
        clock.now(),
        sources.observation,
        AttemptInput::Executor(ExecutorFact::Observations(
            ObservationBatch::new(
                statuses
                    .iter()
                    .cloned()
                    .map(ObservationFact::Status)
                    .chain([root, stopped_sibling].into_iter().map(|task| {
                        ObservationFact::FinalCounters(TaskFinalCounters::actual_stopped(
                            task,
                            TaskStopVersion::FIRST,
                            TaskExecutionCounters::no_work(),
                        ))
                    }))
                    .map(|fact| ReceivedObservation {
                        node_execution,
                        generation: covered_generation,
                        received_at: original_cut,
                        opening: ObservationOpening {
                            started_at: original_cut,
                            opened_at: Some(original_cut),
                        },
                        event: ObservationEvent::Fact {
                            source_revision: None,
                            fact,
                        },
                    })
                    .collect(),
            )
            .unwrap(),
        )),
    );
    for _ in 0..32 {
        if !observed.effects.is_empty() {
            let effect = observed.effects.remove(0);
            match effect.body {
                EffectBody::Publish(value) => {
                    let (input, error) = publication.publish(effect.id, &value).await;
                    assert!(error.is_none());
                    let next = step(&mut core, clock.now(), sources.publication, input);
                    observed.selection = next.selection;
                    observed.effects.extend(next.effects);
                    continue;
                }
                EffectBody::Port(original) => {
                    assert_eq!(original.activation, activation);
                    assert_eq!(original.action, effect.id);
                    let AttemptToLogicalBody::RootStatus(projected) = original.body else {
                        panic!(
                            "the independent AP startup only publishes its original root status"
                        );
                    };
                    assert_eq!(
                        &projected.status,
                        statuses
                            .iter()
                            .find(|status| status.identity() == root)
                            .unwrap()
                    );
                    assert_eq!(
                        projected.failure,
                        novarocks_coordination_types::AttemptRootFailure::None
                    );
                    // This independent AP component consumes the passive receipt
                    // for its exact output. The live Source above already supplied
                    // genuine Ready; this is no second LP handoff or Ready proof.
                    observed = step(
                        &mut core,
                        clock.now(),
                        sources.publication,
                        AttemptInput::Executor(ExecutorFact::PublicationApplied {
                            effect: effect.id,
                            result: Ok(PublicationApplied::RootStatus),
                        }),
                    );
                    continue;
                }
                EffectBody::ReleaseCreationPayload { .. }
                | EffectBody::CloseSubscription { .. } => {
                    continue;
                }
                other => panic!("unexpected startup effect {other:?}"),
            }
        }
        if observed.selection == InputSelection::Prefer(sources.backend_source) {
            break;
        }
        assert!(matches!(observed.selection, InputSelection::Only(source)
            if source == sources.actor || source == sources.observation));
        observed = step(&mut core, clock.now(), sources.actor, AttemptInput::Timer);
    }
    assert_eq!(
        observed.selection,
        InputSelection::Prefer(sources.backend_source)
    );

    let ready_projection = AttemptComputationCut {
        activation: ready.activation(),
        root: ready.root(),
        cut: ready.cut(),
        diagnostic_deadline: ready.diagnostic_deadline(),
        convergence_deadline: ready.convergence_deadline(),
        end: ready.end(),
    };
    let converge = |remote_deadline| {
        AttemptInput::Port(LogicalToAttempt {
            activation,
            body: LogicalToAttemptBody::BeginConvergence {
                mode: AttemptConvergenceMode::Normal,
                remote_deadline,
                computation_ready: Some(ready_projection),
                retain_diagnostics: true,
            },
        })
    };
    let mut convergence = step(
        &mut core,
        clock.now(),
        sources.actor,
        converge(ready.convergence_deadline()),
    );
    let mut next = 0;
    while next < convergence.effects.len() {
        let effect = &convergence.effects[next];
        if let EffectBody::Publish(value) = &effect.body {
            let (input, error) = publication.publish(effect.id, value).await;
            assert!(error.is_none());
            convergence
                .effects
                .extend(step(&mut core, clock.now(), sources.publication, input).effects);
        }
        next += 1;
    }
    let read_index = convergence
        .effects
        .iter()
        .position(|effect| matches!(effect.body, EffectBody::CollectDiagnostics { .. }))
        .expect("original diagnostic read");
    let read = convergence.effects.remove(read_index);
    let EffectBody::CollectDiagnostics {
        request,
        task,
        stop_version,
        deadline,
    } = read.body
    else {
        panic!("expected the original diagnostic effect");
    };
    assert_eq!((task, stop_version), (root, TaskStopVersion::FIRST));
    assert_eq!(deadline, Some(ready.diagnostic_deadline()));
    let effect_id = read.id;
    let read = AttemptEffectEnvelope::new(AttemptEffect {
        body: EffectBody::CollectDiagnostics {
            request,
            task,
            stop_version,
            deadline,
        },
        ..read
    });

    let Some(AttemptEffect {
        body:
            EffectBody::ObserveProcess {
                request: process_request,
                node_execution: process_node_execution,
            },
        ..
    }) = convergence
        .effects
        .into_iter()
        .find(|effect| matches!(effect.body, EffectBody::ObserveProcess { .. }))
    else {
        panic!("the issued header requires original remote evidence");
    };
    assert_eq!(process_node_execution, node_execution);
    assert_eq!(core.next_deadline(), Some(ready.diagnostic_deadline()));

    let ledger = RuntimeLedger::new(ResourceVector::default());
    let scope = ledger.open_scope_next(None, generation()).unwrap();
    let (mut parent, mut payer) = scope
        .reserve_next(
            generation(),
            ReservationResources::work_only(),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    parent.start().unwrap();
    let inbox = WithdrawalInbox::with_commands(&scope, [(read.clone(), None)], [16; 4]);
    let mut pump = AttemptPumpSource::bind(
        inbox.runtime(),
        inbox.registration(),
        inbox.source(),
        &parent,
        &payer,
        ConsumerId::new(1).unwrap(),
        None,
        Some(records.clone()),
        None,
    )
    .unwrap();
    let position = pump.prepay(&read).unwrap().unwrap();
    let ticket = inbox.command(&parent, effect_id);
    let input = ticket.input;
    let handle = tokio::runtime::Handle::current();
    let mut job = pump.bind_job(&ticket, position);
    let mut retirement = TransportRetirements::new(
        inbox.runtime().clone(),
        inbox.registration().clone(),
        handle.clone(),
        pump.capacity(),
    );
    retirement
        .track(read, job.transport.take().unwrap())
        .unwrap_or_else(|_| panic!("same original diagnostic Join"));
    handoff_actor_transport(&handle, job).unwrap_or_else(|_| panic!("original diagnostic handoff"));
    inbox
        .runtime()
        .effect_completed(ticket)
        .unwrap_or_else(|_| panic!("original handoff receipt"));
    inbox
        .runtime()
        .retire_input(inbox.registration().actor(), input)
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), polled.notified())
        .await
        .unwrap();

    let drive_host =
        |pump: &mut AttemptPumpSource, retirement: &mut TransportRetirements, closing| {
            while let Some(turn) = inbox.runtime().claim_host_actor() {
                let transport = retirement.progress(&turn, 1, |effect, event| {
                    pump.transport_event(effect, event)
                        .unwrap_or_else(|value| std::panic::resume_unwind(value))
                });
                let pump = pump.progress(false, closing, closing, 1, true, drop);
                turn.release(transport.more || pump.more).unwrap();
            }
        };
    drive_host(&mut pump, &mut retirement, false);
    inbox.assert_no_result();

    clock.advance(diagnostic_budget - Duration::from_nanos(1));
    let later_remote = ready
        .convergence_deadline()
        .saturating_add(Duration::from_secs(300));
    let reentry = step(
        &mut core,
        clock.now(),
        sources.actor,
        converge(later_remote),
    );
    assert!(
        !reentry
            .effects
            .iter()
            .any(|effect| matches!(effect.body, EffectBody::CollectDiagnostics { .. }))
    );
    let before = step(&mut core, clock.now(), sources.actor, AttemptInput::Timer);
    assert!(!before.effects.iter().any(|effect| matches!(
        effect.body,
        EffectBody::Publish(Publication::Diagnostics(_))
    )));
    assert!(observer.current(ready).unwrap().is_none());
    assert_eq!(core.next_deadline(), Some(ready.diagnostic_deadline()));
    clock.advance(Duration::from_nanos(1));

    let selected = step(&mut core, clock.now(), sources.actor, AttemptInput::Timer);
    let Some(AttemptEffect {
        id: publication_effect,
        body: EffectBody::Publish(value @ Publication::Diagnostics(_)),
        ..
    }) = selected.effects.into_iter().find(|effect| {
        matches!(
            effect.body,
            EffectBody::Publish(Publication::Diagnostics(_))
        )
    })
    else {
        panic!("Core did not select the original Ready deadline");
    };
    let (published, error) = publication.publish(publication_effect, &value).await;
    assert!(error.is_none());
    assert!(matches!(&published,
        AttemptInput::Executor(ExecutorFact::PublicationApplied { effect, result: Ok(PublicationApplied::Diagnostics) })
            if *effect == publication_effect));
    let original_publisher = Arc::downgrade(&publication);
    drop(publication);
    assert!(original_publisher.upgrade().is_none());
    // First-poll the late Backend confirmation only after actual profile
    // publication and the original rich publisher's destruction.
    observation.register_cut(ready).unwrap();
    assert!(unregistered.register_cut(ready).is_err());
    let foreign =
        novarocks_query::api::ComputationReadyToken::from_runtime_cut(AttemptComputationCut {
            activation: ready.activation(),
            root: ready.root(),
            cut: ready.cut().saturating_add(Duration::from_nanos(1)),
            diagnostic_deadline: ready.diagnostic_deadline(),
            convergence_deadline: ready.convergence_deadline(),
            end: ready.end(),
        });
    assert!(observation.register_cut(foreign).is_err());
    assert_eq!(observation.original_registered_cut(), Some(ready));
    let after_publication = step(&mut core, clock.now(), sources.publication, published);
    assert!(after_publication.effects.iter().any(|effect|matches!(&effect.body,EffectBody::Port(port) if matches!(port.body,AttemptToLogicalBody::DiagnosticsPublished))));
    let snapshot = observer
        .current(ready)
        .unwrap()
        .expect("the original snapshot is visible before either reply");
    assert_eq!(snapshot.ready, ready);
    assert_eq!(snapshot.selected_at, ready.diagnostic_deadline());
    assert_eq!(
        snapshot.closure,
        ProfileDiagnosticClosure::ObservationDeadline
    );
    assert_eq!(snapshot.fragments.as_ref(), expected_fragments.as_slice());
    assert!(!snapshot.runtime_filters.is_complete());
    assert!(snapshot.runtime_filters.contributions().is_empty());
    assert_eq!(snapshot.tasks.len(), 3);
    for (expected_task, expected_missing) in [
        (root, ProfileDiagnosticMissing::ReadPending),
        (stopped_sibling, ProfileDiagnosticMissing::NotRead),
        (
            status_only_sibling,
            ProfileDiagnosticMissing::TaskNotTerminal,
        ),
    ] {
        assert!(
            snapshot.tasks.iter().any(|(identity, fact)| {
                *identity == expected_task
                    && matches!(fact, ProfileTaskDiagnostic::Missing(missing) if *missing == expected_missing)
            }),
            "expected {expected_missing:?} for {expected_task:?}"
        );
    }
    assert_eq!(exited.load(Ordering::SeqCst), 0);
    assert!(!retirement.is_empty());
    drive_host(&mut pump, &mut retirement, false);
    inbox.assert_no_result();

    let mut remote = step(
        &mut core,
        clock.now(),
        sources.process,
        AttemptInput::Executor(ExecutorFact::ProcessSnapshot {
            request: process_request,
            node_execution,
            sampled_at: clock.now(),
            observation: MembershipObservation::ExactReplacement(
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
        }),
    );
    let mut remote_reported = false;
    for _ in 0..16 {
        for effect in remote.effects.drain(..) {
            if matches!(
                effect.body,
                EffectBody::CloseSubscription { .. } | EffectBody::Withdraw { .. }
            ) {
                continue;
            }
            if let EffectBody::Publish(novarocks_attempt::effect::Publication::Counter(
                novarocks_coordination_types::CounterObservation::Unavailable(unavailable),
            )) = &effect.body
            {
                assert_eq!(
                    unavailable.worker_process_id(),
                    node_execution.worker_process_id()
                );
                continue;
            }
            let EffectBody::Port(port) = effect.body else {
                panic!(
                    "local convergence cannot close before the original diagnostic read: {:?}",
                    effect.body
                );
            };
            assert!(matches!(
                port.body,
                AttemptToLogicalBody::ConvergenceProgress {
                    local_exited: false,
                    closure: Some(_),
                    ..
                }
            ));
            remote_reported = true;
        }
        if remote.selection == InputSelection::Prefer(sources.backend_source) {
            break;
        }
        remote = step(&mut core, clock.now(), sources.actor, AttemptInput::Timer);
    }
    assert!(remote_reported);
    assert_eq!(
        remote.selection,
        InputSelection::Prefer(sources.backend_source)
    );
    assert_eq!(exited.load(Ordering::SeqCst), 0);

    let status = statuses
        .into_iter()
        .find(|status| status.identity() == task)
        .unwrap();
    let original = Arc::new(
        FinalTaskInfo::try_new(
            FinalTaskInfoKey::new(status.identity(), stop_version),
            Vec::new(),
            false,
        )
        .unwrap(),
    );
    let address = std::ptr::from_ref(original.as_ref()) as usize;
    send.send(original).unwrap();
    let (actual_exit, late_result) = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            drive_host(&mut pump, &mut retirement, false);
            if let Some((result_input, late_result)) = inbox.try_commit_next() {
                let (exit_input, actual_exit) =
                    inbox.try_commit_next().expect("original causal successor");
                for input in [exit_input, result_input] {
                    inbox
                        .runtime()
                        .retire_input(inbox.registration().actor(), input)
                        .unwrap();
                }
                break (actual_exit, late_result);
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(exited.load(Ordering::SeqCst), 1);
    assert!(matches!(&actual_exit, ExecutorFact::ActualExit { effect } if *effect == effect_id));
    let late = step(
        &mut core,
        clock.now(),
        sources.transport,
        AttemptInput::Executor(late_result),
    );
    assert!(late.diagnostic_failure.is_none());
    let Some(AttemptEffect {
        body:
            EffectBody::DisposeDiagnosticInfo {
                request: original_request,
                task: original_task,
                information,
            },
        ..
    }) = late
        .effects
        .into_iter()
        .find(|effect| matches!(effect.body, EffectBody::DisposeDiagnosticInfo { .. }))
    else {
        panic!("late original final-info must return to its disposal owner");
    };
    assert_eq!((original_request, original_task), (request, task));
    assert_eq!(information, FinalTaskInfoRef::new(request, task));
    let retired_read = step(
        &mut core,
        clock.now(),
        sources.transport,
        AttemptInput::Executor(actual_exit),
    );
    assert!(retired_read.diagnostic_failure.is_none());
    let disposed = records.discard_information(information).unwrap().unwrap();
    assert_eq!(std::ptr::from_ref(disposed.as_ref()) as usize, address);
    drop(disposed);
    assert!(Arc::ptr_eq(
        &snapshot,
        &observer.current(ready).unwrap().unwrap()
    ));

    inbox
        .runtime()
        .notify_host_actor(inbox.registration())
        .unwrap();
    drive_host(&mut pump, &mut retirement, true);
    assert!(retirement.is_empty() && pump.is_drained());
    parent.body_exited().unwrap();
    parent.captures_exited().unwrap();
    payer.finish().unwrap();
    scope.close_external().unwrap();
    ledger.reap_scope_ready(scope.id(), 32).unwrap();
    assert!(scope.join_ready().unwrap());
    inbox
        .runtime()
        .close_actor_admission(inbox.registration().actor())
        .unwrap();
    while let Some(turn) = inbox.runtime().claim_host_actor() {
        turn.release(false).unwrap();
    }
    inbox
        .runtime()
        .seal_actor(inbox.registration().actor())
        .unwrap();
    inbox.finish();
    ledger.remove_scope(scope.id()).unwrap();
    assert!(ledger.is_empty());

    drop((
        snapshot,
        observer,
        unregistered,
        observation,
        records,
        pump,
        retirement,
    ));
    let mut exit = receiving
        .take_exit_observer()
        .or_else(|| logical.exit.take())
        .expect("same original logical exit observer");
    drop((received, receiving));
    let receipt = drive_original_diagnostic_fixture(
        &mut fixture,
        clock.as_ref(),
        true,
        std::future::poll_fn(|cx| exit.poll_exit(cx)),
    )
    .await
    .unwrap();
    assert!(*installed.fixture_exit.observe_actual_exit().borrow());
    assert_eq!(peer.single_root_result_progress(), (true, 1));
    drop((receipt, exit, installed, logical, output, window, capacity));
    drive_original_diagnostic_fixture(
        &mut fixture,
        clock.as_ref(),
        true,
        supervisor.shutdown_until(Instant::now() + Duration::from_secs(5)),
    )
    .await
    .unwrap();
    drop(supervisor);
    process.close_original_host_registration_for_fixture();
    fixture.finish().await;
    drop(fixture);
    original_business.release();
    tokio::time::timeout(Duration::from_secs(5), original_scope.wait_released())
        .await
        .unwrap();
    drop(original_scope);
    workload.close_admission();
    assert!(workload.shutdown().is_ok());
    let until = Instant::now() + Duration::from_secs(5);
    data.drain_original_apply_until(until).await.unwrap();
    data.drain_rpc_outgoing_until(until).await.unwrap();
    assert!(peer.settle().await);
    assert!(process.original_registries_empty_for_fixture());
}

struct NodeExecutionTransport {
    original: NodeExecutionRef,
    read: Mutex<Option<FinalNodeExecutionInfoRead>>,
    requested: std::sync::atomic::AtomicUsize,
}
impl TaskResultTransport for NodeExecutionTransport {
    fn final_node_execution_info(
        &self,
        original: NodeExecutionRef,
        _: tokio::time::Instant,
    ) -> futures::future::BoxFuture<'_, Result<FinalNodeExecutionInfoRead, String>> {
        assert_eq!(original, self.original);
        self.requested
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let reply = self.read.lock().unwrap().take();
        Box::pin(async move {
            match reply {
                Some(reply) => Ok(reply),
                None => std::future::pending().await,
            }
        })
    }
    fn final_task_info(
        &self,
        _: FinalTaskInfoKey,
    ) -> futures::future::BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
        panic!("a node execution read must not use a Task address")
    }
}

#[tokio::test]
async fn original_node_execution_read_shares_only_the_exact_diagnostic_alias_after_stream_exit() {
    use crate::query_execution::lifecycle_diagnostics::RuntimeFilterTerminalRollupSnapshot;
    use crate::task_execution::host::{
        adapter::tests::start,
        publication::{
            AttemptDiagnosticSources, DiagnosticPayloadAddress, OriginalDiagnosticPayload,
            OriginalDiagnosticRecords,
        },
    };
    use novarocks_attempt::{effect::PumpKind, publication::RuntimeFilterDiagnostic};
    use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
    use novarocks_proto::novarocks::QueryTerminalProfileContributionTelemetry as RawTelemetry;
    use novarocks_rpc_codec::lifecycle::terminal::CanonicalTerminalTelemetry;
    use std::sync::OnceLock;
    use std::time::Duration;

    #[derive(Debug)]
    struct OriginalTelemetry(RawTelemetry);
    impl CanonicalTerminalTelemetry for OriginalTelemetry {
        fn terminal_telemetry(&self, ordinal: usize) -> &RawTelemetry {
            assert_eq!(ordinal, 0);
            &self.0
        }

        fn release_alias(self: Arc<Self>) {
            drop(self);
        }
    }

    let mut start = start();
    start.activation.policy.retain_diagnostics = true;
    start.observe_lifecycle_diagnostics = true;
    let split_ref = PayloadRef(NonZeroU64::new(11).unwrap());
    start.plan.pumps = Box::new([(split_ref, PumpKind::SplitAssignment)]);
    let part = *start.plan.headers.first_key_value().unwrap().0;
    let profile = Arc::new(OnceLock::new());
    let sources = AttemptDiagnosticSources::new(&start, Some((split_ref, profile.clone())));
    start.activation.policy.retain_diagnostics = false;
    let lifecycle = AttemptDiagnosticSources::new(&start, Some((split_ref, profile.clone())));
    let binding = sources.binding();
    assert_eq!(binding.activation, start.activation.identity);
    assert_eq!(binding.root, start.plan.graph.root);
    assert_eq!(binding.node_executions, &[part]);
    assert_eq!(
        binding.fragments,
        &[(
            binding.root,
            start.plan.graph.tasks[&binding.root.task_id()].fragment_id
        )]
    );
    assert!(
        sources
            .payload(DiagnosticPayloadAddress::SplitProfile(split_ref))
            .is_none()
    );
    let original_profile = SplitSourceProfile {
        files_considered: 23,
        ..SplitSourceProfile::default()
    };
    profile.set(original_profile).unwrap();
    assert!(matches!(
        sources.payload(DiagnosticPayloadAddress::SplitProfile(split_ref)),
        Some(OriginalDiagnosticPayload::SplitProfile { activation, root, profile })
            if activation == binding.activation && root == binding.root && profile == original_profile
    ));

    let earlier_ref = PayloadRef(NonZeroU64::new(17).unwrap());
    let later_ref = PayloadRef(NonZeroU64::new(19).unwrap());
    let mut telemetry = crate::fixtures::facts::fixture_runtime_filter_contribution();
    let original = Arc::new(OriginalTelemetry(telemetry.as_proto().clone()));
    let backing: Arc<dyn CanonicalTerminalTelemetry> = original.clone();
    telemetry.bind_canonical_owner(Arc::downgrade(&backing), 0);
    drop(backing);

    let lookup = |reference| DiagnosticPayloadAddress::RuntimeFilter {
        backend: part.worker_process_id(),
        reference,
    };
    assert!(sources.payload(lookup(earlier_ref)).is_none());
    assert!(
        lifecycle
            .node_execution_report(part, later_ref)
            .unwrap()
            .record(&telemetry)
    );
    assert!(lifecycle.payload(lookup(later_ref)).is_none());
    assert!(lifecycle.take_node_execution_records().is_none());
    let transport = Arc::new(NodeExecutionTransport {
        original: part,
        read: Mutex::new(Some(FinalNodeExecutionInfoRead::Available(telemetry))),
        requested: Default::default(),
    });
    let records = DiagnosticRecords::new(transport.clone());
    records.bind(
        Arc::new(crate::task_execution::clock::ManualClock::new()),
        sources.clone(),
        [(part, later_ref)].into(),
    );
    let fact = records
        .run_node_execution_read(
            request(17),
            part,
            MonotonicInstant::from_origin(Duration::from_secs(1)),
            HostFailureRef(earlier_ref.0),
        )
        .await
        .unwrap();
    assert!(
        matches!(fact,ExecutorFact::NodeExecutionInfoFinished{node_execution,request:r,result:Ok(value)} if node_execution==part&&r==request(17)&&value==later_ref)
    );
    assert_eq!(
        transport
            .requested
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    let Some(OriginalDiagnosticPayload::RuntimeFilter {
        telemetry: retained,
        ..
    }) = sources.payload(lookup(later_ref))
    else {
        panic!("expected selected diagnostic alias")
    };
    assert!(std::ptr::eq(retained.as_proto(), &original.0));
    assert!(sources.payload(lookup(earlier_ref)).is_none());
    assert!(
        !sources
            .node_execution_report(part, earlier_ref)
            .unwrap()
            .record(&retained)
    );
    assert_eq!(Arc::strong_count(&original), 3);
    sources.publication_complete();
    assert!(sources.payload(lookup(later_ref)).is_none());
    assert_eq!(Arc::strong_count(&original), 2);
    drop(retained);
    assert_eq!(Arc::strong_count(&original), 1);
    let selection = RuntimeFilterDiagnostic {
        complete: true,
        contributions: vec![(part.worker_process_id(), later_ref.0)],
    };
    let Some(RuntimeFilterTerminalRollupSnapshot::Available(rollup)) =
        sources.take_lifecycle_rollup(Some(&selection))
    else {
        panic!("the opt-in lifecycle projection no longer needs the canonical reply");
    };
    assert_eq!(rollup.participants.len(), 1);
    assert_eq!(
        rollup.participants[0].participant.process_id,
        part.worker_process_id()
    );
    assert_eq!(
        lifecycle.take_lifecycle_rollup(Some(&selection)),
        Some(RuntimeFilterTerminalRollupSnapshot::Available(rollup))
    );
    assert!(sources.take_lifecycle_rollup(Some(&selection)).is_none());
}
#[tokio::test]
async fn node_execution_short_read_observes_its_own_deadline_failure_and_unavailable_outcome() {
    use novarocks_execution_types::OperationOutcome;
    use std::time::Duration;
    let mut start = crate::task_execution::host::adapter::tests::start();
    start.activation.policy.retain_diagnostics = true;
    let part = *start.plan.headers.keys().next().unwrap();
    let original = start.plan.headers[&part].material;
    let sources = AttemptDiagnosticSources::new(&start, None);
    let transport = Arc::new(NodeExecutionTransport {
        original: part,
        read: Mutex::new(Some(FinalNodeExecutionInfoRead::Unavailable(
            OperationOutcome::Gone,
        ))),
        requested: Default::default(),
    });
    let records = DiagnosticRecords::new(transport.clone());
    records.bind(
        Arc::new(crate::task_execution::clock::ManualClock::new()),
        sources,
        [(part, original)].into(),
    );
    let deadline = MonotonicInstant::from_origin(Duration::from_secs(1));
    let failure = HostFailureRef(NonZeroU64::new(37).unwrap());
    let expired = records
        .run_node_execution_read(request(1), part, MonotonicInstant::ORIGIN, failure)
        .await
        .unwrap();
    assert!(
        matches!(expired,ExecutorFact::NodeExecutionInfoFinished{result:Err(DiagnosticReadFailure::Failed(exact)),..} if exact==failure)
    );
    assert_eq!(
        transport
            .requested
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    let unavailable = records
        .run_node_execution_read(request(2), part, deadline, failure)
        .await
        .unwrap();
    assert!(matches!(
        unavailable,
        ExecutorFact::NodeExecutionInfoFinished {
            result: Err(DiagnosticReadFailure::Unavailable(OperationOutcome::Gone)),
            ..
        }
    ));
    let mut pending =
        Box::pin(records.run_node_execution_read(request(3), part, deadline, failure));
    assert!(futures::poll!(pending.as_mut()).is_pending());
    drop(pending);
    assert_eq!(
        transport
            .requested
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    assert_eq!(Arc::strong_count(&records), 1);
    assert_eq!(records.failures.lock().unwrap().len(), 1);
}

#[test]
fn runtime_filter_missing_or_duplicate_contributions_cannot_supply_a_complete_rollup() {
    use crate::query_execution::lifecycle_diagnostics::{
        RuntimeFilterTerminalRollupSnapshot, RuntimeFilterTerminalRollupUnavailable,
    };
    use crate::task_execution::host::{
        adapter::tests::start, publication::AttemptDiagnosticSources,
    };
    use novarocks_attempt::publication::RuntimeFilterDiagnostic;
    let mut start = start();
    start.observe_lifecycle_diagnostics = true;
    let node = *start.plan.headers.first_key_value().unwrap().0;
    let reference = PayloadRef(NonZeroU64::new(19).unwrap());
    let entry = (node.worker_process_id(), reference.0);
    for (recorded, complete, contributions) in [
        (false, true, vec![entry]),
        (true, true, vec![entry, entry]),
        (true, false, vec![]),
    ] {
        let source = AttemptDiagnosticSources::new(&start, None);
        if recorded {
            let telemetry = crate::fixtures::facts::fixture_runtime_filter_contribution();
            assert!(
                source
                    .node_execution_report(node, reference)
                    .unwrap()
                    .record(&telemetry)
            );
        }
        let selection = RuntimeFilterDiagnostic {
            complete,
            contributions,
        };
        assert_eq!(
            source.take_lifecycle_rollup(Some(&selection)),
            Some(RuntimeFilterTerminalRollupSnapshot::Unavailable(
                RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete
            ))
        );
        assert!(source.take_lifecycle_rollup(Some(&selection)).is_none());
    }
}
