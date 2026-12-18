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

//! These models run the production mutex/claim/report algorithms with at most
//! two preemptions. They target the named boundaries; they are not a proof of
//! arbitrary scheduling or host I/O behavior.

use loom::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
};
use novarocks_control_runtime::{
    actor::{Actor, ActorConfig, ActorStep},
    actor_turn::ActorRuntime,
    completion::ReportSlot,
    transaction::{RuntimeError, RuntimeLedger},
};
use novarocks_control_runtime_core::{
    capacity::{ReservationRequest, ReservationResources, ResourceVector},
    completion::{CompletionError, ConsumerKind},
    identity::*,
    mailbox::{InputClass, InputEnvelope},
    owned_storage::OwnedSlotNeed,
    scope::{WorkAdmission, WorkKind},
};
fn model(f: impl Fn() + Send + Sync + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(2);
    builder.max_branches = 20_000;
    builder.check(f);
}
fn sid(n: u64) -> ScopeId {
    ScopeId::new(n).unwrap()
}
fn wid(n: u64) -> WorkId {
    WorkId::new(n).unwrap()
}
fn aid(n: u64) -> ActorId {
    ActorId::new(n).unwrap()
}
fn generation() -> Generation {
    Generation::new(1).unwrap()
}
fn resources(n: u64) -> ResourceVector {
    ResourceVector::new([
        (DimensionId::new(1).unwrap(), n),
        (DimensionId::new(2).unwrap(), n),
    ])
    .unwrap()
}
fn work_resources(n: u64) -> ReservationResources {
    ReservationResources::for_work(resources(n))
}
fn report_resources(n: u64) -> ReservationResources {
    ReservationResources::new(
        resources(n),
        OwnedSlotNeed {
            completions: 1,
            ..OwnedSlotNeed::work_only()
        },
    )
}
fn request(scope_index: u64) -> ReservationRequest {
    ReservationRequest {
        id: ReservationId::new(scope_index).unwrap(),
        generation: generation(),
        guard: wid(1),
        kind: WorkKind::Business,
        resources: work_resources(1),
        admission: WorkAdmission::External,
    }
}
#[test]
fn multi_dimension_competition_is_atomic_with_two_preemptions() {
    model(|| {
        let ledger = RuntimeLedger::new(resources(1));
        let first = ledger.open_scope(sid(1), None, generation()).unwrap();
        let second = ledger.open_scope(sid(2), None, generation()).unwrap();
        let one = thread::spawn(move || {
            first
                .reserve(request(1))
                .and_then(|guard| guard.bind(WorkKind::Business))
                .ok()
        });
        let two = thread::spawn(move || {
            second
                .reserve(request(2))
                .and_then(|guard| guard.bind(WorkKind::Business))
                .ok()
        });
        let values = [one.join().unwrap(), two.join().unwrap()];
        assert_eq!(values.iter().filter(|v| v.is_some()).count(), 1);
        assert_eq!(ledger.used(DimensionId::new(1).unwrap()), 1);
        assert_eq!(ledger.used(DimensionId::new(2).unwrap()), 1);
        for (mut work, mut bundle) in values.into_iter().flatten() {
            work.body_exited().unwrap();
            work.captures_exited().unwrap();
            bundle.release_quota(&resources(1)).unwrap();
            bundle.finish().unwrap();
        }
        ledger.reap_ready(2).unwrap();
        assert_eq!(ledger.used(DimensionId::new(1).unwrap()), 0);
    });
}
#[test]
fn close_and_reserve_have_one_order_with_two_preemptions() {
    model(|| {
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope(sid(1), None, generation()).unwrap();
        let closer = scope.clone();
        let reserver = scope.clone();
        let close = thread::spawn(move || closer.close_external().unwrap());
        let reserve = thread::spawn(move || {
            reserver
                .reserve(request(1))
                .and_then(|guard| guard.bind(WorkKind::Business))
                .ok()
        });
        close.join().unwrap();
        if let Some((mut work, mut bundle)) = reserve.join().unwrap() {
            assert!(!scope.snapshot().unwrap().join_ready);
            work.start().unwrap();
            work.body_exited().unwrap();
            work.captures_exited().unwrap();
            bundle.release_quota(&resources(1)).unwrap();
            bundle.finish().unwrap();
        }
        ledger.reap_ready(4).unwrap();
        assert!(scope.snapshot().unwrap().retirement_ready);
    });
}
#[test]
fn report_publication_and_last_capture_are_distinct_with_two_preemptions() {
    model(|| {
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope(sid(1), None, generation()).unwrap();
        let mut paid = request(1);
        paid.resources = report_resources(0);
        let (mut work, mut bundle) = scope
            .reserve(paid)
            .unwrap()
            .bind(WorkKind::Business)
            .unwrap();
        let consumer = ConsumerId::new(1).unwrap();
        let report = ReportSlot::reserve(
            &mut bundle,
            SlotId::new(1).unwrap(),
            generation(),
            1,
            [(consumer, ConsumerKind::Observer)],
        )
        .unwrap();
        let payload = Arc::new(AtomicUsize::new(0));
        let captured = Arc::new(AtomicBool::new(false));
        let consumed = Arc::new(AtomicBool::new(false));
        let producer_report = report.clone();
        let producer_payload = payload.clone();
        let producer_captured = captured.clone();
        let producer = thread::spawn(move || {
            producer_payload.store(7, Ordering::Relaxed);
            producer_report.fill().unwrap();
            producer_report.body_exited().unwrap();
            thread::yield_now();
            producer_captured.store(true, Ordering::Relaxed);
            producer_report.captures_exited().unwrap();
            work.body_exited().unwrap();
            work.captures_exited().unwrap();
        });
        let reader_report = report.clone();
        let reader_payload = payload.clone();
        let reader_captured = captured.clone();
        let reader_consumed = consumed.clone();
        let reader = thread::spawn(move || match reader_report.consume(consumer) {
            Ok(()) => {
                assert_eq!(reader_payload.load(Ordering::Relaxed), 7);
                reader_consumed.store(true, Ordering::Relaxed);
                if reader_report.try_retire().unwrap() {
                    assert!(reader_captured.load(Ordering::Relaxed));
                }
            }
            Err(RuntimeError::Completion(CompletionError::NotFilled)) => {}
            Err(error) => panic!("unexpected report failure: {error}"),
        });
        producer.join().unwrap();
        reader.join().unwrap();
        if !consumed.load(Ordering::Relaxed) {
            report.consume(consumer).unwrap();
        }
        if scope.snapshot().unwrap().storage != 0 {
            assert!(report.try_retire().unwrap());
        }
        bundle.release_quota(&resources(0)).unwrap();
        bundle.finish().unwrap();
        scope.close_external().unwrap();
        ledger.reap_ready(4).unwrap();
        assert!(scope.snapshot().unwrap().retirement_ready);
    });
}
struct Counter {
    seen: Vec<u64>,
}
impl Actor for Counter {
    type Input = u64;
    type Effect = ();
    fn timer_input(now: Tick) -> u64 {
        now.0
    }
    fn handle(
        &mut self,
        _now: Tick,
        _input: InputEnvelope,
        value: u64,
        _step: &mut ActorStep<'_, ()>,
    ) {
        self.seen.push(value);
    }
    fn next_deadline(&self) -> Option<Tick> {
        None
    }
    fn owner_failed(
        _scope: ScopeId,
        _generation: Generation,
        _input: InputEnvelope,
        _step: &mut ActorStep<'_, ()>,
    ) {
    }
}
#[test]
fn enqueue_racing_claim_release_cannot_lose_readiness_with_two_preemptions() {
    model(|| {
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope(sid(1), None, generation()).unwrap();
        let runtime = ActorRuntime::new();
        let config = ActorConfig {
            mailbox: [4; 4],
            max_batches: 4,
            max_effects_per_step: 1,
            max_dependencies_per_effect: 0,
            turn_budget: 8,
            max_step_work: 1,
        };
        runtime
            .register(
                aid(1),
                scope.clone(),
                SlotId::new(1).unwrap(),
                Counter { seen: vec![] },
                config,
            )
            .unwrap_or_else(|_| panic!("register pure actor"));
        let first = runtime
            .reserve_input(aid(1), aid(2), InputClass::Ordinary)
            .unwrap()
            .fill(1)
            .unwrap();
        let second = runtime
            .reserve_input(aid(1), aid(2), InputClass::Ordinary)
            .unwrap();
        let second_id = second.id();
        let poll_runtime = runtime.clone();
        let poller = thread::spawn(move || poll_runtime.poll_one(Tick(1)).unwrap());
        let writer = thread::spawn(move || second.fill(2).unwrap());
        poller.join().unwrap();
        writer.join().unwrap();
        for _ in 0..3 {
            runtime.poll_one(Tick(2)).unwrap();
        }
        assert_eq!(runtime.snapshot(aid(1)).unwrap().batches, 2);
        runtime.retire_input(aid(1), first).unwrap();
        runtime.retire_input(aid(1), second_id).unwrap();
        scope.close_external().unwrap();
        while let Some(original_host_turn) = runtime.claim_host_actor() {
            original_host_turn.release(false).unwrap();
        }
        assert_eq!(runtime.remove_actor(aid(1)).unwrap().seen, vec![1, 2]);
        ledger.remove_scope(sid(1)).unwrap();
    });
}

#[test]
fn capacity_release_report_cannot_precede_its_release_with_two_preemptions() {
    model(|| {
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope(sid(1), None, generation()).unwrap();
        let mut paid = request(1);
        paid.resources = report_resources(1);
        let (mut work, mut bundle) = scope
            .reserve(paid)
            .unwrap()
            .bind(WorkKind::Business)
            .unwrap();
        let consumer = ConsumerId::new(1).unwrap();
        let report = ReportSlot::reserve(
            &mut bundle,
            SlotId::new(1).unwrap(),
            generation(),
            1,
            [(consumer, ConsumerKind::Observer)],
        )
        .unwrap();
        let producer_report = report.clone();
        let release = thread::spawn(move || {
            bundle
                .release_quota_with_report(&resources(1), &producer_report)
                .unwrap();
            bundle
        });
        let reader_report = report.clone();
        let reader_ledger = ledger.clone();
        let consumed = Arc::new(AtomicBool::new(false));
        let reader_consumed = consumed.clone();
        let read = thread::spawn(move || match reader_report.consume(consumer) {
            Ok(()) => {
                assert_eq!(reader_ledger.used(DimensionId::new(1).unwrap()), 0);
                reader_consumed.store(true, Ordering::Relaxed);
            }
            Err(RuntimeError::Completion(CompletionError::NotFilled)) => {}
            Err(error) => panic!("unexpected release report failure: {error}"),
        });
        let mut bundle = release.join().unwrap();
        read.join().unwrap();
        if !consumed.load(Ordering::Relaxed) {
            report.consume(consumer).unwrap();
        }
        work.body_exited().unwrap();
        work.captures_exited().unwrap();
        report.body_exited().unwrap();
        report.captures_exited().unwrap();
        assert!(report.try_retire().unwrap());
        bundle.finish().unwrap();
        scope.close_external().unwrap();
        ledger.reap_ready(1).unwrap();
        assert!(scope.snapshot().unwrap().retirement_ready);
    });
}

struct SnapshotActor {
    work: ScopedWorkRef,
}
impl Actor for SnapshotActor {
    type Input = ();
    type Effect = ();
    fn timer_input(_now: Tick) {}
    fn handle(
        &mut self,
        _now: Tick,
        _input: InputEnvelope,
        _value: (),
        step: &mut ActorStep<'_, ()>,
    ) {
        step.reserve_effect_batch(2);
        for id in 1..=2 {
            step.effect(
                novarocks_control_runtime_core::effect::EffectDescriptor {
                    id: ActionId::new(id).unwrap(),
                    work: self.work,
                    kind: novarocks_control_runtime_core::effect::EffectKind::Publication,
                    dependencies: vec![],
                },
                (),
            )
            .unwrap();
        }
    }
    fn next_deadline(&self) -> Option<Tick> {
        None
    }
    fn owner_failed(
        _scope: ScopeId,
        _generation: Generation,
        _input: InputEnvelope,
        _step: &mut ActorStep<'_, ()>,
    ) {
    }
}
#[test]
fn snapshot_commit_and_scope_failure_have_one_publication_order_with_two_preemptions() {
    model(|| {
        use novarocks_control_runtime::actor_turn::ActorTurnError;
        use novarocks_control_runtime::publication::PublishedSnapshot;
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope(sid(1), None, generation()).unwrap();
        let (mut work, mut capacity) = scope
            .reserve_next(
                generation(),
                ReservationResources::work_only(),
                WorkKind::Business,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Business)
            .unwrap();
        let mut header_ready = work.header_readiness_registration().unwrap();
        let header = work.retirement_observer();
        work.start().unwrap();
        let runtime = ActorRuntime::new();
        let config = ActorConfig {
            mailbox: [4; 4],
            max_batches: 4,
            max_effects_per_step: 1,
            max_dependencies_per_effect: 0,
            turn_budget: 8,
            max_step_work: 1,
        };
        runtime
            .register(
                aid(1),
                scope.clone(),
                SlotId::new(1).unwrap(),
                SnapshotActor {
                    work: work.reference(),
                },
                config,
            )
            .unwrap_or_else(|_| panic!("register actor"));
        let input = runtime
            .reserve_admitted_input(aid(1), aid(2), InputClass::Ordinary, &work)
            .unwrap()
            .fill(())
            .unwrap();
        runtime.poll_one(Tick(1)).unwrap();
        assert_eq!(runtime.committed_effects(aid(1), input).unwrap().len(), 2);
        let sibling = runtime
            .take_effect(aid(1), input, ActionId::new(2).unwrap())
            .unwrap();
        let ticket = runtime
            .take_effect(aid(1), input, ActionId::new(1).unwrap())
            .unwrap();
        let registration = runtime.registration_from_effect(&ticket).unwrap();
        let snapshot = PublishedSnapshot::new(&scope, Arc::new(0usize));
        let writer_snapshot = snapshot.clone();
        let writer_runtime = runtime.clone();
        let writer = thread::spawn(move || {
            let committed =
                match writer_runtime.commit_snapshot(&ticket, &writer_snapshot, Arc::new(1)) {
                    Ok(old) => {
                        assert_eq!(*old, 0);
                        true
                    }
                    Err((ActorTurnError::FailurePublicationRequired, value)) => {
                        assert_eq!(*value, 1);
                        false
                    }
                    Err((error, _)) => panic!("unexpected publication rejection: {error}"),
                };
            (ticket, committed)
        });
        let failed_scope = scope.clone();
        let failure = thread::spawn(move || failed_scope.fail().unwrap());
        let (ticket, committed) = writer.join().unwrap();
        failure.join().unwrap();
        assert_eq!(*snapshot.read(), usize::from(committed));
        runtime.effect_completed(ticket).unwrap();
        runtime.effect_completed(sibling).unwrap();
        assert_eq!(
            runtime.input_all_header_authors(aid(1), input).unwrap(),
            [work.reference()]
        );
        work.body_exited().unwrap();
        work.captures_exited().unwrap();
        assert!(!header.is_retired());
        assert!(
            header.header_holders().unwrap().0 > 0,
            "the actual admitted input still retains its original producer header"
        );
        // The real committed input owns the last author pin. First arm may
        // precede or follow its actual release; both orders must route once.
        let retiring = runtime.clone();
        let retire = thread::spawn(move || retiring.retire_input(aid(1), input).unwrap());
        let armed = header_ready.arm(&runtime, &registration, &header).unwrap();
        assert!(matches!(
            armed,
            novarocks_control_runtime::header_readiness::HeaderWaitState::Waiting
                | novarocks_control_runtime::header_readiness::HeaderWaitState::ReadyToReap
        ));
        retire.join().unwrap();
        let turn = runtime
            .claim_host_actor()
            .expect("actual header ready actor");
        let notices = turn.take_header_readiness(1);
        assert_eq!(notices.len(), 1);
        assert!(header_ready.matches(&notices[0]));
        assert_eq!(notices[0].work(), work.reference());
        assert!(turn.take_header_readiness(1).is_empty());
        turn.release(false).unwrap();
        assert!(!header.is_retired());
        // Re-arm the same original source, then race cancellation against
        // actual global -> actor-pending -> host take, without self-notify.
        assert_eq!(
            header_ready.arm(&runtime, &registration, &header).unwrap(),
            novarocks_control_runtime::header_readiness::HeaderWaitState::ReadyToReap
        );
        let dispatching = runtime.clone();
        let dispatch = thread::spawn(move || {
            let Some(turn) = dispatching.claim_host_actor() else {
                return Vec::new();
            };
            let notices = turn.take_header_readiness(1);
            turn.release(false).unwrap();
            notices
        });
        header_ready.cancel();
        let cancelled_notices = dispatch.join().unwrap();
        assert!(cancelled_notices.len() <= 1);
        for notice in &cancelled_notices {
            assert_eq!(notice.work(), work.reference());
            assert!(!header_ready.matches(notice));
        }
        assert!(
            !header.is_retired(),
            "cancel cannot invent physical header exit"
        );
        while let Some(original_host_turn) = runtime.claim_host_actor() {
            assert!(original_host_turn.take_header_readiness(1).is_empty());
            original_host_turn.release(false).unwrap();
        }
        capacity.finish().unwrap();
        ledger.reap_scope_ready(scope.id(), 1).unwrap();
        runtime.remove_actor(aid(1)).unwrap();
        ledger.remove_scope(sid(1)).unwrap();
    });
}

#[test]
fn prepaid_role_fill_and_retirement_have_one_reuse_order_after_close_with_two_preemptions() {
    model(|| {
        use loom::sync::Mutex;
        use novarocks_control_runtime::actor_turn::ActorTurnError;
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope(sid(1), None, generation()).unwrap();
        let runtime = ActorRuntime::new();
        let config = ActorConfig {
            mailbox: [1; 4],
            max_batches: 2,
            max_effects_per_step: 1,
            max_dependencies_per_effect: 0,
            turn_budget: 8,
            max_step_work: 1,
        };
        runtime
            .register(
                aid(1),
                scope.clone(),
                SlotId::new(1).unwrap(),
                Counter { seen: vec![] },
                config,
            )
            .unwrap_or_else(|_| panic!("register actor"));
        let input_obligation = runtime
            .reserve_input(aid(1), aid(2), InputClass::Ordinary)
            .unwrap()
            .into_standing_input()
            .unwrap();
        let first = input_obligation.fill(1).unwrap();
        runtime.poll_one(Tick(1)).unwrap();
        runtime.close_admission();
        let input_obligation = Arc::new(Mutex::new(input_obligation));
        let writer_input_obligation = input_obligation.clone();
        let retire_runtime = runtime.clone();
        let writer = thread::spawn(move || writer_input_obligation.lock().unwrap().fill(2));
        let retire = thread::spawn(move || retire_runtime.retire_input(aid(1), first).unwrap());
        let filled = writer.join().unwrap();
        retire.join().unwrap();
        let second = match filled {
            Ok(input) => input,
            Err((ActorTurnError::StandingInputBusy, value)) => {
                input_obligation.lock().unwrap().fill(value).unwrap()
            }
            Err((error, _)) => panic!("unexpected role fill: {error}"),
        };
        assert!(second > first);
        runtime.poll_one(Tick(2)).unwrap();
        runtime.retire_input(aid(1), second).unwrap();
        input_obligation.lock().unwrap().close_after_exit().unwrap();
        scope.close_external().unwrap();
        for _ in 0..3 {
            runtime.poll_one(Tick(2)).unwrap();
        }
        while let Some(original_host_turn) = runtime.claim_host_actor() {
            original_host_turn.release(false).unwrap();
        }
        assert_eq!(runtime.remove_actor(aid(1)).unwrap().seen, vec![1, 2]);
        ledger.remove_scope(sid(1)).unwrap();
    });
}

#[test]
fn concurrent_id_selection_and_admission_never_reorder_the_owner_watermark() {
    model(|| {
        let ledger = RuntimeLedger::new(resources(2));
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let mut threads = vec![];
        for _ in 0..2 {
            let scope = scope.clone();
            threads.push(thread::spawn(move || {
                let (work, mut bundle) = scope
                    .reserve_next(
                        generation(),
                        report_resources(1),
                        WorkKind::Business,
                        WorkAdmission::External,
                    )
                    .unwrap()
                    .bind(WorkKind::Business)
                    .unwrap();
                let report = ReportSlot::reserve_next(&mut bundle, generation(), 0, []).unwrap();
                (work, bundle, report)
            }));
        }
        let [one, two]: [_; 2] = threads
            .into_iter()
            .map(|t| t.join().unwrap())
            .collect::<Vec<_>>()
            .try_into()
            .ok()
            .unwrap();
        assert_ne!(one.0.id(), two.0.id());
        assert_ne!(one.1.id(), two.1.id());
        assert_ne!(one.2.id(), two.2.id());
        assert_eq!(scope.snapshot().unwrap().work, 2);
        assert_eq!(scope.snapshot().unwrap().storage, 2);
        for (mut work, mut bundle, report) in [one, two] {
            report.revoke_unused().unwrap();
            report.body_exited().unwrap();
            report.captures_exited().unwrap();
            assert!(report.try_retire().unwrap());
            work.body_exited().unwrap();
            work.captures_exited().unwrap();
            bundle.release_quota(&resources(1)).unwrap();
            bundle.finish().unwrap();
        }
        assert_eq!(ledger.reap_ready(2).unwrap(), 2);
        scope.close_external().unwrap();
        ledger.remove_scope(scope.id()).unwrap();
        assert!(ledger.is_empty());
    });
}

#[test]
fn input_reservation_racing_removal_cannot_reopen_a_stale_node_with_two_preemptions() {
    model(|| {
        use novarocks_control_runtime::actor_turn::ActorTurnError;
        let ledger = RuntimeLedger::new(resources(0));
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let runtime = ActorRuntime::new();
        runtime
            .register_next(
                aid(1),
                scope.clone(),
                Counter { seen: Vec::new() },
                ActorConfig {
                    mailbox: [1; 4],
                    max_batches: 1,
                    max_effects_per_step: 1,
                    max_dependencies_per_effect: 0,
                    turn_budget: 8,
                    max_step_work: 1,
                },
            )
            .unwrap_or_else(|(error, _)| panic!("model registration: {error:?}"));
        scope.close_external().unwrap();
        let admitting = runtime.clone();
        let producer = thread::spawn(move || {
            match admitting.reserve_input(aid(1), aid(2), InputClass::Ordinary) {
                Ok(permit) => permit.revoke_unused().unwrap(),
                Err(ActorTurnError::Closed | ActorTurnError::UnknownActor) => (),
                Err(error) => panic!("unexpected admission result: {error:?}"),
            }
        });
        let retiring = runtime.clone();
        let removal = thread::spawn(move || retiring.remove_actor(aid(1)));
        producer.join().unwrap();
        let actor = match removal.join().unwrap() {
            Ok(actor) => actor,
            Err(ActorTurnError::ActorNotRetired) => runtime.remove_actor(aid(1)).unwrap(),
            Err(error) => panic!("unexpected retirement result: {error:?}"),
        };
        assert!(actor.seen.is_empty());
        ledger.remove_scope(scope.id()).unwrap();
        assert!(runtime.is_empty());
        assert!(ledger.is_empty());
    });
}

#[test]
fn reservation_parent_exit_and_unused_child_rollback_share_one_retirement_order() {
    model(|| {
        use novarocks_control_runtime_core::{capacity::CapacityError, scope::ScopeError};
        let ledger = RuntimeLedger::new(resources(2));
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let (mut parent, mut capacity) = scope
            .reserve_next(
                generation(),
                work_resources(1),
                WorkKind::Business,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Business)
            .unwrap();
        let parent_reservation = capacity.id();
        scope.close_external().unwrap();
        ledger.close_admission();
        let exiting = thread::spawn(move || {
            parent.body_exited().unwrap();
            parent.captures_exited().unwrap();
            parent
        });
        let deriving = scope.clone();
        let child = thread::spawn(move || {
            match deriving.reserve_child_next(
                generation(),
                parent_reservation,
                work_resources(1),
                WorkKind::Business,
            ) {
                Ok(unbound) => drop(unbound),
                Err(RuntimeError::Capacity(CapacityError::Scope(
                    ScopeError::InvalidTransition,
                ))) => (),
                Err(error) => panic!("unexpected parent admission result: {error}"),
            }
        });
        let parent = exiting.join().unwrap();
        child.join().unwrap();
        assert!(parent.actual_exit_ready().unwrap());
        assert_eq!(ledger.reap_scope_ready(scope.id(), 1).unwrap(), 1);
        capacity.release_quota(&resources(1)).unwrap();
        capacity.finish().unwrap();
        ledger.remove_scope(scope.id()).unwrap();
        assert!(ledger.is_empty());
    });
}

struct ClosingTimerActor {
    seen: usize,
}
impl Actor for ClosingTimerActor {
    type Input = ();
    type Effect = ();
    fn timer_input(_now: Tick) {}
    fn handle(
        &mut self,
        _now: Tick,
        _input: InputEnvelope,
        _value: (),
        _step: &mut ActorStep<'_, ()>,
    ) {
        self.seen += 1;
        thread::yield_now();
    }
    fn next_deadline(&self) -> Option<Tick> {
        Some(Tick(1))
    }
    fn owner_failed(
        _scope: ScopeId,
        _generation: Generation,
        _input: InputEnvelope,
        _step: &mut ActorStep<'_, ()>,
    ) {
    }
}
#[test]
fn timer_source_close_and_advance_preserve_real_pending_input_with_two_preemptions() {
    model(|| {
        use novarocks_control_runtime::actor_turn::TimerSourceState;
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let (mut work, mut capacity) = scope
            .reserve_next(
                generation(),
                work_resources(1),
                WorkKind::Step,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Step)
            .unwrap();
        work.start().unwrap();
        let runtime = ActorRuntime::new();
        runtime
            .register_next(
                aid(1),
                scope.clone(),
                ClosingTimerActor { seen: 0 },
                ActorConfig {
                    mailbox: [2; 4],
                    max_batches: 2,
                    max_effects_per_step: 1,
                    max_dependencies_per_effect: 0,
                    turn_budget: 8,
                    max_step_work: 1,
                },
            )
            .unwrap_or_else(|_| panic!("actual timer actor registration"));
        let mut input_obligation = runtime
            .reserve_input(aid(1), aid(2), InputClass::Control)
            .unwrap()
            .into_standing_input()
            .unwrap();
        let advancing = runtime.clone();
        let producer = thread::spawn(move || advancing.advance_time(Tick(1), 1).unwrap());
        let closing = runtime.clone();
        let closer = thread::spawn(move || closing.close_timer_source(aid(1)).unwrap());
        let filled = producer.join().unwrap();
        closer.join().unwrap();
        let inputs = runtime.input_inventory(aid(1), None, 2).unwrap();
        let observed = runtime.timer_source_state(aid(1)).unwrap();
        runtime.poll_one(Tick(1)).unwrap();
        for input in &inputs {
            runtime.retire_input(aid(1), input.input).unwrap();
        }
        let drained = runtime.timer_source_state(aid(1)).unwrap();
        let deadline = runtime.next_deadline();
        // Closing the builtin source neither closes this original role nor
        // turns external drain into fresh admission.
        ledger.close_admission();
        scope.close_external().unwrap();
        runtime.close_actor_admission(aid(1)).unwrap();
        runtime.close_admission();
        let next = input_obligation.fill(()).unwrap();
        runtime.poll_one(Tick(2)).unwrap();
        runtime.retire_input(aid(1), next).unwrap();
        input_obligation.close_after_exit().unwrap();
        while let Some(original_host_turn) = runtime.claim_host_actor() {
            original_host_turn.release(false).unwrap();
        }
        runtime.seal_actor(aid(1)).unwrap();
        work.body_exited().unwrap();
        work.captures_exited().unwrap();
        ledger.reap_scope_ready(scope.id(), 1).unwrap();
        let actual = runtime.remove_actor(aid(1)).unwrap();
        capacity.release_quota(&resources(1)).unwrap();
        capacity.finish().unwrap();
        ledger.remove_scope(scope.id()).unwrap();
        assert_eq!(filled, inputs.len());
        assert_eq!(
            observed,
            inputs
                .first()
                .map_or(TimerSourceState::ClosedDrained, |input| {
                    TimerSourceState::ClosedPending(input.input)
                })
        );
        assert_eq!(drained, TimerSourceState::ClosedDrained);
        assert_eq!(deadline, None);
        assert_eq!(actual.seen, filled + 1);
        assert!(runtime.is_empty());
        assert!(ledger.is_empty());
    });
}

#[test]
fn split_next_and_reserve_next_share_the_production_identity_transaction() {
    model(|| {
        let ledger = RuntimeLedger::new(resources(5));
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let (mut original_work, mut original_capacity) = scope
            .reserve_next(
                generation(),
                work_resources(4),
                WorkKind::Step,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Step)
            .unwrap();
        original_work.start().unwrap();
        let original_id = original_capacity.id();
        let split = thread::spawn(move || {
            let split = original_capacity.split_next(&ReservationResources::new(
                resources(1),
                OwnedSlotNeed::default(),
            ));
            (original_capacity, split)
        });
        let reserving_scope = scope.clone();
        let reserve = thread::spawn(move || {
            reserving_scope
                .reserve_next(
                    generation(),
                    work_resources(1),
                    WorkKind::Step,
                    WorkAdmission::External,
                )
                .and_then(|guard| guard.bind(WorkKind::Step))
        });
        let (mut original_capacity, split) = split.join().unwrap();
        let reserved = reserve.join().unwrap();
        let split_error = split.as_ref().err().copied();
        let reserve_error = reserved.as_ref().err().copied();
        let split_id = split.as_ref().ok().map(|capacity| capacity.id());
        let reserved_id = reserved.as_ref().ok().map(|(_, capacity)| capacity.id());
        let committed = [
            ledger.used(DimensionId::new(1).unwrap()),
            ledger.used(DimensionId::new(2).unwrap()),
        ];
        let work_count = scope.snapshot().unwrap().work;
        // The split owns no new Work. Both real metadata holders have returned
        // before their original body/capture exit and capacity release.
        original_work.body_exited().unwrap();
        original_work.captures_exited().unwrap();
        original_capacity
            .release_quota(&original_capacity.resources().unwrap().quota)
            .unwrap();
        original_capacity.finish().unwrap();
        if let Ok(mut capacity) = split {
            capacity
                .release_quota(&capacity.resources().unwrap().quota)
                .unwrap();
            capacity.finish().unwrap();
        }
        let mut retired_work = 1;
        if let Ok((mut work, mut capacity)) = reserved {
            work.start().unwrap();
            work.body_exited().unwrap();
            work.captures_exited().unwrap();
            capacity
                .release_quota(&capacity.resources().unwrap().quota)
                .unwrap();
            capacity.finish().unwrap();
            retired_work += 1;
        }
        scope.close_external().unwrap();
        let reaped = ledger.reap_scope_ready(scope.id(), 2).unwrap();
        ledger.remove_scope(scope.id()).unwrap();
        assert!(ledger.is_empty());
        assert_eq!(split_error, None);
        assert_eq!(reserve_error, None);
        assert_eq!(committed, [5, 5]);
        assert_eq!(work_count, 2);
        assert_eq!(reaped, retired_work);
        assert_ne!(split_id, reserved_id);
        assert!(split_id.unwrap().get() > original_id.get());
        assert!(reserved_id.unwrap().get() > original_id.get());
    });
}

#[test]
fn admitted_neutral_input_and_scope_failure_share_the_actual_author_transaction() {
    model(|| {
        use novarocks_control_runtime::actor_turn::ActorTurnError;
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let (mut work, mut capacity) = scope
            .reserve_next(
                generation(),
                work_resources(1),
                WorkKind::Settlement,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Settlement)
            .unwrap();
        work.start().unwrap();
        let runtime = ActorRuntime::new();
        runtime
            .register_next(
                aid(1),
                scope.clone(),
                Counter { seen: Vec::new() },
                ActorConfig {
                    mailbox: [1; 4],
                    max_batches: 1,
                    max_effects_per_step: 1,
                    max_dependencies_per_effect: 0,
                    turn_budget: 8,
                    max_step_work: 1,
                },
            )
            .unwrap_or_else(|_| panic!("actual admitted-input actor registration"));
        ledger.close_admission();
        scope.close_external().unwrap();
        scope.request_stop().unwrap();
        runtime.close_actor_admission(aid(1)).unwrap();
        runtime.close_admission();
        let producing = runtime.clone();
        let producer = thread::spawn(move || {
            let result = match producing.reserve_admitted_input(
                aid(1),
                aid(2),
                InputClass::Control,
                &work,
            ) {
                // No payload was ever bound. This retires only the actual
                // unused input position, never the author's Work or captures.
                Ok(permit) => permit.revoke_unused(),
                Err(error) => Err(error),
            };
            (work, result)
        });
        let failing = scope.clone();
        let failure = thread::spawn(move || failing.fail().unwrap());
        let (mut work, result) = producer.join().unwrap();
        failure.join().unwrap();
        let inputs = runtime.snapshot(aid(1)).unwrap().inputs;
        let actual_work = scope.snapshot().unwrap().work;
        let committed = [
            ledger.used(DimensionId::new(1).unwrap()),
            ledger.used(DimensionId::new(2).unwrap()),
        ];
        runtime.seal_actor(aid(1)).unwrap();
        work.body_exited().unwrap();
        work.captures_exited().unwrap();
        let reaped = ledger.reap_scope_ready(scope.id(), 1).unwrap();
        let actor = runtime.remove_actor(aid(1)).unwrap();
        capacity
            .release_quota(&capacity.resources().unwrap().quota)
            .unwrap();
        capacity.finish().unwrap();
        ledger.remove_scope(scope.id()).unwrap();
        assert!(matches!(result, Ok(()) | Err(ActorTurnError::ActorFailed)));
        assert_eq!(inputs, 0);
        assert_eq!(actual_work, 1);
        assert_eq!(committed, [1, 1]);
        assert_eq!(reaped, 1);
        assert!(actor.seen.is_empty());
        assert!(runtime.is_empty());
        assert!(ledger.is_empty());
    });
}

// These actors own real admitted Work. Emitting and receiving remain neutral;
// the models exercise the production driver rather than a second mailbox model.
#[derive(Debug)]
enum EffectForwardInput {
    Emit,
    Value(u64),
    OriginalValue(Arc<u64>),
}
#[derive(Debug)]
struct EffectForwardActor {
    work: ScopedWorkRef,
    seen: Vec<u64>,
}
impl Actor for EffectForwardActor {
    type Input = EffectForwardInput;
    type Effect = ();
    fn timer_input(_: Tick) -> Self::Input {
        unreachable!("this model has no builtin timer")
    }
    fn handle(
        &mut self,
        _: Tick,
        _: InputEnvelope,
        value: Self::Input,
        step: &mut ActorStep<'_, ()>,
    ) {
        match value {
            EffectForwardInput::Emit => step
                .effect(
                    novarocks_control_runtime_core::effect::EffectDescriptor {
                        id: ActionId::new(1).unwrap(),
                        work: self.work,
                        kind: novarocks_control_runtime_core::effect::EffectKind::Publication,
                        dependencies: vec![],
                    },
                    (),
                )
                .unwrap(),
            EffectForwardInput::Value(value) => self.seen.push(value),
            EffectForwardInput::OriginalValue(value) => self.seen.push(*value),
        }
    }
    fn next_deadline(&self) -> Option<Tick> {
        None
    }
    fn owner_failed(_: ScopeId, _: Generation, _: InputEnvelope, _: &mut ActorStep<'_, ()>) {}
}
struct EffectForwardOwner {
    actor: ActorId,
    registration: novarocks_control_runtime::actor_turn::ActorRegistration,
    scope: novarocks_control_runtime::transaction::ScopeHandle,
    work: novarocks_control_runtime::obligation::WorkObligation,
    capacity: novarocks_control_runtime::obligation::ReservationObligation,
}
struct EffectForwardFixture {
    ledger: RuntimeLedger,
    runtime: ActorRuntime<EffectForwardActor>,
    owners: Vec<EffectForwardOwner>,
}
impl EffectForwardFixture {
    fn new() -> Self {
        let ledger = RuntimeLedger::new(resources(2));
        let runtime = ActorRuntime::new();
        let mut owners = Vec::with_capacity(2);
        for actor in [aid(1), aid(2)] {
            let scope = ledger.open_scope_next(None, generation()).unwrap();
            let (mut work, capacity) = scope
                .reserve_next(
                    generation(),
                    work_resources(1),
                    WorkKind::Settlement,
                    WorkAdmission::External,
                )
                .unwrap()
                .bind(WorkKind::Settlement)
                .unwrap();
            work.start().unwrap();
            let registration = runtime
                .register_bound(
                    actor,
                    scope.clone(),
                    EffectForwardActor {
                        work: work.reference(),
                        seen: vec![],
                    },
                    ActorConfig {
                        mailbox: [2; 4],
                        max_batches: 2,
                        max_effects_per_step: 1,
                        max_dependencies_per_effect: 0,
                        turn_budget: 8,
                        max_step_work: 1,
                    },
                )
                .unwrap_or_else(|(error, _)| panic!("actual forwarding model actor: {error:?}"));
            owners.push(EffectForwardOwner {
                actor,
                registration,
                scope,
                work,
                capacity,
            });
        }
        Self {
            ledger,
            runtime,
            owners,
        }
    }
    fn ticket(&self, actor: ActorId) -> novarocks_control_runtime::actor_turn::EffectTicket<()> {
        let input = self
            .runtime
            .reserve_input(actor, actor, InputClass::Ordinary)
            .unwrap()
            .fill(EffectForwardInput::Emit)
            .unwrap();
        self.runtime.poll_one(Tick(1)).unwrap();
        self.runtime
            .take_effect(actor, input, ActionId::new(1).unwrap())
            .unwrap()
    }
    fn reserve_input_obligation(
        &self,
        target: ActorId,
        source: ActorId,
    ) -> novarocks_control_runtime::actor_turn::StandingInputObligation<EffectForwardActor> {
        self.runtime
            .reserve_input(target, source, InputClass::Control)
            .unwrap()
            .into_standing_input()
            .unwrap()
    }
    fn finish(
        mut self,
        tickets: Vec<novarocks_control_runtime::actor_turn::EffectTicket<()>>,
        mut input_obligations: Vec<(
            ActorId,
            novarocks_control_runtime::actor_turn::StandingInputObligation<EffectForwardActor>,
        )>,
    ) -> Vec<Vec<u64>> {
        for ticket in tickets {
            let (actor, input) = (ticket.actor, ticket.input);
            self.runtime.effect_completed(ticket).unwrap();
            self.runtime.retire_input(actor, input).unwrap();
        }
        // Scheduler order is independent of this owner vector. Drain the real
        // callback queues before retiring any of their exact input receipts.
        for _ in 0..input_obligations.len() {
            self.runtime.poll_one(Tick(2)).unwrap();
        }
        for (target, input_obligation) in &mut input_obligations {
            if let Some(input) = input_obligation.in_flight().unwrap() {
                self.runtime.retire_input(*target, input).unwrap();
            }
            input_obligation.close_after_exit().unwrap();
        }
        for owner in &mut self.owners {
            self.runtime.close_actor_admission(owner.actor).unwrap();
            owner.scope.close_external().unwrap();
            owner.work.body_exited().unwrap();
            owner.work.captures_exited().unwrap();
            self.ledger.reap_scope_ready(owner.scope.id(), 1).unwrap();
        }
        while let Some(original_host_turn) = self.runtime.claim_host_actor() {
            original_host_turn.release(false).unwrap();
        }
        let mut seen = Vec::with_capacity(2);
        for owner in &mut self.owners {
            self.runtime.seal_actor(owner.actor).unwrap();
            seen.push(self.runtime.remove_actor(owner.actor).unwrap().seen);
            owner.capacity.release_quota(&resources(1)).unwrap();
            owner.capacity.finish().unwrap();
            self.ledger.remove_scope(owner.scope.id()).unwrap();
        }
        assert!(self.runtime.is_empty());
        assert!(self.ledger.is_empty());
        seen
    }
}

#[test]
fn effect_input_forwarding_and_source_failure_have_one_ledger_order_with_two_preemptions() {
    model(|| {
        use novarocks_control_runtime::actor_turn::ActorTurnError;
        let f = EffectForwardFixture::new();
        let ticket = f.ticket(aid(1));
        let input_obligation = f.reserve_input_obligation(aid(2), aid(1));
        // Existing positions can drain, without admitting a new role or Work.
        f.owners[1].scope.close_external().unwrap();
        f.owners[1].scope.request_stop().unwrap();
        f.runtime.close_actor_admission(aid(2)).unwrap();
        f.runtime.close_admission();
        let producing = f.runtime.clone();
        let forward = thread::spawn(move || {
            let result = producing.fill_from_effect(
                &ticket,
                &input_obligation,
                EffectForwardInput::Value(53),
            );
            (ticket, input_obligation, result)
        });
        let source = f.owners[0].scope.clone();
        let fail = thread::spawn(move || source.fail().unwrap());
        let (ticket, input_obligation, result) = forward.join().unwrap();
        fail.join().unwrap();
        let receipt = input_obligation.in_flight().unwrap();
        let current_ticket = f.runtime.validate_effect_ticket(&ticket);
        let paid = [
            f.ledger.used(DimensionId::new(1).unwrap()),
            f.ledger.used(DimensionId::new(2).unwrap()),
        ];
        let seen = f.finish(vec![ticket], vec![(aid(2), input_obligation)]);
        // Both branches preserve the same neutral value: it is either in the
        // actual target actor or returned in the original refusal, never lost.
        match result {
            Ok(input) => {
                assert_eq!(receipt, Some(input));
                assert_eq!(seen, vec![vec![], vec![53]]);
            }
            Err((ActorTurnError::FailurePublicationRequired, EffectForwardInput::Value(value))) => {
                assert_eq!(value, 53);
                assert_eq!(receipt, None);
                assert_eq!(seen, vec![vec![], vec![]]);
            }
            other => panic!("unexpected actual forwarding order: {other:?}"),
        }
        assert_eq!(
            current_ticket,
            Err(ActorTurnError::FailurePublicationRequired)
        );
        assert_eq!(paid, [2, 2]);
    });
}

#[test]
fn opposite_effect_input_forwards_share_actor_lock_order_with_two_preemptions() {
    model(|| {
        let f = EffectForwardFixture::new();
        let first_ticket = f.ticket(aid(1));
        let second_ticket = f.ticket(aid(2));
        let to_second = f.reserve_input_obligation(aid(2), aid(1));
        let to_first = f.reserve_input_obligation(aid(1), aid(2));
        let first_runtime = f.runtime.clone();
        let first = thread::spawn(move || {
            let result = first_runtime.fill_from_effect(
                &first_ticket,
                &to_second,
                EffectForwardInput::Value(61),
            );
            (first_ticket, to_second, result)
        });
        let second_runtime = f.runtime.clone();
        let second = thread::spawn(move || {
            let result = second_runtime.fill_from_effect(
                &second_ticket,
                &to_first,
                EffectForwardInput::Value(62),
            );
            (second_ticket, to_first, result)
        });
        let (first_ticket, to_second, first_result) = first.join().unwrap();
        let (second_ticket, to_first, second_result) = second.join().unwrap();
        let first_receipt = to_second.in_flight().unwrap();
        let second_receipt = to_first.in_flight().unwrap();
        let first_valid = f.runtime.validate_effect_ticket(&first_ticket);
        let second_valid = f.runtime.validate_effect_ticket(&second_ticket);
        let seen = f.finish(
            vec![first_ticket, second_ticket],
            vec![(aid(2), to_second), (aid(1), to_first)],
        );
        assert_eq!(first_receipt, Some(first_result.unwrap()));
        assert_eq!(second_receipt, Some(second_result.unwrap()));
        assert_eq!(first_valid, Ok(()));
        assert_eq!(second_valid, Ok(()));
        assert_eq!(seen, vec![vec![62], vec![61]]);
    });
}

mod staged_scope_stop_model {
    use super::*;
    use novarocks_control_runtime::history::HistoryCapture;
    use novarocks_control_runtime_core::{
        effect::{EffectDescriptor, EffectKind},
        history::HistoryFact,
        scope::ScopeError,
    };

    struct StopActor {
        work: ScopedWorkRef,
    }
    impl Actor for StopActor {
        type Input = ();
        type Effect = ();
        fn timer_input(_: Tick) {}
        fn handle(&mut self, _: Tick, _: InputEnvelope, _: (), step: &mut ActorStep<'_, ()>) {
            step.stop_producing();
            step.effect(
                EffectDescriptor {
                    id: ActionId::new(1).unwrap(),
                    work: self.work,
                    kind: EffectKind::Publication,
                    dependencies: vec![],
                },
                (),
            )
            .unwrap();
        }
        fn next_deadline(&self) -> Option<Tick> {
            None
        }
        fn owner_failed(_: ScopeId, _: Generation, _: InputEnvelope, _: &mut ActorStep<'_, ()>) {}
    }

    #[test]
    fn actual_step_stop_commit_and_business_start_share_the_original_ledger_with_two_preemptions() {
        model(|| {
            let history = HistoryCapture::new(256);
            let ledger = RuntimeLedger::with_history(resources(3), history.clone());
            let scope = ledger.open_scope_next(None, generation()).unwrap();
            let mut obligation_pairs = Vec::with_capacity(3);
            for kind in [WorkKind::Settlement, WorkKind::Business, WorkKind::Cleanup] {
                obligation_pairs.push(
                    scope
                        .reserve_next(
                            generation(),
                            work_resources(1),
                            kind,
                            WorkAdmission::External,
                        )
                        .unwrap()
                        .bind(kind)
                        .unwrap(),
                );
            }
            let (mut metadata, mut metadata_capacity) = obligation_pairs.remove(0);
            let (business, mut business_capacity) = obligation_pairs.remove(0);
            let (mut cleanup, mut cleanup_capacity) = obligation_pairs.remove(0);
            let business_id = business.id();
            metadata.start().unwrap();
            let runtime = ActorRuntime::with_history(history.clone());
            runtime
                .register_next(
                    aid(1),
                    scope.clone(),
                    StopActor {
                        work: metadata.reference(),
                    },
                    ActorConfig {
                        mailbox: [1; 4],
                        max_batches: 1,
                        max_effects_per_step: 1,
                        max_dependencies_per_effect: 0,
                        turn_budget: 8,
                        max_step_work: 1,
                    },
                )
                .unwrap_or_else(|(error, _)| {
                    panic!("actual staged-stop model registration: {error:?}")
                });
            let input = runtime
                .reserve_input(aid(1), aid(1), InputClass::Control)
                .unwrap()
                .fill(())
                .unwrap();
            let polling = runtime.clone();
            let poll = thread::spawn(move || polling.poll_one(Tick(1)));
            let start = thread::spawn(move || {
                let mut business = business;
                let result = business.start();
                (business, result)
            });
            let polled = poll.join().unwrap();
            let (mut business, started) = start.join().unwrap();
            let gates = scope.gates().unwrap();
            let custody = runtime.input_custody(aid(1), input).unwrap().unwrap();
            let business_exited = business.actual_exit_ready().unwrap();
            let cleanup_started = cleanup.start();
            let paid = [
                ledger.used(DimensionId::new(1).unwrap()),
                ledger.used(DimensionId::new(2).unwrap()),
            ];
            let work_count = scope.snapshot().unwrap().work;

            // The real batch still owns its publication effect. Neither stop
            // nor a rejected start can acknowledge that body or retire its input.
            let effect = runtime
                .take_effect(aid(1), input, ActionId::new(1).unwrap())
                .unwrap();
            runtime.effect_completed(effect).unwrap();
            runtime.retire_input(aid(1), input).unwrap();
            runtime.close_actor_admission(aid(1)).unwrap();
            scope.close_external().unwrap();
            for work in [&mut metadata, &mut business, &mut cleanup] {
                work.body_exited().unwrap();
                work.captures_exited().unwrap();
            }
            ledger.reap_scope_ready(scope.id(), 3).unwrap();
            while let Some(original_host_turn) = runtime.claim_host_actor() {
                original_host_turn.release(false).unwrap();
            }
            runtime.seal_actor(aid(1)).unwrap();
            let _retired_actor = runtime.remove_actor(aid(1)).unwrap();
            for capacity in [
                &mut metadata_capacity,
                &mut business_capacity,
                &mut cleanup_capacity,
            ] {
                capacity.release_quota(&resources(1)).unwrap();
                capacity.finish().unwrap();
            }
            ledger.remove_scope(scope.id()).unwrap();
            let observed = history.drain(256);
            assert!(observed.complete);
            assert!(runtime.is_empty());
            assert!(ledger.is_empty());

            // History comes from the production transactions themselves. It
            // proves the admitted Business start either preceded the committed
            // gate or was refused; there is no separate model decision state.
            let stop: Vec<_> = observed.entries.iter().filter(|entry| matches!(
                entry.fact, HistoryFact::ScopeStopped { scope: owner } if owner == scope.id()
            )).map(|entry| entry.ordinal).collect();
            let start: Vec<_> = observed
                .entries
                .iter()
                .filter(|entry| {
                    matches!(
                        entry.fact, HistoryFact::Started { scope: owner, work }
                            if owner == scope.id() && work == business_id
                    )
                })
                .map(|entry| entry.ordinal)
                .collect();
            assert_eq!(stop.len(), 1);
            match started {
                Ok(()) => {
                    assert_eq!(start.len(), 1);
                    assert!(start[0] < stop[0]);
                }
                Err(RuntimeError::Scope(ScopeError::Stopped)) => assert!(start.is_empty()),
                other => panic!("unexpected actual Business start: {other:?}"),
            }
            assert_eq!(polled, Ok(true));
            assert!(gates.stopped && !gates.failed && !gates.external_open);
            assert_eq!(gates.generation, generation());
            assert_eq!(
                custody.phase,
                novarocks_control_runtime::actor_turn::InputPhase::Committed
            );
            assert_eq!(cleanup_started, Ok(()));
            assert!(!business_exited);
            assert_eq!(paid, [3, 3]);
            assert_eq!(work_count, 3);
            assert!(observed.entries.iter().any(|entry| matches!(entry.fact,
                HistoryFact::InputConsumed { input: actual, .. } if actual == input)));
            assert!(observed.entries.iter().any(|entry| matches!(entry.fact,
                HistoryFact::BatchCommitted { input: actual, .. } if actual == input)));
        });
    }
}

struct CapacityWakeCounter {
    count: AtomicUsize,
    ledger: RuntimeLedger,
}
impl std::task::Wake for CapacityWakeCounter {
    fn wake(self: std::sync::Arc<Self>) {
        // Reenter the original ledger: invocation under its mutex deadlocks.
        let _ = self.ledger.used(DimensionId::new(1).unwrap());
        self.count.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn capacity_registration_and_release_have_no_lost_wake_with_two_preemptions() {
    model(|| {
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let held = scope
            .reserve_next(
                generation(),
                work_resources(1),
                WorkKind::Business,
                WorkAdmission::External,
            )
            .unwrap();
        let wake = std::sync::Arc::new(CapacityWakeCounter {
            count: AtomicUsize::new(0),
            ledger: ledger.clone(),
        });
        let registrant = ledger
            .capacity_registrant(std::task::Waker::from(wake.clone()))
            .unwrap();
        let release = thread::spawn(move || drop(held));
        let denied = match scope.reserve_next_or_wait(
            generation(),
            work_resources(1),
            WorkKind::Business,
            WorkAdmission::External,
            &registrant,
        ) {
            Ok(guard) => {
                drop(guard);
                false
            }
            Err(RuntimeError::CapacityDenied(_)) => true,
            Err(error) => panic!("unexpected reservation refusal: {error:?}"),
        };
        release.join().unwrap();
        assert_eq!(wake.count.load(Ordering::SeqCst), usize::from(denied));
        assert_eq!(ledger.capacity_waiter_count(), 0);
        assert_eq!(ledger.used(DimensionId::new(1).unwrap()), 0);
    });
}

#[test]
fn dropped_capacity_registrant_and_release_do_not_retain_wait_metadata() {
    model(|| {
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let held = scope
            .reserve_next(
                generation(),
                work_resources(1),
                WorkKind::Business,
                WorkAdmission::External,
            )
            .unwrap();
        let wake = std::sync::Arc::new(CapacityWakeCounter {
            count: AtomicUsize::new(0),
            ledger: ledger.clone(),
        });
        let registrant = ledger
            .capacity_registrant(std::task::Waker::from(wake.clone()))
            .unwrap();
        assert!(matches!(
            scope.reserve_next_or_wait(
                generation(),
                work_resources(1),
                WorkKind::Business,
                WorkAdmission::External,
                &registrant
            ),
            Err(RuntimeError::CapacityDenied(_))
        ));
        let retire = thread::spawn(move || drop(registrant));
        let release = thread::spawn(move || drop(held));
        retire.join().unwrap();
        release.join().unwrap();
        assert!(wake.count.load(Ordering::SeqCst) <= 1);
        assert_eq!(ledger.capacity_waiter_count(), 0);
    });
}

struct CapacityRollbackActor {
    scope: novarocks_control_runtime::transaction::ScopeHandle,
    registrant: novarocks_control_runtime::capacity_notification::CapacityRegistrant,
}
impl Actor for CapacityRollbackActor {
    type Input = ();
    type Effect = ();
    fn timer_input(_: Tick) {}
    fn next_deadline(&self) -> Option<Tick> {
        None
    }
    fn owner_failed(_: ScopeId, _: Generation, _: InputEnvelope, _: &mut ActorStep<'_, ()>) {}
    fn handle(&mut self, _: Tick, _: InputEnvelope, _: (), step: &mut ActorStep<'_, ()>) {
        let held = self
            .scope
            .reserve_next(
                generation(),
                work_resources(1),
                WorkKind::Business,
                WorkAdmission::External,
            )
            .unwrap();
        assert!(matches!(
            self.scope.reserve_next_or_wait(
                generation(),
                work_resources(1),
                WorkKind::Business,
                WorkAdmission::External,
                &self.registrant
            ),
            Err(RuntimeError::CapacityDenied(_))
        ));
        assert!(step.reservation(held).is_ok());
        panic!("intentional capacity rollback model failure");
    }
}
struct CapacityRollbackWake {
    owner: std::sync::Weak<loom::sync::Mutex<Option<ActorRuntime<CapacityRollbackActor>>>>,
    count: AtomicUsize,
}
impl std::task::Wake for CapacityRollbackWake {
    fn wake(self: std::sync::Arc<Self>) {
        let owner = self.owner.upgrade().unwrap();
        let runtime = owner.lock().unwrap().as_ref().unwrap().clone();
        // This takes the real inbox. A wake under inbox/ledger reverses or
        // recursively acquires those same locks instead of passing this test.
        assert!(runtime.snapshot(aid(1)).unwrap().failed);
        self.count.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn failed_turn_capacity_wake_reenters_inbox_only_after_lock_free_handoff() {
    model(|| {
        let ledger = RuntimeLedger::new(resources(1));
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let runtime = ActorRuntime::new();
        let owner = std::sync::Arc::new(loom::sync::Mutex::new(Some(runtime.clone())));
        let wake = std::sync::Arc::new(CapacityRollbackWake {
            owner: std::sync::Arc::downgrade(&owner),
            count: AtomicUsize::new(0),
        });
        let registrant = ledger
            .capacity_registrant(std::task::Waker::from(wake.clone()))
            .unwrap();
        let config = ActorConfig {
            mailbox: [4; 4],
            max_batches: 4,
            max_effects_per_step: 2,
            max_dependencies_per_effect: 2,
            turn_budget: 16,
            max_step_work: 2,
        };
        assert!(
            runtime
                .register_next(
                    aid(1),
                    scope.clone(),
                    CapacityRollbackActor {
                        scope: scope.clone(),
                        registrant
                    },
                    config
                )
                .is_ok()
        );
        let input = runtime
            .reserve_input(aid(1), aid(2), InputClass::Ordinary)
            .unwrap()
            .fill(())
            .unwrap();
        let observer_scope = scope.clone();
        let observer = thread::spawn(move || {
            let _ = observer_scope.snapshot().unwrap();
        });
        runtime.poll_one(Tick(1)).unwrap();
        observer.join().unwrap();
        assert_eq!(wake.count.load(Ordering::SeqCst), 1);
        assert_eq!(ledger.capacity_waiter_count(), 0);
        let novarocks_control_runtime::actor_turn::FailureSourceState::ClosedPending(supervisor) =
            runtime.failure_source_state(aid(1)).unwrap()
        else {
            panic!("expected pending failure input");
        };
        runtime.retire_input(aid(1), input).unwrap();
        runtime.retire_input(aid(1), supervisor).unwrap();
        drop(runtime.take_failure_payload(aid(1)).unwrap());
        while let Some(turn) = runtime.claim_host_actor() {
            turn.release(false).unwrap();
        }
        scope.close_external().unwrap();
        assert!(runtime.remove_actor(aid(1)).is_ok());
        ledger.remove_scope(scope.id()).unwrap();
    });
}

#[test]
fn two_refused_targets_concurrently_release_one_logical_wait_exactly_once() {
    model(|| {
        use novarocks_control_runtime_core::capacity::KeyedQuota;
        let family = FamilyId::new(1).unwrap();
        let dimension = DimensionId::new(3).unwrap();
        let ledger = RuntimeLedger::with_keyed_families(
            resources(1),
            [(family, ResourceVector::new([(dimension, 1)]).unwrap())],
        )
        .unwrap();
        let scope = ledger.open_scope_next(None, generation()).unwrap();
        let request = |key| {
            ReservationResources::work_only().with_keyed(KeyedQuota {
                family,
                key: CapacityKey(key),
                quota: ResourceVector::new([(dimension, 1)]).unwrap(),
            })
        };
        let first = scope
            .reserve_next(
                generation(),
                request(1),
                WorkKind::Business,
                WorkAdmission::External,
            )
            .unwrap();
        let second = scope
            .reserve_next(
                generation(),
                request(2),
                WorkKind::Business,
                WorkAdmission::External,
            )
            .unwrap();
        let wake = std::sync::Arc::new(CapacityWakeCounter {
            count: AtomicUsize::new(0),
            ledger: ledger.clone(),
        });
        let registrant = ledger
            .capacity_registrant(std::task::Waker::from(wake.clone()))
            .unwrap();
        for key in [1, 2] {
            assert!(matches!(
                scope.reserve_next_or_wait(
                    generation(),
                    request(key),
                    WorkKind::Business,
                    WorkAdmission::External,
                    &registrant,
                ),
                Err(RuntimeError::CapacityDenied(_))
            ));
        }
        assert_eq!(ledger.capacity_waiter_count(), 1);
        let release_first = thread::spawn(move || drop(first));
        let release_second = thread::spawn(move || drop(second));
        release_first.join().unwrap();
        release_second.join().unwrap();
        assert_eq!(wake.count.load(Ordering::SeqCst), 1);
        assert_eq!(ledger.capacity_waiter_count(), 0);
        assert!(ledger.try_keyed_usage_snapshot().unwrap().is_empty());
    });
}

mod owner_source_selection_models {
    use super::*;
    use loom::sync::Mutex;
    use novarocks_control_runtime::{
        actor::InputSourceCut,
        actor_turn::{InputPhase, TimerSourceState},
        transaction::ScopeHandle,
    };

    #[derive(Clone, Copy, Debug)]
    enum Selection {
        All,
        Only,
        Prefer,
        OnlyWithOwner(ActorId),
        PreferWithOwner(ActorId),
    }
    impl Selection {
        fn apply(self, step: &mut ActorStep<'_, ()>) {
            match self {
                Self::All => step.select_input_source(None),
                Self::Only => step.select_input_source(Some(aid(2))),
                Self::Prefer => step.prefer_input_source(aid(2)),
                Self::OnlyWithOwner(owner) => step.select_input_source_with_owner(aid(2), owner),
                Self::PreferWithOwner(owner) => step.prefer_input_source_with_owner(aid(2), owner),
            }
        }
    }
    #[derive(Debug)]
    enum Input {
        Select(Selection),
        Value(u64),
    }
    type Record = (u64, InputEnvelope, Option<InputSourceCut>);
    struct Receiver {
        selection: Selection,
        records: Arc<Mutex<Vec<Record>>>,
    }
    impl Actor for Receiver {
        type Input = Input;
        type Effect = ();
        fn timer_input(_: Tick) -> Input {
            panic!("this finite model has no timer");
        }
        fn handle(
            &mut self,
            _: Tick,
            input: InputEnvelope,
            value: Input,
            step: &mut ActorStep<'_, ()>,
        ) {
            assert!(step.charge(1));
            match value {
                Input::Select(selection) => self.selection = selection,
                Input::Value(value) => {
                    self.records
                        .lock()
                        .unwrap()
                        .push((value, input, step.selected_source_cut()))
                }
            }
            // Real repeated directives must not restart the source rotation.
            self.selection.apply(step);
        }
        fn next_deadline(&self) -> Option<Tick> {
            None
        }
        fn owner_failed(_: ScopeId, _: Generation, _: InputEnvelope, _: &mut ActorStep<'_, ()>) {
            panic!("a selection model must not fail its original actor");
        }
    }
    struct Fixture {
        ledger: RuntimeLedger,
        runtime: ActorRuntime<Receiver>,
        scope: ScopeHandle,
        records: Arc<Mutex<Vec<Record>>>,
        inputs: Vec<InputId>,
    }
    impl Fixture {
        fn new(selection: Selection) -> Self {
            let ledger = RuntimeLedger::new(ResourceVector::default());
            let scope = ledger.open_scope_next(None, generation()).unwrap();
            let runtime = ActorRuntime::new();
            let records = Arc::new(Mutex::new(Vec::new()));
            runtime
                .register_bound_with_source_cut(
                    aid(1),
                    scope.clone(),
                    Receiver {
                        selection: Selection::All,
                        records: records.clone(),
                    },
                    ActorConfig {
                        mailbox: [16; 4],
                        max_batches: 32,
                        max_effects_per_step: 1,
                        max_dependencies_per_effect: 0,
                        max_step_work: 1,
                        turn_budget: 32,
                    },
                    aid(2),
                )
                .unwrap_or_else(|(error, _)| panic!("selection actor registration: {error:?}"));
            let mut f = Self {
                ledger,
                runtime,
                scope,
                records,
                inputs: Vec::new(),
            };
            if !matches!(selection, Selection::All) {
                f.fill(aid(1), InputClass::Lifecycle, Input::Select(selection));
                assert!(f.runtime.poll_one(Tick(1)).unwrap());
            }
            f
        }
        fn fill(&mut self, source: ActorId, class: InputClass, value: Input) -> InputId {
            let input = self
                .runtime
                .reserve_input(aid(1), source, class)
                .unwrap()
                .fill(value)
                .unwrap();
            self.inputs.push(input);
            input
        }
        fn drain(&self) {
            // At most eight data inputs are admitted by these finite cases.
            // Extra polls exercise genuine idle; no timer or artificial wake.
            for _ in 0..4 {
                self.runtime.poll_one(Tick(2)).unwrap();
            }
        }
        fn rows(&self) -> Vec<Record> {
            self.records.lock().unwrap().clone()
        }
        fn values(&self) -> Vec<u64> {
            self.rows().iter().map(|row| row.0).collect()
        }
        fn finish(mut self) {
            self.fill(aid(1), InputClass::Lifecycle, Input::Select(Selection::All));
            self.drain();
            for input in self.inputs {
                assert_eq!(
                    self.runtime
                        .input_custody(aid(1), input)
                        .unwrap()
                        .unwrap()
                        .phase,
                    InputPhase::Committed
                );
                self.runtime.retire_input(aid(1), input).unwrap();
            }
            self.runtime.close_actor_admission(aid(1)).unwrap();
            assert_eq!(
                self.runtime.close_timer_source(aid(1)).unwrap(),
                TimerSourceState::ClosedDrained
            );
            while let Some(turn) = self.runtime.claim_host_actor() {
                turn.release(false).unwrap();
            }
            self.runtime.seal_actor(aid(1)).unwrap();
            self.scope.close_external().unwrap();
            drop(self.runtime.remove_actor(aid(1)).unwrap());
            self.ledger.remove_scope(self.scope.id()).unwrap();
            assert!(self.runtime.is_empty());
            assert!(self.ledger.is_empty());
        }
    }

    #[test]
    fn three_original_heads_keep_the_primary_cut_and_bounded_fifo_despite_reassertion() {
        for prefer in [false, true] {
            model(move || {
                let mode = if prefer {
                    Selection::PreferWithOwner(aid(3))
                } else {
                    Selection::OnlyWithOwner(aid(3))
                };
                let mut f = Fixture::new(mode);
                f.fill(aid(2), InputClass::Ordinary, Input::Value(10));
                let primary_tail = f.fill(aid(2), InputClass::Ordinary, Input::Value(11));
                for (source, first) in [(aid(1), 20), (aid(3), 30)] {
                    f.fill(source, InputClass::Ordinary, Input::Value(first));
                    f.fill(source, InputClass::Ordinary, Input::Value(first + 1));
                }
                let runtime = f.runtime.clone();
                let filling = thread::spawn(move || {
                    runtime
                        .reserve_input(aid(1), aid(3), InputClass::Ordinary)
                        .unwrap()
                        .fill(Input::Value(32))
                        .unwrap()
                });
                let runtime = f.runtime.clone();
                let consuming = thread::spawn(move || runtime.poll_one(Tick(2)).unwrap());
                f.inputs.push(filling.join().unwrap());
                consuming.join().unwrap();
                f.drain();
                let rows = f.rows();
                assert_eq!(rows.len(), 7);
                // Independent original rotation, not a replay of the selector.
                assert_eq!(
                    rows[..3].iter().map(|row| row.0).collect::<Vec<_>>(),
                    [10, 20, 30]
                );
                for (source, expected) in [
                    (aid(2), vec![10, 11]),
                    (aid(1), vec![20, 21]),
                    (aid(3), vec![30, 31, 32]),
                ] {
                    assert_eq!(
                        rows.iter()
                            .filter(|row| row.1.source == source)
                            .map(|row| row.0)
                            .collect::<Vec<_>>(),
                        expected
                    );
                }
                for row in &rows[..3] {
                    assert_eq!(
                        row.2,
                        Some(InputSourceCut {
                            source: aid(2),
                            tail: Some(primary_tail)
                        })
                    );
                }
                f.finish();
            });
        }
    }

    #[test]
    fn owner_lifecycle_head_precedes_its_control_and_only_excludes_a_foreign_source() {
        model(|| {
            let mut f = Fixture::new(Selection::OnlyWithOwner(aid(3)));
            let stranger = f.fill(aid(4), InputClass::Control, Input::Value(99));
            f.fill(aid(3), InputClass::Lifecycle, Input::Value(30));
            f.fill(aid(3), InputClass::Control, Input::Value(31));
            f.drain();
            assert_eq!(f.values(), [30, 31]);
            assert_eq!(
                f.runtime
                    .input_custody(aid(1), stranger)
                    .unwrap()
                    .unwrap()
                    .phase,
                InputPhase::Filled
            );
            for row in f.rows() {
                assert_eq!(
                    row.2,
                    Some(InputSourceCut {
                        source: aid(2),
                        tail: None
                    })
                );
            }
            assert!(
                !f.runtime.poll_one(Tick(2)).unwrap(),
                "a parked continuation does not spin on an ineligible paid head"
            );
            f.finish();
        });
    }

    fn cross_class_case(selection: Selection) -> Vec<u64> {
        let mut f = Fixture::new(selection);
        f.fill(aid(4), InputClass::Ordinary, Input::Value(99));
        f.fill(aid(2), InputClass::Ordinary, Input::Value(10));
        f.fill(aid(2), InputClass::Control, Input::Value(11));
        f.fill(aid(1), InputClass::Ordinary, Input::Value(20));
        f.fill(aid(1), InputClass::Control, Input::Value(21));
        f.drain();
        let values = f.values();
        // Both admitted pairs keep their original cross-class head order.
        for pair in [[10, 11], [20, 21]] {
            let first = values.iter().position(|value| *value == pair[0]).unwrap();
            let second = values.iter().position(|value| *value == pair[1]).unwrap();
            assert!(first < second);
        }
        f.finish();
        values
    }

    #[test]
    fn owner_aliases_use_the_original_two_head_only_and_prefer_contracts() {
        for prefer in [false, true] {
            for owner in [aid(1), aid(2)] {
                model(move || {
                    let original = cross_class_case(if prefer {
                        Selection::Prefer
                    } else {
                        Selection::Only
                    });
                    let with_owner = cross_class_case(if prefer {
                        Selection::PreferWithOwner(owner)
                    } else {
                        Selection::OnlyWithOwner(owner)
                    });
                    assert_eq!(with_owner, original);
                    // Concrete legacy contract: primary's later Control cannot
                    // pass its Ordinary head; only Prefer admits the outsider.
                    assert_eq!(&original[..2], &[10, 11]);
                    assert_eq!(original.contains(&99), prefer);
                    assert_eq!(original.len(), if prefer { 5 } else { 4 });
                });
            }
        }
    }

    #[test]
    fn no_owner_all_only_and_prefer_keep_independently_specified_original_sequences() {
        for mode in [Selection::All, Selection::Only, Selection::Prefer] {
            model(move || {
                let mut f = Fixture::new(mode);
                // The default All contract follows actual insertion order.
                f.fill(aid(4), InputClass::Ordinary, Input::Value(99));
                f.fill(aid(2), InputClass::Ordinary, Input::Value(10));
                f.fill(aid(2), InputClass::Control, Input::Value(11));
                f.drain();
                let expected: &[u64] = match mode {
                    Selection::All => &[99, 10, 11],
                    Selection::Only => &[10, 11],
                    Selection::Prefer => &[10, 11, 99],
                    _ => unreachable!(),
                };
                assert_eq!(f.values(), expected);
                for row in f.rows() {
                    assert_eq!(
                        row.2.map(|cut| cut.source),
                        if matches!(mode, Selection::All) {
                            None
                        } else {
                            Some(aid(2))
                        }
                    );
                }
                f.finish();
            });
        }
    }
}

mod causal_current_ticket_models {
    use super::*;
    use novarocks_control_runtime::{
        actor_turn::ActorTurnError, causal_input::CausalInputObligation,
    };

    fn original_role(
        f: &EffectForwardFixture,
    ) -> (
        CausalInputObligation<EffectForwardActor>,
        novarocks_control_runtime::obligation::WorkObligation,
        novarocks_control_runtime::obligation::ReservationObligation,
    ) {
        let (mut author, capacity) = f.owners[1]
            .scope
            .reserve_next(
                generation(),
                ReservationResources::new(
                    ResourceVector::default(),
                    OwnedSlotNeed {
                        work_headers: 1,
                        inputs: 2,
                        ..Default::default()
                    },
                ),
                WorkKind::Settlement,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Settlement)
            .unwrap();
        author.start().unwrap();
        let role = CausalInputObligation::reserve_admitted(
            &f.runtime,
            &f.owners[1].registration,
            aid(1),
            InputClass::Control,
            &author,
        )
        .unwrap();
        (role, author, capacity)
    }
    fn retire_role(
        f: &EffectForwardFixture,
        mut role: CausalInputObligation<EffectForwardActor>,
        mut author: novarocks_control_runtime::obligation::WorkObligation,
        mut capacity: novarocks_control_runtime::obligation::ReservationObligation,
    ) {
        assert!(role.retire_ready_after_exit().unwrap());
        role.close_after_exit().unwrap();
        author.body_exited().unwrap();
        author.captures_exited().unwrap();
        capacity.finish().unwrap();
        f.ledger
            .reap_scope_ready(f.owners[1].scope.id(), 8)
            .unwrap();
    }

    #[test]
    fn original_causal_event_ticket_and_source_failure_have_one_actual_fill_order() {
        model(|| {
            let f = EffectForwardFixture::new();
            let ticket = f.ticket(aid(1));
            let (mut role, author, capacity) = original_role(&f);
            let original_author = role.event_author().unwrap();
            let value = Arc::new(73);
            let outgoing = value.clone();
            let runtime = f.runtime.clone();
            let filling = thread::spawn(move || {
                let result = role.fill_event_from_effect(
                    &runtime,
                    &ticket,
                    Some(&original_author),
                    EffectForwardInput::OriginalValue(outgoing),
                );
                (role, ticket, result)
            });
            let scope = f.owners[0].scope.clone();
            let failing = thread::spawn(move || scope.fail().unwrap());
            let (mut role, ticket, result) = filling.join().unwrap();
            failing.join().unwrap();
            let receipts = role.in_flight().unwrap();
            let accepted = match result {
                Ok(input) => {
                    assert_eq!(receipts, [None, Some(input)]);
                    assert!(
                        f.runtime
                            .input_header_authors(aid(2), input, 4)
                            .unwrap()
                            .contains(&author.reference())
                    );
                    assert_eq!(role.event_author().unwrap().work(), author.reference());
                    true
                }
                Err((
                    ActorTurnError::FailurePublicationRequired,
                    EffectForwardInput::OriginalValue(returned),
                )) => {
                    assert!(Arc::ptr_eq(&returned, &value));
                    assert_eq!(receipts, [None, None]);
                    false
                }
                other => panic!("unexpected causal current-ticket outcome: {other:?}"),
            };
            if accepted {
                // The original event is still queued, even though its sender
                // has since failed. Busy cannot discard or replace that event.
                match role.fill_event_from_effect(
                    &f.runtime,
                    &ticket,
                    None,
                    EffectForwardInput::OriginalValue(value.clone()),
                ) {
                    Err((
                        ActorTurnError::StandingInputBusy,
                        EffectForwardInput::OriginalValue(returned),
                    )) => assert!(Arc::ptr_eq(&returned, &value)),
                    other => {
                        panic!("a published causal event remains in actual custody: {other:?}")
                    }
                }
                assert!(!role.retire_ready_after_exit().unwrap());
            }
            f.runtime.poll_one(Tick(2)).unwrap();
            retire_role(&f, role, author, capacity);
            let seen = f.finish(vec![ticket], vec![]);
            assert_eq!(
                seen,
                if accepted {
                    vec![vec![], vec![73]]
                } else {
                    vec![vec![], vec![]]
                }
            );
        });
    }

    #[test]
    fn original_causal_prefix_and_event_prevent_a_second_ticket_handoff_until_real_retirement() {
        model(|| {
            let f = EffectForwardFixture::new();
            let ticket = f.ticket(aid(1));
            let (mut role, author, capacity) = original_role(&f);
            let value = Arc::new(79);
            let (prefix, event) = role
                .fill_with_receipt(
                    Some(EffectForwardInput::Value(71)),
                    EffectForwardInput::Value(72),
                )
                .unwrap_or_else(|failure| panic!("original causal fill: {:?}", failure.error));
            assert!(prefix.is_some());
            let refused = role.fill_event_from_effect(
                &f.runtime,
                &ticket,
                None,
                EffectForwardInput::OriginalValue(value.clone()),
            );
            match refused {
                Err((
                    ActorTurnError::StandingInputBusy,
                    EffectForwardInput::OriginalValue(returned),
                )) => assert!(Arc::ptr_eq(&returned, &value)),
                other => panic!("a live original prefix/event cannot be bypassed: {other:?}"),
            }
            assert_eq!(role.in_flight().unwrap(), [prefix, Some(event)]);
            assert!(!role.retire_ready_after_exit().unwrap());
            f.runtime.poll_one(Tick(2)).unwrap();
            // The event's real batch can retire while its original prefix
            // holder still owns the earlier occurrence. Empty event alone
            // cannot authorize a later causal cut.
            f.runtime.retire_input(aid(2), event).unwrap();
            assert_eq!(role.in_flight().unwrap(), [prefix, None]);
            match role.fill_event_from_effect(
                &f.runtime,
                &ticket,
                None,
                EffectForwardInput::OriginalValue(value.clone()),
            ) {
                Err((
                    ActorTurnError::StandingInputBusy,
                    EffectForwardInput::OriginalValue(returned),
                )) => assert!(Arc::ptr_eq(&returned, &value)),
                other => panic!("an unretired original prefix cannot be skipped: {other:?}"),
            }
            assert!(role.retire_ready_after_exit().unwrap());
            assert_eq!(role.in_flight().unwrap(), [None, None]);
            let original_author = role.event_author().unwrap();
            let input = role
                .fill_event_from_effect(
                    &f.runtime,
                    &ticket,
                    Some(&original_author),
                    EffectForwardInput::OriginalValue(value),
                )
                .unwrap();
            assert_eq!(role.in_flight().unwrap(), [None, Some(input)]);
            f.runtime.poll_one(Tick(3)).unwrap();
            retire_role(&f, role, author, capacity);
            let seen = f.finish(vec![ticket], vec![]);
            assert_eq!(seen, vec![vec![], vec![71, 72, 79]]);
        });
    }
}
