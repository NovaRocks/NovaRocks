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

//! These tests exercise the original prepaid summary and publication handoff.

use super::*;
use novarocks_control_runtime::{
    actor::{Actor, ActorConfig, ActorStep},
    actor_turn::ActorRuntime,
    completion::ReportSlot,
    obligation::{ReservationObligation, WorkObligation},
    transaction::RuntimeLedger,
};
use novarocks_control_runtime_core::{
    capacity::ResourceVector,
    completion::{CompletionError, ConsumerKind},
    effect::{EffectDescriptor, EffectKind},
    identity::{ActionId, ActorId, ConsumerId, DimensionId, Generation, ScopeId, Tick},
    mailbox::{InputClass, InputEnvelope},
    scope::{WorkAdmission, WorkKind},
};
use novarocks_execution_types::{
    AbortCause, TaskOutputFacts, TaskState, TaskStatusVersion,
    failure::{FailureClass, FailureProjection},
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_worker_decisions::proposal_summary::{ConclusionState, Diagnostics};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{
    control_runtime::source_positions::{ReapedPosition, SourcePositionPhase},
    task_completion_set::AdmittedCompletionTransfer,
    task_proposal_ingress::PairRoute,
};

struct Notice(Arc<AtomicUsize>);
impl TaskPendingNotice for Notice {
    fn pending(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
// This actor grants only a neutral publication ticket. Protocol decisions
// in these tests come from the real pure summary author, never this driver.
#[derive(Debug)]
struct Publisher;
impl Actor for Publisher {
    type Input = novarocks_control_runtime_core::identity::ScopedWorkRef;
    type Effect = ();
    fn timer_input(_: Tick) -> novarocks_control_runtime_core::identity::ScopedWorkRef {
        unreachable!("no timer")
    }
    fn handle(
        &mut self,
        _: Tick,
        _: InputEnvelope,
        work: novarocks_control_runtime_core::identity::ScopedWorkRef,
        step: &mut ActorStep<'_, ()>,
    ) {
        step.effect(
            EffectDescriptor {
                id: ActionId::new(1).unwrap(),
                work,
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
struct Fixture {
    ledger: RuntimeLedger,
    scope: ScopeHandle,
    runtime: ActorRuntime<Publisher>,
    work: WorkObligation,
    capacity: ReservationObligation,
    port: Arc<TaskRuntimePort>,
    wakes: Arc<AtomicUsize>,
    open_consuming: AtomicBool,
}
fn actor() -> ActorId {
    ActorId::new(1).unwrap()
}
fn fixture() -> Fixture {
    fixture_with_source_notice(None, false)
}
fn fixture_with_source_notice(
    source_notice: Option<Arc<dyn TaskPendingNotice>>,
    refuse_first_source_start: bool,
) -> Fixture {
    fixture_with_health(
        source_notice,
        refuse_first_source_start,
        Arc::new(ExecutionHealth::new()),
    )
}

fn fixture_with_health(
    source_notice: Option<Arc<dyn TaskPendingNotice>>,
    refuse_first_source_start: bool,
    health: Arc<ExecutionHealth>,
) -> Fixture {
    let ledger =
        RuntimeLedger::new(ResourceVector::new([(DimensionId::new(1).unwrap(), 1)]).unwrap());
    let scope = ledger
        .open_scope_next(None, Generation::new(1).unwrap())
        .unwrap();
    let (mut work, capacity) = scope
        .reserve_next(
            Generation::new(1).unwrap(),
            novarocks_control_runtime_core::capacity::ReservationResources::for_work(
                ResourceVector::new([(DimensionId::new(1).unwrap(), 1)]).unwrap(),
            ),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    work.start().unwrap();
    let runtime = ActorRuntime::new();
    let registration = runtime
        .register_supervised_bound(
            actor(),
            scope.clone(),
            Publisher,
            ActorConfig {
                mailbox: [4; 4],
                max_batches: 4,
                max_effects_per_step: 1,
                max_dependencies_per_effect: 0,
                turn_budget: 8,
                max_step_work: 1,
            },
            &work,
        )
        .unwrap();
    let identity = TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(502, 503), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let wakes = Arc::new(AtomicUsize::new(0));
    let pending = source_notice.unwrap_or_else(|| Arc::new(Notice(wakes.clone())));
    // Publisher is not WorkerCore. These actual paid source roles declare
    // only the host observer, never a fictitious Core InputId consumer.
    let roles = std::array::from_fn(|index| {
        // Only the fault fixture gives its first original header a Step
        // start gate. Keep its actual Queued/Admitted phase so the bank
        // selects it; the later real stop makes the binder itself refuse.
        let kind = if refuse_first_source_start && index == 0 {
            WorkKind::Step
        } else {
            WorkKind::Cleanup
        };
        let completion_transfer = admitted_source(&scope, capacity.id(), kind);
        crate::control_runtime::source_positions::SourceSlotAdmission::from_admitted(
            crate::control_runtime::reported_work_admission::adopt_reported_work(
                completion_transfer.work,
                completion_transfer.capacity,
                completion_transfer.report,
            ),
        )
        .unwrap()
    });
    let ingress = Arc::new(TaskProposalIngress::from_admitted(
        identity,
        roles,
        pending.clone(),
        health.clone(),
    ));
    let port = Arc::new(TaskRuntimePort::from_admitted(
        identity,
        &registration,
        ingress,
        pending,
        health,
    ));
    if refuse_first_source_start {
        // This is a genuine start refusal on the selected paid original,
        // rather than an impossible disagreement between its Work phase
        // and the ExitCustody constructor's actual phase observation.
        scope.request_stop().unwrap();
    }
    Fixture {
        ledger,
        scope,
        runtime,
        work,
        capacity,
        port,
        wakes,
        open_consuming: AtomicBool::new(false),
    }
}
fn observer() -> ConsumerId {
    ConsumerId::new(2).unwrap()
}
fn admitted_source(
    scope: &ScopeHandle,
    parent: novarocks_control_runtime_core::identity::ReservationId,
    kind: WorkKind,
) -> AdmittedCompletionTransfer {
    let generation = scope.gates().unwrap().generation;
    let mut guard = scope
        .reserve_child_next(
            generation,
            parent,
            novarocks_control_runtime_core::capacity::ReservationResources::new(
                ResourceVector::default(),
                novarocks_control_runtime_core::owned_storage::OwnedSlotNeed {
                    work_headers: 1,
                    completions: 1,
                    captures: 1,
                    ..novarocks_control_runtime_core::owned_storage::OwnedSlotNeed::default()
                },
            ),
            kind,
        )
        .unwrap();
    let report = ReportSlot::reserve_next(
        &mut guard,
        generation,
        1,
        [(observer(), ConsumerKind::Observer)],
    )
    .unwrap();
    let (work, capacity) = guard.bind(kind).unwrap();
    AdmittedCompletionTransfer {
        work,
        capacity,
        report,
    }
}
impl Fixture {
    fn take_summary(&self) -> crate::task_proposal_ingress::SummaryInput {
        let input = self.port.ingress().take_next_summary().unwrap();
        assert!(
            input.cut.is_none(),
            "this publisher consumes the open prefix"
        );
        assert!(!self.open_consuming.swap(true, Ordering::SeqCst));
        input
    }
    fn publish(&self, next: TaskProjection) {
        let input = self
            .runtime
            .reserve_input(actor(), ActorId::new(2).unwrap(), InputClass::Lifecycle)
            .unwrap()
            .fill(self.work.reference())
            .unwrap();
        self.runtime.poll_one(Tick(1)).unwrap();
        let ticket = self
            .runtime
            .take_effect(actor(), input, ActionId::new(1).unwrap())
            .unwrap();
        let old = self
            .runtime
            .commit_snapshot(&ticket, self.port.publication(), Arc::new(next))
            .unwrap_or_else(|_| panic!("current generation publication"));
        drop(old);
        self.runtime.effect_completed(ticket).unwrap();
        self.runtime.retire_input(actor(), input).unwrap();
    }
    fn reap_pair(&self, route: PairRoute) -> [ReapedPosition; 2] {
        for holder in self
            .port
            .ingress()
            .take_unused_pair(route)
            .unwrap()
            .into_iter()
            .flatten()
        {
            holder.exit();
        }
        for observation in self.port.ingress().pair_inventory(route).unwrap() {
            assert!(observation.custody.actual_exit_ready().unwrap());
            if observation.source.is_some() {
                observation.custody.report().consume(observer()).unwrap();
            } else {
                assert_eq!(
                    observation.custody.report().consume(observer()),
                    Err(
                        novarocks_control_runtime::transaction::RuntimeError::Completion(
                            CompletionError::NotFilled
                        )
                    )
                );
            }
            assert!(observation.custody.try_retire().unwrap());
        }
        // The common reaper can retire another already-exited source in
        // this same real scope first. Its bounded ordering is independent
        // of the bank's pair order; exact witnesses below decide reuse.
        let admitted_headers = self.scope.snapshot().unwrap().work;
        self.ledger
            .reap_scope_ready(self.scope.id(), admitted_headers)
            .unwrap();
        self.port
            .ingress()
            .prepare_pair_reap(route)
            .unwrap()
            .map(|probe| probe.observe_reaped().unwrap())
    }
    fn finish(mut self) {
        self.port.retire_execution_port();
        let detached = self.port.prepare_source_retirement().unwrap();
        self.publish(detached);
        self.port.ingress().seal_source_admission();
        let _open = self.reap_pair(PairRoute::Open);
        let consuming = self.reap_pair(PairRoute::ConsumingOpen);
        // A summary already transferred to this test's actual pure
        // consumer keeps its separate acknowledgement. No report receipt
        // is fabricated for a WorkerCore which this fixture does not run.
        if self.open_consuming.load(Ordering::SeqCst) {
            self.port
                .ingress()
                .finish_open_after_reap(consuming)
                .unwrap_or_else(|_| panic!("the actual consumed prefix must retire"));
        } else {
            drop(consuming);
        }
        assert_eq!(self.port.ingress().retained_sources(), 0);
        self.work.body_exited().unwrap();
        self.work.captures_exited().unwrap();
        self.ledger.reap_scope_ready(self.scope.id(), 1).unwrap();
        self.capacity
            .release_quota(&self.capacity.resources().unwrap().quota)
            .unwrap();
        self.capacity.finish().unwrap();
        self.scope.close_external().unwrap();
        while let Some(original_host_turn) = self.runtime.claim_host_actor() {
            original_host_turn.release(false).unwrap();
        }
        self.runtime.remove_actor(actor()).unwrap();
        self.ledger.remove_scope(self.scope.id()).unwrap();
        assert!(self.ledger.is_empty());
    }
}
// These original preparation-view tests exercise the actual port's
// publication and stop notification. They do not adjudicate a Node Task.
#[test]
fn an_exited_preparation_work_refuses_a_control_view_without_panicking() {
    use novarocks_control_runtime::transaction::RuntimeLedger;
    use novarocks_control_runtime_core::{
        capacity::ReservationResources, identity::Generation, scope::WorkAdmission,
    };
    let f = fixture();
    let original = f.port.execution_port();
    let ledger = RuntimeLedger::new(Default::default());
    let generation = Generation::new(1).unwrap();
    let scope = ledger.open_scope_next(None, generation).unwrap();
    let (mut work, mut capacity) = scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Business,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Business)
        .unwrap();
    let authority = work.child_authority().unwrap();
    work.body_exited().unwrap();
    work.captures_exited().unwrap();
    let view = crate::TaskPreparationView::from_execution_port(&original, authority.verify_live());
    let failure = view.borrow_control().checkpoint().unwrap_err();
    assert_eq!(
        failure.failure_fact().reason(),
        crate::failure_reason::WorkerFailureReason::PreparationOwnerUnavailable.reason()
    );
    drop(view);
    ledger.reap_scope_ready(scope.id(), 1).unwrap();
    capacity.finish().unwrap();
    scope.close_external().unwrap();
    ledger.remove_scope(scope.id()).unwrap();
    assert!(ledger.is_empty());
    drop(original);
    f.finish();
}

#[test]
fn source_retirement_preserves_neutral_receipt_and_requires_a_real_host_commit() {
    struct Source {
        port: Weak<TaskRuntimePort>,
        preparation: Arc<crate::task_preparation::TaskPreparationScope>,
        drops: Arc<AtomicUsize>,
        source: Arc<Mutex<Option<SourceId>>>,
    }
    impl std::fmt::Debug for Source {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("source retirement lock probe")
        }
    }
    impl std::fmt::Display for Source {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("source retirement lock probe")
        }
    }
    impl std::error::Error for Source {}
    impl FailureProjection for Source {
        fn failure_fact(&self) -> FailureFact {
            FailureFact::new(
                FailureClass::Data,
                crate::failure_reason::WorkerFailureReason::CompletionWorkUnresolved.reason(),
            )
        }
    }
    impl Drop for Source {
        fn drop(&mut self) {
            let port = self
                .port
                .upgrade()
                .expect("the host retains original port custody");
            // Reenter both real metadata locks. A source destructor cannot
            // run inside the snapshot swap or the proposal handoff lock.
            assert!(port.publication().read().neutral_accepted().is_some());
            assert!(port.accepted().is_none());
            let id = self
                .source
                .lock()
                .unwrap()
                .expect("actual summary source id");
            let original = port.ingress().source_inventory(id).unwrap();
            assert_eq!(original.source, Some(id));
            assert_eq!(original.phase, SourcePositionPhase::Taken);
            assert!(!original.custody.actual_exit_ready().unwrap());
            assert!(!original.custody.reusable());
            assert_eq!(port.ingress().retained_sources(), 1);
            assert!(!self.preparation.physical_bodies_exited());
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    let f = fixture();
    let preparation = Arc::new(crate::task_preparation::TaskPreparationScope::new(
        f.port.identity(),
        f.port.health(),
    ));
    let drops = Arc::new(AtomicUsize::new(0));
    let source = Arc::new(Mutex::new(None));
    f.port
        .submit(TaskConclusionProposal::Aborted(AbortCause::PeerTaskFailed));
    f.port.submit(TaskConclusionProposal::Failed {
        cause: ExecutionFailure::from_domain(Source {
            port: Arc::downgrade(&f.port),
            preparation: preparation.clone(),
            drops: drops.clone(),
            source: source.clone(),
        }),
        phase: TaskFailurePhase::Preparation,
    });
    let input = f.take_summary();
    let result = input
        .summary
        .apply(ConclusionState::default(), Diagnostics::default());
    *source.lock().unwrap() = result.state.source;
    assert_eq!(
        result.state.generation, 2,
        "retain the actual compressed Core watermark"
    );
    let accepted = f
        .port
        .prepare_conclusion(
            NonZeroU64::new(result.state.generation).unwrap(),
            result.state.accepted.unwrap(),
            result.state.source,
        )
        .unwrap();
    let expected = accepted.neutral().clone();
    f.publish(
        f.port
            .publication()
            .read()
            .with_conclusion(accepted)
            .unwrap()
            .with_diagnostics(&result.diagnostics)
            .unwrap(),
    );
    f.port.ingress().summary_consumed(input.cut).unwrap();
    assert!(matches!(
        f.port.prepare_source_retirement(),
        Err(ProjectionError::SourceStillBorrowed)
    ));
    let before = f.port.publication().read();
    let status = before.status().clone();
    let convergence = before.convergence();
    let diagnostics = before.secondary_diagnostics().clone();
    drop(before);
    let work_before = f.scope.snapshot().unwrap().work;
    f.port.retire_execution_port();
    let candidate = f.port.prepare_source_retirement().unwrap();
    assert!(candidate.accepted().is_none());
    assert_eq!(candidate.neutral_accepted(), Some(&expected));
    assert!(
        f.port.accepted().is_some(),
        "preparing is not a snapshot commit"
    );
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    f.publish(candidate);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    let actual = f.port.publication().read();
    assert!(actual.accepted().is_none());
    assert_eq!(actual.neutral_accepted(), Some(&expected));
    assert_eq!(actual.status(), &status);
    assert_eq!(actual.convergence(), convergence);
    assert_eq!(actual.secondary_diagnostics(), &diagnostics);
    let owner_failure = f.port.prepare_owner_failure().unwrap();
    assert!(
        owner_failure.accepted().is_none(),
        "OwnerFailed cannot recreate a retired rich source"
    );
    assert_eq!(owner_failure.neutral_accepted(), Some(&expected));
    assert_eq!(owner_failure.status(), &status);
    assert_eq!(owner_failure.convergence(), convergence);
    assert_eq!(owner_failure.secondary_diagnostics(), &diagnostics);
    f.port.notify_stopped();
    assert!(
        f.port.is_stopped(),
        "a published neutral receipt remains valid after source disposal"
    );
    assert_eq!(f.scope.snapshot().unwrap().work, work_before);
    assert!(
        !preparation.physical_bodies_exited(),
        "source disposal is not preparation whole exit"
    );
    assert!(f.port.health().is_healthy());
    for generation in [1, 2] {
        let older = Arc::new(
            AcceptedTaskConclusion::new(
                AcceptedConclusion::new(
                    f.port.identity(),
                    NonZeroU64::new(generation).unwrap(),
                    TaskConclusion::Terminated(
                        novarocks_execution_types::TerminationDetail::Aborted(
                            AbortCause::PeerTaskFailed,
                        ),
                    ),
                ),
                None::<ExecutionFailure>,
            )
            .unwrap(),
        );
        assert!(
            matches!(
                actual.with_conclusion(older),
                Err(ProjectionError::ConclusionGeneration)
            ),
            "rich-source retirement must never reset accepted generation to zero"
        );
    }
    let repeated = f.port.prepare_source_retirement().unwrap();
    assert_eq!(repeated.neutral_accepted(), Some(&expected));
    assert!(repeated.accepted().is_none());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    preparation.body_exited();
    assert!(preparation.physical_bodies_exited());
    f.finish();
}
#[test]
fn neutral_lifecycle_facts_commit_with_the_existing_task_projection() {
    use novarocks_worker_decisions::convergence::TaskConvergence;
    let f = fixture();
    let initial = f.port.publication().read();
    assert_eq!(initial.convergence(), TaskConvergence::new().snapshot());
    assert_eq!(initial.secondary_diagnostics().entries().len(), 0);
    let mut convergence = TaskConvergence::new();
    convergence.note_actual_stopped().unwrap();
    convergence.note_resources_converged().unwrap();
    let diagnostic = Diagnostic {
        phase: TaskFailurePhase::Execution,
        fact: FailureFact::new(
            FailureClass::Resource,
            crate::failure_reason::WorkerFailureReason::CompletionWorkUnresolved.reason(),
        ),
        detail: SafeDetail::truncating("cleanup fact after actual runtime exit"),
        cleanup: true,
    };
    let mut diagnostics = Diagnostics::default();
    diagnostics.record(diagnostic.clone());
    let prepared = initial
        .with_convergence(convergence.snapshot())
        .unwrap()
        .with_diagnostics(&diagnostics)
        .unwrap();
    assert_eq!(f.port.publication().read().convergence().version(), 0);
    assert_eq!(
        f.port
            .publication()
            .read()
            .secondary_diagnostics()
            .entries()
            .len(),
        0
    );
    f.publish(prepared);
    let actual = f.port.publication().read();
    assert_eq!(actual.convergence(), convergence.snapshot());
    assert_eq!(actual.status(), initial.status());
    assert!(actual.accepted().is_none());
    let entry = actual.secondary_diagnostics().entries().next().unwrap();
    assert_eq!(entry.kind(), crate::TaskDiagnosticKind::Cleanup);
    assert_eq!(entry.phase(), diagnostic.phase);
    assert_eq!(entry.fact(), diagnostic.fact);
    assert_eq!(entry.detail(), diagnostic.detail.as_str());
    let accepted = f
        .port
        .prepare_conclusion(NonZeroU64::new(1).unwrap(), TaskConclusion::Succeeded, None)
        .unwrap();
    let preserved = actual
        .with_status(actual.status().clone())
        .unwrap()
        .with_conclusion(accepted)
        .unwrap();
    assert_eq!(preserved.convergence(), actual.convergence());
    assert_eq!(
        preserved.secondary_diagnostics(),
        actual.secondary_diagnostics()
    );
    f.publish(preserved);
    assert_eq!(
        f.port.publication().read().convergence(),
        convergence.snapshot()
    );
    f.finish();
}
#[test]
fn neutral_projection_checks_real_versions_and_retained_diagnostic_history() {
    use novarocks_worker_decisions::convergence::TaskConvergence;
    let f = fixture();
    let initial = f.port.publication().read();
    let mut stopped = TaskConvergence::new();
    stopped.note_actual_stopped().unwrap();
    let mut released = TaskConvergence::new();
    released.note_output_released().unwrap();
    let projection = initial.with_convergence(stopped.snapshot()).unwrap();
    assert!(matches!(
        projection.with_convergence(released.snapshot()),
        Err(ProjectionError::SameVersionDifferentConvergence)
    ));
    assert!(matches!(
        projection.with_convergence(initial.convergence()),
        Err(ProjectionError::ConvergenceRegressed)
    ));
    released.note_conclusion_stable().unwrap();
    assert!(
        matches!(
            projection.with_convergence(released.snapshot()),
            Err(ProjectionError::ConvergenceRegressed)
        ),
        "a newer unrelated observation cannot clear positive stop evidence"
    );
    assert_eq!(
        projection
            .with_convergence(stopped.snapshot())
            .unwrap()
            .convergence(),
        stopped.snapshot()
    );
    let mut diagnostics = Diagnostics::default();
    for cleanup in [false, true, false, true] {
        diagnostics.record(Diagnostic {
            phase: TaskFailurePhase::Execution,
            fact: FailureFact::new(
                FailureClass::Invariant,
                crate::failure_reason::WorkerFailureReason::CompletionWorkUnresolved.reason(),
            ),
            detail: SafeDetail::truncating("ordered neutral diagnostic"),
            cleanup,
        });
    }
    let projection = projection.with_diagnostics(&diagnostics).unwrap();
    diagnostics.dropped = u64::MAX;
    let projection = projection.with_diagnostics(&diagnostics).unwrap();
    assert_eq!(projection.secondary_diagnostics().dropped(), u64::MAX);
    assert!(matches!(
        projection.with_diagnostics(&Diagnostics::default()),
        Err(ProjectionError::DiagnosticsRegressed)
    ));
    let mut regressed = diagnostics.clone();
    regressed.dropped -= 1;
    assert!(matches!(
        projection.with_diagnostics(&regressed),
        Err(ProjectionError::DiagnosticsRegressed)
    ));
    let mut changed = diagnostics.clone();
    changed.entries[0].cleanup = true;
    assert!(matches!(
        projection.with_diagnostics(&changed),
        Err(ProjectionError::DiagnosticsPrefixChanged)
    ));
    let mut oversized = diagnostics.clone();
    oversized.entries.push(diagnostics.entries[0].clone());
    assert!(matches!(
        projection.with_diagnostics(&oversized),
        Err(ProjectionError::DiagnosticsCapacity)
    ));
    assert_eq!(
        projection
            .with_diagnostics(&diagnostics)
            .unwrap()
            .secondary_diagnostics(),
        projection.secondary_diagnostics()
    );
    f.finish();
}
#[test]
fn execution_view_cannot_keep_its_own_accepted_source_and_task_owner_alive() {
    use novarocks_execution::runtime::task_control::TaskExecutionControl;
    #[derive(Debug)]
    struct CapturedControl {
        control: Arc<TaskExecutionControl>,
        dropped: Arc<AtomicUsize>,
    }
    impl std::fmt::Display for CapturedControl {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("captured Task control probe")
        }
    }
    impl std::error::Error for CapturedControl {}
    impl FailureProjection for CapturedControl {
        fn failure_fact(&self) -> FailureFact {
            FailureFact::new(
                FailureClass::Data,
                crate::failure_reason::WorkerFailureReason::ProtocolOwnerFailed.reason(),
            )
        }
    }
    impl Drop for CapturedControl {
        fn drop(&mut self) {
            assert!(self.control.is_stopped());
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
    let f = fixture();
    let view = f.port.execution_port();
    let control = Arc::new(
        TaskExecutionControl::for_test(
            f.port.identity(),
            view.clone(),
            TaskFailurePhase::Execution,
        )
        .unwrap(),
    );
    let dropped = Arc::new(AtomicUsize::new(0));
    control.report_failure(ExecutionFailure::from_domain(CapturedControl {
        control: control.clone(),
        dropped: dropped.clone(),
    }));
    let summary = f.take_summary();
    let result = summary
        .summary
        .apply(ConclusionState::default(), Diagnostics::default());
    let accepted = f
        .port
        .prepare_conclusion(
            NonZeroU64::new(result.state.generation).unwrap(),
            result.state.accepted.unwrap(),
            result.state.source,
        )
        .unwrap();
    let next = f
        .port
        .publication()
        .read()
        .with_conclusion(accepted)
        .unwrap();
    f.publish(next);
    f.port.ingress().summary_consumed(summary.cut).unwrap();
    f.port.notify_stopped();
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    assert_eq!(
        Arc::strong_count(&f.port),
        1,
        "source -> captured control -> execution view must not strongly retain the owning port"
    );
    let weak = Arc::downgrade(&f.port);
    let health = f.port.health();
    f.port.retire_execution_port();
    assert!(view.is_stopped());
    assert!(
        view.accepted().is_none(),
        "closed execution views cannot borrow rich projections"
    );
    assert!(
        health.is_healthy(),
        "closing the borrow gate alone is not unresolved exit"
    );
    f.finish();
    assert!(weak.upgrade().is_none());
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert!(control.is_stopped());
    assert_eq!(
        control.error().unwrap().failure_fact().class(),
        FailureClass::Invariant
    );
    assert!(health.failure().is_some());
}
#[test]
fn closing_execution_borrowing_wakes_existing_observers_and_refuses_late_sources() {
    use novarocks_execution::runtime::task_control::{
        TaskExecutionControl, TaskExecutionOwnerRetired,
    };
    struct LateSource {
        view: Arc<TaskExecutionControl>,
        dropped: Arc<AtomicUsize>,
        thread: std::thread::ThreadId,
    }
    impl std::fmt::Debug for LateSource {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("late source probe")
        }
    }
    impl std::fmt::Display for LateSource {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("late source probe")
        }
    }
    impl std::error::Error for LateSource {}
    impl FailureProjection for LateSource {
        fn failure_fact(&self) -> FailureFact {
            FailureFact::new(
                FailureClass::Data,
                crate::failure_reason::WorkerFailureReason::ProtocolOwnerFailed.reason(),
            )
        }
    }
    impl Drop for LateSource {
        fn drop(&mut self) {
            assert_eq!(
                std::thread::current().id(),
                self.thread,
                "late source disposal belongs to its original submitting stack"
            );
            assert!(self.view.is_stopped());
            assert!(self.view.accepted().is_none());
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
    let f = fixture();
    let view = f.port.execution_port();
    let control = Arc::new(
        TaskExecutionControl::for_test(
            f.port.identity(),
            view.clone(),
            TaskFailurePhase::Preparation,
        )
        .unwrap(),
    );
    let observable = control.stop_observable();
    let weak = Arc::downgrade(&control);
    let notifications = Arc::new(AtomicUsize::new(0));
    let seen = notifications.clone();
    observable.add_observer(Arc::new(move || {
        let control = weak.upgrade().unwrap();
        assert!(control.is_stopped());
        seen.fetch_add(1, Ordering::SeqCst);
    }));
    assert!(Arc::ptr_eq(&observable, &f.port.stop_observable()));
    assert!(!control.is_stopped());
    f.port.retire_execution_port();
    f.port.retire_execution_port();
    assert_eq!(notifications.load(Ordering::SeqCst), 1);
    assert!(control.wait_until_stopped(Duration::ZERO));
    assert!(
        !f.port.is_stopped(),
        "closing borrowing is not a producer-stop publication"
    );
    assert!(f.port.accepted().is_none());
    assert!(f.port.health().is_healthy());
    let dropped = Arc::new(AtomicUsize::new(0));
    control.report_failure(ExecutionFailure::from_domain(LateSource {
        view: control.clone(),
        dropped: dropped.clone(),
        thread: std::thread::current().id(),
    }));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert_eq!(f.wakes.load(Ordering::SeqCst), 0);
    assert_eq!(f.port.ingress().retained_sources(), 0);
    let expected = TaskExecutionOwnerRetired::new(f.port.identity()).failure_fact();
    assert_eq!(f.port.health().failure().unwrap().fact(), expected);
    assert_eq!(
        f.port.health().failure().unwrap().origin(),
        ExecutionExitOrigin::Task {
            identity: f.port.identity(),
            phase: TaskFailurePhase::Preparation,
        }
    );
    assert_eq!(control.error().unwrap().failure_fact(), expected);
    f.finish();
}
#[test]
fn owner_failure_projection_publishes_a_nonterminal_invariant_and_preserves_prior_promises() {
    let f = fixture();
    let projection = f.port.prepare_owner_failure().unwrap();
    assert!(f.port.accepted().is_none(), "preparing is not publication");
    assert!(!f.port.is_stopped());
    assert_eq!(projection.status().state(), TaskState::Failing);
    assert!(!projection.status().installed());
    assert!(!projection.status().is_terminal());
    let failure = projection.accepted().unwrap();
    let TaskConclusion::Terminated(novarocks_execution_types::TerminationDetail::Failed(detail)) =
        failure.neutral().conclusion()
    else {
        panic!("an unpublished Task gets the fixed owner failure");
    };
    assert_eq!(detail.fact().class(), FailureClass::Invariant);
    assert_eq!(detail.phase(), TaskFailurePhase::Preparation);
    f.publish(projection);
    f.port.notify_stopped();
    let again = f.port.prepare_owner_failure().unwrap();
    assert!(Arc::ptr_eq(&failure, &again.accepted().unwrap()));
    assert_eq!(&f.port.current(), again.status());
    f.finish();

    for conclusion in [
        TaskConclusion::Succeeded,
        TaskConclusion::Terminated(novarocks_execution_types::TerminationDetail::Aborted(
            AbortCause::PeerTaskFailed,
        )),
    ] {
        let f = fixture();
        let accepted = f
            .port
            .prepare_conclusion(NonZeroU64::new(1).unwrap(), conclusion, None)
            .unwrap();
        f.publish(
            f.port
                .publication()
                .read()
                .with_conclusion(accepted.clone())
                .unwrap(),
        );
        let failure = f.port.prepare_owner_failure().unwrap();
        assert!(Arc::ptr_eq(&accepted, &failure.accepted().unwrap()));
        assert_eq!(failure.status(), &f.port.current());
        f.finish();
    }
}
#[test]
fn process_memory_handoff_and_first_failure_precede_running_and_parked_stop() {
    use novarocks_execution_types::TerminationDetail;
    use std::time::Instant;
    for other_first in [false, true] {
        let f = fixture();
        let view = f.port.execution_port();
        let status = TaskStatus::try_new_with_installed(
            f.port.identity(),
            TaskStatusVersion::new(2).unwrap(),
            TaskState::Running,
            None,
            TaskOutputFacts::new(false),
            true,
        )
        .unwrap();
        assert_eq!(f.port.process_memory_phase(), None);
        f.publish(f.port.publication().read().with_status(status).unwrap());
        assert_eq!(
            f.port.process_memory_phase(),
            Some(TaskFailurePhase::Execution)
        );
        let notifications = Arc::new(AtomicUsize::new(0));
        let seen = notifications.clone();
        f.port.stop_observable().add_observer(Arc::new(move || {
            seen.fetch_add(1, Ordering::SeqCst);
        }));
        let cause = ExecutionFailure::process_memory_limit(16, 18).unwrap();
        let original: ExecutionFailure =
            novarocks_functions::KernelFailure::ResourceExhausted.into();
        let expected = if other_first {
            original.failure_fact()
        } else {
            cause.failure_fact()
        };
        assert_eq!(
            f.port.submit_process_memory(cause.clone(), || false),
            Err(crate::ProcessMemoryOutcome::Stopping)
        );
        assert_eq!(f.wakes.load(Ordering::SeqCst), 0);
        let mut checked = None;
        let submission = f
            .port
            .submit_process_memory(cause.clone(), || {
                if other_first {
                    view.submit(TaskConclusionProposal::Failed {
                        cause: original.clone(),
                        phase: TaskFailurePhase::Execution,
                    });
                }
                checked = Some(Instant::now());
                true
            })
            .unwrap();
        assert!(checked.unwrap() <= submission.at && submission.at <= Instant::now());
        assert!(submission.transferred && !submission.error);
        assert_eq!(submission.discarded, other_first);
        assert!(view.accepted().is_none());
        assert!(!view.wait_until_stopped(Duration::ZERO));
        let input = f.take_summary();
        let result = input
            .summary
            .apply(ConclusionState::default(), Diagnostics::default());
        assert_eq!(result.state.generation, 1);
        let accepted = f
            .port
            .prepare_conclusion(
                NonZeroU64::new(1).unwrap(),
                result.state.accepted.unwrap(),
                result.state.source,
            )
            .unwrap();
        let TaskConclusion::Terminated(TerminationDetail::Failed(detail)) =
            accepted.neutral().conclusion()
        else {
            panic!("one accepted original failure");
        };
        assert_eq!(detail.fact(), expected);
        assert_eq!(detail.phase(), TaskFailurePhase::Execution);
        f.publish(
            f.port
                .publication()
                .read()
                .with_conclusion(accepted)
                .unwrap(),
        );
        f.port.ingress().summary_consumed(input.cut).unwrap();
        assert_eq!(
            f.port.submit_process_memory(cause, || true),
            Err(crate::ProcessMemoryOutcome::Stale)
        );
        assert!(!view.is_stopped());
        f.port.signal_stopped();
        assert!(view.wait_until_stopped(Duration::ZERO));
        assert_eq!(notifications.load(Ordering::SeqCst), 0);
        f.port.notify_stop_observers();
        assert_eq!(notifications.load(Ordering::SeqCst), 1);
        assert_eq!(view.accepted().unwrap().neutral().generation().get(), 1);
        drop(original);
        f.finish();
    }
}

#[test]
fn process_memory_records_a_lost_handoff_but_skips_closed_or_retired_ports() {
    for retire in [false, true] {
        let f = fixture();
        f.publish(
            f.port
                .publication()
                .read()
                .with_status(TaskStatus::created(f.port.identity()))
                .unwrap(),
        );
        assert_eq!(
            f.port.process_memory_phase(),
            Some(TaskFailurePhase::Preparation)
        );
        let cause = ExecutionFailure::process_memory_limit(16, 16).unwrap();
        if retire {
            f.port.retire_execution_port();
        } else {
            let receipt = f
                .port
                .submit_process_memory(cause.clone(), || {
                    f.port.ingress().fail();
                    true
                })
                .unwrap();
            assert!(!receipt.transferred && receipt.discarded && !receipt.error);
        }
        assert_eq!(
            f.port.submit_process_memory(cause, || true),
            Err(crate::ProcessMemoryOutcome::Stale)
        );
        assert!(f.port.accepted().is_none());
        assert_eq!(f.port.ingress().retained_sources(), 0);
        f.finish();
    }
}

#[test]
fn submitting_only_hands_off_and_a_compressed_core_generation_publishes_through_the_runtime() {
    let f = fixture();
    let view = f.port.execution_port();
    assert!(Arc::ptr_eq(&view.execution_health(), &f.port.health()));
    let original: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    view.submit(TaskConclusionProposal::Aborted(AbortCause::PeerTaskFailed));
    view.submit(TaskConclusionProposal::Failed {
        cause: original.clone(),
        phase: TaskFailurePhase::Execution,
    });
    assert!(f.port.accepted().is_none());
    assert_eq!(f.wakes.load(Ordering::SeqCst), 2);
    let input = f.take_summary();
    let result = input
        .summary
        .apply(ConclusionState::default(), Diagnostics::default());
    assert_eq!(result.state.generation, 2);
    let accepted = f
        .port
        .prepare_conclusion(
            NonZeroU64::new(result.state.generation).unwrap(),
            result.state.accepted.unwrap(),
            result.state.source,
        )
        .unwrap();
    assert!(std::ptr::eq(
        accepted.originating_failure().unwrap().cause(),
        original.cause()
    ));
    assert!(
        f.port.accepted().is_none(),
        "preparing an effect is not publication"
    );
    f.publish(
        f.port
            .publication()
            .read()
            .with_conclusion(accepted)
            .unwrap(),
    );
    f.port.ingress().summary_consumed(input.cut).unwrap();
    assert!(
        !f.port.is_stopped(),
        "the post-publication stop effect installs the presence hint"
    );
    f.port.notify_stopped();
    assert!(view.wait_until_stopped(Duration::ZERO));
    assert!(Arc::ptr_eq(
        &view.accepted().unwrap(),
        &f.port.accepted().unwrap()
    ));
    assert_eq!(f.port.accepted().unwrap().neutral().generation().get(), 2);
    assert!(std::ptr::eq(
        f.port
            .accepted()
            .unwrap()
            .originating_failure()
            .unwrap()
            .cause(),
        original.cause()
    ));
    drop(original);
    f.finish();
}
#[test]
fn a_failed_handoff_wakes_its_live_custodian_without_accepting_late_sources() {
    let f = fixture();
    f.port.ingress().fail();
    f.port.submit(TaskConclusionProposal::Succeeded);
    let cause: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    f.port.submit(TaskConclusionProposal::Failed {
        cause: cause.clone(),
        phase: TaskFailurePhase::Execution,
    });
    f.port.report_cleanup(&cause, TaskFailurePhase::Execution);
    assert_eq!(f.wakes.load(Ordering::SeqCst), 2);
    assert_eq!(f.port.ingress().retained_sources(), 0);
    assert!(f.port.accepted().is_none());
    f.finish();
}
#[test]
fn an_isolated_observation_does_not_publish_a_task_conclusion() {
    let f = fixture();
    let cause: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    f.port.report_cleanup(&cause, TaskFailurePhase::Execution);
    f.port
        .report_unresolved(cause.failure_fact(), TaskFailurePhase::Execution);
    let input = f.take_summary();
    let result = input
        .summary
        .apply(ConclusionState::default(), Diagnostics::default());
    assert!(result.state.accepted.is_none());
    assert_eq!(result.diagnostics.entries.len(), 1);
    assert!(result.diagnostics.entries[0].cleanup);
    assert!(f.port.accepted().is_none());
    assert!(f.port.health().failure().is_some());
    assert_eq!(
        f.port.health().failure().unwrap().fact().class(),
        FailureClass::Resource
    );
    f.port.ingress().summary_consumed(input.cut).unwrap();
    f.finish();
}
#[test]
fn projection_rejects_host_reordering_without_readjudicating_core_policy() {
    let f = fixture();
    let status = |version, state, installed| {
        TaskStatus::try_new_with_installed(
            f.port.identity(),
            TaskStatusVersion::new(version).unwrap(),
            state,
            None,
            TaskOutputFacts::new(false),
            installed,
        )
        .unwrap()
    };
    let current = f
        .port
        .publication()
        .read()
        .with_status(status(3, TaskState::Running, true))
        .unwrap();
    assert!(matches!(
        current.with_status(status(2, TaskState::Planned, false)),
        Err(ProjectionError::StatusRegressed)
    ));
    assert!(matches!(
        current.with_status(status(3, TaskState::Flushing, true)),
        Err(ProjectionError::SameVersionDifferentStatus)
    ));
    assert!(matches!(
        f.port.prepare_conclusion(
            NonZeroU64::new(1).unwrap(),
            TaskConclusion::Succeeded,
            Some(SourceId(999))
        ),
        Err(TaskConclusionRefusal {
            error: ProjectionError::MissingSource(SourceId(999)),
            source: None,
        })
    ));
    assert_eq!(f.port.current().version(), TaskStatusVersion::FIRST);
    f.finish();
}

#[test]
fn conclusion_refusal_keeps_the_same_originating_carrier_and_paid_source_guard() {
    let f = fixture();
    let original: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    f.port.submit(TaskConclusionProposal::Failed {
        cause: original.clone(),
        phase: TaskFailurePhase::Execution,
    });
    let input = f.take_summary();
    let result = input
        .summary
        .apply(ConclusionState::default(), Diagnostics::default());
    let id = result.state.source.expect("actual pure summary source id");
    let refusal = f
        .port
        .prepare_conclusion(
            NonZeroU64::new(result.state.generation).unwrap(),
            TaskConclusion::Succeeded,
            Some(id),
        )
        .unwrap_err();
    assert_eq!(
        refusal.error,
        ProjectionError::InvalidSource(ConclusionSourceError::UnexpectedOriginatingFailure)
    );
    let retained = refusal.source.expect("the unchanged original source guard");
    assert!(std::ptr::eq(retained.cause(), original.cause()));
    let observation = f.port.ingress().source_inventory(id).unwrap();
    assert_eq!(observation.phase, SourcePositionPhase::Taken);
    assert_eq!(observation.source, Some(id));
    assert!(!observation.custody.actual_exit_ready().unwrap());
    assert!(!observation.custody.try_retire().unwrap());
    assert!(!observation.custody.reusable());
    f.port.ingress().summary_consumed(input.cut).unwrap();
    drop(retained);
    assert!(
        !observation.custody.actual_exit_ready().unwrap(),
        "the real early ExecutionFailure alias still retains the source node"
    );
    drop(original);
    assert!(observation.custody.actual_exit_ready().unwrap());
    assert!(!observation.custody.reusable());
    assert_eq!(f.port.ingress().retained_sources(), 1);
    f.finish();
}

#[test]
fn submit_bind_unwind_still_wakes_the_live_custodian_after_the_cut_unlocks() {
    struct BindNotice {
        ingress: Mutex<Weak<TaskProposalIngress>>,
        calls: AtomicUsize,
        observed_after_unwind: AtomicBool,
    }
    impl TaskPendingNotice for BindNotice {
        fn pending(&self) {
            let ingress = self.ingress.lock().unwrap().upgrade().unwrap();
            // This reenters the actual cut fence, rather than a test lock.
            let observed = ingress.pair_inventory(PairRoute::Open).unwrap();
            let source = observed
                .into_iter()
                .find(|position| position.source.is_some())
                .expect("the original claim has its actual source identity");
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                assert_eq!(source.phase, SourcePositionPhase::Pending);
                assert_eq!(
                    source.custody.phase(),
                    novarocks_control_runtime::exit_custody::ExitCustodyPhase::Unresolved
                );
                panic!("controlled failure of the binder's original pending notice");
            }
            assert_eq!(source.phase, SourcePositionPhase::Abandoned);
            assert_eq!(
                source.custody.phase(),
                novarocks_control_runtime::exit_custody::ExitCustodyPhase::Unresolved
            );
            assert!(!source.custody.actual_exit_ready().unwrap());
            self.observed_after_unwind.store(true, Ordering::SeqCst);
        }
    }
    let notice = Arc::new(BindNotice {
        ingress: Mutex::new(Weak::new()),
        calls: AtomicUsize::new(0),
        observed_after_unwind: AtomicBool::new(false),
    });
    let f = fixture_with_source_notice(Some(notice.clone()), true);
    *notice.ingress.lock().unwrap() = Arc::downgrade(f.port.ingress());
    assert_eq!(notice.calls.load(Ordering::SeqCst), 0);
    let before = f.port.ingress().pair_inventory(PairRoute::Open).unwrap();
    assert_eq!(before[0].phase, SourcePositionPhase::Available);
    assert_eq!(
        before[0].custody.phase(),
        novarocks_control_runtime::exit_custody::ExitCustodyPhase::Admitted
    );
    assert!(f.scope.gates().unwrap().stopped);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        f.port.submit(TaskConclusionProposal::Failed {
            cause: novarocks_functions::KernelFailure::ResourceExhausted.into(),
            phase: TaskFailurePhase::Execution,
        });
    }));
    assert!(result.is_err());
    assert_eq!(notice.calls.load(Ordering::SeqCst), 2);
    assert!(notice.observed_after_unwind.load(Ordering::SeqCst));
    let original = f
        .port
        .ingress()
        .pair_inventory(PairRoute::Open)
        .unwrap()
        .into_iter()
        .find(|position| position.source.is_some())
        .unwrap();
    assert_eq!(original.phase, SourcePositionPhase::Abandoned);
    assert!(!original.custody.reusable());
    assert!(!f.ledger.unresolved_work().is_empty());
    assert_eq!(f.scope.snapshot().unwrap().work, 5);
    assert!(f.port.health().failure().is_some());
    // The deliberately damaged original Work stays Unknown. This test
    // cannot finish it, acknowledge its report or claim an empty ledger.
    let unresolved = f.ledger.unresolved_work();
    let scope = f.scope.snapshot().unwrap();
    f.runtime.close_actor_admission(actor()).unwrap();
    while let Some(original_host_turn) = f.runtime.claim_host_actor() {
        original_host_turn.release(false).unwrap();
    }
    // Publisher has no queued input or failure-publication batch. Close
    // only its unused builtin sources before dropping the actual runtime;
    // sealing still supplies no Work, report, Scope or actor exit proof.
    f.runtime.seal_actor(actor()).unwrap();
    assert_eq!(
        f.runtime.failure_source_state(actor()).unwrap(),
        novarocks_control_runtime::actor_turn::FailureSourceState::ClosedDrained
    );
    assert_eq!(
        f.runtime.timer_source_state(actor()).unwrap(),
        novarocks_control_runtime::actor_turn::TimerSourceState::ClosedDrained
    );
    assert_eq!(f.ledger.unresolved_work(), unresolved);
    assert_eq!(f.scope.snapshot().unwrap(), scope);
    assert!(!original.custody.reusable());
    assert!(f.port.health().failure().is_some());
}

/// The internal summary must carry the original active cause or passive fact,
/// and only an accepted Task is allowed to consume a non-empty summary.
#[test]
fn worker_exit_reports_reach_only_the_original_live_task() {
    use novarocks_execution::runtime::task_control::TaskExecutionControl;
    use novarocks_execution_types::TerminationDetail;
    let health = Arc::new(ExecutionHealth::for_worker());
    for installed in [false, true] {
        for passive in [false, true] {
            let f = fixture_with_health(None, false, health.clone());
            let identity = f.port.identity();
            let phase = if installed {
                TaskFailurePhase::Execution
            } else {
                TaskFailurePhase::Preparation
            };
            let status = if installed {
                TaskStatus::try_new_with_installed(
                    identity,
                    TaskStatusVersion::new(2).unwrap(),
                    TaskState::Running,
                    None,
                    TaskOutputFacts::new(false),
                    true,
                )
                .unwrap()
            } else {
                TaskStatus::created(identity)
            };
            f.publish(f.port.publication().read().with_status(status).unwrap());
            let cause: ExecutionFailure =
                novarocks_functions::KernelFailure::ResourceExhausted.into();
            let fact = cause.failure_fact();
            if passive {
                let origin = ExecutionExitOrigin::TaskWithoutPhase(identity);
                health.report_unresolved(origin, fact);
                health.report_unresolved(origin, fact);
                assert_eq!(f.wakes.load(Ordering::Acquire), 1);
                assert_eq!(f.port.ingress().retained_sources(), 0);
                f.port.observe_execution_exit_failure();
                f.port.observe_execution_exit_failure();
            } else {
                let control =
                    TaskExecutionControl::for_test(identity, f.port.execution_port(), phase)
                        .unwrap();
                control.report_unresolved_exit(&cause);
            }
            let input = f.take_summary();
            let result = input
                .summary
                .apply(ConclusionState::default(), Diagnostics::default());
            assert_eq!(result.state.generation, 1);
            let accepted = f
                .port
                .prepare_conclusion(
                    NonZeroU64::new(1).unwrap(),
                    result.state.accepted.unwrap(),
                    result.state.source,
                )
                .unwrap();
            let TaskConclusion::Terminated(TerminationDetail::Failed(detail)) =
                accepted.neutral().conclusion()
            else {
                panic!("the observed failure must reach the live Task");
            };
            assert_eq!(detail.fact(), fact);
            assert_eq!(detail.phase(), phase);
            if !passive {
                assert!(std::ptr::eq(
                    accepted.originating_failure().unwrap().cause(),
                    cause.cause()
                ));
            }
            f.publish(
                f.port
                    .publication()
                    .read()
                    .with_conclusion(accepted)
                    .unwrap(),
            );
            f.port.ingress().summary_consumed(input.cut).unwrap();
            drop(cause);
            f.finish();
            assert!(health.failure().is_none());
        }
    }
}

/// The bootstrap port predates the actual Accepted projection. The fallback
/// must wake the NodeExecution without submitting a forbidden Task summary.
#[test]
fn loading_exit_failure_does_not_send_an_unaccepted_task_summary() {
    struct Notice {
        task: AtomicUsize,
        node_execution: AtomicUsize,
    }
    impl TaskPendingNotice for Notice {
        fn pending(&self) {
            self.task.fetch_add(1, Ordering::Release);
        }
        fn node_execution_failed(&self) {
            self.node_execution.fetch_add(1, Ordering::Release);
        }
    }
    let notice = Arc::new(Notice {
        task: AtomicUsize::new(0),
        node_execution: AtomicUsize::new(0),
    });
    let f = fixture_with_health(
        Some(notice.clone()),
        false,
        Arc::new(ExecutionHealth::for_worker()),
    );
    let cause: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    f.port
        .report_unresolved(cause.failure_fact(), TaskFailurePhase::Preparation);
    f.port.observe_execution_exit_failure();
    assert_eq!(notice.task.load(Ordering::Acquire), 1);
    assert_eq!(notice.node_execution.load(Ordering::Acquire), 1);
    assert_eq!(f.port.ingress().retained_sources(), 0);
    assert!(f.port.ingress().try_take_open_summary().unwrap().is_none());
    f.finish();
}
