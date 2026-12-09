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

use super::{fixtures::TURN, gate::chunk};
use crate::exec::chunk::Chunk;
use crate::exec::operators::{
    LocalExchangeSourceFactory,
    local_exchanger::{LocalExchangePartitionSpec, LocalExchanger},
};
use crate::exec::pipeline::{
    driver::{DriverState, PipelineDriver},
    driver_step::{DriverStep, FundingPoll},
    input::RawInput,
    operator::{BlockedReason, Operator, OperatorLifecycle},
    operator_factory::OperatorFactory,
    shape::StepOperator,
    step::{AdmissionNext, InputResult, NextStep, StepResult},
};
use crate::runtime::{
    execution_runtime::test_execution_runtime,
    node_memory::{
        FundingRequest, MemoryWaitOwner, MemoryWaitPhase, NewDomainRequest, SettlementWait,
    },
    query_memory::QueryMemoryBinding,
    runtime_state::RuntimeState,
    task::ExecutionResult,
};
use novarocks_memory::{AccountKind, ExternalRef, RequestOutcome};
use novarocks_types::{AttemptId, QueryExecutionId, QueryId};
use std::num::NonZeroU64;
use std::sync::{
    Arc, Barrier,
    atomic::{AtomicUsize, Ordering},
};

const MIB: u64 = 1024 * 1024;

struct RequestingSink {
    request: Option<FundingRequest<NewDomainRequest>>,
    offers: Arc<AtomicUsize>,
}

impl OperatorLifecycle for RequestingSink {
    fn name(&self) -> &str {
        "REQUESTING_SINK"
    }
}

impl StepOperator for RequestingSink {
    fn initial_step(&self) -> NextStep {
        NextStep::NeedInput
    }

    fn try_push(&mut self, ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        self.offers.fetch_add(1, Ordering::Relaxed);
        let mut try_offer = || {
            if self.request.is_none() {
                self.request = Some(ctx.bind_funding_request(NewDomainRequest::new(12 * MIB))?);
            }
            ctx.poll_funding_request(self.request.as_ref().unwrap())
        };
        match try_offer() {
            Ok(FundingPoll::Pending(wait)) => InputResult::Deferred {
                input,
                next: AdmissionNext::Wait(wait),
            },
            Ok(FundingPoll::Ready(Ok(grant))) => {
                let (domain, scope) = grant.activate(0).unwrap();
                scope.finish();
                domain.stop_producing().unwrap();
                InputResult::Accepted(Ok(StepResult::new(None, NextStep::NeedInput, 1)))
            }
            Ok(FundingPoll::Ready(Err(cause))) => InputResult::Rejected {
                input,
                failure: cause.into(),
            },
            Err(failure) => InputResult::Rejected { input, failure },
        }
    }

    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        Ok(())
    }
}

struct SweepStage {
    primed: Option<Chunk>,
    accepted: Arc<AtomicUsize>,
}

impl OperatorLifecycle for SweepStage {
    fn name(&self) -> &str {
        "MEMORY_WAIT_SWEEP_STAGE"
    }
}

impl StepOperator for SweepStage {
    fn initial_step(&self) -> NextStep {
        if self.primed.is_some() {
            NextStep::Runnable
        } else {
            NextStep::NeedInput
        }
    }

    fn try_push(&mut self, _: &mut DriverStep<'_>, _: RawInput) -> InputResult {
        self.accepted.fetch_add(1, Ordering::Relaxed);
        InputResult::Accepted(Ok(StepResult::new(None, NextStep::NeedInput, 1)))
    }

    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(self.primed.take(), NextStep::NeedInput, 1))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        Ok(())
    }
}

#[test]
fn a_deferred_push_keeps_its_input_while_the_original_sweep_advances_another_edge() {
    let runtime = test_execution_runtime();
    let authority = runtime.memory_authority();
    let node = runtime.node_memory();
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(16 * MIB).unwrap())
        .unwrap();
    let backing = authority
        .create_account(AccountKind::Service, ExternalRef::NONE)
        .unwrap();
    let RequestOutcome::Granted(protected) =
        authority.request_domain_for_scope(&backing, 37 * MIB, 128)
    else {
        panic!("fixture requires existing rights to remain held");
    };
    let query_id = QueryId::new(21, 2);
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::try_new(execution, authority.clone(), work.clone()).unwrap();
    let state = RuntimeState::for_local_execution(
        None,
        None,
        Some(query_id),
        None,
        None,
        None,
        Some(runtime.clone()),
    )
    .with_query_memory(Some(binding));
    let exchange =
        LocalExchanger::new_with_limits(1, 1, LocalExchangePartitionSpec::Single, 1 << 20, 100);
    exchange.accept(None, chunk(1)).unwrap();
    let upstream_accepted = Arc::new(AtomicUsize::new(0));
    let offers = Arc::new(AtomicUsize::new(0));
    let operators: Vec<Box<dyn Operator>> = vec![
        LocalExchangeSourceFactory::new(1, 1, exchange).create(1, 0),
        Box::new(SweepStage {
            primed: None,
            accepted: upstream_accepted.clone(),
        }),
        Box::new(SweepStage {
            primed: Some(chunk(2)),
            accepted: Arc::new(AtomicUsize::new(0)),
        }),
        Box::new(RequestingSink {
            request: None,
            offers: offers.clone(),
        }),
    ];
    let mut driver = PipelineDriver::new(0, operators, None, Vec::new(), Arc::new(state), None);

    let sibling = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(16 * MIB).unwrap())
        .unwrap();
    let entered = Barrier::new(2);
    let leave = Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            sibling
                .run_work_scope(|| {
                    entered.wait();
                    leave.wait();
                })
                .unwrap();
            node.publish();
        });
        entered.wait();
        let state = driver.process(TURN);
        let waits = node.waits();
        let original_accepted = upstream_accepted.load(Ordering::Relaxed);
        let original_offers = offers.load(Ordering::Relaxed);
        leave.wait();
        assert_eq!(state, DriverState::Blocked(BlockedReason::Memory));
        assert_eq!(original_accepted, 1);
        assert_eq!(original_offers, 1);
        assert_eq!(waits.len(), 1);
        assert_eq!(waits[0].owner, MemoryWaitOwner::Account(work.id()));
        assert!(matches!(waits[0].phase, MemoryWaitPhase::Settling { .. }));
    });

    protected.stop_producing().unwrap();
    node.publish();
    assert_eq!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::InputEmpty)
    );
    assert_eq!(offers.load(Ordering::Relaxed), 2);
    assert_eq!(upstream_accepted.load(Ordering::Relaxed), 1);
    assert!(node.waits().is_empty());
    drop(driver);
    runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn driver_waits_for_an_original_sibling_scope_without_self_waking() {
    settle_after_original_activity(true);
}

#[test]
fn driver_settlement_observes_one_page_and_waits_for_other_active_work() {
    settle_after_original_activity(false);
}

fn settle_after_original_activity(same_work: bool) {
    let runtime = test_execution_runtime();
    let authority = runtime.memory_authority();
    let node = runtime.node_memory();
    let make_work = || {
        authority
            .create_governed_work_with_slots(
                ExternalRef::NONE,
                NonZeroU64::new(16 * MIB).unwrap(),
                2,
            )
            .unwrap()
    };
    let work = make_work();
    let other = if same_work { work.clone() } else { make_work() };
    let backing = authority
        .create_account(AccountKind::Service, ExternalRef::NONE)
        .unwrap();
    let RequestOutcome::Granted(protected) =
        authority.request_domain_for_scope(&backing, 37 * MIB, 128)
    else {
        panic!("fixture requires other rights to remain held");
    };
    // More live records than the retired 64-visit turn credit. Their
    // complete observation must fit in the Memory-owned page.
    let _other_records = (0..=64).map(|_| make_work()).collect::<Vec<_>>();
    let query_id = QueryId::new(21, 1);
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::try_new(execution, authority.clone(), work.clone()).unwrap();
    let state = RuntimeState::for_local_execution(
        None,
        None,
        Some(query_id),
        None,
        None,
        None,
        Some(runtime.clone()),
    )
    .with_query_memory(Some(binding));
    let exchange =
        LocalExchanger::new_with_limits(1, 1, LocalExchangePartitionSpec::Single, 1 << 20, 100);
    exchange.accept(None, chunk(1)).unwrap();
    assert!(exchange.finish_producer());
    let offers = Arc::new(AtomicUsize::new(0));
    let operators: Vec<Box<dyn Operator>> = vec![
        LocalExchangeSourceFactory::new(1, 1, exchange).create(1, 0),
        Box::new(RequestingSink {
            request: None,
            offers: offers.clone(),
        }),
    ];
    let mut driver = PipelineDriver::new(0, operators, None, Vec::new(), Arc::new(state), None);
    let entered = Barrier::new(2);
    let leave = Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            other
                .run_work_scope(|| {
                    entered.wait();
                    leave.wait();
                })
                .unwrap();
            node.publish();
        });
        entered.wait();
        let pages_before = authority.settlement_snapshot().step.pages;
        let observed = driver.process(TURN);
        let pages_after = authority.settlement_snapshot().step.pages;
        let wait_snapshot = node.waits();
        let frontier = driver.blocked_observable_snapshot();
        // Always let the fixture exit before asserting, including on a failure.
        let still_quiet = frontier
            .as_ref()
            .is_some_and(|(endpoint, generation, _)| endpoint.generation() == *generation);
        leave.wait();
        assert_eq!(pages_after - pages_before, 1);
        assert_eq!(observed, DriverState::Blocked(BlockedReason::Memory));
        assert_eq!(offers.load(Ordering::Relaxed), 1);
        assert!(
            still_quiet,
            "the driver's empty Work turn woke its own activity wait"
        );
        assert!(matches!(
            &wait_snapshot[0].phase,
            MemoryWaitPhase::Settling {
                next: SettlementWait::Activity,
                ..
            }
        ));
    });

    let DriverState::Failed(cause) = driver.process(TURN) else {
        panic!("the original funding request must conclude in the resumed time slice");
    };
    let domain = std::error::Error::source(&cause).unwrap();
    let receipt = domain.source().and_then(|source| {
        source.downcast_ref::<crate::runtime::node_memory::FundingRequestFailure>()
    });
    assert!(matches!(
        receipt,
        Some(crate::runtime::node_memory::FundingRequestFailure::SharedShortage(receipt))
            if receipt.coverage.complete
    ));
    assert!(node.waits().is_empty());
    assert_eq!(offers.load(Ordering::Relaxed), 2);
    protected.stop_producing().unwrap();
    runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn zero_slice_rotates_settlement_pages_through_the_original_dataflow() {
    use crate::runtime::node_memory::{FundingAttempt, FundingAttemptPhase, FundingOperation};
    use novarocks_memory::{
        Account, CoverageReceipt, MemoryAuthority, RecordVisitBudget, SettlementNext,
        SettlementProgress,
    };
    use std::{sync::Mutex, time::Duration};

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Event {
        Initial,
        Page { accepted_upstream: usize },
        Consumed,
    }

    struct PhasedRequest {
        coverage: CoverageReceipt,
        events: Arc<Mutex<Vec<Event>>>,
        accepted_upstream: Arc<AtomicUsize>,
        remaining: u8,
    }

    impl FundingOperation for PhasedRequest {
        type Authorization = ();

        fn requested_growth(&self) -> u64 {
            1
        }

        fn attempt(
            &mut self,
            _: &MemoryAuthority,
            _: &Account,
            _: &mut RecordVisitBudget,
            phase: FundingAttemptPhase,
        ) -> FundingAttempt<()> {
            let mut events = self.events.lock().unwrap();
            match phase {
                FundingAttemptPhase::Initial => events.push(Event::Initial),
                FundingAttemptPhase::Settlement => {
                    events.push(Event::Page {
                        accepted_upstream: self.accepted_upstream.load(Ordering::Relaxed),
                    });
                    self.remaining -= 1;
                    if self.remaining == 0 {
                        return FundingAttempt::Granted(());
                    }
                }
            }
            FundingAttempt::Pending(SettlementProgress {
                coverage: self.coverage.clone(),
                refusal: None,
                next: SettlementNext::Scan,
            })
        }
    }

    struct Sink {
        operation: Option<PhasedRequest>,
        pending: Option<FundingRequest<PhasedRequest>>,
        events: Arc<Mutex<Vec<Event>>>,
    }

    impl OperatorLifecycle for Sink {
        fn name(&self) -> &str {
            "PHASED_FUNDING_SINK"
        }
    }

    impl StepOperator for Sink {
        fn initial_step(&self) -> NextStep {
            NextStep::NeedInput
        }

        fn try_push(&mut self, ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
            if self.pending.is_none() {
                self.pending = Some(
                    ctx.bind_funding_request(self.operation.take().unwrap())
                        .unwrap(),
                );
            }
            match ctx
                .poll_funding_request(self.pending.as_ref().unwrap())
                .unwrap()
            {
                FundingPoll::Pending(wait) => InputResult::Deferred {
                    input,
                    next: AdmissionNext::Wait(wait),
                },
                FundingPoll::Ready(result) => {
                    result.unwrap();
                    self.events.lock().unwrap().push(Event::Consumed);
                    InputResult::Accepted(Ok(StepResult::new(None, NextStep::NeedInput, 1)))
                }
            }
        }

        fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
            Ok(StepResult::new(None, NextStep::Finished, 0))
        }

        fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
            Ok(())
        }
    }

    let runtime = test_execution_runtime();
    let authority = runtime.memory_authority();
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(16 * MIB).unwrap())
        .unwrap();
    let query_id = QueryId::new(21, 3);
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::try_new(execution, authority.clone(), work).unwrap();
    let state = RuntimeState::for_local_execution(
        None,
        None,
        Some(query_id),
        None,
        None,
        None,
        Some(runtime.clone()),
    )
    .with_query_memory(Some(binding));
    let exchange =
        LocalExchanger::new_with_limits(1, 1, LocalExchangePartitionSpec::Single, 1 << 20, 100);
    exchange.accept(None, chunk(1)).unwrap();
    let accepted_upstream = Arc::new(AtomicUsize::new(0));
    let events = Arc::new(Mutex::new(Vec::new()));
    let operators: Vec<Box<dyn Operator>> = vec![
        LocalExchangeSourceFactory::new(1, 1, exchange).create(1, 0),
        Box::new(SweepStage {
            primed: None,
            accepted: accepted_upstream.clone(),
        }),
        Box::new(SweepStage {
            primed: Some(chunk(2)),
            accepted: Arc::new(AtomicUsize::new(0)),
        }),
        Box::new(Sink {
            operation: Some(PhasedRequest {
                coverage: authority.maintain(0),
                events: events.clone(),
                accepted_upstream: accepted_upstream.clone(),
                remaining: 3,
            }),
            pending: None,
            events: events.clone(),
        }),
    ];
    let mut driver = PipelineDriver::new(0, operators, None, Vec::new(), Arc::new(state), None);
    let snapshot = || events.lock().unwrap().clone();
    let ready = DriverState::Ready;

    for _ in 0..2 {
        assert_eq!(driver.process(Duration::ZERO), ready);
        assert!(
            snapshot().is_empty(),
            "only the two original pulls have run"
        );
        assert_eq!(accepted_upstream.load(Ordering::Relaxed), 0);
    }

    assert_eq!(driver.process(Duration::ZERO), ready);
    let mut expected = vec![
        Event::Initial,
        Event::Page {
            accepted_upstream: 0,
        },
    ];
    assert_eq!(
        snapshot(),
        expected,
        "the first page belongs to the deferred push"
    );

    // An independent edge already holds raw input. It gets its own turn
    // before the next page at the requesting sink's original position.
    let mut after_grant = None;
    for turn in 0..8 {
        let before = snapshot();
        let accepted_before = accepted_upstream.load(Ordering::Relaxed);
        let epoch = authority.activity_epoch();
        let state = driver.process(Duration::ZERO);
        let after = snapshot();
        assert!(after.starts_with(&before));
        let accepted_after = accepted_upstream.load(Ordering::Relaxed);
        assert!(
            after.len() - before.len() + accepted_after - accepted_before <= 1,
            "turn {turn}: {after:?}"
        );
        if matches!(&after[before.len()..], [Event::Page { .. }]) {
            assert_eq!(
                authority.activity_epoch(),
                epoch,
                "a settlement-only slice never opens the original Work"
            );
        }
        if after.last() == Some(&Event::Consumed) {
            after_grant = Some(state);
            break;
        }
        assert_eq!(state, ready, "turn {turn}");
    }
    expected.extend([
        Event::Page {
            accepted_upstream: 1,
        },
        Event::Page {
            accepted_upstream: 1,
        },
        Event::Consumed,
    ]);
    assert_eq!(snapshot(), expected);
    assert!(after_grant.is_some());
    assert_eq!(accepted_upstream.load(Ordering::Relaxed), 1);
    assert!(runtime.node_memory().waits().is_empty());
    drop(driver);
    runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn ready_authorization_is_withdrawn_before_the_original_operator_exits() {
    use crate::exec::pipeline::{operator::FinishWatch, shape::ControlStep};
    use crate::runtime::{
        node_memory::{FundingAttempt, FundingAttemptPhase, FundingOperation},
        observable::Observable,
        task::{ExecutionFailure, TaskCancelDetail},
    };
    use novarocks_memory::{
        Account, CoverageReceipt, MemoryAuthority, RecordVisitBudget, SettlementNext,
        SettlementProgress,
    };
    use std::{sync::atomic::AtomicBool, time::Duration};

    struct Authorization(Arc<AtomicUsize>);

    impl Drop for Authorization {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct Request {
        coverage: CoverageReceipt,
        granted: Arc<AtomicBool>,
        refunds: Arc<AtomicUsize>,
    }

    impl FundingOperation for Request {
        type Authorization = Authorization;

        fn requested_growth(&self) -> u64 {
            1
        }

        fn attempt(
            &mut self,
            _: &MemoryAuthority,
            _: &Account,
            _: &mut RecordVisitBudget,
            phase: FundingAttemptPhase,
        ) -> FundingAttempt<Authorization> {
            match phase {
                FundingAttemptPhase::Initial => FundingAttempt::Pending(SettlementProgress {
                    coverage: self.coverage.clone(),
                    refusal: None,
                    next: SettlementNext::Scan,
                }),
                FundingAttemptPhase::Settlement => {
                    assert!(!self.granted.swap(true, Ordering::Relaxed));
                    FundingAttempt::Granted(Authorization(self.refunds.clone()))
                }
            }
        }
    }

    struct Sink {
        operation: Option<Request>,
        request: Option<FundingRequest<Request>>,
        stopped: Arc<AtomicBool>,
        exited: Arc<AtomicBool>,
        changed: Arc<Observable>,
        failure: ExecutionFailure,
    }

    impl OperatorLifecycle for Sink {
        fn name(&self) -> &str {
            "FUNDING_SINK_WITH_PENDING_EXIT"
        }

        fn pending_finish(&self) -> Option<FinishWatch> {
            (self.stopped.load(Ordering::Relaxed) && !self.exited.load(Ordering::Relaxed))
                .then(|| FinishWatch::Notify(self.changed.clone()))
        }
    }

    impl StepOperator for Sink {
        fn control_observable(&self) -> Option<Arc<Observable>> {
            Some(self.changed.clone())
        }

        fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
            if self.stopped.load(Ordering::Relaxed) {
                Err(self.failure.clone())
            } else {
                Ok(ControlStep::Active)
            }
        }

        fn initial_step(&self) -> NextStep {
            NextStep::NeedInput
        }

        fn try_push(&mut self, ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
            let request = ctx
                .bind_funding_request(self.operation.take().unwrap())
                .unwrap();
            let FundingPoll::Pending(wait) = ctx.poll_funding_request(&request).unwrap() else {
                panic!("the grant must be produced outside Work");
            };
            self.request = Some(request);
            InputResult::Deferred {
                input,
                next: AdmissionNext::Wait(wait),
            }
        }

        fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
            panic!("there is no accepted sink continuation")
        }

        fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
            panic!("the original source remains open until failure")
        }
    }

    let runtime = test_execution_runtime();
    let authority = runtime.memory_authority();
    let query = QueryId::new(21, 4);
    let execution = QueryExecutionId::new(query, AttemptId::new(1).unwrap()).unwrap();
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(16 * MIB).unwrap())
        .unwrap();
    let binding = QueryMemoryBinding::try_new(execution, authority.clone(), work).unwrap();
    let state = RuntimeState::for_local_execution(
        None,
        None,
        Some(query),
        None,
        None,
        None,
        Some(runtime.clone()),
    )
    .with_query_memory(Some(binding));
    let exchange =
        LocalExchanger::new_with_limits(1, 1, LocalExchangePartitionSpec::Single, 1 << 20, 100);
    exchange.accept(None, chunk(1)).unwrap();
    let granted = Arc::new(AtomicBool::new(false));
    let refunds = Arc::new(AtomicUsize::new(0));
    let stopped = Arc::new(AtomicBool::new(false));
    let exited = Arc::new(AtomicBool::new(false));
    let changed = Arc::new(Observable::new());
    let failure: ExecutionFailure =
        TaskCancelDetail::new("stop funded sink before admission").into();
    let operators: Vec<Box<dyn Operator>> = vec![
        LocalExchangeSourceFactory::new(1, 1, exchange).create(1, 0),
        Box::new(Sink {
            operation: Some(Request {
                coverage: authority.maintain(0),
                granted: granted.clone(),
                refunds: refunds.clone(),
            }),
            request: None,
            stopped: stopped.clone(),
            exited: exited.clone(),
            changed: changed.clone(),
            failure: failure.clone(),
        }),
    ];
    let mut driver = PipelineDriver::new(0, operators, None, vec![], Arc::new(state), None);
    assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
    assert!(!granted.load(Ordering::Relaxed));
    assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
    assert!(granted.load(Ordering::Relaxed));
    assert_eq!(refunds.load(Ordering::Relaxed), 0);

    // Publish control readiness without latching a runtime error. The next
    // worker turn visits the funding queue before polling the original sink.
    stopped.store(true, Ordering::Relaxed);
    changed.notify_observers();
    assert_eq!(driver.process(Duration::ZERO), DriverState::PendingFinish);
    assert_eq!(
        refunds.load(Ordering::Relaxed),
        1,
        "retirement withdraws the unused grant before physical exit"
    );

    exited.store(true, Ordering::Relaxed);
    changed.notify_observers();
    let DriverState::Failed(observed) = driver.process(TURN) else {
        panic!("the original failure should conclude after physical exit");
    };
    assert!(observed.same_occurrence(&failure));
    drop(driver);
    assert_eq!(refunds.load(Ordering::Relaxed), 1);
    runtime.shutdown_driver_execution().unwrap();
}
