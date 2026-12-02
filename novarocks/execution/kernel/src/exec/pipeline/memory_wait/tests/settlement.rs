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
    node_memory::{FundingRequest, MemoryWaitPhase, NewDomainRequest, SettlementWait},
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

    assert_eq!(driver.process(TURN), DriverState::Ready);
    assert_eq!(upstream_accepted.load(Ordering::Relaxed), 1);
    assert_eq!(offers.load(Ordering::Relaxed), 1);
    let waits = node.waits();
    assert_eq!(waits.len(), 1);
    assert_eq!(waits[0].work, work.id());
    assert!(matches!(waits[0].phase, MemoryWaitPhase::Settling { .. }));

    protected.stop_producing().unwrap();
    for _ in 0..128 {
        if offers.load(Ordering::Relaxed) == 2 {
            break;
        }
        assert!(matches!(
            driver.process(TURN),
            DriverState::Ready | DriverState::Blocked(BlockedReason::InputEmpty)
        ));
    }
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
fn driver_settlement_spans_bounded_turns_and_waits_for_other_active_work() {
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
    // More than one driver turn is necessary even after the original scope
    // exits. These Work records remain live throughout the partial scan.
    let _other_records = (0..96).map(|_| make_work()).collect::<Vec<_>>();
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
        let mut observed = DriverState::Ready;
        let mut turns = 0;
        for _ in 0..128 {
            observed = driver.process(TURN);
            turns += 1;
            if observed != DriverState::Ready {
                break;
            }
        }
        let wait_snapshot = node.waits();
        let frontier = driver.blocked_observable_snapshot();
        // Always let the fixture exit before asserting, including on a failure.
        let still_quiet = frontier
            .as_ref()
            .is_some_and(|(endpoint, generation, _)| endpoint.generation() == *generation);
        leave.wait();
        assert!(turns > 1);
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

    let mut concluded = false;
    for _ in 0..128 {
        match driver.process(TURN) {
            DriverState::Ready => continue,
            DriverState::Failed(cause) => {
                let domain = std::error::Error::source(&cause).unwrap();
                let receipt = domain.source().and_then(|source| {
                    source.downcast_ref::<crate::runtime::node_memory::FundingRequestFailure>()
                });
                assert!(matches!(
                    receipt,
                    Some(crate::runtime::node_memory::FundingRequestFailure::SharedShortage(receipt))
                        if receipt.coverage.complete
                ));
                concluded = true;
                break;
            }
            state => panic!("unexpected settlement conclusion: {state:?}"),
        }
    }
    assert!(concluded, "original funding request did not conclude");
    assert!(node.waits().is_empty());
    assert_eq!(offers.load(Ordering::Relaxed), 2);
    protected.stop_producing().unwrap();
    runtime.shutdown_driver_execution().unwrap();
}
