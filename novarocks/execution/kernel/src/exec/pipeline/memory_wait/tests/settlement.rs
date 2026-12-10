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
    node_memory::{FundingRequest, MemoryWaitOwner, MemoryWaitPhase, NewDomainRequest},
    query_memory::QueryMemoryBinding,
    runtime_state::RuntimeState,
    task::ExecutionResult,
};
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
use novarocks_types::{AttemptId, QueryExecutionId, QueryId};
use std::sync::{
    Arc,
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
                let domain = grant
                    .into_pooled()
                    .expect("the original request uses the pool");
                domain.seal().unwrap();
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

struct OtherEdgeStage {
    primed: Option<Chunk>,
    accepted: Arc<AtomicUsize>,
}

impl OperatorLifecycle for OtherEdgeStage {
    fn name(&self) -> &str {
        "MEMORY_WAIT_TEST_STAGE"
    }
}

impl StepOperator for OtherEdgeStage {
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
fn a_deferred_push_preserves_its_input_while_another_edge_advances() {
    let runtime = test_execution_runtime();
    let node = runtime.node_memory();
    let manager = LocalMemoryManager::for_worker(48 * MIB, 0, 48 * MIB).unwrap();
    let pool = manager.pool_handle().unwrap();
    let _pump = node.attach_pool(pool.clone()).unwrap();
    let blocker = manager.open_query(ExternalRef::new(21, 1), None).unwrap();
    let blocker_scope = blocker
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let protected = blocker_scope.try_prepaid(37 * MIB).unwrap();
    let query_id = QueryId::new(21, 2);
    let query = manager
        .open_query(ExternalRef::new(21, 2), Some(16 * MIB))
        .unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let binding =
        QueryMemoryBinding::for_worker_scope(execution, runtime.memory_authority().clone(), scope)
            .unwrap();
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
        Box::new(OtherEdgeStage {
            primed: None,
            accepted: upstream_accepted.clone(),
        }),
        Box::new(OtherEdgeStage {
            primed: Some(chunk(2)),
            accepted: Arc::new(AtomicUsize::new(0)),
        }),
        Box::new(RequestingSink {
            request: None,
            offers: offers.clone(),
        }),
    ];
    let mut driver = PipelineDriver::new(0, operators, None, Vec::new(), Arc::new(state), None);

    assert_eq!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::Memory)
    );
    assert_eq!(upstream_accepted.load(Ordering::Relaxed), 1);
    assert_eq!(offers.load(Ordering::Relaxed), 1);
    let waits = node.waits();
    assert_eq!(waits.len(), 1);
    assert_eq!(waits[0].owner, MemoryWaitOwner::Query(query.id()));
    assert!(matches!(waits[0].phase, MemoryWaitPhase::Pool { .. }));

    std::thread::spawn(move || drop(protected)).join().unwrap();
    assert_eq!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::InputEmpty)
    );
    assert_eq!(offers.load(Ordering::Relaxed), 2);
    assert_eq!(upstream_accepted.load(Ordering::Relaxed), 1);
    assert!(node.waits().is_empty());
    assert_eq!(pool.accounted_bytes(), 0);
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
        Account, MemoryAuthority, MemoryScope, PooledFundingError, PrepaidMemory, RecordVisitBudget,
    };
    use std::{sync::atomic::AtomicBool, time::Duration};

    struct Request {
        granted: Arc<AtomicBool>,
    }

    impl FundingOperation for Request {
        type Authorization = PrepaidMemory;

        fn requested_growth(&self) -> u64 {
            1
        }

        fn attempt(
            &mut self,
            _: &MemoryAuthority,
            _: &Account,
            _: &mut RecordVisitBudget,
            _: FundingAttemptPhase,
        ) -> FundingAttempt<PrepaidMemory> {
            panic!("this request has an original pool scope")
        }

        fn attempt_pooled(
            &mut self,
            scope: &MemoryScope,
        ) -> Option<Result<PrepaidMemory, PooledFundingError>> {
            Some(
                scope
                    .try_prepaid(1)
                    .map(|credit| {
                        assert!(!self.granted.swap(true, Ordering::Relaxed));
                        credit
                    })
                    .map_err(Into::into),
            )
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
    let manager = LocalMemoryManager::for_worker(16 * MIB, 0, 16 * MIB).unwrap();
    let pool = manager.pool_handle().unwrap();
    let _pump = runtime.node_memory().attach_pool(pool.clone()).unwrap();
    let blocker = manager.open_query(ExternalRef::new(21, 3), None).unwrap();
    let blocker_scope = blocker
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let protected = blocker_scope.try_prepaid(16 * MIB).unwrap();
    let query = QueryId::new(21, 4);
    let scope = manager
        .open_query(ExternalRef::new(21, 4), None)
        .unwrap()
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let execution = QueryExecutionId::new(query, AttemptId::new(1).unwrap()).unwrap();
    let binding =
        QueryMemoryBinding::for_worker_scope(execution, runtime.memory_authority().clone(), scope)
            .unwrap();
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
    let stopped = Arc::new(AtomicBool::new(false));
    let exited = Arc::new(AtomicBool::new(false));
    let changed = Arc::new(Observable::new());
    let failure: ExecutionFailure =
        TaskCancelDetail::new("stop funded sink before admission").into();
    let operators: Vec<Box<dyn Operator>> = vec![
        LocalExchangeSourceFactory::new(1, 1, exchange).create(1, 0),
        Box::new(Sink {
            operation: Some(Request {
                granted: granted.clone(),
            }),
            request: None,
            stopped: stopped.clone(),
            exited: exited.clone(),
            changed: changed.clone(),
            failure: failure.clone(),
        }),
    ];
    let mut driver = PipelineDriver::new(0, operators, None, vec![], Arc::new(state), None);
    assert_eq!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::Memory)
    );
    assert!(!granted.load(Ordering::Relaxed));
    std::thread::spawn(move || drop(protected)).join().unwrap();
    for _ in 0..16 {
        assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
        if granted.load(Ordering::Relaxed) {
            break;
        }
    }
    assert!(granted.load(Ordering::Relaxed));
    assert_eq!(pool.accounted_bytes(), 1);

    // Publish control readiness while the original grant is still unconsumed.
    stopped.store(true, Ordering::Relaxed);
    changed.notify_observers();
    assert_eq!(driver.process(Duration::ZERO), DriverState::PendingFinish);
    assert_eq!(
        pool.accounted_bytes(),
        0,
        "retirement withdraws the unused grant before physical exit"
    );

    exited.store(true, Ordering::Relaxed);
    changed.notify_observers();
    let DriverState::Failed(observed) = driver.process(TURN) else {
        panic!("the original failure should conclude after physical exit");
    };
    assert!(observed.same_occurrence(&failure));
    drop(driver);
    assert_eq!(pool.accounted_bytes(), 0);
    runtime.shutdown_driver_execution().unwrap();
}
