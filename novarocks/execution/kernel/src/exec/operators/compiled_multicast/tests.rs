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
use crate::{
    exec::pipeline::{
        input::RawInput,
        operator::{ExitObservation, ExitProgress, FinishWatch, OperatorLifecycle},
        shape::{
            ControlStep, SinkKernel, SinkStep, StepOperator, Transform,
            fanout::test_support::{context, prepare, typed_i32, until_wait_or_input},
        },
        step::{InputResult, NextStep},
    },
    runtime::observable::Observable,
};
use arrow::array::Int32Array;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[derive(Default)]
struct BranchFacts {
    observable: Arc<Observable>,
    rows: Mutex<Vec<i32>>,
    withdrawn: AtomicBool,
    may_exit: AtomicBool,
    exit_started: AtomicBool,
    controls: AtomicUsize,
    measure_data_visit: bool,
    closes: AtomicUsize,
    ends: AtomicUsize,
    activation_failure: Option<ExecutionFailure>,
}

impl BranchFacts {
    fn withdraw(&self) {
        self.withdrawn.store(true, Ordering::Release);
        self.observable.notify_observers();
    }

    fn finish_exit(&self) {
        self.may_exit.store(true, Ordering::Release);
        self.observable.notify_observers();
    }
}

struct Branch(Arc<BranchFacts>);

impl OperatorLifecycle for Branch {
    fn name(&self) -> &str {
        "Multicast branch fixture"
    }

    fn activate(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        if let Some(failure) = &self.0.activation_failure {
            state.error_state().set_error(failure.clone());
        }
        Ok(())
    }

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.0.exit_started.store(true, Ordering::Release);
        Ok(())
    }

    fn observe_exit(&mut self) -> ExitObservation {
        if self.0.exit_started.load(Ordering::Acquire) && !self.0.may_exit.load(Ordering::Acquire) {
            ExitObservation::pending(FinishWatch::Notify(self.0.observable.clone()))
        } else {
            ExitObservation::exited()
        }
    }

    fn close(&mut self) -> ExecutionResult<()> {
        assert!(self.0.may_exit.load(Ordering::Acquire));
        assert_eq!(self.0.closes.fetch_add(1, Ordering::AcqRel), 0);
        Ok(())
    }
}

impl InputEncodingPolicy for Branch {}

impl SinkKernel for Branch {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.0.observable.clone())
    }

    fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        self.0.controls.fetch_add(1, Ordering::AcqRel);
        Ok(if self.0.withdrawn.load(Ordering::Acquire) {
            ControlStep::Withdrawn
        } else {
            ControlStep::Active
        })
    }

    fn consume(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        if self.0.measure_data_visit {
            let rows = ctx.pages().rows();
            assert_eq!(ctx.step_work().take(rows, 1), 1);
        }
        let chunk = input.into_uncovered_chunk()?;
        let values = chunk.columns()[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        self.0
            .rows
            .lock()
            .unwrap()
            .extend(values.values().iter().copied());
        Ok(SinkStep::new(NextStep::NeedInput, chunk.len() as u64))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        self.0.ends.fetch_add(1, Ordering::AcqRel);
        self.0.finish_exit();
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}

fn fanout<const N: usize>(facts: &[Arc<BranchFacts>; N]) -> Fanout<MulticastRouter> {
    let branches = facts
        .iter()
        .map(|branch| Box::new(Transform::hydrating(Branch(branch.clone()))) as Box<dyn Operator>)
        .collect();
    let mut fanout = Fanout::new(
        NAME.into(),
        branches,
        MulticastRouter { branch_count: N },
        None,
    );
    prepare(&mut fanout);
    assert!(matches!(
        until_wait_or_input(&mut fanout),
        NextStep::NeedInput
    ));
    fanout
}

fn send(fanout: &mut Fanout<MulticastRouter>, rows: Vec<i32>) {
    assert!(matches!(
        context(|ctx| fanout.try_push(ctx, RawInput::for_test(typed_i32(rows)))),
        InputResult::Accepted(Ok(_)),
    ));
    assert!(matches!(until_wait_or_input(fanout), NextStep::NeedInput));
}

#[test]
fn withdrawn_branch_exits_while_sibling_keeps_its_input_and_end() {
    let abandoned = Arc::new(BranchFacts::default());
    let surviving = Arc::new(BranchFacts::default());
    let mut fanout = fanout(&[abandoned.clone(), surviving.clone()]);
    send(&mut fanout, vec![3, 5, 3]);
    assert_eq!(abandoned.rows.lock().unwrap().as_slice(), &[3, 5, 3]);
    abandoned.withdraw();
    assert!(matches!(
        context(|ctx| fanout.poll_control(ctx)).unwrap(),
        ControlStep::Runnable,
    ));
    let mut pending = false;
    fanout.visit_exits(&mut |exit| pending |= matches!(exit.progress, ExitProgress::Pending(_)));
    assert!(pending);
    assert_eq!(abandoned.closes.load(Ordering::Acquire), 0);

    assert!(matches!(
        until_wait_or_input(&mut fanout),
        NextStep::NeedInput
    ));
    send(&mut fanout, vec![-7, 9]);
    abandoned.finish_exit();
    fanout.visit_exits(&mut |_| {});
    assert_eq!(abandoned.closes.load(Ordering::Acquire), 1);
    assert_eq!(abandoned.rows.lock().unwrap().as_slice(), &[3, 5, 3]);
    assert_eq!(surviving.rows.lock().unwrap().as_slice(), &[3, 5, 3, -7, 9]);

    context(|ctx| fanout.finish(ctx)).unwrap();
    assert!(matches!(
        until_wait_or_input(&mut fanout),
        NextStep::Finished
    ));
    assert!(matches!(
        context(|ctx| fanout.poll_control(ctx)).unwrap(),
        ControlStep::Active,
    ));
    assert_eq!(abandoned.ends.load(Ordering::Acquire), 0);
    assert_eq!(surviving.ends.load(Ordering::Acquire), 1);
    fanout.begin_exit().unwrap();
    fanout.visit_exits(&mut |_| {});
    assert_eq!(surviving.closes.load(Ordering::Acquire), 1);
}

fn control_page<T>(action: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
    control_page_with_rows(64, action)
}

fn control_page_with_rows<T>(rows: u32, action: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
    use crate::exec::pipeline::driver_step::DriverTurn;
    use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
    use std::num::{NonZeroU32, NonZeroU64};

    let control = crate::runtime::runtime_state::RuntimeErrorState::default();
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::new(rows).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    });
    let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
    action(&mut DriverStep::new(
        &control,
        &mut turn,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}

#[test]
fn wide_fanout_keeps_control_progress_and_withdraws_before_delivery() {
    let branches: [Arc<BranchFacts>; 65] =
        std::array::from_fn(|_| Arc::new(BranchFacts::default()));
    let mut fanout = fanout(&branches);
    assert!(matches!(
        control_page(|ctx| fanout.poll_control(ctx)).unwrap(),
        ControlStep::PagePending,
    ));
    let (withdrawn, checked) = branches.split_last().unwrap();
    assert!(
        checked
            .iter()
            .all(|branch| branch.controls.load(Ordering::Acquire) == 1)
    );
    assert_eq!(withdrawn.controls.load(Ordering::Acquire), 0);

    let input = RawInput::for_test(typed_i32(vec![2, 7]));
    let InputResult::Deferred { input, .. } = control_page(|ctx| fanout.try_push(ctx, input))
    else {
        panic!("cannot admit a route before the control sweep has reached every branch");
    };
    let generation = fanout.control_observable().unwrap().generation();
    withdrawn.withdraw();
    assert_ne!(
        fanout.control_observable().unwrap().generation(),
        generation
    );
    assert!(matches!(
        control_page(|ctx| fanout.drive(ctx)).unwrap().next,
        NextStep::Runnable,
    ));
    assert!(withdrawn.exit_started.load(Ordering::Acquire));
    assert!(
        checked
            .iter()
            .all(|branch| branch.controls.load(Ordering::Acquire) == 1)
    );
    assert_eq!(withdrawn.controls.load(Ordering::Acquire), 1);
    assert!(matches!(
        until_wait_or_input(&mut fanout),
        NextStep::NeedInput
    ));

    assert!(matches!(
        control_page(|ctx| fanout.try_push(ctx, input)),
        InputResult::Accepted(Ok(_)),
    ));
    let mut admitted = false;
    for _ in 0..(branches.len() * 8) {
        if matches!(
            control_page(|ctx| fanout.drive(ctx)).unwrap().next,
            NextStep::NeedInput
        ) {
            admitted = true;
            break;
        }
    }
    assert!(admitted);
    for branch in checked {
        assert_eq!(branch.rows.lock().unwrap().as_slice(), &[2, 7]);
    }
    assert!(withdrawn.rows.lock().unwrap().is_empty());
    assert_eq!(withdrawn.ends.load(Ordering::Acquire), 0);

    let mut pending = false;
    fanout.visit_exits(&mut |exit| pending |= matches!(exit.progress, ExitProgress::Pending(_)));
    assert!(pending);
    withdrawn.finish_exit();
    fanout.visit_exits(&mut |_| {});
    assert_eq!(withdrawn.closes.load(Ordering::Acquire), 1);

    control_page(|ctx| fanout.finish(ctx)).unwrap();
    let mut finished = false;
    for _ in 0..(branches.len() * 8) {
        if matches!(
            control_page(|ctx| fanout.drive(ctx)).unwrap().next,
            NextStep::Finished
        ) {
            finished = true;
            break;
        }
    }
    assert!(finished);
    for branch in checked {
        assert_eq!(branch.ends.load(Ordering::Acquire), 1);
    }
    assert_eq!(withdrawn.ends.load(Ordering::Acquire), 0);
}

#[test]
fn cte_retained_lanes_allow_coupled_end_before_the_reader_pulls() {
    let state =
        RetainedMulticast::prepare(NonZeroUsize::new(2).unwrap(), 1, WorkPages::ENGINE, None)
            .unwrap();
    let append = state.append_factory(Arc::from([0]));
    let reader = state.reader_factory(0, ExchangeEdgeId::from_physical_ordinal(4).unwrap(), 1);
    let branches: [Arc<BranchFacts>; 2] = std::array::from_fn(|_| Arc::default());

    for (lane, branch) in branches.iter().enumerate() {
        let coupled = Box::new(Transform::hydrating(Branch(branch.clone()))) as Box<dyn Operator>;
        let mut producer = Fanout::new(
            NAME.into(),
            vec![coupled, append.create(2, lane as i32)],
            MulticastRouter { branch_count: 2 },
            None,
        );
        prepare(&mut producer);
        assert!(matches!(
            until_wait_or_input(&mut producer),
            NextStep::NeedInput
        ));
        if lane == 0 {
            send(&mut producer, vec![5, 8]);
            send(&mut producer, vec![13, 5]);
        }
        context(|ctx| producer.finish(ctx)).unwrap();
        assert!(matches!(
            until_wait_or_input(&mut producer),
            NextStep::Finished
        ));
        assert_eq!(branch.ends.load(Ordering::Acquire), 1);
        producer.begin_exit().unwrap();
        producer.visit_exits(&mut |_| {});
    }

    assert_eq!(branches[0].rows.lock().unwrap().as_slice(), &[5, 8, 13, 5]);
    assert!(branches[1].rows.lock().unwrap().is_empty());
    assert_eq!(state.lane(0).snapshot(Some(0)).unwrap().reader_lag, Some(2));
    assert_eq!(state.lane(1).snapshot(Some(0)).unwrap().reader_lag, Some(0));

    let mut populated = reader.create(2, 0);
    let mut empty = reader.create(2, 1);
    let mut forwarded = Vec::new();
    for remaining in [2, 1] {
        let step = context(|ctx| populated.drive(ctx)).unwrap();
        let batch = step.output.unwrap();
        assert_eq!(
            state.lane(0).snapshot(Some(0)).unwrap().reader_lag,
            Some(remaining)
        );
        assert!(matches!(step.next, NextStep::Runnable));
        let array = batch.columns()[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        forwarded.extend_from_slice(array.values());
    }
    assert_eq!(forwarded, vec![5, 8, 13, 5]);
    for source in [&mut populated, &mut empty] {
        let step = context(|ctx| source.drive(ctx)).unwrap();
        assert!(matches!(step.next, NextStep::Finished));
        assert!(step.output.is_none());
        source.begin_exit().unwrap();
        assert!(matches!(
            source.observe_exit().progress,
            ExitProgress::Exited
        ));
    }
    assert_eq!(state.lane(0).snapshot(None).unwrap().cursor_capacity, 0);
    assert_eq!(state.lane(1).snapshot(None).unwrap().cursor_capacity, 0);
}

#[test]
fn cte_retained_exit_yields_to_a_sibling_on_the_same_worker() {
    use crate::exec::pipeline::{
        driver::PipelineDriver,
        driver_step::DriverTurn,
        global_driver_executor::{
            DriverGroupCompletion, DriverGroupStoppedFact, DriverRunner, GlobalDriverExecutor,
            completion_custody::Callback,
        },
        task_context::TaskContext,
    };
    use crate::runtime::query_memory::QueryMemoryBinding;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_functions::KernelFailure;
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    use std::{num::NonZeroU64, sync::mpsc};

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum SiblingStep {
        Output,
        Exit,
    }

    struct Sibling {
        lane: Arc<RetainedLane>,
        first_step: Option<mpsc::Sender<(SiblingStep, u64, usize)>>,
    }
    impl Sibling {
        fn record(&mut self, step: SiblingStep) -> ExecutionResult<()> {
            if let Some(first_step) = self.first_step.take() {
                let generation = self.lane.cleanup_events().generation();
                let remaining = self.lane.snapshot(None)?.queued_batches;
                let _ = first_step.send((step, generation, remaining));
            }
            Ok(())
        }
    }
    impl OperatorLifecycle for Sibling {
        fn name(&self) -> &str {
            "Retained cleanup sibling"
        }

        fn begin_exit(&mut self) -> ExecutionResult<()> {
            self.record(SiblingStep::Exit)
        }
    }
    impl SourceKernel for Sibling {
        fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
            self.record(SiblingStep::Output)?;
            Ok(StepResult::new(None, NextStep::Finished, 0))
        }
    }

    // The lane's physical cleanup quantum is much smaller than this
    // backlog. Use one worker and put both original Task slots on the
    // same FIFO so their relative execution needs no timing assumption.
    const BACKLOG: usize = 512;
    let timeout = Duration::from_secs(5);
    for (ordinal, cancel) in [false, true].into_iter().enumerate() {
        let fixture_id = 43_000 + ordinal as i64;
        let manager = LocalMemoryManager::for_worker(1 << 30, 1 << 29, 1 << 22).unwrap();
        let execution = QueryExecutionId::new(
            QueryId::new(fixture_id, fixture_id),
            AttemptId::new(1).unwrap(),
        )
        .unwrap();
        let query = manager
            .open_query(ExternalRef::new(fixture_id as u64, fixture_id as u64), None)
            .unwrap();
        let scope = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let binding =
            QueryMemoryBinding::for_worker_context(execution, &manager, scope.clone()).unwrap();
        let runtime = Arc::new(RuntimeState::default().with_query_memory(Some(binding)));
        let control = runtime.error_state();
        let pages = WorkPages::new(novarocks_connector_api::connector::ScanOutputPolicy {
            max_rows: std::num::NonZeroU32::new(8).unwrap(),
            ..novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY
        });
        let state = RetainedMulticast::prepare(NonZeroUsize::MIN, 1, pages, runtime.query_memory())
            .unwrap();
        let lane = state.lane(0);
        {
            let input = typed_i32(vec![5, 8]);
            let mut turn = DriverTurn::new(NonZeroU64::MIN);
            let mut conversions = Default::default();
            let mut step = DriverStep::new(&control, &mut turn, &mut conversions)
                .with_memory_context(Some(&scope));
            scope
                .run(|| {
                    for _ in 0..BACKLOG {
                        assert!(lane.append(&input, &[0], None, &mut step).unwrap());
                    }
                })
                .unwrap();
        }
        let before = lane.cleanup_events().generation();
        assert_eq!(lane.snapshot(Some(0)).unwrap().reader_lag, Some(BACKLOG));
        // Leave the lane open. The original exit continuations must
        // finish cleanup without another input, grant, or producer End.
        let failure = cancel.then(|| ExecutionFailure::from(KernelFailure::Cancelled));
        let branch = Arc::new(BranchFacts {
            activation_failure: failure.clone(),
            ..BranchFacts::default()
        });
        if !cancel {
            branch.withdraw();
        }
        branch.finish_exit();

        let task_key = Some((fixture_id, fixture_id + 1));
        let context = Arc::new(TaskContext::new(
            None,
            runtime.clone(),
            task_key,
            None,
            None,
            None,
        ));
        let completion = DriverGroupCompletion::new_prepared(2, control);
        let (stopped_tx, stopped_rx) = mpsc::channel();
        let mut finisher: Option<Callback<DriverGroupStoppedFact>> =
            Some(Box::new(move |stopped| {
                stopped_tx.send(stopped.clone()).is_ok()
            }));
        completion.bind_resources_finisher(&mut finisher).unwrap();
        let runner = |id, operators| {
            DriverRunner::new(
                PipelineDriver::new(id, operators, None, Vec::new(), runtime.clone(), task_key),
                completion.clone(),
                context.clone(),
                timeout,
            )
        };

        let (sibling_tx, sibling_rx) = mpsc::channel();
        let sibling = Source::new(Sibling {
            lane: lane.clone(),
            first_step: Some(sibling_tx),
        });
        let reader = state.reader_factory(0, ExchangeEdgeId::from_physical_ordinal(4).unwrap(), 1);
        let executor = GlobalDriverExecutor::new(1);
        assert!(executor.submit(vec![
            runner(
                0,
                vec![
                    reader.create(1, 0),
                    Box::new(Transform::hydrating(Branch(branch.clone())))
                ],
            ),
            runner(1, vec![Box::new(sibling)]),
        ]));

        let (step, generation, remaining) = sibling_rx
            .recv_timeout(timeout)
            .expect("same-worker sibling ran");
        assert_eq!(
            step,
            if cancel {
                SiblingStep::Exit
            } else {
                SiblingStep::Output
            }
        );
        assert!(
            generation > before,
            "cleanup made progress before the sibling"
        );
        assert!(
            (1..BACKLOG).contains(&remaining),
            "sibling ran with {remaining} batches still retained"
        );

        let stopped = stopped_rx
            .recv_timeout(timeout)
            .expect("original Task drivers stopped");
        assert_eq!(stopped.conclusion(), failure.map_or(Ok(()), Err));
        assert!(lane.cleanup_events().generation() > generation);
        let settled = lane.snapshot(None).unwrap();
        assert_eq!(settled.queued_batches, 0);
        assert_eq!(settled.directory_capacity, 0);
        assert_eq!(settled.cursor_capacity, 0);
        assert!(branch.rows.lock().unwrap().is_empty());
        executor.shutdown().unwrap();
    }
}

#[test]
fn all_destinations_withdrawing_retires_upstream_without_end() {
    let first = Arc::new(BranchFacts::default());
    let second = Arc::new(BranchFacts::default());
    let mut fanout = fanout(&[first.clone(), second.clone()]);
    send(&mut fanout, vec![1]);
    first.withdraw();
    second.withdraw();
    assert!(matches!(
        context(|ctx| fanout.poll_control(ctx)).unwrap(),
        ControlStep::Withdrawn,
    ));
    for branch in [&first, &second] {
        assert_eq!(branch.ends.load(Ordering::Acquire), 0);
        branch.finish_exit();
    }
    fanout.visit_exits(&mut |_| {});
    assert_eq!(first.closes.load(Ordering::Acquire), 1);
    assert_eq!(second.closes.load(Ordering::Acquire), 1);
}

#[test]
fn a_single_visit_page_resumes_nested_control_without_recharging_the_outer_branch() {
    let leaf = Arc::new(BranchFacts::default());
    let inner = Fanout::new(
        NAME.into(),
        vec![Box::new(Transform::hydrating(Branch(leaf.clone())))],
        MulticastRouter { branch_count: 1 },
        None,
    );
    let mut outer = Fanout::new(
        NAME.into(),
        vec![Box::new(inner)],
        MulticastRouter { branch_count: 1 },
        None,
    );
    prepare(&mut outer);

    let first = control_page_with_rows(1, |ctx| outer.poll_control(ctx)).unwrap();
    assert_eq!(first, ControlStep::PagePending);
    assert_eq!(leaf.controls.load(Ordering::Acquire), 0);
    let second = control_page_with_rows(1, |ctx| outer.poll_control(ctx)).unwrap();
    assert_eq!(second, ControlStep::PagePending);
    assert_eq!(leaf.controls.load(Ordering::Acquire), 1);
    let third = control_page_with_rows(1, |ctx| outer.poll_control(ctx)).unwrap();
    assert_eq!(third, ControlStep::PagePending);
    let fourth = control_page_with_rows(1, |ctx| outer.poll_control(ctx)).unwrap();
    assert_eq!(fourth, ControlStep::Active);
    assert_eq!(leaf.controls.load(Ordering::Acquire), 1);
}

#[test]
fn a_single_visit_page_can_offer_a_route_and_run_its_nested_leaf() {
    let leaf = Arc::new(BranchFacts {
        measure_data_visit: true,
        ..BranchFacts::default()
    });
    let inner = Fanout::new(
        NAME.into(),
        vec![Box::new(Transform::hydrating(Branch(leaf.clone())))],
        MulticastRouter { branch_count: 1 },
        None,
    );
    let mut outer = Fanout::new(
        NAME.into(),
        vec![Box::new(inner)],
        MulticastRouter { branch_count: 1 },
        None,
    );
    prepare(&mut outer);
    assert!(matches!(
        until_wait_or_input(&mut outer),
        NextStep::NeedInput
    ));
    assert!(matches!(
        control_page_with_rows(1, |ctx| outer
            .try_push(ctx, RawInput::for_test(typed_i32(vec![7, 3])))),
        InputResult::Accepted(Ok(_))
    ));
    let mut next = NextStep::Runnable;
    for _ in 0..64 {
        next = control_page_with_rows(1, |ctx| outer.drive(ctx))
            .unwrap()
            .next;
        if matches!(next, NextStep::NeedInput) {
            break;
        }
    }
    assert!(matches!(next, NextStep::NeedInput));
    assert_eq!(*leaf.rows.lock().unwrap(), [7, 3]);
}
