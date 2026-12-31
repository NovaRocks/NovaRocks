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

use super::super::tests::{
    assert_input_consumed, deliver_fixture_item, int32_chunk, int32_receiver, int32_values,
    int32_wire_layout,
};
use super::*;
use crate::exec::pipeline::driver_step::{DriverTurn, WorkPages};
use crate::runtime::task::io::exchange::test_support::Fixture;
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{ExchangeCloseDisposition, ExchangeInputOrder};
use novarocks_local_program::SlotId;
use std::num::{NonZeroU32, NonZeroU64};

struct Input {
    fixture: Arc<Fixture>,
    state: Arc<RuntimeState>,
    senders: Vec<UniqueId>,
    positions: Vec<(u64, u64)>,
    source: MergeSource,
}
impl Input {
    fn new(count: usize, demand: Option<(usize, usize)>, rows: u32) -> Self {
        Self::with_runtime(count, demand, rows, Fixture::new(), None)
    }
    fn with_runtime(
        count: usize,
        demand: Option<(usize, usize)>,
        rows: u32,
        fixture: Arc<Fixture>,
        manager: Option<&novarocks_memory::LocalMemoryManager>,
    ) -> Self {
        let dest = UniqueId::new(71, 1);
        let state = fixture.measured_state(dest);
        let key = exchange::ExchangeKey {
            task: fixture.task(dest),
            node_id: 31,
        };
        let senders = (0..count)
            .map(|i| UniqueId::new(72, i as i64 + 1))
            .collect::<Vec<_>>();
        let (binding, state) = if let Some(manager) = manager {
            use crate::runtime::query_memory::QueryMemoryBinding;
            use novarocks_memory::{AttemptMemoryLimit, ExternalRef, MemoryConsumer};
            let execution = key.task.query_execution_id();
            let id = execution.query_id();
            let query = manager
                .open_query(
                    ExternalRef::new(id.high() as u64, id.low() as u64),
                    Some(8 << 20),
                )
                .unwrap();
            let task = query
                .open_memory_context(
                    &Arc::new(AttemptMemoryLimit::new()),
                    MemoryConsumer::Stage(key.task.stage_id().get()),
                )
                .unwrap();
            let memory = QueryMemoryBinding::for_worker_context(execution, manager, task).unwrap();
            let endpoint = fixture.receiver_with(key, &senders, &int32_wire_layout(), |input| {
                input.order = ExchangeInputOrder::MergeSorted;
                input.memory = Some(memory.clone());
            });
            let state = Arc::new(
                RuntimeState::new(
                    None,
                    None,
                    Some(dest),
                    Some(fixture.runtime.clone()),
                    state.error_state(),
                )
                .with_query_memory(Some(memory)),
            );
            (endpoint, state)
        } else {
            (
                int32_receiver(&fixture, key, &senders, ExchangeInputOrder::MergeSorted),
                state,
            )
        };
        let config = MergeConfig::bind(
            &int32_wire_layout(),
            &[StreamOrderingKey {
                slot: SlotId::new(1),
                ascending: true,
                nulls_first: false,
            }],
            demand,
            demand.is_some(),
            state.error_state(),
        )
        .unwrap();
        let factory = ExchangeOperatorFactory::new_compiled(key.node_id, binding)
            .with_output_policy(ScanOutputPolicy {
                max_rows: NonZeroU32::new(rows).unwrap(),
                ..ENGINE_OUTPUT_POLICY
            });
        let observable = Arc::new(Observable::new());
        factory.receiver_progress.register(&observable);
        let mut source = MergeSource::new(&factory, Arc::new(config), observable);
        source.prepare().unwrap();
        source.bind_runtime_state(&state).unwrap();
        Self {
            fixture,
            state,
            senders,
            positions: vec![(1, 0); count],
            source,
        }
    }
    fn send(&mut self, sender: usize, values: Option<&[i32]>, end: bool) {
        let position = self.positions[sender];
        let offset = deliver_fixture_item(
            &self.fixture,
            &self.source.endpoint,
            self.senders[sender],
            sender as u32,
            position,
            values.map(|v| int32_chunk(v.to_vec())),
            end,
        );
        self.positions[sender] = (position.0 + 1, offset);
    }
    fn poll(&mut self, drain: bool, work: ScanOutputPolicy) -> StepResult {
        let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, WorkPages::new(work));
        let control = self.state.error_state();
        self.source
            .poll_output(
                &mut DriverStep::new(
                    &control,
                    &mut turn,
                    &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
                )
                .with_source_drain(drain),
            )
            .unwrap()
    }
    fn next(&mut self) -> StepResult {
        self.poll(false, ENGINE_OUTPUT_POLICY)
    }
    fn published(&mut self) -> StepResult {
        let mut step = self.next();
        if let Some(handoff) = step.exchange_handoff.take() {
            handoff.publish().unwrap();
        }
        step
    }
    fn exit(&mut self, reason: ExitReason) {
        self.source.begin_exit(reason).unwrap();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        for _ in
            0..self.senders.len() + self.positions.iter().map(|p| p.0 as usize).sum::<usize>() + 3
        {
            if let Poll::Ready(result) = self.source.poll_exit(&mut cx) {
                result.unwrap();
                return;
            }
        }
        panic!("retired Units must be released without waiting on senders")
    }
}

#[test]
fn waits_for_every_head_and_only_confirms_the_ordered_window() {
    let mut f = Input::new(3, Some((2, 2)), 16);
    f.send(0, Some(&[2, 4, 6]), true);
    f.send(1, Some(&[1]), false);
    let first = f.next();
    assert!(first.output.is_none());
    assert_eq!(first.merged_input.map(|input| input.rows), Some(0));
    let NextStep::Wait(wait) = first.next else {
        panic!("missing empty stream End")
    };
    assert!(!wait.is_ready());
    f.send(2, None, true);
    assert!(wait.is_ready());
    let skipped = f.published();
    assert!(skipped.output.is_none());
    // A step that only skips still consumed its rows.
    assert_eq!(skipped.merged_input, Some(DataVolume { rows: 1, bytes: 4 }));
    assert!(matches!(f.next().next, NextStep::Wait(_)));
    f.send(1, Some(&[3]), true);
    let page = f.next();
    assert_eq!(int32_values(page.output.as_ref().unwrap()), [3, 4]);
    // One skipped and two published rows; the tail stays unread.
    assert_eq!(page.merged_input, Some(DataVolume { rows: 3, bytes: 12 }));
    let control = f.state.error_state();
    let (stats, truncated) = control
        .execution_measurements()
        .unwrap()
        .operator_snapshot();
    assert!(!truncated);
    assert_eq!(stats.len(), 1);
    let counters = stats[0]
        .counters()
        .iter()
        .map(|c| (c.name().as_str(), c.value()))
        .collect::<Vec<_>>();
    assert_eq!(
        counters,
        [("mergedRows", 4), ("receivedRows", 5), ("skippedRows", 2)]
    );

    assert!(matches!(page.next, NextStep::Finished));
    assert!(f.source.endpoint.is_open());
    page.exchange_handoff.unwrap().publish().unwrap();
    assert!(f.source.endpoint.is_normally_closed());
    assert_eq!(
        f.source.endpoint.stream_closes()[0].disposition,
        ExchangeCloseDisposition::Withdrawn
    );
    f.exit(ExitReason::Finished);
}

#[test]
fn work_and_unit_boundaries_preserve_one_interleaved_page() {
    for work in [
        ENGINE_OUTPUT_POLICY,
        ScanOutputPolicy {
            max_rows: NonZeroU32::MIN,
            ..ENGINE_OUTPUT_POLICY
        },
    ] {
        let mut f = Input::new(2, Some((0, 4)), 4);
        f.send(0, Some(&[1]), false);
        f.send(0, Some(&[]), false);
        f.send(0, Some(&[3]), true);
        f.send(1, Some(&[2]), false);
        f.send(1, Some(&[4]), true);
        let (mut accepted, mut bytes) = (0, 0);
        for _ in 0..80 {
            let step = f.poll(false, work);
            let input = step.merged_input.unwrap();
            accepted += input.rows;
            bytes += input.bytes;
            assert_eq!(bytes, accepted * 4);
            if let Some(output) = step.output {
                assert_eq!(int32_values(&output), [1, 2, 3, 4]);
                assert_eq!(accepted, 4);
                assert!(matches!(step.next, NextStep::Finished));
                step.exchange_handoff.unwrap().publish().unwrap();
                break;
            }
            assert!(matches!(step.next, NextStep::Runnable));
            assert!(step.exchange_handoff.is_none());
        }
        assert_input_consumed(&f.source.endpoint, 2);
        f.exit(ExitReason::Finished);
    }
}

#[test]
fn an_unbounded_merge_publishes_a_prefix_that_pins_required_credit() {
    for demand in [None, Some((0, 4))] {
        let mut f = Input::new(2, demand, 8);
        f.send(0, Some(&[1]), false);
        f.send(1, Some(&[2, 4]), true);
        let first = f.published();
        assert_eq!(int32_values(first.output.as_ref().unwrap()), [1]);
        assert!(matches!(f.next().next, NextStep::Wait(_)));
        f.send(0, Some(&[3]), true);
        let page = f.published();
        assert_eq!(int32_values(page.output.as_ref().unwrap()), [2, 3, 4]);
        if demand.is_none() {
            assert!(matches!(
                f.source.source_drain().unwrap(),
                SourceDrain::Settle
            ));
            let step = f.poll(true, ENGINE_OUTPUT_POLICY);
            assert!(matches!(step.next, NextStep::Finished));
            assert!(step.exchange_handoff.is_none());
        }
        assert_input_consumed(&f.source.endpoint, 2);
    }
}

#[test]
fn a_live_cursors_successor_is_not_intake_for_a_missing_head() {
    let mut f = Input::new(2, None, 8);
    f.send(0, Some(&[2, 4]), false);
    f.send(0, Some(&[6]), true);
    assert!(matches!(f.next().next, NextStep::Wait(_)));
    let SourceDrain::Wait {
        fact,
        retained_work: true,
    } = f.source.source_drain().unwrap()
    else {
        panic!("waiting on stream B")
    };
    assert!(!fact.is_ready());
    assert_eq!(f.source.endpoint.snapshot().queued_units, 1);
    f.send(1, Some(&[1, 3]), true);
    assert!(fact.is_ready());
    assert!(matches!(
        f.source.source_drain().unwrap(),
        SourceDrain::Intake
    ));
    assert!(f.poll(true, ENGINE_OUTPUT_POLICY).output.is_none());
    assert_eq!(f.source.endpoint.snapshot().queued_units, 2);
    assert_eq!(
        int32_values(f.published().output.as_ref().unwrap()),
        [1, 2, 3, 4, 6]
    );
    assert!(matches!(f.next().next, NextStep::Finished));
    assert_input_consumed(&f.source.endpoint, 2);
}

#[test]
fn final_partial_unit_is_withdrawn_only_when_the_page_is_accepted() {
    for accept in [false, true] {
        let mut f = Input::new(1, Some((3, 2)), 1);
        f.send(0, Some(&[1, 2]), false);
        f.send(0, Some(&[3, 4, 5, 6]), true);
        let step = f.published();
        assert_eq!(step.merged_input.map(|input| input.rows), Some(2));
        assert!(step.output.is_none());
        let step = f.published();
        assert_eq!(step.merged_input.map(|input| input.rows), Some(2));
        assert_eq!(int32_values(step.output.as_ref().unwrap()), [4]);
        let step = f.next();
        assert_eq!(step.merged_input.map(|input| input.rows), Some(1));
        assert_eq!(int32_values(step.output.as_ref().unwrap()), [5]);
        let handoff = step.exchange_handoff.unwrap();
        assert!(f.source.endpoint.is_open());
        if accept {
            handoff.publish().unwrap();
        } else {
            drop(handoff);
        }
        assert_eq!(f.source.endpoint.is_normally_closed(), accept);
        f.exit(if accept {
            ExitReason::Finished
        } else {
            ExitReason::DemandEnded
        });
        assert!(f.source.endpoint.is_normally_closed());
        assert_eq!(
            f.source.endpoint.stream_closes()[0].disposition,
            ExchangeCloseDisposition::Withdrawn
        );
    }
}

#[test]
fn an_offset_beyond_all_rows_uses_eof_and_never_builds_an_output() {
    let mut f = Input::new(2, Some((10, 2)), 2);
    f.send(0, Some(&[1, 3]), true);
    f.send(1, Some(&[2, 4, 5]), true);
    let mut merged = 0;
    for _ in 0..8 {
        let step = f.published();
        assert!(step.output.is_none());
        merged += step.merged_input.unwrap().rows;
        if matches!(step.next, NextStep::Finished) {
            break;
        }
    }
    assert_eq!(merged, 5);
    assert_input_consumed(&f.source.endpoint, 2);
}

#[test]
fn a_parent_limit_ends_demand_with_live_cursors_and_queued_successors() {
    use crate::exec::{
        operators::{
            LimitOperatorFactory,
            family_fixture::delivery::{DeliveryBuffer, RecordingSink},
        },
        pipeline::{
            OperatorInstance,
            driver::{Driver, DriverBindings, DriverState},
        },
    };
    use crate::runtime::task::io::NoopTaskEventSink;
    use std::time::Duration;
    let mut f = Input::new(2, Some((0, 100_000)), 2);
    f.send(0, Some(&[1, 2, 3]), false);
    f.send(1, Some(&[6, 7]), false);
    f.send(1, Some(&[8, 9]), true);
    let endpoint = f.source.endpoint.clone();
    let output = DeliveryBuffer::default();
    let mut limit = LimitOperatorFactory::new(42, Some(1), 0).create(1, 0);
    limit.set_construction_factory(f.fixture.creation(f.fixture.instance(endpoint.key().task)));
    let operators: Vec<Box<dyn Operator>> = vec![
        Box::new(Source::new(f.source)),
        limit,
        RecordingSink::new(output.clone()).create(1, 0),
    ];
    let operators = operators
        .into_iter()
        .enumerate()
        .map(|(ordinal, mut op)| {
            op.prepare().unwrap();
            op.bind_runtime_state(&f.state).unwrap();
            OperatorInstance::new(ordinal, op, f.state.error_state())
        })
        .collect();
    let bindings = DriverBindings::new(Arc::new(NoopTaskEventSink)).with_task_input_pipeline(true);
    let mut driver =
        Driver::from_prepared(0, operators, None, vec![], f.state.clone(), None, bindings);
    let mut status = DriverState::Ready;
    for _ in 0..64 {
        status = driver.process(Duration::ZERO);
        if !matches!(status, DriverState::Ready) {
            break;
        }
    }
    assert_eq!(status, DriverState::Finished);
    assert_eq!(
        output
            .take_chunks()
            .iter()
            .flat_map(int32_values)
            .collect::<Vec<_>>(),
        [1]
    );
    assert!(endpoint.is_normally_closed());
    assert!(
        endpoint
            .stream_closes()
            .iter()
            .all(|s| s.disposition == ExchangeCloseDisposition::Withdrawn)
    );
    let counters = f
        .state
        .error_state()
        .execution_measurements()
        .unwrap()
        .snapshot();
    // One skipped and one returned INTEGER, each counted where it was merged.
    assert_eq!(counters.processed_rows, Some(2));
    assert_eq!(counters.processed_bytes, Some(8));
}

#[test]
fn pressure_wait_is_for_the_missing_stream_and_never_claims_a_successor() {
    use crate::exec::{
        operators::family_fixture::delivery::{DeliveryBuffer, RecordingSink},
        pipeline::{
            driver::{Driver, DriverState},
            operator::BlockedReason,
        },
    };
    use crate::runtime::execution_runtime::{
        component_worker_runtime, test_execution_function_set,
    };
    use std::time::Duration;
    // The driver observes positive growth at its own step boundary. A
    // different holder filling the pool after a park cannot restrict it.
    struct ChargeOnWait {
        source: MergeSource,
        growth: novarocks_memory::MemoryGrowth,
    }
    impl OperatorLifecycle for ChargeOnWait {
        fn name(&self) -> &str {
            self.source.name()
        }
        fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
            self.source.begin_exit(reason)
        }
        fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
            self.source.poll_exit(cx)
        }
    }
    impl SourceKernel for ChargeOnWait {
        fn source_drain(&mut self) -> ExecutionResult<SourceDrain> {
            self.source.source_drain()
        }
        fn poll_output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
            let step = self.source.poll_output(ctx)?;
            if matches!(step.next, NextStep::Wait(_)) {
                self.growth.set_bytes(1 << 20).unwrap();
            }
            Ok(step)
        }
    }
    for empty in [false, true] {
        let (runtime, manager, pump) = component_worker_runtime(test_execution_function_set());
        let mut f = Input::with_runtime(
            2,
            Some((0, 10)),
            8,
            Fixture::with_runtime(runtime.clone()),
            Some(&manager),
        );
        f.send(0, Some(&[2, 4]), false);
        f.send(0, Some(&[6]), true);
        let endpoint = f.source.endpoint.clone();
        let output = DeliveryBuffer::default();
        let mut sink = RecordingSink::new(output.clone()).create(1, 0);
        sink.prepare().unwrap();
        sink.bind_runtime_state(&f.state).unwrap();
        let task = f.state.query_memory().unwrap().memory_context();
        let pool = task.query().pool();
        pool.publish_capacity_bytes(1 << 20);
        let source = ChargeOnWait {
            source: f.source,
            growth: task.growth(),
        };
        let mut driver = Driver::new(
            0,
            vec![Box::new(Source::new(source)), sink],
            None,
            vec![],
            f.state.clone(),
            Some((71, 1)),
        );
        let turn = Duration::from_secs(2);
        assert_eq!(
            driver.process(turn),
            DriverState::Blocked(BlockedReason::Memory)
        );
        assert_eq!(endpoint.snapshot().queued_units, 1);
        let (signal, before, _) = driver.blocked_observable_snapshot().unwrap();
        assert_eq!(signal.generation(), before);
        assert!(output.take_chunks().is_empty());
        deliver_fixture_item(
            &f.fixture,
            &endpoint,
            f.senders[1],
            1,
            (1, 0),
            (!empty).then(|| int32_chunk(vec![1, 3])),
            true,
        );
        assert_ne!(signal.generation(), before);
        driver.set_ready();
        assert_eq!(
            driver.process(turn),
            DriverState::Blocked(BlockedReason::Memory)
        );
        assert_eq!(endpoint.snapshot().queued_units, if empty { 1 } else { 2 });
        let mut result = output
            .take_chunks()
            .iter()
            .flat_map(int32_values)
            .collect::<Vec<_>>();
        if empty {
            assert_eq!(result, [2, 4]);
        } else {
            assert!(result.is_empty());
        }
        let (signal, before, _) = driver.blocked_observable_snapshot().unwrap();
        pool.publish_capacity_bytes(8 << 20);
        pump.dispatch();
        assert_ne!(signal.generation(), before);
        driver.set_ready();
        assert_eq!(driver.process(turn), DriverState::Finished);
        result.extend(output.take_chunks().iter().flat_map(int32_values));
        if empty {
            assert_eq!(result, [2, 4, 6]);
        } else {
            assert_eq!(result, [1, 2, 3, 4, 6]);
        }
        assert_input_consumed(&endpoint, 2);
        drop(driver);
        runtime.shutdown_driver_execution().unwrap();
    }
}

#[test]
fn only_prompt_flushes_a_safe_prefix_while_the_next_head_already_has_credit() {
    use crate::runtime::task::io::exchange_unit::ExchangeDemandEntry;
    for demand in [None, Some((0, 4))] {
        let mut f = Input::new(2, demand, 8);
        f.send(0, Some(&[1]), false);
        f.send(1, Some(&[2]), true);
        let endpoint = f.source.endpoint.clone();
        let stream = f.fixture.stream(
            f.senders[0],
            f.fixture.instance(endpoint.key().task),
            endpoint.key().node_id,
            0,
        );
        let (_, end) = f.positions[0];
        let grant = endpoint
            .register(ExchangeDemandEntry::test_backlog(stream, 2, end, end))
            .unwrap();
        assert!(grant.facts.credit_end_offset > end);
        let step = f.published();
        assert_eq!(step.merged_input.map(|input| input.rows), Some(1));
        if demand.is_some() {
            assert_eq!(int32_values(step.output.as_ref().unwrap()), [1]);
            assert!(matches!(f.next().next, NextStep::Wait(_)));
        } else {
            assert!(step.output.is_none());
            assert!(matches!(step.next, NextStep::Wait(_)));
            assert_eq!(f.source.state.as_ref().unwrap().page.len(), 1);
        }
        f.exit(ExitReason::DemandEnded);
        assert!(endpoint.is_normally_closed());
        assert_eq!(
            endpoint.stream_closes()[0].disposition,
            ExchangeCloseDisposition::Withdrawn
        );
    }
}

#[test]
fn the_last_page_does_not_wait_for_an_unseen_end() {
    use crate::runtime::task::io::exchange_unit::{
        ExchangeDemandEntry, ExchangeDemandOperation, ExchangeEnd, ExchangeUnitSequence,
    };
    let mut f = Input::new(1, Some((1, 1)), 4);
    f.send(0, Some(&[1, 2]), false);
    let endpoint = f.source.endpoint.clone();
    let page = f.published();
    assert_eq!(int32_values(page.output.as_ref().unwrap()), [2]);
    assert!(endpoint.is_normally_closed());
    let stream = f.fixture.stream(
        f.senders[0],
        f.fixture.instance(endpoint.key().task),
        endpoint.key().node_id,
        0,
    );
    let (sequence, end_offset) = f.positions[0];
    let end = ExchangeEnd {
        sequence: ExchangeUnitSequence::try_new(sequence).unwrap(),
        end_offset,
    };
    let reply = endpoint
        .register(ExchangeDemandEntry {
            stream,
            operation: ExchangeDemandOperation::TerminalEnd(end),
        })
        .unwrap();
    assert_eq!(
        reply.facts.receiver_closed,
        Some(ExchangeCloseDisposition::Withdrawn)
    );
    assert_eq!(
        endpoint.stream_closes()[0].disposition,
        ExchangeCloseDisposition::Withdrawn
    );
}

#[test]
fn a_large_prefix_retires_only_its_own_backlog_and_keeps_the_accepted_page_live() {
    let mut f = Input::new(2, Some((0, 5000)), 1024);
    let endpoint = f.source.endpoint.clone();
    let sibling_sender = UniqueId::new(72, 3);
    let sibling = int32_receiver(
        &f.fixture,
        exchange::ExchangeKey {
            task: endpoint.key().task,
            node_id: 32,
        },
        &[sibling_sender],
        ExchangeInputOrder::Unordered,
    );
    let sibling_pin = sibling.consumer().unwrap();
    let later: Vec<i32> = (5000..10000).collect();
    for (idx, block) in later.chunks(1000).enumerate() {
        f.send(1, Some(block), idx == 4);
    }
    // B is decoded but cannot win before A has provided its first key.
    let wait = f.next();
    assert!(matches!(wait.next, NextStep::Wait(_)));
    assert_eq!(wait.merged_input.map(|input| input.rows), Some(0));
    let losing_unit = Arc::downgrade(
        &f.source.state.as_ref().unwrap().cursors.0[1]
            .unit
            .as_ref()
            .unwrap()
            .batch
            .chunk,
    );
    assert_eq!(endpoint.snapshot().queued_units, 4);
    let earlier: Vec<i32> = (0..5000).collect();
    f.send(0, Some(&earlier), true);
    let mut received = 0;
    let mut last_page = None;
    for _ in 0..64 {
        let mut step = f.next();
        if let Some(output) = step.output {
            let end = received + output.len();
            assert_eq!(int32_values(&output), earlier[received..end]);
            received = end;
            assert!(endpoint.is_open());
            assert_eq!(endpoint.snapshot().queued_units, 4);
            step.exchange_handoff.take().unwrap().publish().unwrap();
            if matches!(step.next, NextStep::Finished) {
                last_page = Some(output);
                break;
            }
        }
        assert!(matches!(step.next, NextStep::Runnable));
    }
    assert_eq!(received, 5000);
    assert!(endpoint.is_normally_closed());
    assert!(sibling.is_open());
    assert_eq!(endpoint.snapshot().queued_units, 0);
    f.exit(ExitReason::Finished);
    assert!(losing_unit.upgrade().is_none());
    deliver_fixture_item(
        &f.fixture,
        &sibling,
        sibling_sender,
        0,
        (1, 0),
        Some(int32_chunk(vec![42])),
        true,
    );
    let Some(exchange::ExchangePopResult::Chunk(chunk)) =
        sibling_pin.consume_unit_for_fixture().unwrap()
    else {
        panic!("sibling input must remain claimable")
    };
    assert_eq!(int32_values(&chunk), [42]);
    assert!(matches!(
        sibling_pin.consume_unit_for_fixture().unwrap(),
        Some(exchange::ExchangePopResult::Finished(_))
    ));
    sibling_pin.complete_input_consumption().unwrap();
    assert_input_consumed(&sibling, 1);
    let page = last_page.unwrap();
    assert_eq!(int32_values(&page), earlier[received - page.len()..]);
}

#[test]
fn byte_limited_pages_retry_a_winning_last_row_without_advancing_its_unit() {
    let mut f = Input::new(2, Some((0, 4)), 16);
    f.source.binding.policy.soft_target_new_column_bytes = 8;
    f.send(0, Some(&[1, 3]), true);
    f.send(1, Some(&[2, 4]), true);
    let page = f.published();
    assert_eq!(int32_values(page.output.as_ref().unwrap()), [1, 2]);
    assert_eq!(page.merged_input.map(|input| input.rows), Some(2));
    let merge = f.source.state.as_ref().unwrap();
    assert_eq!(merge.take, Some(2));
    assert!(
        merge
            .cursors
            .0
            .iter()
            .all(|c| c.unit.is_some() && c.first == 0)
    );
    let page = f.published();
    assert_eq!(int32_values(page.output.as_ref().unwrap()), [3, 4]);
    assert_eq!(page.merged_input.map(|input| input.rows), Some(2));
    assert!(matches!(page.next, NextStep::Finished));
    assert_input_consumed(&f.source.endpoint, 2);
}

#[test]
fn a_unit_consumed_over_many_steps_measures_every_row_once() {
    // Rows interleave one by one, so every run confirms a single row, and the
    // pages end inside live Units.
    let mut f = Input::new(3, Some((5, 40)), 4);
    for sender in 0..3 {
        let values = (0..12).map(|row| row * 3 + sender).collect::<Vec<_>>();
        f.send(sender as usize, Some(&values), true);
    }
    let mut total = DataVolume::default();
    let mut published = 0;
    let mut partial_steps = 0;
    for _ in 0..200 {
        let step = f.published();
        let input = step.merged_input.unwrap();
        assert_eq!(input.bytes, input.rows * 4);
        partial_steps += usize::from(input.rows != 0);
        total.rows += input.rows;
        total.bytes += input.bytes;
        published += step.output.map_or(0, |page| page.len());
        if matches!(step.next, NextStep::Finished) {
            break;
        }
    }
    assert_eq!(published, 31);
    assert!(partial_steps > 3, "each Unit spans several steps");
    assert_eq!(
        total,
        DataVolume {
            rows: 36,
            bytes: 144
        }
    );
}
