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

//! Observe lane queues, waits, page boundaries and early exit through the
//! operators that the pipeline drives.

use super::*;
use crate::exec::operators::aggregate_fixture::runtime_construction_factory;
use crate::exec::operators::family_fixture::{
    cell, compile, constant_sources, int64, int64_rows, package, paid_input, values,
};
use crate::exec::pipeline::{
    driver_step::WorkPages,
    operator_exit::test_support::exit_now,
    test_driver::TestDriver,
};
use crate::runtime::layout_probe::LayoutProbe;
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_physical_plan::{ConstantPools, FragmentId, NodeId};
use std::num::NonZeroU32;

type Row = (Option<i64>, i64);

/// `Values(a, b)`. It supplies batches and the layout of the merged node.
fn rows_program(rows: &[Row]) -> Arc<LocalProgram> {
    let sources = constant_sources::Sources::new();
    let mut builder = constant_sources::FragmentBuilder::new(FragmentId::new(61), &sources);
    let source = NodeId::new(0);
    let rows = rows
        .iter()
        .map(|(a, b)| vec![cell(*a), cell(Some(*b))])
        .collect::<Vec<_>>();
    values(&mut builder, source, &[int64(true), int64(false)], &rows);
    compile(package(builder, source, ConstantPools::empty(), 1), 1)
}

fn batch(rows: &[Row]) -> Chunk {
    paid_input(&rows_program(rows), &LayoutProbe::new("ordered lane batch"))
}

struct Fixture {
    merge: Arc<LocalOrderedMerge>,
    state: RuntimeState,
    sinks: Vec<Box<dyn Operator>>,
    source: Box<dyn Operator>,
}

impl Fixture {
    fn new(lanes: usize, watermark: usize, limit: Option<usize>, prompt: bool) -> Self {
        let merge = LocalOrderedMerge::new(lanes, watermark);
        let state = RuntimeState::default();
        let program = rows_program(&[(Some(0), 0)]);
        let node = ProgramNodeId::new(0);
        let slot = program.graph().nodes()[0].output_layout().slots()[0];
        let order = [StreamOrderingKey {
            slot,
            ascending: true,
            nulls_first: false,
        }];
        let factory = LocalOrderedMergeSourceFactory::try_new(
            7,
            merge.clone(),
            program,
            node,
            &order,
            limit.map(|rows| NonZeroUsize::new(rows).unwrap()),
            prompt,
            state.error_state(),
        )
        .unwrap();
        let mut source = factory.create(1, 0);
        source.set_construction_factory(runtime_construction_factory(
            LayoutProbe::new("ordered lane pages"),
            state.error_state(),
        ));
        source.prepare().unwrap();
        source.bind_runtime_state(&state).unwrap();
        let sinks = LocalOrderedMergeSinkFactory::new(7, merge.clone());
        let sinks = (0..lanes)
            .map(|lane| sinks.create(lanes as i32, lane as i32))
            .collect();
        Self {
            merge,
            state,
            sinks,
            source,
        }
    }

    /// Whether the lane took the batch without asking its driver to wait.
    fn send(&mut self, lane: usize, rows: &[Row]) -> bool {
        let sink = self.sinks[lane].as_mut();
        TestDriver::new(sink, &self.state)
            .input_without_output(batch(rows))
            .unwrap();
        !self.merge.lanes[lane].retained.is_full()
    }

    fn end(&mut self, lane: usize) {
        TestDriver::new(self.sinks[lane].as_mut(), &self.state)
            .signal_eos()
            .unwrap();
    }

    /// Drive the reader until it publishes a page, waits or finishes.
    fn read(&mut self, rows: u32) -> StepResult {
        let pages = WorkPages::new(ScanOutputPolicy {
            max_rows: NonZeroU32::new(rows).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        });
        let mut driver =
            TestDriver::with_pages(self.source.as_mut(), self.state.error_state(), pages);
        loop {
            let step = driver.drive().unwrap();
            if step.output.is_some() || !matches!(step.next, NextStep::Runnable) {
                return step;
            }
        }
    }

    fn page(&mut self, rows: u32) -> Vec<Row> {
        let step = self.read(rows);
        rows_of(step.output.expect("a page"))
    }

    fn wait(&mut self) -> WaitFact {
        match self.read(1024) {
            StepResult {
                output: None,
                next: NextStep::Wait(fact),
                ..
            } => fact,
            step => panic!("the reader has to wait: {:?}", step.next),
        }
    }
}

fn rows_of(chunk: Chunk) -> Vec<Row> {
    int64_rows(&[chunk])
        .into_iter()
        .map(|row| (row[0], row[1].unwrap()))
        .collect()
}

const WIDE: usize = 1 << 20;

#[test]
fn lanes_merge_by_key_across_batches_with_nulls_last() {
    let mut f = Fixture::new(3, WIDE, None, false);
    f.send(0, &[(Some(1), 0), (Some(4), 1)]);
    f.send(0, &[(Some(4), 2), (None, 3)]);
    f.send(1, &[(Some(2), 4), (Some(3), 5), (Some(9), 6)]);
    for lane in 0..3 {
        f.end(lane);
    }
    let rows = f.page(1024);
    assert_eq!(
        rows.iter().map(|row| row.0).collect::<Vec<_>>(),
        [
            Some(1),
            Some(2),
            Some(3),
            Some(4),
            Some(4),
            Some(9),
            None
        ]
    );
    // One lane keeps its own order between equal keys.
    assert_eq!((rows[3].1, rows[4].1), (1, 2));
    assert!(matches!(f.read(1024).next, NextStep::Finished));
}

#[test]
fn a_missing_lane_holds_rows_back_until_it_delivers_or_ends() {
    let mut f = Fixture::new(2, WIDE, None, false);
    f.send(0, &[(Some(5), 0)]);
    let waiting = f.wait();
    assert!(!waiting.is_ready());
    // More rows from the lane that already has a head change nothing.
    f.send(0, &[(Some(6), 1)]);
    assert!(!waiting.is_ready());
    f.send(1, &[(Some(1), 2)]);
    assert!(waiting.is_ready());
    // The merged row stays in the open page, because only page bounds, the
    // limit or the last end seal a page.
    let waiting = f.wait();
    f.end(1);
    assert!(waiting.is_ready());
    f.end(0);
    assert_eq!(
        f.page(1024),
        [(Some(1), 2), (Some(5), 0), (Some(6), 1)]
    );
}

#[test]
fn a_prompt_reader_publishes_the_rows_it_has_confirmed() {
    let mut f = Fixture::new(2, WIDE, None, true);
    f.send(0, &[(Some(5), 0)]);
    f.send(1, &[(Some(1), 1)]);
    assert_eq!(f.page(1024), [(Some(1), 1)]);
    assert!(!f.wait().is_ready());
}

#[test]
fn pages_stop_at_their_row_bound_inside_a_run() {
    let mut f = Fixture::new(2, WIDE, None, false);
    f.send(0, &[(Some(1), 0), (Some(2), 1), (Some(3), 2)]);
    f.end(0);
    f.end(1);
    assert_eq!(f.page(2), [(Some(1), 0), (Some(2), 1)]);
    assert_eq!(f.page(2), [(Some(3), 2)]);
    assert!(matches!(f.read(2).next, NextStep::Finished));
}

#[test]
fn a_full_lane_waits_alone_and_reopens_when_its_batch_is_claimed() {
    // One byte per lane still admits one whole batch.
    let mut f = Fixture::new(2, 2, None, false);
    assert!(!f.send(0, &[(Some(3), 0)]));
    let blocked = f.sinks[0]
        .upstream_wait()
        .unwrap()
        .expect("lane 0 is over its share");
    assert_eq!(blocked.reason, WaitReason::Output);
    assert!(f.sinks[1].upstream_wait().unwrap().is_none());
    f.wait();
    assert!(blocked.is_ready());
    assert!(f.sinks[0].upstream_wait().unwrap().is_none());
}

#[test]
fn a_limit_finishes_early_and_releases_every_producer() {
    let mut f = Fixture::new(2, WIDE, Some(2), false);
    f.send(0, &[(Some(1), 0), (Some(4), 1)]);
    f.send(0, &[(Some(5), 2)]);
    f.send(1, &[(Some(2), 3), (Some(3), 4)]);
    let stopped = f.sinks[1].control_observable().unwrap();
    let running = stopped.generation();
    assert_eq!(f.page(1024), [(Some(1), 0), (Some(2), 3)]);
    assert!(matches!(f.read(1024).next, NextStep::Finished));
    assert!(f.merge.closed());
    assert_ne!(stopped.generation(), running);
    for lane in &f.merge.lanes {
        assert!(lane.queue.lock().unwrap().batches.is_empty());
        assert!(!lane.retained.is_full());
    }
    // A producer that has not noticed yet drops its batch.
    let rest = TestDriver::new(f.sinks[1].as_mut(), &f.state)
        .input_and_collect(batch(&[(Some(6), 5)]))
        .unwrap();
    assert!(rest.is_empty());
    assert!(f.merge.lanes[1].queue.lock().unwrap().batches.is_empty());
}

#[test]
fn a_stopped_reader_discards_queued_rows_and_wakes_blocked_lanes() {
    let mut f = Fixture::new(2, 2, None, false);
    f.send(0, &[(Some(1), 0)]);
    let blocked = f.sinks[0].upstream_wait().unwrap().unwrap();
    exit_now(f.source.as_mut(), ExitReason::Canceled).unwrap();
    assert!(blocked.is_ready());
    assert!(f.sinks[0].upstream_wait().unwrap().is_none());
    assert!(f.merge.lanes[0].queue.lock().unwrap().batches.is_empty());
}

#[test]
fn an_unfinished_lane_is_never_read_as_its_end() {
    let mut f = Fixture::new(2, WIDE, None, false);
    f.send(0, &[(Some(1), 0)]);
    f.end(0);
    exit_now(f.sinks[1].as_mut(), ExitReason::Failed).unwrap();
    assert!(!f.wait().is_ready());
}
