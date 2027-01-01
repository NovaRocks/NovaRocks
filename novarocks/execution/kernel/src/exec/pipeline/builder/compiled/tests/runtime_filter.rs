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

//! Membership consumers of one compiled scan, from the graph's binding of a
//! consumer to the rows its drivers hand on.
//!
//! The scan reads without waiting for its filters. Tests that need an exact
//! batch boundary apply caller-owned chunks to the compiled consumer the scan
//! shares, because a running pipeline does not expose that boundary.

use std::sync::{Arc, Mutex};

use arrow::datatypes::DataType;
use novarocks_local_program::{
    FilterConsumerAtExpr, FilterNullSemantics, LocalProgram, ProgramNodeId, ProgramNodeKind,
    ProgramRootRef, StaticFilterConsumer,
};

use super::super::family_fixture::int64_rows;
use super::super::runtime_filter_fixture::*;
use crate::exec::chunk::Chunk;
use crate::exec::node::scan::ScanOp;
use crate::exec::operators::{ResultSinkBuffer, ResultSinkFactory};
use crate::exec::pipeline::binding::{ExchangeBindings, ScanBindings};
use crate::exec::pipeline::executor::{
    PreparedPipelineExecution, prepare_compiled_program_pipeline_execution_with_profiler,
};
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::ExecutionResult;
use crate::runtime::task::io::{NoopTaskEventSink, TaskEvent, TaskEventSink};
use crate::runtime::task::scan::compiled_fixture::{
    FixtureScanOp, SCAN_NODE, rows, scan_chunk, scan_program,
};
use crate::runtime_filter as execution;

mod build_to_scan;

fn project_root(program: &LocalProgram, node: ProgramNodeId, output: usize) -> ProgramRootRef {
    let ProgramNodeKind::Project { exprs, .. } = program.graph().nodes()[node.index()].kind()
    else {
        panic!("actual Project source")
    };
    exprs[output]
}

/// The scan fixture's project publishes `b = v1` then `a = v0`.
const V1_OUTPUT: u32 = 0;
const V0_OUTPUT: u32 = 1;

/// The compiled scan fixture (`SELECT v1 AS b, v0 AS a FROM t`) whose scan
/// consumes `consumers`: each is keyed by the scan column the project
/// publishes at the paired output ordinal.
fn scan_with_consumers(
    dop: usize,
    consumers: Vec<(StaticFilterConsumer, u32)>,
) -> Result<Arc<LocalProgram>, String> {
    let base = scan_program(dop, false);
    let scan = *base.scan_inputs().keys().next().expect("one scan");
    let project = base.graph().root();
    let ProgramNodeKind::Scan {
        source,
        residuals,
        limit,
        ..
    } = base.graph().nodes()[scan.index()].kind()
    else {
        panic!("the fixture scan is a Scan");
    };
    let mut runtime_filters = Vec::new();
    let mut units = Vec::new();
    let mut requirements = Vec::new();
    for (consumer, output) in consumers {
        let like = project_root(&base, project, output as usize);
        let unit = read_unit_like(&base, like);
        let definition = appended_root(&base, units.len(), unit.root);
        units.push(unit.unit);
        requirements.push(requirement(consumer.binding_id()));
        runtime_filters.push(FilterConsumerAtExpr {
            expr_id: definition,
            consumer,
        });
    }
    let kind = ProgramNodeKind::Scan {
        source: source.clone(),
        runtime_filters: runtime_filters.into(),
        residuals: residuals.clone(),
        limit: *limit,
    };
    rebuild(
        &base,
        with_kind(&base, scan, kind),
        Additions {
            requirements,
            units,
        },
    )
}

/// The scripted `(v0, v1)` rows, across a nonempty, an empty and a second
/// nonempty chunk.
const INPUT: [(i64, i64); 5] = [(1, 10), (8, 80), (9, 90), (7, 70), (20, 200)];

fn input(program: &LocalProgram) -> Vec<Chunk> {
    let column = |range: std::ops::Range<usize>, pick: fn(&(i64, i64)) -> i64| {
        INPUT[range].iter().map(pick).collect::<Vec<_>>()
    };
    vec![
        scan_chunk(
            program,
            &column(0..3, |row| row.0),
            &column(0..3, |row| row.1),
        ),
        scan_chunk(program, &[], &[]),
        scan_chunk(
            program,
            &column(3..5, |row| row.0),
            &column(3..5, |row| row.1),
        ),
    ]
}

/// `(b, a)` = `(v1, v0)` of every scripted row `keep` accepts.
fn expected(keep: impl Fn(i64, i64) -> bool) -> Vec<(i64, i64)> {
    let mut rows = INPUT
        .iter()
        .filter(|(v0, v1)| keep(*v0, *v1))
        .map(|(v0, v1)| (*v1, *v0))
        .collect::<Vec<_>>();
    rows.sort_unstable();
    rows
}

fn sorted_rows(chunks: &[Chunk]) -> Vec<(i64, i64)> {
    let mut rows = rows(chunks);
    rows.sort_unstable();
    rows
}

/// Every runtime-filter row effect the fragment reported.
#[derive(Default)]
struct RecordingEvents {
    effects: Mutex<Vec<execution::RuntimeFilterRowEffect>>,
}

impl TaskEventSink for RecordingEvents {
    fn record(&self, event: TaskEvent) {
        if let TaskEvent::RuntimeFilterRowEffect(effect) = event {
            self.effects.lock().expect("effects").push(effect);
        }
    }
}

impl RecordingEvents {
    /// `(binding, input rows, output rows)` of every effect, in order.
    fn rows(&self) -> Vec<(u32, u64, u64)> {
        self.effects
            .lock()
            .expect("effects")
            .iter()
            .map(|effect| {
                (
                    effect.binding_id().get(),
                    effect.input_rows(),
                    effect.output_rows(),
                )
            })
            .collect()
    }
}

fn state(session: Option<Arc<FakeSession>>) -> Arc<RuntimeState> {
    state_with_runtime(
        session,
        crate::runtime::execution_runtime::test_execution_runtime(),
    )
}

fn bound(op: &Arc<FixtureScanOp>) -> ScanBindings {
    let mut bindings = ScanBindings::default();
    bindings.insert(SCAN_NODE, Arc::clone(op) as Arc<dyn ScanOp>);
    bindings
}

fn prepare_scan(
    program: &Arc<LocalProgram>,
    op: &Arc<FixtureScanOp>,
    output: &ResultSinkBuffer,
    state: Arc<RuntimeState>,
    events: Arc<dyn TaskEventSink>,
) -> ExecutionResult<PreparedPipelineExecution> {
    let dop = i32::try_from(program.graph().profile().pipeline_dop().get()).unwrap();
    prepare_compiled_program_pipeline_execution_with_profiler(
        Arc::clone(program),
        Box::new(ResultSinkFactory::new(output.clone())),
        ExchangeBindings::default(),
        bound(op),
        crate::runtime::task::CompiledWriterBindings::default(),
        None,
        None,
        dop,
        state,
        events,
    )
}

fn scan_refusal(program: &Arc<LocalProgram>, session: Option<Arc<FakeSession>>) -> String {
    let op = FixtureScanOp::new(Vec::new(), false);
    match prepare_scan(
        program,
        &op,
        &ResultSinkBuffer::new(),
        state(session),
        Arc::new(NoopTaskEventSink),
    ) {
        Ok(_) => panic!("compiled runtime-filter preparation must be refused"),
        Err(error) => {
            assert_eq!(op.claims(), 0, "a refused preparation claims no stream");
            error.to_string()
        }
    }
}

/// The rows one consumer read and kept: its binding, its input and its output.
type RowEffect = (u32, u64, u64);

/// Runs the whole scan and returns its sorted rows and its row effects.
fn run_scan(
    program: &Arc<LocalProgram>,
    op: &Arc<FixtureScanOp>,
    session: Arc<FakeSession>,
) -> (Vec<(i64, i64)>, Vec<RowEffect>) {
    let events = Arc::new(RecordingEvents::default());
    let output = ResultSinkBuffer::new();
    prepare_scan(
        program,
        op,
        &output,
        state(Some(session)),
        Arc::clone(&events) as Arc<dyn TaskEventSink>,
    )
    .expect("the scan prepares")
    .start()
    .join()
    .expect("the compiled scan runs");
    (sorted_rows(&output.take_chunks()), events.rows())
}

// The published membership filters every row the scan reads, before the
// handoff to the downstream drivers and the downstream projection.
#[test]
fn a_filter_published_before_the_first_read_filters_every_row_of_the_scan() {
    for dop in [1, 2] {
        let program = scan_with_consumers(dop, vec![(membership_consumer(7), V0_OUTPUT)])
            .unwrap_or_else(|error| panic!("dop {dop}: the scan consumer program builds: {error}"));
        let op = FixtureScanOp::new(input(&program), false);
        let subscription = ControlledSubscription::new();
        subscription.publish(accepting(7, &[8, 20]));
        let session = FakeSession::consumers(&[(7, &subscription)]);
        let (rows, effects) = run_scan(&program, &op, Arc::clone(&session));
        assert_eq!(rows, expected(|v0, _| [8, 20].contains(&v0)), "dop {dop}");
        // One evaluated effect per chunk the scan reads, the empty one included.
        assert_eq!(effects, [(7, 3, 1), (7, 0, 0), (7, 2, 1)], "dop {dop}");
        assert_eq!(op.claims(), 1, "dop {dop}: one driver owns the scan stream");
        assert_eq!(op.closes(), 1, "dop {dop}");
        assert_eq!(
            session.subscribed.lock().unwrap().as_slice(),
            &[super::super::runtime_filter_consumer_contract(&membership_consumer(7)).unwrap()],
            "dop {dop}: one subscription per scan with its frozen contract"
        );
    }
}

// Each consumer keys its own column through its own root, and a pending one
// neither filters nor holds back its published sibling.
#[test]
fn consumers_of_one_compiled_scan_key_their_own_roots_and_apply_independently() {
    let program = scan_with_consumers(
        1,
        vec![
            (membership_consumer(7), V0_OUTPUT),
            (membership_consumer(8), V1_OUTPUT),
        ],
    )
    .expect("the two-consumer program builds");
    for first_published in [true, false] {
        let first = ControlledSubscription::new();
        let second = ControlledSubscription::new();
        if first_published {
            first.publish(accepting(7, &[1, 8, 9, 20]));
        }
        second.publish(accepting(8, &[10, 90, 70, 200]));
        let op = FixtureScanOp::new(input(&program), false);
        let session = FakeSession::consumers(&[(7, &first), (8, &second)]);
        let (rows, effects) = run_scan(&program, &op, session);
        assert_eq!(
            rows,
            expected(|v0, v1| {
                (!first_published || [1, 8, 9, 20].contains(&v0)) && [10, 90, 70, 200].contains(&v1)
            }),
            "first published: {first_published}"
        );
        assert_eq!(
            effects.iter().any(|(binding_id, _, _)| *binding_id == 7),
            first_published,
            "a pending binding evaluates no row: {effects:?}"
        );
    }
}

#[test]
fn a_compiled_scan_reads_to_its_end_while_its_filter_is_unpublished() {
    let program = scan_with_consumers(1, vec![(membership_consumer(7), V0_OUTPUT)])
        .expect("the scan consumer program builds");
    let op = FixtureScanOp::new(input(&program), false);
    let subscription = ControlledSubscription::new();
    let session = FakeSession::consumers(&[(7, &subscription)]);
    let (rows, effects) = run_scan(&program, &op, session);
    assert_eq!(rows, expected(|_, _| true));
    assert!(effects.is_empty(), "a pending binding evaluates no row");
    assert_eq!((op.claims(), op.closes()), (1, 1));
}

// An empty membership drops every row. A cancelled one drops none.
#[test]
fn a_compiled_scan_tells_an_empty_membership_from_a_cancelled_one() {
    let program = scan_with_consumers(1, vec![(membership_consumer(7), V0_OUTPUT)])
        .expect("the scan consumer program builds");
    for cancelled in [false, true] {
        let subscription = ControlledSubscription::new();
        if cancelled {
            subscription.terminate(execution::LiveTerminal::Cancelled);
        } else {
            subscription.publish(accepting(7, &[]));
        }
        let op = FixtureScanOp::new(input(&program), false);
        let session = FakeSession::consumers(&[(7, &subscription)]);
        let (rows, _) = run_scan(&program, &op, session);
        assert_eq!(rows, expected(|_, _| cancelled));
    }
}

#[test]
fn a_compiled_scan_refuses_a_key_root_of_another_type_than_its_membership() {
    let mistyped = StaticFilterConsumer::try_new(
        7,
        7,
        membership(&DataType::Int32, FilterNullSemantics::NeverMatches),
    )
    .unwrap();
    let program = scan_with_consumers(1, vec![(mistyped, V0_OUTPUT)]).unwrap();
    let subscription = ControlledSubscription::new();
    let session = FakeSession::consumers(&[(7, &subscription)]);
    let message = scan_refusal(&program, Some(session));
    assert!(
        message.contains("key root at local node 0 has type Int64, not its membership type Int32"),
        "{message}"
    );
}

#[test]
fn compiled_runtime_filter_requires_an_execution_session() {
    let program = scan_with_consumers(1, vec![(membership_consumer(7), V0_OUTPUT)]).unwrap();
    let message = scan_refusal(&program, None);
    assert!(
        message
            .contains("runtime filter binding_id=7 requires an execution runtime-filter session"),
        "{message}"
    );
}

#[test]
fn compiled_runtime_filter_site_must_appear_in_program_requirements() {
    let base = scan_program(1, false);
    let scan = *base.scan_inputs().keys().next().unwrap();
    let ProgramNodeKind::Scan { source, .. } = base.graph().nodes()[scan.index()].kind() else {
        unreachable!()
    };
    let like = project_root(&base, base.graph().root(), V0_OUTPUT as usize);
    let unit = read_unit_like(&base, like);
    let definition = appended_root(&base, 0, unit.root);
    let missing = rebuild(
        &base,
        with_kind(
            &base,
            scan,
            ProgramNodeKind::Scan {
                source: source.clone(),
                runtime_filters: vec![FilterConsumerAtExpr {
                    expr_id: definition,
                    consumer: membership_consumer(7),
                }]
                .into(),
                residuals: Vec::new(),
                limit: None,
            },
        ),
        Additions {
            units: vec![unit.unit],
            ..Additions::default()
        },
    );
    assert!(
        matches!(&missing, Err(error) if error.contains("InvalidRequirement")),
        "{:?}",
        missing.map(|_| ())
    );
}

/// One driver's keys over the consumer state its scan shares, applied to each
/// caller-owned batch as the scan output applies them. `between` runs after
/// the first batch.
fn batch_outputs(
    program: &Arc<LocalProgram>,
    between: impl FnOnce(&ControlledSubscription),
) -> Vec<Chunk> {
    use crate::exec::operators::runtime_filter::CompiledRuntimeFilterConsumers;
    let scan = *program.scan_inputs().keys().next().unwrap();
    let subscription = ControlledSubscription::new();
    let runtime = state(Some(FakeSession::consumers(&[(7, &subscription)])));
    let contract = super::super::runtime_filter_consumer_contract(&membership_consumer(7)).unwrap();
    let consumers = CompiledRuntimeFilterConsumers::try_new(
        "Scan",
        program.clone(),
        scan,
        vec![(scan_consumer_root(program, scan), contract)],
        runtime.error_state(),
    )
    .unwrap();
    let mut keys = consumers.driver_keys();
    keys.bind_construction_factory(
        super::super::aggregate_fixture::runtime_construction_factory(
            LayoutProbe::new("membership key construction"),
            runtime.error_state(),
        ),
    );
    keys.bind_runtime_state(&runtime);
    consumers.state().bind(&runtime).unwrap();
    let mut apply = |chunk| {
        consumers
            .state()
            .apply_chunk_observed(chunk, &mut keys, None)
            .unwrap()
    };
    let mut input = input(program).into_iter();
    let first = input.next().unwrap();
    let expected_first = int64_rows(std::slice::from_ref(&first));
    let mut output = apply(first).into_iter().collect::<Vec<_>>();
    assert_eq!(
        int64_rows(&output),
        expected_first,
        "the first batch precedes the publication"
    );
    between(&subscription);
    for chunk in input {
        output.extend(apply(chunk));
    }
    output
}

#[test]
fn a_membership_published_between_batches_filters_only_the_later_ones() {
    let program = scan_with_consumers(1, vec![(membership_consumer(7), V0_OUTPUT)]).unwrap();
    let output = batch_outputs(&program, |subscription| {
        subscription.publish(accepting(7, &[20]));
    });
    // Direct scan output is (v0,v1), before the fixture's projection.
    assert_eq!(
        int64_rows(&output),
        vec![
            vec![Some(1), Some(10)],
            vec![Some(8), Some(80)],
            vec![Some(9), Some(90)],
            vec![Some(20), Some(200)]
        ]
    );
}

#[test]
fn a_channel_that_ends_between_batches_leaves_the_later_ones_unfiltered() {
    let program = scan_with_consumers(1, vec![(membership_consumer(7), V0_OUTPUT)]).unwrap();
    let unfiltered = int64_rows(&input(&program));
    let producer_failed =
        execution::LiveTerminal::Unavailable(execution::UnavailableReason::ProducerFailed);
    for (terminal, retains_set) in [
        (producer_failed, false),
        (execution::LiveTerminal::Cancelled, false),
        (execution::LiveTerminal::CompletedWithoutArtifact, false),
        (producer_failed, true),
        (execution::LiveTerminal::Cancelled, true),
    ] {
        let output = batch_outputs(&program, |subscription| {
            if retains_set {
                subscription.publish(accepting(7, &[20]));
            }
            subscription.terminate(terminal);
        });
        assert_eq!(
            int64_rows(&output),
            unfiltered,
            "{terminal:?}, retained set: {retains_set}"
        );
    }
}
