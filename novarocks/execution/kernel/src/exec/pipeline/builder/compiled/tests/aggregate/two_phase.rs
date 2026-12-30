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

//! Two-phase aggregates run end to end through compiled programs only.
//!
//! The plans hash a Values relation by `v` to two Partial
//! instances of two drivers each, so one key's rows land on several partial
//! drivers; each partial states stream hashed by `k` to two Final instances,
//! also of two drivers, which the builder gathers before the Complete
//! aggregate. Every result is checked against an independent Rust oracle
//! over the same rows.

use std::collections::BTreeMap;

use arrow::datatypes::DataType;
use novarocks_cluster_types::UniqueId;
use novarocks_local_program::CompiledAggregateGrouping;
use novarocks_physical_plan::{AggregateGrouping, Distribution, FragmentSink, PhysicalPlan};
use novarocks_scalar_types::FunctionValueType;

use super::super::super::{
    aggregate_fixture::{
        Bound, LaneRows, LoopbackTransmitter, add_aggregate, add_aggregate_with_empty_groups,
        compile, destination, edge, extrema_catalog, finish, hash, packages, receive, register,
        result_sink, stream_sink, try_run_in_fixture, try_run_observing_lanes, values,
    },
    family_fixture::{FixtureControl, int64, int64_rows},
};
use super::{
    Calls, DOP, FINAL, FINAL_FINSTS, PARTIAL, PARTIAL_FINSTS, ROWS, Row, SOURCE, SOURCE_FINST,
    TO_FINAL, TO_PARTIAL, completing_lanes, grouping, literal_rows, result_port, sum_catalog,
    version,
};
use crate::exec::operators::ResultSinkBuffer;
use crate::exec::pipeline::binding::{ExchangeBindings, ScanBindings};
use crate::runtime::task::io::exchange::test_support::Fixture;

/// `(COUNT(*), COUNT(v), MIN(v), MAX(v))` of one group.
type Aggregates = (i64, i64, Option<i64>, Option<i64>);

fn accumulate(group: &mut Aggregates, v: Option<i64>) {
    group.0 += 1;
    if let Some(v) = v {
        group.1 += 1;
        group.2 = Some(group.2.map_or(v, |min| min.min(v)));
        group.3 = Some(group.3.map_or(v, |max| max.max(v)));
    }
}

/// Independent grouped oracle: NULL keys form one group.
fn grouped_oracle(rows: &[Row]) -> BTreeMap<Option<i64>, Aggregates> {
    let mut groups = BTreeMap::<Option<i64>, Aggregates>::new();
    for (k, v) in rows {
        accumulate(groups.entry(*k).or_insert((0, 0, None, None)), *v);
    }
    groups
}

/// `Values(k, v) -> Stream(Hash[v])` | `ExchangeSource -> Partial Aggregate
/// -> Stream(Hash[k] or Gather)` | `ExchangeSource -> Final Aggregate ->
/// Result`. A grouped plan groups by `k`; a group-less one aggregates all
/// rows and gathers every partial state to one Final.
fn two_phase_plan(
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
    calls: &Calls,
    rows: &[Row],
    grouped: bool,
    empty_groups: &[Box<[Option<i64>]>],
    final_drivers: usize,
) -> PhysicalPlan {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let parameters = novarocks_scalar_types::SemanticParameters::try_new([]).unwrap();

    let mut source = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        SOURCE,
        &fixture_sources,
    );
    let values_node = source.reserve_node_id().unwrap();
    let columns = values(
        &mut source,
        values_node,
        &[int64(true), int64(true)],
        &literal_rows(rows),
    );
    let source = finish(
        source,
        values_node,
        FragmentSink::Stream { edge: TO_PARTIAL },
        1,
        catalog,
        &parameters,
    );

    let mut partial =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            PARTIAL,
            &fixture_sources,
        );
    let partial_receiver = partial.reserve_node_id().unwrap();
    let partial_inputs = receive(
        &mut partial,
        partial_receiver,
        TO_PARTIAL,
        &[(columns[0], int64(true)), (columns[1], int64(true))],
        |imports| hash(&imports[1..]),
    );
    let groups = if grouped {
        vec![partial_inputs[0]]
    } else {
        Vec::new()
    };
    let (partial_node, partial_output) = add_aggregate_with_empty_groups(
        &mut partial,
        partial_receiver,
        &groups,
        &calls.update(partial_inputs[1], true),
        AggregateGrouping::Partial,
        empty_groups,
    );
    let partial = finish(
        partial,
        partial_node,
        FragmentSink::Stream { edge: TO_FINAL },
        u32::try_from(DOP).unwrap(),
        catalog,
        &parameters,
    );

    let mut last = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        FINAL,
        &fixture_sources,
    );
    let final_receiver = last.reserve_node_id().unwrap();
    let mut sent = Vec::new();
    if grouped {
        sent.push((partial_output[0], int64(true)));
    }
    let states = &partial_output[groups.len()..];
    for (state, bound) in states.iter().zip(calls.all()) {
        sent.push((*state, bound.intermediate_type()));
    }
    let final_inputs = receive(&mut last, final_receiver, TO_FINAL, &sent, |imports| {
        if grouped {
            hash(&imports[..1])
        } else {
            Distribution::Singleton
        }
    });
    let final_groups = if grouped {
        vec![final_inputs[0]]
    } else {
        Vec::new()
    };
    let (final_node, _) = add_aggregate(
        &mut last,
        final_receiver,
        &final_groups,
        &calls.merge(&final_inputs[final_groups.len()..]),
        AggregateGrouping::Complete,
    );
    let last = finish(
        last,
        final_node,
        FragmentSink::Result,
        u32::try_from(final_drivers).unwrap(),
        catalog,
        &parameters,
    );
    let output = last.nodes()[&final_node].output.clone();
    let mut types = Vec::new();
    if grouped {
        types.push(int64(true));
    }
    types.extend(calls.all().map(Bound::result_type));

    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        version(),
        &fixture_sources,
    )
    .with_semantic_parameters(parameters.clone());
    plan.add_fragment(source).unwrap();
    plan.add_fragment(partial).unwrap();
    plan.add_fragment(last).unwrap();
    plan.add_edge(edge(
        TO_PARTIAL,
        (SOURCE, &columns),
        (PARTIAL, partial_receiver, &partial_inputs),
        hash(&columns[1..]),
        hash(&partial_inputs[1..]),
    ))
    .unwrap();
    let (to_final_source, to_final_destination) = if grouped {
        (hash(&partial_output[..1]), hash(&final_inputs[..1]))
    } else {
        (Distribution::Singleton, Distribution::Singleton)
    };
    plan.add_edge(edge(
        TO_FINAL,
        (PARTIAL, &partial_output),
        (FINAL, final_receiver, &final_inputs),
        to_final_source,
        to_final_destination,
    ))
    .unwrap();
    plan.set_result_port(result_port(FINAL, output, &types))
        .unwrap();
    plan.finish_observed(&FixtureControl)
        .unwrap_or_else(|error| panic!("the two-phase aggregate plan validates: {error:?}"))
}

/// The Final side of a two-phase run: how many Tasks the exchange addresses
/// and how many drivers each of them computes with.
#[derive(Clone, Copy)]
struct FinalShape {
    tasks: usize,
    drivers: usize,
}

impl FinalShape {
    const DEFAULT: Self = Self {
        tasks: FINAL_FINSTS.len(),
        drivers: DOP,
    };
    fn instances(self) -> Vec<UniqueId> {
        (0..self.tasks)
            .map(|task| UniqueId::new(FINAL_FINSTS[0].high(), task as i64 + 1))
            .collect()
    }
}

/// What one two-phase run observed.
struct TwoPhaseRun {
    /// Rows each partial instance received.
    partial_inputs: [usize; 2],
    /// Rows each partial instance sent, per final instance.
    partial_outputs: [Vec<usize>; 2],
    /// Rows each final instance published.
    results: Vec<Vec<Vec<Option<i64>>>>,
    /// The completing aggregate's drivers in each final instance.
    lanes: Vec<Vec<LaneRows>>,
}

fn run_two_phase(rows: &[Row], grouped: bool) -> TwoPhaseRun {
    run_two_phase_with_empty_groups(rows, grouped, &[])
}

fn run_two_phase_with_empty_groups(
    rows: &[Row],
    grouped: bool,
    empty_groups: &[Box<[Option<i64>]>],
) -> TwoPhaseRun {
    let catalog = extrema_catalog();
    let calls = Calls::extrema(&catalog);
    let shape = FinalShape::DEFAULT;
    let plan = two_phase_plan(&catalog, &calls, rows, grouped, empty_groups, shape.drivers);
    try_run_two_phase_plan(&catalog, &plan, grouped, shape)
        .unwrap_or_else(|error| panic!("final runs: {error}"))
}

/// Run the plan; a Final failure is returned as text.
fn try_run_two_phase(
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
    calls: &Calls,
    rows: &[Row],
    grouped: bool,
) -> Result<TwoPhaseRun, String> {
    try_run_two_phase_in(catalog, calls, rows, grouped, FinalShape::DEFAULT)
}

fn try_run_two_phase_in(
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
    calls: &Calls,
    rows: &[Row],
    grouped: bool,
    shape: FinalShape,
) -> Result<TwoPhaseRun, String> {
    let plan = two_phase_plan(catalog, calls, rows, grouped, &[], shape.drivers);
    try_run_two_phase_plan(catalog, &plan, grouped, shape)
}

fn try_run_two_phase_plan(
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
    plan: &PhysicalPlan,
    grouped: bool,
    shape: FinalShape,
) -> Result<TwoPhaseRun, String> {
    let mut packages = packages(plan);
    let source = compile(packages.remove(&SOURCE).unwrap(), catalog, 1, false);
    let partial = compile(packages.remove(&PARTIAL).unwrap(), catalog, DOP, false);
    let last = compile(
        packages.remove(&FINAL).unwrap(),
        catalog,
        shape.drivers,
        true,
    );
    assert_eq!(grouping(&partial), CompiledAggregateGrouping::Partial);
    assert_eq!(grouping(&last), CompiledAggregateGrouping::Complete);

    // A grouped Final runs on every hash instance; a group-less one on one.
    let instances = shape.instances();
    let finals = if grouped {
        &instances[..]
    } else {
        &instances[..1]
    };
    let fixture = Fixture::new();
    let transmitter = LoopbackTransmitter::new(fixture.transport.clone());
    let partial_bindings =
        PARTIAL_FINSTS.map(|instance| register(&fixture, &partial, instance, &[SOURCE_FINST]));
    let final_bindings = finals
        .iter()
        .map(|instance| register(&fixture, &last, *instance, &PARTIAL_FINSTS))
        .collect::<Vec<_>>();

    let sink = stream_sink(
        &fixture,
        &source,
        SOURCE_FINST,
        PARTIAL_FINSTS
            .iter()
            .map(|instance| destination(&fixture, *instance, 0, 1))
            .collect(),
        &transmitter,
    );
    try_run_in_fixture(
        &fixture,
        &source,
        sink,
        ExchangeBindings::default(),
        SOURCE_FINST,
    )
    .unwrap_or_else(|error| panic!("source runs: {error}"));
    for (ordinal, (instance, bindings)) in
        PARTIAL_FINSTS.into_iter().zip(partial_bindings).enumerate()
    {
        let sink = stream_sink(
            &fixture,
            &partial,
            instance,
            finals
                .iter()
                .map(|last| {
                    destination(
                        &fixture,
                        *last,
                        u32::try_from(ordinal).unwrap(),
                        u32::try_from(PARTIAL_FINSTS.len()).unwrap(),
                    )
                })
                .collect(),
            &transmitter,
        );
        try_run_in_fixture(&fixture, &partial, sink, bindings, instance)
            .map_err(|error| format!("partial runs: {error}"))?;
    }
    let mut results = Vec::new();
    let mut lanes = Vec::new();
    for (instance, bindings) in finals.iter().zip(final_bindings) {
        let output = ResultSinkBuffer::new();
        let observed = try_run_observing_lanes(
            &fixture,
            &last,
            result_sink(&last, *instance, &output),
            bindings,
            ScanBindings::default(),
            *instance,
        )?;
        results.push(int64_rows(&output.take_chunks()));
        lanes.push(completing_lanes(observed));
    }
    let sent = |partial: UniqueId, index: usize| {
        finals.get(index).map_or(0, |last| {
            transmitter.rows(fixture.task(partial), fixture.task(*last))
        })
    };
    Ok(TwoPhaseRun {
        partial_inputs: PARTIAL_FINSTS
            .map(|instance| transmitter.rows(fixture.task(SOURCE_FINST), fixture.task(instance))),
        partial_outputs: PARTIAL_FINSTS.map(|instance| {
            (0..shape.tasks)
                .map(|index| sent(instance, index))
                .collect()
        }),
        results,
        lanes,
    })
}

fn aggregates_of(row: &[Option<i64>]) -> Aggregates {
    (row[0].unwrap(), row[1].unwrap(), row[2], row[3])
}

#[test]
fn two_phase_grouped_count_min_max_merges_partial_states_across_instances_and_drivers() {
    let run = run_two_phase(&ROWS, true);
    // Both partial instances hold rows, so states of one key really merge
    // across instances, and both final instances own keys.
    assert_eq!(run.partial_inputs.iter().sum::<usize>(), ROWS.len());
    assert!(run.partial_inputs.iter().all(|rows| *rows > 0));
    assert!(run.results.iter().all(|rows| !rows.is_empty()));
    let mut actual = BTreeMap::new();
    for row in run.results.iter().flatten() {
        assert!(
            actual.insert(row[0], aggregates_of(&row[1..])).is_none(),
            "key {:?} is published twice",
            row[0]
        );
    }
    assert_eq!(actual, grouped_oracle(&ROWS));
    // The observed drivers account for every state received and row published.
    for (task, (lanes, rows)) in run.lanes.iter().zip(&run.results).enumerate() {
        let received = run
            .partial_outputs
            .iter()
            .map(|outputs| outputs[task] as u64)
            .sum::<u64>();
        assert_eq!(
            lanes.iter().filter_map(|lane| lane.input).sum::<u64>(),
            received
        );
        assert_eq!(
            lanes.iter().filter_map(|lane| lane.output).sum::<u64>(),
            rows.len() as u64
        );
    }
    // The NULL key is one group, and a key with only NULL values keeps its
    // rows in COUNT(*) while MIN and MAX see no value.
    assert_eq!(actual[&None], (4, 3, Some(-6), Some(15)));
    assert_eq!(actual[&Some(7)], (2, 0, None, None));
    // A partial emits each of its groups once per driver that saw it, so it
    // never sends more states than it received rows.
    for (input, outputs) in run.partial_inputs.iter().zip(&run.partial_outputs) {
        assert!(outputs.iter().sum::<usize>() <= *input);
    }
}

#[test]
fn two_phase_grouped_aggregate_on_empty_input_publishes_no_group() {
    let run = run_two_phase(&[], true);
    assert_eq!(run.partial_inputs, [0, 0]);
    assert_eq!(run.partial_outputs, [[0, 0], [0, 0]]);
    assert!(run.results.iter().all(Vec::is_empty));
}

#[test]
fn two_phase_empty_group_is_complete_once_and_absorbs_rows_with_its_keys() {
    let empty: [Box<[Option<i64>]>; 1] = [Box::new([None])];
    let rows = |run: &TwoPhaseRun| {
        let mut rows = run.results.concat();
        rows.sort();
        rows
    };
    // Every partial driver starts the group, so the states merge into one.
    let run = run_two_phase_with_empty_groups(&[], true, &empty);
    assert_eq!(
        run.partial_outputs
            .each_ref()
            .map(|outputs| outputs.iter().sum::<usize>()),
        [DOP, DOP]
    );
    assert_eq!(rows(&run), [vec![None, Some(0), Some(0), None, None]]);

    let run = run_two_phase_with_empty_groups(&[(Some(1), Some(5))], true, &empty);
    assert_eq!(
        rows(&run),
        [
            vec![None, Some(0), Some(0), None, None],
            vec![Some(1), Some(1), Some(1), Some(5), Some(5)],
        ]
    );

    let run = run_two_phase_with_empty_groups(&[(None, Some(5))], true, &empty);
    assert_eq!(rows(&run), [vec![None, Some(1), Some(1), Some(5), Some(5)]]);
}

#[test]
fn two_phase_group_less_count_min_max_publishes_exactly_one_row() {
    let run = run_two_phase(&ROWS, false);
    // Each partial driver emits exactly one state row, and the gathered
    // Complete aggregate merges all four into one row.
    assert_eq!(run.partial_outputs, [[DOP, 0], [DOP, 0]]);
    let mut all = (0, 0, None, None);
    for (_, v) in ROWS {
        accumulate(&mut all, v);
    }
    let [rows] = run.results.as_slice() else {
        panic!("one final instance")
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(aggregates_of(&rows[0]), all);
    assert_eq!(all, (24, 19, Some(-20), Some(40)));
}

#[test]
fn two_phase_group_less_aggregate_on_empty_input_publishes_the_initial_state() {
    let run = run_two_phase(&[], false);
    // Every partial driver still emits its one initial state, as v1 does.
    assert_eq!(run.partial_inputs, [0, 0]);
    assert_eq!(run.partial_outputs, [[DOP, 0], [DOP, 0]]);
    let [rows] = run.results.as_slice() else {
        panic!("one final instance")
    };
    assert_eq!(rows, &[vec![Some(0), Some(0), None, None]]);
}

/// `SUM(v)` per group as the exact i128 sum of non-NULL values, NULL when the
/// group has none.
fn sum_oracle(rows: &[Row]) -> BTreeMap<Option<i64>, Option<i128>> {
    let mut groups = BTreeMap::<Option<i64>, Option<i128>>::new();
    for (k, v) in rows {
        let group = groups.entry(*k).or_insert(None);
        if let Some(v) = v {
            *group = Some(group.unwrap_or(0) + i128::from(*v));
        }
    }
    groups
}

/// Rows whose `v` values hash to both partial instances, so each group's
/// exact sum crosses instances, drivers and the Partial/Final split.
const SUM_ROWS: [Row; 12] = [
    (Some(1), Some(i64::MAX)),
    (Some(1), Some(0)),
    (Some(1), Some(-1)),
    (Some(2), Some(i64::MIN)),
    (Some(2), Some(0)),
    (Some(2), Some(3)),
    (None, Some(7)),
    (None, None),
    (None, Some(-2)),
    (Some(3), None),
    (Some(4), Some(40)),
    (Some(4), Some(2)),
];

#[test]
fn two_phase_bigint_sum_is_exact_across_instances_drivers_and_phases() {
    let catalog = sum_catalog();
    let calls = Calls::sum(&catalog);
    // The partial state is the exact DECIMAL(38, 0) intermediate.
    assert_eq!(
        calls.0[0].0.intermediate_type(),
        FunctionValueType::new(DataType::Decimal128(38, 0), true)
    );
    let run = try_run_two_phase(&catalog, &calls, &SUM_ROWS, true).unwrap();
    assert!(run.partial_inputs.iter().all(|rows| *rows > 0));
    let mut actual = BTreeMap::new();
    for row in run.results.iter().flatten() {
        assert!(actual.insert(row[0], row[1].map(i128::from)).is_none());
    }
    let expected = sum_oracle(&SUM_ROWS);
    assert_eq!(actual, expected);
    // The group totals and every intermediate sum fit for either arrival order.
    assert_eq!(actual[&Some(1)], Some(i128::from(i64::MAX) - 1));
    assert_eq!(actual[&Some(2)], Some(i128::from(i64::MIN) + 3));
    assert_eq!(actual[&Some(3)], None);
}

#[test]
fn two_phase_bigint_sum_checks_partial_and_final_additions() {
    let catalog = sum_catalog();
    let calls = Calls::sum(&catalog);
    let rows = [
        (Some(1), Some(i64::MAX)),
        (Some(1), Some(1)),
        (Some(2), Some(5)),
    ];
    // A partial sum can be valid while its merge overflows.
    let error = match try_run_two_phase(&catalog, &calls, &rows, true) {
        Ok(_) => panic!("SUM over BIGINT range must fail"),
        Err(error) => error,
    };
    assert!(error.contains("sum result overflows BIGINT"), "{error}");
    // The partial still fails if a later contribution would cancel the excess.
    // Identical values route to the same partial instance.
    let overflow = [
        (Some(1), Some(i64::MAX)),
        (Some(1), Some(i64::MAX)),
        (Some(1), Some(-i64::MAX)),
    ];
    let Err(error) = try_run_two_phase(&catalog, &calls, &overflow, true) else {
        panic!("partial SUM must check each input");
    };
    assert!(
        error.contains("partial runs:") && error.contains("sum result overflows BIGINT"),
        "{error}"
    );
    let rows = [(Some(1), Some(i64::MAX)), (Some(1), Some(-1))];
    let run = try_run_two_phase(&catalog, &calls, &rows, true).unwrap();
    let published = run.results.into_iter().flatten().collect::<Vec<_>>();
    assert_eq!(published, [vec![Some(1), Some(i64::MAX - 1)]]);
}
