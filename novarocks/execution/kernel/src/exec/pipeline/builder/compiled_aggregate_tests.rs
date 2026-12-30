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

//! Aggregates run end to end through compiled programs only.
//!
//! Group-key equivalence is pinned for NULL, NaN and signed zero keys.

use std::collections::BTreeMap;

use arrow::array::{Array, Float64Array, Int64Array};
use arrow::datatypes::DataType;
use novarocks_local_program::{CompiledAggregateGrouping, LocalProgram};
use novarocks_physical_plan::{
    AggregateCallId, AggregateGrouping, AggregatePhase, Distribution, FragmentSink, PhysicalPlan,
};
use novarocks_scalar_types::FunctionValueType;

use super::aggregate_fixture::{
    Bound, CallSpec, LoopbackTransmitter, add_aggregate, add_aggregate_with_empty_groups, bind,
    compile, destination, edge, extrema_catalog, finish, packages, receive, register, result_sink,
    stream_sink, try_run, try_run_in_fixture, values,
};
use super::family_fixture::{FixtureControl, cell, int64, int64_rows};
use super::tests::aggregate::{
    Calls, DOP, FINAL, FINAL_FINSTS, PARTIAL, PARTIAL_FINSTS, ROWS, SOURCE, SOURCE_FINST, TO_FINAL,
    grouping, literal_rows, result_port, version,
};
use crate::exec::chunk::Chunk;
use crate::exec::operators::ResultSinkBuffer;
use crate::exec::pipeline::binding::ExchangeBindings;
use crate::runtime::task::io::exchange::test_support::Fixture;

#[test]
fn single_phase_empty_groups_keep_their_constants_and_input_order() {
    let catalog = extrema_catalog();
    let empty: [Box<[Option<i64>]>; 2] = [Box::new([Some(4)]), Box::new([Some(2)])];
    for (keys, expected) in [
        (vec![], vec![vec![Some(4), Some(0)], vec![Some(2), Some(0)]]),
        (
            vec![Some(2), None, Some(2)],
            vec![
                vec![Some(2), Some(2)],
                vec![None, Some(1)],
                vec![Some(4), Some(0)],
            ],
        ),
    ] {
        let rows = keys
            .into_iter()
            .map(|key| vec![cell(key)])
            .collect::<Vec<_>>();
        for pipeline_dop in [1, u32::try_from(DOP).unwrap()] {
            let plan = grouped_count_plan_with_empty_groups(
                &catalog,
                int64(true),
                &rows,
                pipeline_dop,
                &empty,
            );
            let program = compile(
                packages(&plan).remove(&SOURCE).unwrap(),
                &catalog,
                usize::try_from(pipeline_dop).unwrap(),
                true,
            );
            let output = ResultSinkBuffer::new();
            try_run(
                &program,
                result_sink(&program, SOURCE_FINST, &output),
                ExchangeBindings::default(),
                SOURCE_FINST,
            )
            .unwrap_or_else(|error| panic!("single-phase aggregate runs: {error}"));
            let mut actual = int64_rows(&output.take_chunks());
            let mut expected = expected.clone();
            if pipeline_dop > 1 {
                actual.sort();
                expected.sort();
            }
            assert_eq!(actual, expected, "dop {pipeline_dop}");
        }
    }
}

/// `Values(k: DOUBLE) -> Single COUNT(*) GROUP BY k -> Result` in one
/// fragment at the given driver count.
fn float_key_plan(
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
    keys: &[Option<f64>],
) -> PhysicalPlan {
    let rows = keys
        .iter()
        .map(|key| {
            vec![key.map_or(
                crate::exec::operators::family_fixture::constant_sources::null(),
                |key| {
                    crate::exec::operators::family_fixture::constant_sources::f64_bits(
                        key.to_bits(),
                    )
                },
            )]
        })
        .collect::<Vec<_>>();
    grouped_count_plan(
        catalog,
        FunctionValueType::new(DataType::Float64, true),
        &rows,
        u32::try_from(DOP).unwrap(),
    )
}

fn grouped_count_plan(
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
    key_type: FunctionValueType,
    rows: &[Vec<novarocks_functions::ConstantValue>],
    pipeline_dop: u32,
) -> PhysicalPlan {
    grouped_count_plan_with_empty_groups(catalog, key_type, rows, pipeline_dop, &[])
}

fn grouped_count_plan_with_empty_groups(
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
    key_type: FunctionValueType,
    rows: &[Vec<novarocks_functions::ConstantValue>],
    pipeline_dop: u32,
    empty_groups: &[Box<[Option<i64>]>],
) -> PhysicalPlan {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let parameters = novarocks_scalar_types::SemanticParameters::try_new([]).unwrap();

    let count = bind(catalog, "count", &[]);
    let mut only = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        SOURCE,
        &fixture_sources,
    );
    let values_node = only.reserve_node_id().unwrap();
    let columns = values(
        &mut only,
        values_node,
        std::slice::from_ref(&key_type),
        rows,
    );
    let (node, _) = add_aggregate_with_empty_groups(
        &mut only,
        values_node,
        &columns,
        &[CallSpec {
            bound: &count,
            phase: AggregatePhase::Single,
            id: AggregateCallId::new(1),
            arguments: Vec::new(),
            distinct: false,
        }],
        AggregateGrouping::Complete,
        empty_groups,
    );
    let only = finish(
        only,
        node,
        FragmentSink::Result,
        pipeline_dop,
        catalog,
        &parameters,
    );
    let port_output = only.nodes()[&node].output.clone();
    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        version(),
        &fixture_sources,
    )
    .with_semantic_parameters(parameters.clone());
    plan.add_fragment(only).unwrap();
    plan.set_result_port(result_port(
        SOURCE,
        port_output,
        &[key_type, count.result_type()],
    ))
    .unwrap();
    plan.finish_observed(&FixtureControl)
        .unwrap_or_else(|error| panic!("the single-phase aggregate plan validates: {error:?}"))
}

pub(super) fn sliced_aggregate_program() -> (std::sync::Arc<LocalProgram>, Vec<Vec<Option<i64>>>) {
    // Cross the former fixed transmission boundary with a three-row policy.
    let keys = (0..4_109)
        .flat_map(|key| std::iter::repeat_n(Some(key), 1 + (key as usize % 3)))
        .chain([None, None])
        .collect::<Vec<Option<i64>>>();
    let rows = keys.iter().map(|&key| vec![cell(key)]).collect::<Vec<_>>();
    let catalog = extrema_catalog();
    let plan = grouped_count_plan(&catalog, int64(true), &rows, 1);
    let program = compile(packages(&plan).remove(&SOURCE).unwrap(), &catalog, 1, true);
    assert_eq!(grouping(&program), CompiledAggregateGrouping::Complete);

    let mut expected = BTreeMap::new();
    for key in keys {
        *expected.entry(key).or_insert(0) += 1;
    }
    let expected = expected
        .into_iter()
        .map(|(key, count)| vec![key, Some(count)])
        .collect();
    (program, expected)
}

fn run_single(
    plan: &PhysicalPlan,
    catalog: &novarocks_functions::PureEngineFunctionCatalog,
) -> Vec<Chunk> {
    let mut packages = packages(plan);
    let program = compile(packages.remove(&SOURCE).unwrap(), catalog, DOP, true);
    assert_eq!(grouping(&program), CompiledAggregateGrouping::Complete);
    let output = ResultSinkBuffer::new();
    try_run(
        &program,
        result_sink(&program, SOURCE_FINST, &output),
        ExchangeBindings::default(),
        SOURCE_FINST,
    )
    .unwrap_or_else(|error| panic!("single-phase aggregate runs: {error}"));
    output.take_chunks()
}

#[test]
fn group_keys_equate_null_every_nan_and_signed_zero_as_the_key_table_owns_them() {
    let catalog = extrema_catalog();
    let other_nan = f64::from_bits(0x7ff8_0000_0000_0001);
    assert!(other_nan.is_nan() && other_nan.to_bits() != f64::NAN.to_bits());
    let keys = [
        Some(-0.0),
        Some(0.0),
        Some(f64::NAN),
        None,
        Some(other_nan),
        Some(1.5),
        None,
        Some(-0.0),
        Some(-f64::NAN),
    ];
    let plan = float_key_plan(&catalog, &keys);
    let declared = plan.result_port().unwrap().fields[0].ty.clone();
    assert_eq!(declared, FunctionValueType::new(DataType::Float64, true));
    let chunks = run_single(&plan, &catalog);
    let mut groups = Vec::new();
    for chunk in &chunks {
        // Actual NULL groups retain the original nullable frozen declaration;
        // runtime data must not invent a new output type or widen non-NULL facts.
        assert!(chunk.chunk_schema().is_typed());
        assert!(chunk.record_batch().schema().field(0).is_nullable());
        assert_eq!(
            chunk.chunk_schema().slots()[0].typed_binding(),
            declared.typed_binding(),
        );
        let key = chunk
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("DOUBLE key")
            .clone();
        let count = chunk
            .record_batch()
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("BIGINT count")
            .clone();
        for row in 0..chunk.len() {
            groups.push((
                (!key.is_null(row)).then(|| key.value(row)),
                count.value(row),
            ));
        }
    }
    // Groups appear in first-arrival order: zero, NaN, NULL, 1.5. Signed
    // zeros are one group represented by its first key; every NaN payload
    // and sign is one group; NULL keys are one group.
    assert_eq!(groups.len(), 4, "groups: {groups:?}");
    let (zero, zeros) = groups[0];
    assert_eq!((zero.map(|zero| zero == 0.0), zeros), (Some(true), 3));
    assert_eq!(zero.map(f64::is_sign_negative), Some(true));
    let (nan, nans) = groups[1];
    assert_eq!((nan.map(f64::is_nan), nans), (Some(true), 3));
    assert_eq!(groups[2], (None, 2));
    assert_eq!(groups[3], (Some(1.5), 1));
}

#[test]
fn single_phase_group_less_aggregate_on_empty_input_publishes_one_row() {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let parameters = novarocks_scalar_types::SemanticParameters::try_new([]).unwrap();

    let catalog = extrema_catalog();
    let calls = Calls::extrema(&catalog);
    let mut only = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        SOURCE,
        &fixture_sources,
    );
    let values_node = only.reserve_node_id().unwrap();
    let columns = values(&mut only, values_node, &[int64(true), int64(true)], &[]);
    let (node, _) = add_aggregate(
        &mut only,
        values_node,
        &[],
        &calls.update(columns[1], false),
        AggregateGrouping::Complete,
    );
    let only = finish(
        only,
        node,
        FragmentSink::Result,
        u32::try_from(DOP).unwrap(),
        &catalog,
        &parameters,
    );
    let port_output = only.nodes()[&node].output.clone();
    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        version(),
        &fixture_sources,
    )
    .with_semantic_parameters(parameters.clone());
    plan.add_fragment(only).unwrap();
    let types = calls.all().map(Bound::result_type).collect::<Vec<_>>();
    plan.set_result_port(result_port(SOURCE, port_output, &types))
        .unwrap();
    let plan = plan
        .finish_observed(&FixtureControl)
        .unwrap_or_else(|error| panic!("the group-less plan validates: {error:?}"));
    let chunks = run_single(&plan, &catalog);
    assert_eq!(int64_rows(&chunks), [vec![Some(0), Some(0), None, None]]);
}

#[test]
fn distinct_aggregate_the_owner_does_not_implement_is_an_explicit_compile_refusal() {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let parameters = novarocks_scalar_types::SemanticParameters::try_new([]).unwrap();

    let catalog = extrema_catalog();
    let count = bind(&catalog, "count", &[int64(true)]);
    let mut only = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        SOURCE,
        &fixture_sources,
    );
    let values_node = only.reserve_node_id().unwrap();
    let columns = values(
        &mut only,
        values_node,
        &[int64(true), int64(true)],
        &literal_rows(&ROWS),
    );
    let (node, _) = add_aggregate(
        &mut only,
        values_node,
        &columns[..1],
        &[CallSpec {
            bound: &count,
            phase: AggregatePhase::Single,
            id: AggregateCallId::new(1),
            arguments: vec![columns[1]],
            distinct: true,
        }],
        AggregateGrouping::Complete,
    );
    let only = finish(only, node, FragmentSink::Result, 1, &catalog, &parameters);
    let port_output = only.nodes()[&node].output.clone();
    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        version(),
        &fixture_sources,
    )
    .with_semantic_parameters(parameters.clone());
    plan.add_fragment(only).unwrap();
    plan.set_result_port(result_port(
        SOURCE,
        port_output,
        &[int64(true), count.result_type()],
    ))
    .unwrap();
    let plan = plan
        .finish_observed(&FixtureControl)
        .unwrap_or_else(|error| panic!("the DISTINCT plan validates: {error:?}"));
    let mut packages = packages(&plan);
    // COUNT(DISTINCT) has no pure lifecycle here: the frozen preparation
    // refuses it, never a fallback.
    let error =
        super::aggregate_fixture::try_compile(packages.remove(&SOURCE).unwrap(), &catalog, 1, true)
            .expect_err("COUNT(DISTINCT) is refused");
    assert!(error.contains("DISTINCT"), "{error}");
}

// A Project that publishes no column (as under `COUNT(*)` above a join's
// selection) still carries its input's row count.
#[test]
fn zero_width_project_carries_its_row_count_into_count_star() {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let parameters = novarocks_scalar_types::SemanticParameters::try_new([]).unwrap();

    let catalog = extrema_catalog();
    let count = bind(&catalog, "count", &[]);
    let mut only = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        SOURCE,
        &fixture_sources,
    );
    let values_node = only.reserve_node_id().unwrap();
    let rows = (1..=3)
        .map(|v| vec![crate::exec::operators::family_fixture::constant_sources::i64(v)])
        .collect::<Vec<_>>();
    values(&mut only, values_node, &[int64(false)], &rows);
    let project = only.reserve_node_id().unwrap();
    only.add_project(project, values_node, Box::default(), Box::default())
        .unwrap();
    let (node, _) = add_aggregate(
        &mut only,
        project,
        &[],
        &[CallSpec {
            bound: &count,
            phase: AggregatePhase::Single,
            id: AggregateCallId::new(1),
            arguments: Vec::new(),
            distinct: false,
        }],
        AggregateGrouping::Complete,
    );
    let only = finish(
        only,
        node,
        FragmentSink::Result,
        u32::try_from(DOP).unwrap(),
        &catalog,
        &parameters,
    );
    let port_output = only.nodes()[&node].output.clone();
    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        version(),
        &fixture_sources,
    )
    .with_semantic_parameters(parameters.clone());
    plan.add_fragment(only).unwrap();
    plan.set_result_port(result_port(SOURCE, port_output, &[count.result_type()]))
        .unwrap();
    let plan = plan
        .finish_observed(&FixtureControl)
        .unwrap_or_else(|error| panic!("the zero-width project plan validates: {error:?}"));
    let chunks = run_single(&plan, &catalog);
    assert_eq!(int64_rows(&chunks), [vec![Some(3)]]);
}

/// A singleton connector work unit may be assigned to only one of several
/// instances. Empty siblings still send their initial aggregate states and EOS.
#[test]
fn compiled_scan_partials_merge_one_unit_and_empty_instances_at_dop_one_and_two() {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let parameters = novarocks_scalar_types::SemanticParameters::try_new([]).unwrap();

    use super::aggregate_fixture::{
        aggregate_catalog, compile_with_connectors, packages_with_reads, try_run_with_scans,
    };
    use crate::exec::pipeline::binding::ScanBindings;
    use crate::runtime::task::scan::compiled_fixture::{
        FixtureScanOp, add_connector_scan, connectors, scan_chunk,
    };
    use novarocks_connector_types::FrozenConnectorRead;
    use novarocks_physical_plan::ConnectorReadOccurrenceId;
    let catalog = aggregate_catalog(&[
        (
            "count",
            novarocks_functions::PureKernelAbi::AggregateWindowV1,
        ),
        ("sum", novarocks_functions::PureKernelAbi::AggregateWindowV1),
    ]);
    let calls = Calls(vec![
        (bind(&catalog, "count", &[]), false),
        (bind(&catalog, "sum", &[int64(false)]), true),
    ]);
    for dop in [1, 2] {
        for has_unit in [true, false] {
            let mut partial =
                crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
                    PARTIAL,
                    &fixture_sources,
                );
            let scan = partial.reserve_node_id().unwrap();
            let (columns, read): (_, FrozenConnectorRead) =
                add_connector_scan(&mut partial, scan, &[int64(false), int64(false)], vec![]);
            let (aggregate, states) = add_aggregate(
                &mut partial,
                scan,
                &[],
                &calls.update(columns[1], true),
                AggregateGrouping::Partial,
            );
            let partial = finish(
                partial,
                aggregate,
                FragmentSink::Stream { edge: TO_FINAL },
                dop,
                &catalog,
                &parameters,
            );
            let mut last =
                crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
                    FINAL,
                    &fixture_sources,
                );
            let receiver = last.reserve_node_id().unwrap();
            let sent = states
                .iter()
                .zip(calls.all())
                .map(|(state, call)| (*state, call.intermediate_type()))
                .collect::<Vec<_>>();
            let inputs = receive(&mut last, receiver, TO_FINAL, &sent, |_| {
                Distribution::Singleton
            });
            let (aggregate, _) = add_aggregate(
                &mut last,
                receiver,
                &[],
                &calls.merge(&inputs),
                AggregateGrouping::Complete,
            );
            let last = finish(
                last,
                aggregate,
                FragmentSink::Result,
                dop,
                &catalog,
                &parameters,
            );
            let output = last.nodes()[&aggregate].output.clone();
            let mut plan =
                crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
                    version(),
                    &fixture_sources,
                )
                .with_semantic_parameters(parameters.clone());
            plan.add_fragment(partial).unwrap();
            plan.add_fragment(last).unwrap();
            plan.add_edge(edge(
                TO_FINAL,
                (PARTIAL, &states),
                (FINAL, receiver, &inputs),
                Distribution::Singleton,
                Distribution::Singleton,
            ))
            .unwrap();
            plan.set_result_port(result_port(
                FINAL,
                output,
                &calls.all().map(Bound::result_type).collect::<Vec<_>>(),
            ))
            .unwrap();
            let plan = plan
                .finish_observed(&FixtureControl)
                .expect("scan aggregate plan");
            let mut packages = packages_with_reads(
                &plan,
                &BTreeMap::from([(ConnectorReadOccurrenceId::new(0), read)]),
            );
            let partial = compile_with_connectors(
                packages.remove(&PARTIAL).unwrap(),
                &catalog,
                dop as usize,
                false,
                &connectors(),
            );
            let last = compile(
                packages.remove(&FINAL).unwrap(),
                &catalog,
                dop as usize,
                true,
            );
            let fixture = Fixture::new();
            let transmitter = LoopbackTransmitter::new(fixture.transport.clone());
            let final_instance = FINAL_FINSTS[0];
            let bindings = register(&fixture, &last, final_instance, &PARTIAL_FINSTS);
            let receivers = bindings
                .node_ids()
                .map(|node| bindings.get(node).unwrap())
                .collect::<Vec<_>>();
            let mut scans = Vec::new();
            for (ordinal, instance) in PARTIAL_FINSTS.into_iter().enumerate() {
                let chunks = if has_unit && ordinal == 0 {
                    vec![scan_chunk(&partial, &[2, 3], &[2, 3])]
                } else {
                    vec![]
                };
                let op = FixtureScanOp::new(chunks, false);
                let mut scan_bindings = ScanBindings::default();
                scan_bindings.insert(
                    i32::try_from(partial.scan_inputs().values().next().unwrap().scan_node)
                        .unwrap(),
                    op.clone(),
                );
                let sink = stream_sink(
                    &fixture,
                    &partial,
                    instance,
                    vec![destination(
                        &fixture,
                        final_instance,
                        ordinal as u32,
                        PARTIAL_FINSTS.len() as u32,
                    )],
                    &transmitter,
                );
                try_run_with_scans(
                    &fixture,
                    &partial,
                    sink,
                    ExchangeBindings::default(),
                    scan_bindings,
                    instance,
                )
                .expect("each partial instance joins after its scan closes");
                assert_eq!(op.claims(), 1, "each instance claims its own source once");
                assert_eq!(op.closes(), 1, "each source closes before successful join");
                assert_eq!(
                    op.terminations(),
                    0,
                    "normal EOS closes the stream without canceling its source"
                );
                scans.push(op);
            }
            let sender = fixture.task(PARTIAL_FINSTS[0]).worker_process_id();
            let mut observations = Vec::new();
            for receiver in &receivers {
                receiver.visit_open_streams(sender, None, |state| observations.push(state));
            }
            for receiver in &receivers {
                for (ordinal, source) in PARTIAL_FINSTS.into_iter().enumerate() {
                    let stream = fixture.stream(
                        source,
                        final_instance,
                        receiver.key().node_id,
                        u32::try_from(ordinal).unwrap(),
                    );
                    let facts = observations
                        .iter()
                        .find(|entry| entry.stream == stream)
                        .expect("each partial has an exact receiver stream")
                        .facts;
                    let end = facts
                        .observed_end_sequence
                        .expect("the empty sibling also delivers End");
                    assert_eq!(facts.custody_through, end.get());
                }
            }
            let output = ResultSinkBuffer::new();
            try_run_in_fixture(
                &fixture,
                &last,
                result_sink(&last, final_instance, &output),
                bindings,
                final_instance,
            )
            .expect("final instance joins after all senders end");
            let rows = int64_rows(&output.take_chunks());
            assert_eq!(
                rows,
                if has_unit {
                    vec![vec![Some(2), Some(5)]]
                } else {
                    vec![vec![Some(0), None]]
                },
                "dop={dop}, has_unit={has_unit}"
            );
            assert_eq!(scans.len(), 2, "both independent partial instances ran");
            for receiver in receivers {
                assert_eq!(
                    receiver.snapshot().finished_senders,
                    PARTIAL_FINSTS.len(),
                    "the final instance drains both exact sender streams"
                );
            }
        }
    }
}
