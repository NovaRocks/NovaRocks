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

//! Which driver completes a group, observed through the driver rows of the
//! completing aggregate. Two scan fragments send to the Final Tasks through
//! the real hash exchange, so each Task holds one remainder class of the keys.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, DictionaryArray, Float64Array, Int32Array, Int64Array};
use arrow::array::{MapArray, StringArray, StructArray};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Fields, Int32Type};
use novarocks_cluster_types::UniqueId;
use novarocks_physical_plan::{
    AggregateGrouping, ConnectorReadOccurrenceId, Distribution, FragmentSink, ValueId,
};
use novarocks_scalar_types::{FunctionValueType, PartitionHashAlgorithm};

use super::super::super::{
    aggregate_fixture::{
        Bound, LaneRows, LoopbackTransmitter, add_aggregate, compile, compile_with_connectors,
        destination, edge, extrema_catalog, finish, hash, packages_with_reads, receive, register,
        result_sink, stream_sink, try_run_observing_lanes, try_run_with_scans,
    },
    family_fixture::{FixtureControl, int64},
};
use super::{
    Calls, DOP, FINAL, FINAL_FINSTS, PARTIAL, PARTIAL_FINSTS, TO_FINAL, completing_lanes,
    result_port, version,
};
use crate::exec::chunk::Chunk;
use crate::exec::hash_table::partition_keys::typed_encoded_tuple_fixture;
use crate::exec::operators::ResultSinkBuffer;
use crate::exec::pipeline::binding::{ExchangeBindings, ScanBindings};
use crate::runtime::task::io::exchange::test_support::Fixture;
use crate::runtime::task::scan::compiled_fixture::{FixtureScanOp, add_connector_scan, connectors};

/// Where the rows of one key are reduced before the completing aggregate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Input {
    /// Each sender reduces its own rows; the completion merges states.
    SenderPartial,
    /// The raw rows arrive.
    Raw,
    /// Each receiving driver reduces its rows under a Partial of this plan.
    ReceiverPartial,
    /// Each sender reduces per `(k, v)`. The completion merges the first two
    /// calls and updates the others from `v`, as a mixed DISTINCT does.
    DistinctValues,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Keys {
    None,
    Key,
    KeyAndValue,
}

struct Case {
    key: FunctionValueType,
    keys: Keys,
    calls: Calls,
    input: Input,
    tasks: usize,
    drivers: usize,
}

struct Completed {
    /// The published chunks of each Final Task.
    tasks: Vec<Vec<Chunk>>,
    /// The completing aggregate's drivers in each Final Task.
    lanes: Vec<Vec<LaneRows>>,
    /// Every aggregate operator the Final Tasks ran.
    operators: Vec<String>,
}

fn routed(keys: &[ValueId], types: &[FunctionValueType]) -> Distribution {
    let mut distribution = hash(keys);
    let Distribution::Hash { scheme, .. } = &mut distribution else {
        unreachable!("the fixture authors a hash distribution")
    };
    scheme.definition.algorithm = PartitionHashAlgorithm::for_grouping_value_types(types);
    distribution
}

/// Run `Scan(k, v) [-> Partial] -> Hash[keys] -> [Partial ->] Complete` with
/// one scan batch per sender, a `(k, v)` pair of columns.
fn complete(case: &Case, senders: [Vec<ArrayRef>; 2]) -> Completed {
    let catalog = extrema_catalog();
    let parameters = novarocks_scalar_types::SemanticParameters::try_new([]).unwrap();
    let sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let types = [case.key.clone(), int64(true)];
    let width = match case.keys {
        Keys::None => 0,
        Keys::Key => 1,
        Keys::KeyAndValue => 2,
    };
    let key_types = &types[..width];
    // The keys each sender reduces by; the counts it states follow them.
    let sent_width = if case.input == Input::DistinctValues {
        types.len()
    } else {
        width
    };
    let drivers = u32::try_from(case.drivers).unwrap();

    let mut sender = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        PARTIAL, &sources,
    );
    let scan = sender.reserve_node_id().unwrap();
    let (columns, read) = add_connector_scan(&mut sender, scan, &types, vec![]);
    let (root, sent) = if matches!(case.input, Input::SenderPartial | Input::DistinctValues) {
        let (node, output) = add_aggregate(
            &mut sender,
            scan,
            &columns[..sent_width],
            &case.calls.update(columns[1], true),
            AggregateGrouping::Partial,
        );
        let types = types[..sent_width]
            .iter()
            .cloned()
            .chain(case.calls.all().map(Bound::intermediate_type));
        (node, output.into_iter().zip(types).collect::<Vec<_>>())
    } else {
        (scan, columns.into_iter().zip(types.clone()).collect())
    };
    let sender = finish(
        sender,
        root,
        FragmentSink::Stream { edge: TO_FINAL },
        u32::try_from(DOP).unwrap(),
        &catalog,
        &parameters,
    );

    let mut last = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        FINAL, &sources,
    );
    let receiver = last.reserve_node_id().unwrap();
    let place = |values: &[ValueId]| {
        if width == 0 {
            Distribution::Singleton
        } else {
            routed(&values[..width], key_types)
        }
    };
    let inputs = receive(&mut last, receiver, TO_FINAL, &sent, place);
    let (child, child_output) = if case.input == Input::ReceiverPartial {
        add_aggregate(
            &mut last,
            receiver,
            &inputs[..width],
            &case.calls.update(inputs[1], true),
            AggregateGrouping::Partial,
        )
    } else {
        (receiver, inputs.clone())
    };
    let calls = match case.input {
        Input::Raw => case.calls.update(child_output[1], false),
        Input::SenderPartial | Input::ReceiverPartial => case.calls.merge(&child_output[width..]),
        Input::DistinctValues => case
            .calls
            .merge(&child_output[sent_width..])
            .into_iter()
            .zip(case.calls.update(child_output[1], false))
            .enumerate()
            .map(|(ordinal, (merge, update))| if ordinal < 2 { merge } else { update })
            .collect(),
    };
    let (root, _) = add_aggregate(
        &mut last,
        child,
        &child_output[..width],
        &calls,
        AggregateGrouping::Complete,
    );
    let last = finish(
        last,
        root,
        FragmentSink::Result,
        drivers,
        &catalog,
        &parameters,
    );
    let output = last.nodes()[&root].output.clone();
    let result_types = key_types
        .iter()
        .cloned()
        .chain(case.calls.all().map(Bound::result_type))
        .collect::<Vec<_>>();

    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        version(),
        &sources,
    )
    .with_semantic_parameters(parameters);
    plan.add_fragment(sender).unwrap();
    plan.add_fragment(last).unwrap();
    let sent = sent.into_iter().map(|(value, _)| value).collect::<Vec<_>>();
    plan.add_edge(edge(
        TO_FINAL,
        (PARTIAL, &sent),
        (FINAL, receiver, &inputs),
        place(&sent),
        place(&inputs),
    ))
    .unwrap();
    plan.set_result_port(result_port(FINAL, output, &result_types))
        .unwrap();
    let plan = plan
        .finish_observed(&FixtureControl)
        .unwrap_or_else(|error| panic!("the placement plan validates: {error:?}"));
    let mut packages = packages_with_reads(
        &plan,
        &BTreeMap::from([(ConnectorReadOccurrenceId::new(0), read)]),
    );
    let sender = compile_with_connectors(
        packages.remove(&PARTIAL).unwrap(),
        &catalog,
        DOP,
        false,
        &connectors(),
    );
    let last = compile(
        packages.remove(&FINAL).unwrap(),
        &catalog,
        case.drivers,
        true,
    );

    let fixture = Fixture::new();
    let transmitter = LoopbackTransmitter::new(fixture.transport.clone());
    let instances = (0..if width == 0 { 1 } else { case.tasks })
        .map(|task| UniqueId::new(FINAL_FINSTS[0].high(), task as i64 + 1))
        .collect::<Vec<_>>();
    let bindings = instances
        .iter()
        .map(|instance| register(&fixture, &last, *instance, &PARTIAL_FINSTS))
        .collect::<Vec<_>>();
    let (scan, input) = sender.scan_inputs().iter().next().unwrap();
    let slots = sender.graph().nodes()[scan.index()].output_layout().slots();
    for (ordinal, (instance, columns)) in PARTIAL_FINSTS.into_iter().zip(senders).enumerate() {
        let rows = columns[0].len();
        let batch = typed_encoded_tuple_fixture(&["v0", "v1"], slots, &types, columns, rows);
        let mut scans = ScanBindings::default();
        scans.insert(
            i32::try_from(input.scan_node).unwrap(),
            FixtureScanOp::new(if rows == 0 { vec![] } else { vec![batch] }, false),
        );
        let destinations = instances
            .iter()
            .map(|last| {
                destination(
                    &fixture,
                    *last,
                    u32::try_from(ordinal).unwrap(),
                    u32::try_from(PARTIAL_FINSTS.len()).unwrap(),
                )
            })
            .collect();
        try_run_with_scans(
            &fixture,
            &sender,
            stream_sink(&fixture, &sender, instance, destinations, &transmitter),
            ExchangeBindings::default(),
            scans,
            instance,
        )
        .unwrap_or_else(|error| panic!("sender runs: {error}"));
    }
    let mut completed = Completed {
        tasks: Vec::new(),
        lanes: Vec::new(),
        operators: Vec::new(),
    };
    for (instance, bindings) in instances.iter().zip(bindings) {
        let output = ResultSinkBuffer::new();
        let lanes = try_run_observing_lanes(
            &fixture,
            &last,
            result_sink(&last, *instance, &output),
            bindings,
            ScanBindings::default(),
            *instance,
        )
        .unwrap_or_else(|error| panic!("final runs: {error}"));
        completed.tasks.push(output.take_chunks());
        completed.operators.extend(
            lanes
                .iter()
                .filter(|lane| lane.operator.starts_with("COMPILED_AGGREGATE"))
                .map(|lane| lane.operator.clone()),
        );
        completed.lanes.push(completing_lanes(lanes));
    }
    completed
}

impl Completed {
    fn rows(&self) -> usize {
        self.tasks.iter().flatten().map(Chunk::len).sum()
    }
    /// The published `(key, calls)` rows of every Task in key order.
    fn groups<K: Ord>(&self, key: impl Fn(&dyn Array, usize) -> K) -> Vec<(K, Vec<Option<i64>>)> {
        let mut groups = Vec::new();
        for chunk in self.tasks.iter().flatten() {
            for row in 0..chunk.len() {
                let calls = chunk.columns()[1..]
                    .iter()
                    .map(|column| {
                        let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
                        column.is_valid(row).then(|| column.value(row))
                    })
                    .collect();
                groups.push((key(chunk.columns()[0].as_ref(), row), calls));
            }
        }
        groups.sort();
        groups
    }
    /// Every driver of every Task owns groups, and together they publish
    /// exactly the rows of the result.
    fn assert_all_drivers_complete_groups(&self, drivers: usize) {
        for (task, (lanes, chunks)) in self.lanes.iter().zip(&self.tasks).enumerate() {
            assert_eq!(lanes.len(), drivers, "task {task}: {lanes:?}");
            assert!(
                lanes
                    .iter()
                    .all(|lane| lane.input > Some(0) && lane.output > Some(0)),
                "task {task}: {lanes:?}"
            );
            assert_eq!(
                lanes.iter().map(|lane| lane.output.unwrap()).sum::<u64>(),
                chunks.iter().map(Chunk::len).sum::<usize>() as u64
            );
        }
    }
}

fn values(values: impl IntoIterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(values))
}

/// `{id: 0, id + 1: 1}` per id; `reversed` writes the entries the other way.
fn maps(ids: std::ops::Range<i64>, reversed: bool) -> ArrayRef {
    let rows = (ids.end - ids.start) as usize;
    let entries = ids
        .flat_map(|id| {
            let mut entries = [(id, 0), (id + 1, 1)];
            if reversed {
                entries.reverse();
            }
            entries
        })
        .collect::<Vec<_>>();
    let fields = Fields::from(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]);
    let entries = StructArray::new(
        fields.clone(),
        vec![
            values(entries.iter().map(|entry| entry.0)),
            values(entries.iter().map(|entry| entry.1)),
        ],
        None,
    );
    Arc::new(MapArray::new(
        Arc::new(Field::new("entries", DataType::Struct(fields), false)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(2, rows)),
        entries,
        None,
        false,
    ))
}

/// The id of one [`maps`] value, whichever entry comes first.
fn map_id(array: &dyn Array, row: usize) -> i64 {
    let entries = array
        .as_any()
        .downcast_ref::<MapArray>()
        .unwrap()
        .value(row);
    let keys = entries
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(keys.len(), 2);
    keys.value(0).min(keys.value(1))
}

fn int64_at(array: &dyn Array, row: usize) -> i64 {
    array
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(row)
}

const IDS: i64 = 4096;

/// Two senders hold every key once, with the values `id` and `-id`.
fn dispersed(map: bool) -> [Vec<ArrayRef>; 2] {
    [false, true].map(|second| {
        let keys = if map {
            maps(0..IDS, second)
        } else {
            values(0..IDS)
        };
        let sign = if second { -1 } else { 1 };
        vec![keys, values((0..IDS).map(|id| sign * id))]
    })
}

#[test]
fn merged_states_complete_on_every_driver_of_every_task() {
    let catalog = extrema_catalog();
    for map in [false, true] {
        for (tasks, drivers) in [(2, 2), (4, 4), (2, 8)] {
            let senders = dispersed(map);
            let case = Case {
                key: FunctionValueType::new(senders[0][0].data_type().clone(), false),
                keys: Keys::Key,
                calls: Calls::extrema(&catalog),
                input: Input::SenderPartial,
                tasks,
                drivers,
            };
            let run = complete(&case, senders);
            let expected = (0..IDS)
                .map(|id| (id, vec![Some(2), Some(2), Some(-id), Some(id)]))
                .collect::<Vec<_>>();
            let actual = run.groups(if map { map_id } else { int64_at });
            assert!(actual == expected, "map={map}, {tasks}x{drivers}");
            run.assert_all_drivers_complete_groups(drivers);
        }
    }
}

#[test]
fn grouping_without_calls_completes_once_from_every_input() {
    for input in [Input::SenderPartial, Input::Raw, Input::ReceiverPartial] {
        let case = Case {
            key: int64(false),
            keys: Keys::Key,
            calls: Calls(Vec::new()),
            input,
            tasks: 2,
            drivers: 4,
        };
        // Every sender repeats each of its keys.
        let sender = || {
            let ids = (0..512).chain(0..512);
            vec![values(ids.clone()), values(ids)]
        };
        let run = complete(&case, [sender(), sender()]);
        assert_eq!(
            run.groups(int64_at),
            (0..512).map(|id| (id, vec![])).collect::<Vec<_>>(),
            "{input:?}"
        );
        run.assert_all_drivers_complete_groups(case.drivers);
        assert!(
            run.operators
                .iter()
                .all(|operator| !operator.ends_with(" LOCAL_PARTIAL")),
            "{input:?}: {:?}",
            run.operators
        );

        let empty = || vec![values([]), values([])];
        assert_eq!(complete(&case, [empty(), empty()]).rows(), 0, "{input:?}");
    }
}

#[test]
fn neither_keys_nor_calls_publish_one_row_from_several_drivers() {
    for rows in [0, 8] {
        let case = Case {
            key: int64(false),
            keys: Keys::None,
            calls: Calls(Vec::new()),
            input: Input::Raw,
            tasks: 1,
            drivers: 4,
        };
        let sender = || vec![values(0..rows), values(0..rows)];
        let run = complete(&case, [sender(), sender()]);
        assert_eq!(run.rows(), 1, "{rows} rows per sender");
        assert_eq!(run.lanes[0].len(), 1, "one driver owns the only group");
    }
}

#[test]
fn composite_keys_are_divided_by_every_key() {
    let case = Case {
        key: int64(false),
        keys: Keys::KeyAndValue,
        calls: Calls(Vec::new()),
        input: Input::SenderPartial,
        tasks: 2,
        drivers: 4,
    };
    // One hot first key: only the second one can spread the groups.
    let sender = || vec![values(std::iter::repeat_n(7, 512)), values(0..512)];
    let run = complete(&case, [sender(), sender()]);
    assert_eq!(
        run.groups(int64_at),
        (0..512).map(|id| (7, vec![Some(id)])).collect::<Vec<_>>()
    );
    run.assert_all_drivers_complete_groups(case.drivers);
}

#[test]
fn equal_floating_keys_complete_in_one_group() {
    let catalog = extrema_catalog();
    let case = Case {
        key: FunctionValueType::new(DataType::Float64, true),
        keys: Keys::Key,
        calls: Calls::extrema(&catalog),
        input: Input::SenderPartial,
        tasks: 2,
        drivers: 4,
    };
    let payload = f64::from_bits(f64::NAN.to_bits() ^ (1 << 63) ^ 1);
    let sender = |keys: Vec<Option<f64>>, first: i64| {
        let rows = keys.len() as i64;
        vec![
            Arc::new(Float64Array::from(keys)) as ArrayRef,
            values(first..first + rows),
        ]
    };
    let run = complete(
        &case,
        [
            sender(vec![Some(f64::NAN), Some(0.0), None, Some(1.5)], 0),
            sender(vec![Some(payload), Some(-0.0), None, Some(1.5)], 10),
        ],
    );
    let label = |array: &dyn Array, row: usize| {
        let keys = array.as_any().downcast_ref::<Float64Array>().unwrap();
        match keys.is_valid(row).then(|| keys.value(row)) {
            None => "null",
            Some(key) if key.is_nan() => "nan",
            Some(0.0) => "zero",
            Some(1.5) => "value",
            Some(key) => panic!("unexpected key {key}"),
        }
    };
    let group = |first| vec![Some(2), Some(2), Some(first), Some(first + 10)];
    assert_eq!(
        run.groups(label),
        [
            ("nan", group(0)),
            ("null", group(2)),
            ("value", group(3)),
            ("zero", group(1)),
        ]
    );
}

#[test]
fn plain_and_dictionary_keys_complete_in_one_group() {
    let catalog = extrema_catalog();
    let case = Case {
        key: FunctionValueType::new(DataType::Utf8, true),
        keys: Keys::Key,
        calls: Calls::extrema(&catalog),
        // Raw rows keep their encoding up to the completing Task.
        input: Input::Raw,
        tasks: 2,
        drivers: 4,
    };
    let name = |id: i64| (id != 0).then(|| format!("a key that is not inlined {id}"));
    let plain = StringArray::from_iter((0..256).map(name));
    let dictionary = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from_iter_values(0..256),
        Arc::new(plain.clone()),
    )
    .unwrap();
    let run = complete(
        &case,
        [
            vec![Arc::new(plain), values(0..256)],
            vec![Arc::new(dictionary), values((0..256).map(|id| -id))],
        ],
    );
    let mut expected = (0..256)
        .map(|id| (name(id), vec![Some(2), Some(2), Some(-id), Some(id)]))
        .collect::<Vec<_>>();
    expected.sort();
    let key = |array: &dyn Array, row: usize| {
        let keys = arrow::compute::cast(&array.slice(row, 1), &DataType::Utf8).unwrap();
        let keys = keys.as_any().downcast_ref::<StringArray>().unwrap();
        keys.is_valid(0).then(|| keys.value(0).to_string())
    };
    assert_eq!(run.groups(key), expected);
    run.assert_all_drivers_complete_groups(case.drivers);
}

#[test]
fn one_group_occupies_one_driver_and_leaves_the_others_idle() {
    let catalog = extrema_catalog();
    let case = Case {
        key: int64(false),
        keys: Keys::Key,
        calls: Calls::extrema(&catalog),
        input: Input::SenderPartial,
        tasks: 2,
        drivers: 4,
    };
    let sender = |v| vec![values([5]), values([v])];
    let run = complete(&case, [sender(3), sender(9)]);
    assert_eq!(
        run.groups(int64_at),
        [(5, vec![Some(2), Some(2), Some(3), Some(9)])]
    );
    let occupied = run
        .lanes
        .iter()
        .flatten()
        .filter(|lane| lane.output > Some(0))
        .collect::<Vec<_>>();
    assert_eq!(occupied.len(), 1, "{:?}", run.lanes);
    assert_eq!(occupied[0].input, Some(2));
}

#[test]
fn merged_and_updated_calls_of_one_node_complete_together() {
    let catalog = extrema_catalog();
    let case = Case {
        key: int64(false),
        keys: Keys::Key,
        calls: Calls::extrema(&catalog),
        input: Input::DistinctValues,
        tasks: 2,
        drivers: 4,
    };
    // Both senders hold (id, 0) twice, and each holds one value of its own.
    let sender = |own: i64| {
        let ids = (0..512).chain(0..512).chain(0..512);
        vec![
            values(ids),
            values(std::iter::repeat_n(0, 1024).chain(std::iter::repeat_n(own, 512))),
        ]
    };
    let run = complete(&case, [sender(-3), sender(8)]);
    assert_eq!(
        run.groups(int64_at),
        (0..512)
            .map(|id| (id, vec![Some(6), Some(6), Some(-3), Some(8)]))
            .collect::<Vec<_>>()
    );
    run.assert_all_drivers_complete_groups(case.drivers);
}

#[test]
fn variant_keys_merge_equal_numbers_and_deliver_every_other_row_once() {
    let catalog = extrema_catalog();
    // 1, 1.0, NaN, NaN, SQL NULL, VARIANT null.
    let (keys, key) = crate::exec::hash_table::partition_keys::variant_partition_fixture();
    let case = Case {
        key,
        keys: Keys::Key,
        calls: Calls::extrema(&catalog),
        input: Input::Raw,
        tasks: 2,
        drivers: 4,
    };
    let run = complete(
        &case,
        [vec![keys.clone(), values(0..6)], vec![keys, values(10..16)]],
    );
    // Each group is told apart by the smallest row that it holds.
    let mut groups = run
        .groups(|array, row| array.is_null(row))
        .into_iter()
        .map(|(null, calls)| (calls[2], null, calls[0], calls[3]))
        .collect::<Vec<_>>();
    groups.sort();
    assert_eq!(
        groups,
        [
            (Some(0), false, Some(4), Some(11)),
            (Some(2), false, Some(1), Some(2)),
            (Some(3), false, Some(1), Some(3)),
            (Some(4), true, Some(2), Some(14)),
            (Some(5), false, Some(2), Some(15)),
            (Some(12), false, Some(1), Some(12)),
            (Some(13), false, Some(1), Some(13)),
        ]
    );
}
