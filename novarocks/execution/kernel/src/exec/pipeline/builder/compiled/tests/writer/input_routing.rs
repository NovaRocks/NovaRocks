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

//! A writer reading a hash exchange keeps each key on one of its drivers.
//! Which driver's connector writer accepted a row is private to the pipeline.

use std::collections::{BTreeMap, BTreeSet};

use arrow::array::{ArrayRef, DictionaryArray, Int32Array};
use arrow::datatypes::Int32Type;
use novarocks_local_program::CompiledExchangeRouting;
use novarocks_physical_plan::{
    ConnectorReadOccurrenceId, HashDefinition, HashPartitionScheme, PartitionCountDomain,
    PartitionCountParameter, PartitionCountParameterId, ValueId,
};
use novarocks_scalar_types::{PartitionHashAlgorithm, PartitionSpaceId};

use super::super::super::aggregate_fixture::{
    compile_with_connectors, destination, edge, receive, try_run_with_scans,
};
use super::*;
use crate::exec::hash_table::partition_keys::typed_encoded_tuple_fixture;
use crate::exec::pipeline::binding::ScanBindings;
use crate::runtime::task::scan::compiled_fixture::{FixtureScanOp, add_connector_scan, connectors};

const SOURCE: FragmentId = FragmentId::new(3);
const SOURCE_FINST: UniqueId = UniqueId::new(0x83, 0x03);
const TO_WRITER: EdgeId = EdgeId::new(10);
const WRITERS: usize = 4;
const KEYS: i64 = 64;

fn hash(key: ValueId, algorithm: PartitionHashAlgorithm) -> Distribution {
    Distribution::Hash {
        keys: Box::from([key]),
        scheme: HashPartitionScheme {
            space: PartitionSpaceId::try_new([63; 32]).unwrap(),
            count: PartitionCountParameter {
                id: PartitionCountParameterId::try_new([64; 32]).unwrap(),
                admissible: PartitionCountDomain {
                    min: 1,
                    max: 64,
                    requires_power_of_two: false,
                },
            },
            definition: HashDefinition { algorithm },
        },
    }
}

/// `Scan(c1, c2) -> Stream(Hash[c2])` into the writer fragment.
fn insert_from_hash(algorithm: PartitionHashAlgorithm) -> (Arc<LocalProgram>, Insert) {
    let types = [ty(DataType::Int64, false), ty(DataType::Utf8, true)];
    let sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let mut upstream =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            SOURCE, &sources,
        );
    let scan = upstream.reserve_node_id().unwrap();
    let (columns, read) = add_connector_scan(&mut upstream, scan, &types, vec![]);
    family_fixture::seal_no_call_units(&mut upstream);
    let upstream = upstream
        .finish_definition(
            scan,
            FragmentSink::Stream { edge: TO_WRITER },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut writer = crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
        FragmentId::new(1),
        &sources,
    );
    let receiver = writer.reserve_node_id().unwrap();
    let sent = columns.iter().copied().zip(types).collect::<Vec<_>>();
    let inputs = receive(&mut writer, receiver, TO_WRITER, &sent, |imports| {
        hash(imports[1], algorithm)
    });
    let destination = hash(inputs[1], algorithm);
    let to_writer = edge(
        TO_WRITER,
        (SOURCE, &columns),
        (FragmentId::new(1), receiver, &inputs),
        hash(columns[1], algorithm),
        destination.clone(),
    );
    let (plan, _) = plan_over_input(
        &sources,
        writer,
        (receiver, inputs, destination),
        &draft(),
        novarocks_physical_plan::ConstantPools::empty(),
        Some((upstream, to_writer)),
    );
    let admissions = plan
        .fragments()
        .keys()
        .map(|id| (*id, admission()))
        .collect::<BTreeMap<_, _>>();
    let mut packages = extract_fragment_packages(
        &plan,
        &BTreeMap::from([(ConnectorReadOccurrenceId::new(0), read)]),
        &BTreeMap::from([(WriteTargetOrdinal::try_new(0).unwrap(), draft())]),
        &admissions,
        &FixtureControl,
    )
    .unwrap();
    let source = compile_with_connectors(
        packages.remove(&SOURCE).unwrap(),
        &crate::test_catalogue::random(),
        1,
        false,
        &connectors(),
    );
    let insert = Insert {
        writer: compile(
            packages.remove(&FragmentId::new(1)).unwrap(),
            WRITERS,
            false,
        ),
        finish: compile(packages.remove(&FragmentId::new(2)).unwrap(), 1, true),
    };
    (source, insert)
}

/// Every key once per batch; the second batch dictionary-encodes the keys.
fn batches(source: &LocalProgram) -> Vec<Chunk> {
    let scan = source.scan_inputs().keys().next().unwrap();
    let slots = source.graph().nodes()[scan.index()].output_layout().slots();
    let keys = StringArray::from_iter((0..KEYS).map(|key| Some(format!("key-{key}"))));
    let dictionary = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from_iter_values((0..KEYS as i32).rev()),
        Arc::new(keys.clone()),
    )
    .unwrap();
    [
        (0, Arc::new(keys) as ArrayRef),
        (KEYS, Arc::new(dictionary) as ArrayRef),
    ]
    .into_iter()
    .map(|(first, keys)| {
        typed_encoded_tuple_fixture(
            &["v0", "v1"],
            slots,
            &[ty(DataType::Int64, false), ty(DataType::Utf8, true)],
            vec![
                Arc::new(Int64Array::from_iter_values(first..first + KEYS)),
                keys,
            ],
            KEYS as usize,
        )
    })
    .collect()
}

fn assert_each_key_has_one_writer(algorithm: PartitionHashAlgorithm) {
    let (source, insert) = insert_from_hash(algorithm);
    let input = insert.writer.exchange_inputs().values().next().unwrap();
    assert_eq!(input.routing, CompiledExchangeRouting::Hash { algorithm });

    let fixture = Fixture::new();
    let measured = fixture.measured_state(WRITER_FINST);
    let bindings = fixture.receivers(&insert.writer, WRITER_FINST, |_| vec![SOURCE_FINST]);
    let sink = fixture
        .sink(
            &source,
            &TaskSinkAssignment::StreamDestinations {
                destinations: vec![destination(&fixture, WRITER_FINST, 0, 1)],
            },
            SOURCE_FINST,
            fixture.transport.clone(),
            None,
            None,
        )
        .expect("compiled source sink");
    let mut scans = ScanBindings::default();
    scans.insert(
        i32::try_from(source.scan_inputs().values().next().unwrap().scan_node).unwrap(),
        FixtureScanOp::new(batches(&source), false),
    );
    try_run_with_scans(
        &fixture,
        &source,
        sink,
        ExchangeBindings::default(),
        scans,
        SOURCE_FINST,
    )
    .unwrap_or_else(|error| panic!("source runs: {error}"));
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    run_insert_in(&fixture, &insert, bindings, WRITERS as i32, &recorded)
        .expect("the compiled insert runs");
    let control = measured.error_state();
    let (operators, _) = control
        .execution_measurements()
        .unwrap()
        .operator_snapshot();
    // The local exchange before the writers hands every row over. What the
    // writers pass on is theirs, and one stream sink delivers it.
    let ends = family_fixture::pipeline_ends(&operators);
    assert_eq!(
        ends,
        [(1, false, 2 * WRITERS as u64), (1, true, 2 * KEYS as u64)]
    );

    let recorded = recorded.lock().unwrap();
    let mut rows = Vec::new();
    let mut drivers = BTreeMap::<String, BTreeSet<u32>>::new();
    for (batch, driver) in recorded.batches.iter().zip(&recorded.drivers) {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let keys = arrow::compute::cast(batch.column(1), &DataType::Utf8).unwrap();
        let keys = keys.as_any().downcast_ref::<StringArray>().unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), keys.value(row).to_string()));
            drivers
                .entry(keys.value(row).to_string())
                .or_default()
                .insert(*driver);
        }
    }
    rows.sort();
    let expected = (0..KEYS)
        .map(|id| (id, format!("key-{id}")))
        .chain((0..KEYS).map(|id| (KEYS + id, format!("key-{}", KEYS - 1 - id))))
        .collect::<Vec<_>>();
    assert_eq!(rows, expected, "every row is written exactly once");
    assert_eq!(drivers.len(), KEYS as usize);
    assert!(
        drivers.values().all(|drivers| drivers.len() == 1),
        "{algorithm:?}: a key reaches one writer: {drivers:?}"
    );
    let used = drivers.values().flatten().collect::<BTreeSet<_>>();
    assert_eq!(used.len(), WRITERS, "{algorithm:?}: {used:?}");
}

#[test]
fn ordinary_hash_input_keeps_plain_and_dictionary_keys_on_one_writer() {
    assert_each_key_has_one_writer(PartitionHashAlgorithm::ExchangeV1);
}

#[test]
fn hierarchical_hash_input_keeps_plain_and_dictionary_keys_on_one_writer() {
    assert_each_key_has_one_writer(PartitionHashAlgorithm::HierarchicalV1);
}
