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

//! Observe private partition mappings and key representations.

use super::super::*;
use crate::exec::{
    hash_table::partition_keys::exchange_v1_hashes_observed,
    pipeline::driver_step::{DriverStep, DriverTurn},
};
use arrow::{
    array::{ArrayRef, Int32Array},
    datatypes::DataType,
};
use novarocks_scalar_types::{FunctionValueType, PartitionHashDomain};
use novarocks_value_arrays::{decode::ValueConversionContext, reachability::ReachableRows};
use std::collections::{HashMap, HashSet};

fn with_test_step<T>(rt: &RuntimeState, action: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
    let control = rt.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    action(&mut DriverStep::new(
        &control,
        &mut work,
        &mut ValueConversionContext::default(),
    ))
}
fn input(keys: Vec<i32>) -> Chunk {
    let rows = keys.len();
    crate::exec::chunk::typed_fixture::columns(
        &["key"],
        &[SlotId::new(1)],
        &[FunctionValueType::new(DataType::Int32, false)],
        vec![Arc::new(Int32Array::from(keys)) as ArrayRef],
        rows,
    )
}
#[test]
fn ordinary_v2_driver_shuffle_keeps_reordered_map_rows_together() {
    use arrow::array::Int64Array;

    let (source, ty) = crate::exec::chunk::typed_fixture::reordered_map_keys();
    let rt = RuntimeState::default();
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("MAP driver partition fixture"),
        rt.error_state(),
    ).unwrap();
    let local_exchange = LocalExchange::with_watermark(
        127,
        3,
        LocalExchangePartitionSpec::CanonicalMapInputSlots(vec![(SlotId::new(1), ty)]),
        1 << 30,
    );
    let mut bypass = 0;
    let rows = with_test_step(&rt, |ctx| {
        local_exchange.partition_chunk_created(&source, factory.as_ref(), ctx, &mut bypass)
    })
    .unwrap();
    assert_eq!(bypass, 0);
    let groups = rows
        .iter()
        .filter(|(_, chunk)| !chunk.is_empty())
        .map(|(_, chunk)| {
            chunk.columns()[1]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
        })
        .collect::<Vec<_>>();
    assert!(groups.iter().any(|group| group.starts_with(&[0, 1])));
    assert_eq!(
        groups.iter().map(|group| group.len()).sum::<usize>(),
        source.len()
    );
}

#[test]
fn variant_driver_shuffle_spreads_independent_occurrences_and_keeps_each_row_intact() {
    let (keys, ty) = crate::exec::hash_table::partition_keys::variant_partition_fixture();
    let source = crate::exec::chunk::typed_fixture::columns(
        &["key", "payload"],
        &[SlotId::new(1), SlotId::new(2)],
        &[ty.clone(), FunctionValueType::new(DataType::Int32, false)],
        vec![keys, Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5]))],
        6,
    );
    let runtime = RuntimeState::default();
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("Variant driver partition fixture"),
        runtime.error_state(),
    ).unwrap();
    let local_exchange = LocalExchange::with_watermark(
        3,
        1,
        LocalExchangePartitionSpec::VariantGroupingInputSlots(vec![(SlotId::new(1), ty)]),
        1 << 30,
    );
    let mut cursor = 0;
    for expected_nans in [(0, 1), (2, 0)] {
        // Reuse the identical Arrow input and logical row coordinates.
        let parts = with_test_step(&runtime, |step| {
            local_exchange.partition_chunk_created(&source, factory.as_ref(), step, &mut cursor)
        })
        .unwrap();
        let mut routes = [None; 6];
        for (partition, chunk) in parts {
            let payload = chunk.columns()[1]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for &row in payload.values() {
                assert!(routes[row as usize].replace(partition).is_none());
            }
        }
        assert!(routes.iter().all(Option::is_some));
        assert_eq!(routes[0], routes[1]);
        assert_eq!((routes[2].unwrap(), routes[3].unwrap()), expected_nans);
    }
}

#[test]
fn instance_and_driver_levels_keep_one_author_and_use_multiple_drivers() {
    let rt = RuntimeState::default();
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(), LayoutProbe::new("two-level partition fixture"),rt.error_state()).unwrap();
    let source = input((0..1024).collect());
    let owner = factory.begin_input_construction(&source).unwrap();
    let hashes = exchange_v1_hashes_observed(
        source.columns(),
        &[FunctionValueType::new(DataType::Int32, false)],
        &ReachableRows::all(source.len()),
        &mut ValueConversionContext::default(),
        owner.as_ref(),
        &|| Ok(()),
    )
    .unwrap();
    for (instances, drivers) in [(4, 4), (4, 2), (3, 4)] {
        let mut authors = HashMap::new();
        let mut coverage = vec![HashSet::new(); instances];
        for (instance, instance_coverage) in coverage.iter_mut().enumerate() {
            let local_exchange = LocalExchange::with_watermark(
                drivers,
                4,
                LocalExchangePartitionSpec::HierarchicalInputSlotIds(vec![(
                    SlotId::new(1),
                    FunctionValueType::new(DataType::Int32, false),
                )]),
                1 << 30,
            );
            let keys = (0..1024)
                .filter(|&key| {
                    PartitionHashDomain::InstanceV1.mix(hashes.as_slice()[key].unwrap())
                        % instances as u64
                        == instance as u64
                })
                .map(|key| key as i32)
                .collect::<Vec<_>>();
            for _producer in 0..4 {
                let chunk = input(keys.clone());
                let mut cursor = 0;
                let parts = with_test_step(&rt, |ctx| {
                    local_exchange.partition_chunk_created(
                        &chunk,
                        factory.as_ref(),
                        ctx,
                        &mut cursor,
                    )
                })
                .unwrap();
                for (driver, part) in parts {
                    instance_coverage.insert(driver);
                    for &key in part.columns()[0]
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                    {
                        if let Some(author) = authors.insert(key, (instance, driver)) {
                            assert_eq!(author, (instance, driver));
                        }
                    }
                }
            }
        }
        assert_eq!(authors.len(), 1024);
        assert!(coverage.iter().all(|drivers| drivers.len() > 1));
    }
}
#[test]
fn conditional_local_uses_explicit_l_when_actual_string_is_dictionary() {
    use arrow::array::{BooleanArray, DictionaryArray, StringArray};
    use arrow::datatypes::Int32Type;
    let rt = RuntimeState::default();
    let frozen = FunctionValueType::new(DataType::Utf8View, true);
    let dictionary = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(StringArray::from(vec![Some("matched"), None])) as ArrayRef,
        )
        .unwrap(),
    ) as ArrayRef;
    let source = crate::exec::hash_table::partition_keys::typed_encoded_tuple_fixture(
        &["key", "applies"],
        &[SlotId::new(1), SlotId::new(2)],
        &[
            frozen.clone(),
            FunctionValueType::new(DataType::Boolean, false),
        ],
        vec![dictionary, Arc::new(BooleanArray::from(vec![true, false]))],
        2,
    );
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),LayoutProbe::new("local frozen L fixture"),rt.error_state()).unwrap();
    let local_exchange = LocalExchange::with_watermark(
        4,
        1,
        LocalExchangePartitionSpec::ConditionalKey {
            applies: SlotId::new(2),
            keys: vec![(SlotId::new(1), frozen)],
        },
        1 << 30,
    );
    let mut cursor = 0;
    let output = with_test_step(&rt, |ctx| {
        local_exchange.partition_chunk_created(&source, factory.as_ref(), ctx, &mut cursor)
    })
    .unwrap();
    assert_eq!(
        output.iter().map(|(_, chunk)| chunk.len()).sum::<usize>(),
        2
    );
    assert_eq!(
        cursor, 1,
        "excluded dictionary NULL follows the explicit bypass stream"
    );
}

#[test]
fn conditional_key_rejects_a_selected_null_and_routes_alike_for_both_declarations() {
    use arrow::array::BooleanArray;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let rt = RuntimeState::default();
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("conditional key declarations"),
        rt.error_state(),
    ).unwrap();
    let route = |nullable, keys: Vec<Option<i32>>, applies: Vec<bool>| {
        let ty = FunctionValueType::new(DataType::Int32, nullable);
        let rows = keys.len();
        let source = crate::exec::chunk::typed_fixture::columns(
            &["key", "applies"],
            &[SlotId::new(1), SlotId::new(2)],
            &[ty.clone(), FunctionValueType::new(DataType::Boolean, false)],
            vec![
                Arc::new(Int32Array::from(keys)) as ArrayRef,
                Arc::new(BooleanArray::from(applies)),
            ],
            rows,
        );
        let exchange = LocalExchange::with_watermark(
            4,
            1,
            LocalExchangePartitionSpec::ConditionalKey {
                applies: SlotId::new(2),
                keys: vec![(SlotId::new(1), ty)],
            },
            1 << 30,
        );
        let mut cursor = 0;
        with_test_step(&rt, |step| {
            exchange.partition_chunk_created(&source, factory.as_ref(), step, &mut cursor)
        })
        .map(|parts| {
            parts
                .iter()
                .map(|(partition, chunk)| {
                    let keys = chunk.columns()[0]
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap();
                    (*partition, keys.iter().collect::<Vec<_>>())
                })
                .collect::<Vec<_>>()
        })
    };
    let keys = (0..64).map(Some).collect::<Vec<_>>();
    assert_eq!(
        route(false, keys.clone(), vec![true; 64]).unwrap(),
        route(true, keys, vec![true; 64]).unwrap()
    );
    route(true, vec![Some(1), None], vec![true, false]).unwrap();
    let failure = route(true, vec![Some(1), None], vec![false, true]).unwrap_err();
    assert_eq!(failure.failure_fact().class(), FailureClass::Invariant);
}

#[test]
fn one_producer_keeps_each_destination_subsequence_across_batches() {
    let rt = RuntimeState::default();
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("ordered lane routing"),
        rt.error_state(),
    ).unwrap();
    let ty = FunctionValueType::new(DataType::Int32, true);
    let exchange = LocalExchange::with_watermark(
        4,
        1,
        LocalExchangePartitionSpec::HierarchicalInputSlotIds(vec![(SlotId::new(1), ty.clone())]),
        1 << 20,
    );
    let mut cursor = 0;
    for batch in 0..3 {
        let seq = (0..32).map(|i| batch * 32 + i).collect::<Vec<i32>>();
        let keys = (0..32).map(|i| (i != 0).then_some(i)).collect::<Vec<_>>();
        let chunk = crate::exec::chunk::typed_fixture::columns(
            &["key", "seq"],
            &[SlotId::new(1), SlotId::new(2)],
            &[ty.clone(), FunctionValueType::new(DataType::Int32, false)],
            vec![
                Arc::new(Int32Array::from(keys)),
                Arc::new(Int32Array::from(seq)),
            ],
            32,
        );
        with_test_step(&rt, |step| {
            exchange.accept_created(chunk, factory.as_ref(), step, &mut cursor)
        })
        .unwrap();
    }
    assert!(exchange.finish_producer());
    let mut owners = HashMap::new();
    let mut all = Vec::new();
    for lane in 0..4 {
        let mut last = None;
        while let Some(chunk) = exchange.pop_chunk(lane) {
            let keys = chunk.columns()[0]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let seq = chunk.columns()[1]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for (key, &pos) in keys.iter().zip(seq.values()) {
                assert!(last.is_none_or(|previous| pos > previous));
                last = Some(pos);
                assert_eq!(key, (pos % 32 != 0).then_some(pos % 32));
                assert_eq!(*owners.entry(key).or_insert(lane), lane);
                all.push(pos);
            }
        }
    }
    all.sort_unstable();
    assert_eq!(all, (0..96).collect::<Vec<_>>());
    assert!(owners.values().copied().collect::<HashSet<_>>().len() > 1);
}
