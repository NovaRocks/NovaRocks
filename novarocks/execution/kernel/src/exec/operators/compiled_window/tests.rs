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
use crate::exec::operators::family_fixture::{
    cell, compile, constant_sources as cv, package, run, values,
};
use arrow::array::{BinaryArray, Float64Array, Int32Array};
use arrow::datatypes::DataType;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_functions::{ConstantValue, MAX_UNOBSERVED_KERNEL_WORK};
use novarocks_physical_plan::{
    ConstantPools, FragmentId, NodeId, NullOrdering, SortDirection, SortExpr, SortMode,
};
use novarocks_scalar_types::{EvaluationDemand, FunctionValueType, ValueTypeStorageLifetime};
use novarocks_value_arrays::ordered::Order;

fn ordered_key(ordinal: usize, ty: &FunctionValueType, nulls_first: bool) -> OrderKey {
    OrderKey::new(
        ordinal,
        ty,
        Order {
            descending: false,
            nulls_first,
        },
        &RuntimeErrorState::default(),
    )
    .unwrap()
}

/// Use the actual compiled global Sort. Host Arrow float ordering is different.
fn sorted_peers(
    ty: FunctionValueType,
    rows: &[Vec<ConstantValue>],
) -> (ArrayRef, Vec<WindowRowRange>) {
    let sources = cv::Sources::new();
    let mut builder = cv::FragmentBuilder::new(FragmentId::new(31), &sources);
    let input = NodeId::new(0);
    let sort = NodeId::new(1);
    let columns = values(&mut builder, input, std::slice::from_ref(&ty), rows);
    let node = builder
        .unit(sort)
        .unwrap()
        .add(None, ty.clone(), ExprKind::input(columns[0]))
        .unwrap();
    let expr = builder
        .unit(sort)
        .unwrap()
        .root(node, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    builder
        .add_sort(
            sort,
            input,
            Box::from([SortExpr {
                expr,
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::First,
            }]),
            SortMode::Global,
        )
        .unwrap();
    let chunks = run(&compile(
        package(builder, sort, ConstantPools::empty(), 1),
        1,
    ));
    assert_eq!(chunks.len(), 1);
    let column = chunks[0].columns()[0].clone();
    let key = ordered_key(0, &ty, true);
    let control = RuntimeKernelControl::new(Arc::new(RuntimeErrorState::default()));
    let allocator = AggregateAllocator(control.state_host());
    let mut groups = Vec::new();
    for size in [rows.len(), 1, 2] {
        let mut stream = Stream::default();
        let mut boundaries = vec![];
        for start in (0..rows.len()).step_by(size) {
            let len = size.min(rows.len() - start);
            for n in [0, len] {
                let starts = stream
                    .observe(
                        std::slice::from_ref(&key),
                        0,
                        &[column.slice(start, n)],
                        n,
                        allocator.clone(),
                        &control,
                    )
                    .unwrap();
                boundaries.extend_from_slice(&starts);
            }
        }
        assert_eq!(boundaries[0], Boundary::Partition);
        assert!(boundaries[1..].iter().all(|b| *b != Boundary::Partition));
        let peers = super::super::compiled_window_geometry::peer_groups(rows.len(), |row| {
            boundaries[row] == Boundary::Same
        });
        if groups.is_empty() {
            groups = peers;
        } else {
            assert_eq!(groups, peers);
        }
    }
    (column, groups)
}

fn ranges(values: &[(usize, usize)]) -> Vec<WindowRowRange> {
    values
        .iter()
        .map(|&(start, end)| WindowRowRange { start, end })
        .collect()
}

#[test]
fn key_equality_is_the_sort_total_order() {
    let floats = [
        Some(0.0),
        Some(-f64::NAN),
        None,
        Some(-0.0),
        Some(1.5),
        None,
        Some(f64::NAN),
        Some(-0.0),
    ];
    let rows = floats.map(|v| vec![v.map_or_else(cv::null, |v| cv::f64_bits(v.to_bits()))]);
    let (sorted, peers) = sorted_peers(FunctionValueType::new(DataType::Float64, true), &rows);
    assert_eq!(peers, ranges(&[(0, 2), (2, 4), (4, 7), (7, 8)]));
    let actual = sorted.as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(
        actual
            .iter()
            .map(|v| v.map(f64::to_bits))
            .collect::<Vec<_>>(),
        [2, 5, 1, 6, 0, 3, 7, 4].map(|i| floats[i].map(f64::to_bits))
    );
    let rows = [Some(2), None, Some(2), Some(-1), None].map(|v| vec![cell(v)]);
    let (_, peers) = sorted_peers(FunctionValueType::new(DataType::Int64, true), &rows);
    assert_eq!(peers, ranges(&[(0, 2), (2, 3), (3, 5)]));
}

#[test]
fn temporal_window_peers_use_instant_order_and_keep_input_zone_values() {
    use arrow::array::FixedSizeBinaryBuilder;
    use novarocks_scalar_types::{
        TemporalCarrier, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue,
        TimeZoneKey, ValueKind, ValueLayout, ValueTypeRef,
    };
    use novarocks_value_arrays::decode::PreparedTemporalArray;
    let declaration = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
    let DataType::FixedSizeBinary(width) = declaration.carrier() else {
        panic!("expected zoned timestamp carrier");
    };
    let mut builder = FixedSizeBinaryBuilder::with_capacity(4, width);
    let eastern = TimeZoneKey::parse("America/New_York").unwrap();
    let utc = TimeZoneKey::UTC;
    for (fraction, zone) in [(1, eastern), (1, utc), (2, utc)] {
        let value = TemporalValue::TimestampWithTimeZone {
            instant: TemporalMicros::new(-1, fraction).unwrap(),
            zone,
        };
        let TemporalCarrier::ZonedTimestamp(bytes) = value.to_carrier(declaration).unwrap() else {
            panic!("expected timestamp carrier")
        };
        builder.append_value(bytes).unwrap();
    }
    builder.append_null();
    let timestamp: ArrayRef = Arc::new(builder.finish());
    let storage = ValueTypeStorageLifetime::pure();
    let ty = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::Temporal(declaration), true, storage.clone()).unwrap(),
        ValueLayout::try_new(&declaration.carrier(), storage).unwrap(),
    )
    .unwrap();
    let control = RuntimeKernelControl::new(Arc::new(RuntimeErrorState::default()));
    let boundaries = Stream::default()
        .observe(
            &[ordered_key(0, &ty, false)],
            0,
            std::slice::from_ref(&timestamp),
            4,
            AggregateAllocator(control.state_host()),
            &control,
        )
        .unwrap();
    assert_eq!(
        &*boundaries,
        &[
            Boundary::Partition,
            Boundary::Same,
            Boundary::Peer,
            Boundary::Peer
        ]
    );
    let prepared = PreparedTemporalArray::bind(declaration, timestamp.as_ref(), true).unwrap();
    assert!(matches!(
        prepared.value(0).unwrap(),
        Some(TemporalValue::TimestampWithTimeZone { zone, .. }) if zone == eastern
    ));
}

#[derive(Default)]
struct Probe {
    interrupt: bool,
    trace: std::sync::Mutex<Vec<u32>>,
}
impl KernelEvaluationControl for Probe {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
        self.trace.lock().unwrap().push(units);
        if self.interrupt && units > 0 {
            return Err(KernelFailure::Cancelled);
        }
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        unreachable!()
    }
}

#[test]
fn analytic_input_stage_many_null_keys_bounded_owned_work_observation() {
    let keys = vec![
        ordered_key(0, &FunctionValueType::new(DataType::Int32, true), true);
        MAX_UNOBSERVED_KERNEL_WORK as usize + 1
    ];
    let control = RuntimeKernelControl::new(Arc::new(RuntimeErrorState::default()));
    let probe = Probe::default();
    let starts = Stream::default()
        .observe(
            &keys,
            keys.len(),
            &[Arc::new(Int32Array::from(vec![None, None]))],
            2,
            AggregateAllocator(control.state_host()),
            &probe,
        )
        .unwrap();
    assert_eq!(&*starts, &[Boundary::Partition, Boundary::Same]);
    assert!(
        probe
            .trace
            .lock()
            .unwrap()
            .contains(&MAX_UNOBSERVED_KERNEL_WORK)
    );
}

#[test]
fn real_key_equality_guard_does_not_keep_its_input_array() {
    let keys = [ordered_key(
        0,
        &FunctionValueType::new(DataType::Binary, true),
        true,
    )];
    let control = RuntimeKernelControl::new(Arc::new(RuntimeErrorState::default()));
    let mut stream = Stream::default();
    let long = vec![1u8; 2 * MAX_UNOBSERVED_KERNEL_WORK as usize];
    for (interrupt, expected) in [
        (false, Boundary::Partition),
        (true, Boundary::Same),
        (false, Boundary::Same),
    ] {
        let array: ArrayRef = Arc::new(BinaryArray::from(vec![long.as_slice()]));
        let weak = Arc::downgrade(&array);
        let probe = Probe {
            interrupt,
            ..Default::default()
        };
        let result = stream.observe(
            &keys,
            1,
            &[array],
            1,
            AggregateAllocator(control.state_host()),
            &probe,
        );
        assert!(weak.upgrade().is_none());
        if interrupt {
            let failure = result.unwrap_err();
            assert!(matches!(
                failure.cause(),
                crate::runtime::task::ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
            ));
            assert_eq!(
                probe
                    .trace
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|&&n| n > 0)
                    .count(),
                1
            );
        } else {
            assert_eq!(&*result.unwrap(), &[expected]);
        }
    }
}

mod stream;
