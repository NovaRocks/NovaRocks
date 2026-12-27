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
use crate::exec::chunk::ChunkSchema;
use arrow::{array::Int32Array, record_batch::RecordBatch};
use novarocks_local_program::SlotId;
use std::num::NonZeroU32;

fn source(n: usize) -> Arc<Chunk> {
    let array = Int32Array::from_iter_values(0..n as i32);
    let batch =
        RecordBatch::try_from_iter([("i", Arc::new(array) as arrow::array::ArrayRef)]).unwrap();
    let schema =
        ChunkSchema::try_ref_from_schema_and_slot_ids(batch.schema().as_ref(), &[SlotId::new(1)])
            .unwrap();
    Arc::new(Chunk::new_with_chunk_schema(batch, schema))
}
#[test]
fn stable_pass_resumes_within_a_field_and_between_runs() {
    let tuples = [(1, 4), (1, 1), (0, 9), (1, 1), (1, 3), (0, 8), (1, 4)];
    for limit in [1, 3, 8192] {
        let source = source(tuples.len());
        let mut run = Segment::default();
        let mut pass = Pass::default();
        let mut growth = Growth::default();
        let mut gate = GrowthGate::default();
        for (row, (p, o)) in tuples.into_iter().enumerate() {
            let mut key = Encoded {
                partition: vec![p],
                order: vec![0; 129],
            };
            key.order.push(o);
            assert!(
                run.append(
                    Address {
                        source: source.clone(),
                        row
                    },
                    &key,
                    &mut growth,
                    &mut gate
                )
                .unwrap()
            );
        }
        loop {
            let mut work = StepWork::default();
            if pass
                .sort(&mut run, &mut work, limit, &mut growth, &mut gate)
                .unwrap()
            {
                break;
            }
            assert_eq!(work.visits(), limit);
        }
        assert_eq!(
            (0..run.len())
                .map(|i| run.address(i).row)
                .collect::<Vec<_>>(),
            [5, 2, 1, 3, 4, 0, 6]
        );
        assert!(Arc::ptr_eq(&run.address(0).source, &source));
    }
}
#[test]
fn first_wide_key_is_accepted_even_when_the_segment_target_is_smaller() {
    let mut run = Segment::default();
    let key = Encoded {
        partition: vec![],
        order: vec![1; 1024],
    };
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(2).unwrap(),
        soft_target_new_column_bytes: 128,
    };
    assert!(run.fits(&key, policy));
    assert!(
        run.append(
            Address {
                source: source(1),
                row: 0
            },
            &key,
            &mut Growth::default(),
            &mut GrowthGate::default()
        )
        .unwrap()
    );
    assert!(!run.fits(&Encoded::default(), policy));
}

#[test]
fn resumed_tuple_writes_each_field_once_across_a_segment_boundary() {
    use crate::exec::operators::{compiled_expression::RuntimeKernelControl, sort::keys::OrderKey};
    use crate::runtime::runtime_state::RuntimeErrorState;
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::FunctionValueType;
    use novarocks_value_arrays::ordered::Order;

    let source = source(2);
    let error = Arc::new(RuntimeErrorState::default());
    let control = RuntimeKernelControl::new(error.clone());
    let key = OrderKey::new(
        0,
        &FunctionValueType::new(DataType::Int32, true),
        Order {
            descending: false,
            nulls_first: false,
        },
        &error,
    )
    .unwrap();
    let keys = [key.clone(), key];
    let mut encoder = Encoder::default();
    let mut first = Segment::default();
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(8).unwrap(),
        soft_target_new_column_bytes: 1,
    };
    for row in 0..2 {
        for field in 0..2 {
            let mut checks = EvaluationCheckpoints::new(&control);
            let columns = keys
                .iter()
                .map(|k| k.bind(source.columns(), &mut checks).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                encoder
                    .encode(&columns, 1, &mut checks, &mut StepWork::default(), 1)
                    .unwrap(),
                field == 1
            );
            checks.finish().unwrap();
            assert_eq!(encoder.field, field + 1);
        }
        assert_eq!(encoder.key.partition, encoder.key.order);
        assert!(!encoder.key.order.is_empty());
        if !first.fits(&encoder.key, policy) {
            assert_eq!(row, 1);
            first = Segment::default();
            let mut checks = EvaluationCheckpoints::new(&control);
            let columns = keys
                .iter()
                .map(|k| k.bind(source.columns(), &mut checks).unwrap())
                .collect::<Vec<_>>();
            let mut work = StepWork::default();
            assert!(
                encoder
                    .encode(&columns, 1, &mut checks, &mut work, 1)
                    .unwrap()
            );
            assert_eq!(work.visits(), 0);
        }
        assert!(
            first
                .append(
                    Address {
                        source: source.clone(),
                        row
                    },
                    &encoder.key,
                    &mut Growth::default(),
                    &mut GrowthGate::default()
                )
                .unwrap()
        );
        encoder.advance();
    }
    let mut partial = Encoder::default();
    let mut checks = EvaluationCheckpoints::new(&control);
    let columns = keys
        .iter()
        .map(|k| k.bind(source.columns(), &mut checks).unwrap())
        .collect::<Vec<_>>();
    assert!(
        !partial
            .encode(&columns, 1, &mut checks, &mut StepWork::default(), 1)
            .unwrap()
    );
    error.set_error(KernelFailure::Cancelled);
    assert!(control.checkpoint_execution().is_err());
    assert!(partial.key.order.is_empty());
    drop(first);
    assert_eq!(Arc::strong_count(&source), 1);
}

#[test]
fn shared_sort_window_encoding_preserves_float_bits_and_null_peers() {
    use crate::exec::operators::{
        compiled_expression::RuntimeKernelControl,
        family_fixture::{compile, constant_sources as cv, package, run, values},
        sort::keys::OrderKey,
    };
    use crate::runtime::runtime_state::RuntimeErrorState;
    use arrow::datatypes::DataType;
    use novarocks_physical_plan::{ConstantPools, FragmentId, NodeId};
    use novarocks_scalar_types::FunctionValueType;
    use novarocks_value_arrays::ordered::Order;
    let error = Arc::new(RuntimeErrorState::default());
    let ty = FunctionValueType::new(DataType::Float64, true);
    let sources = cv::Sources::new();
    let mut builder = cv::FragmentBuilder::new(FragmentId::new(31), &sources);
    let node = NodeId::new(0);
    let nan = f64::from_bits(0x7ff8_0000_0000_0001);
    let other_nan = f64::from_bits(0x7ff8_0000_0000_0002);
    let rows = [
        Some(-0.0),
        Some(0.0),
        Some(nan),
        Some(nan),
        Some(other_nan),
        None,
        None,
    ]
    .map(|v| vec![v.map_or_else(cv::null, |v| cv::f64_bits(v.to_bits()))]);
    values(&mut builder, node, std::slice::from_ref(&ty), &rows);
    let chunks = run(&compile(
        package(builder, node, ConstantPools::empty(), 1),
        1,
    ));
    let source = &chunks[0];
    let key = OrderKey::new(
        0,
        &ty,
        Order {
            descending: false,
            nulls_first: true,
        },
        &error,
    )
    .unwrap();
    let control = RuntimeKernelControl::new(error);
    let mut checks = EvaluationCheckpoints::new(&control);
    let bound = [key.bind(source.columns(), &mut checks).unwrap()];
    let mut encoded = Vec::new();
    let mut encoder = Encoder::default();
    for row in 0..source.len() {
        assert!(
            encoder
                .encode(&bound, 0, &mut checks, &mut StepWork::default(), 1)
                .unwrap()
        );
        encoded.push(encoder.key.order.clone());
        if row > 0 {
            assert_eq!(
                bound[0].compare(row - 1, row, &mut checks).unwrap(),
                encoded[row - 1].cmp(&encoded[row])
            );
        }
        encoder.advance();
    }
    checks.finish().unwrap();
    let actual = source.columns()[0]
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .unwrap();
    assert_eq!(actual.value(0).to_bits(), (-0.0f64).to_bits());
    assert_eq!(actual.value(4).to_bits(), other_nan.to_bits());
    assert_eq!(encoded[0], encoded[1]);
    assert_eq!(encoded[2], encoded[3]);
    assert_eq!(encoded[2], encoded[4]);
    assert_eq!(encoded[5], encoded[6]);
    assert_ne!(encoded[4], encoded[5]);
}
