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

use super::super::*;
use crate::optimizer::memo::LogicalProperties;
use crate::optimizer::operator::ValuesOp;
use arrow::array::{
    ArrayRef, Decimal128Array, FixedSizeBinaryArray, Float32Array, Int64Array, LargeBinaryArray,
    UInt64Array,
};
use novarocks_functions::{ConstantPool, ConstantValue};
use novarocks_scalar_types::{CompileControlError, FunctionValueType, ValueLogicalType};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Control {
    trace: Mutex<Vec<u32>>,
    refuse: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        trace.push(units);
        match self.refuse.clone() {
            Some((at, cause)) if trace.len() == at + 1 => Err(cause),
            _ => Ok(()),
        }
    }
}

fn pool(array: ArrayRef, logical: ValueLogicalType) -> ConstantPool {
    let ty =
        FunctionValueType::try_with_logical_type(array.data_type().clone(), true, logical).unwrap();
    ConstantPool::try_new(
        Arc::new(ty.try_to_field("values.source").unwrap()),
        ty,
        array.to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        &Control::default(),
    )
    .unwrap()
}

fn values(memo: &mut Memo, values: &[ConstantValue], physical: bool) -> MExpr {
    let ty = values[0].value_type().clone();
    let rows = values
        .iter()
        .map(|value| {
            vec![
                memo.scalars
                    .intern_observed(
                        ScalarNode::Constant(value.clone()),
                        value.value_type().clone(),
                        &Control::default(),
                    )
                    .unwrap(),
            ]
        })
        .collect();
    let values = ValuesOp {
        rows,
        columns: vec![OutputColumn {
            column_id: ColumnId::new_for_test(701),
            name: "result".into(),
            value_type: ty,
            is_internal: false,
        }],
    };
    MExpr {
        id: memo.next_expr_id(),
        op: if physical {
            Operator::PhysicalValues(values)
        } else {
            Operator::LogicalValues(values)
        },
        children: vec![],
    }
}

fn fixture(physical: bool, other_pool: bool) -> (Memo, MExpr) {
    let (source, ordinals): (ArrayRef, [u32; 4]) = if other_pool {
        (
            Arc::new(Int64Array::from(vec![None, Some(-2), Some(7), Some(100)])),
            [2, 0, 1, 2],
        )
    } else {
        (
            Arc::new(Int64Array::from(vec![Some(100), Some(7), None, Some(-2)])),
            [1, 2, 3, 1],
        )
    };
    let pool = pool(source, ValueLogicalType::Physical);
    let selected = ordinals.map(|ordinal| pool.value(ordinal).unwrap());
    let mut memo = Memo::new();
    let expr = values(&mut memo, &selected, physical);
    (memo, expr)
}

fn derive(
    expr: &MExpr,
    memo: &Memo,
    control: &dyn PureCompileControl,
) -> Result<Statistics, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result = derive_statistics(
        expr,
        memo,
        &OptimizerStatsInput::from_test_table_statistics(&HashMap::new()),
        &mut work,
        control,
    )?;
    work.finish()?;
    Ok(result)
}

#[test]
fn values_constants_logical_and_physical_use_selected_pool_ordinals_and_nulls() {
    for physical in [false, true] {
        for other_pool in [false, true] {
            let (memo, expr) = fixture(physical, other_pool);
            let stats = derive(&expr, &memo, &Control::default()).unwrap();
            assert_eq!(stats.output_row_count, 4.0);
            let column = &stats.column_statistics[&ColumnId::new_for_test(701)];
            assert_eq!(column.confidence, Confidence::Exact);
            assert_eq!(column.min_value, -2.0);
            assert_eq!(column.max_value, 7.0);
            assert_eq!(column.nulls_fraction, 0.25);
            assert_eq!(column.trusted_ndv_value(), Some(2.0));
            assert_eq!(column.ndv_source(), Some(StatsSource::Derived));
        }
        let source = pool(
            Arc::new(Int64Array::from(vec![None, None])),
            ValueLogicalType::Physical,
        );
        let mut memo = Memo::new();
        let expr = values(&mut memo, &[source.value(1).unwrap()], physical);
        let stats = derive(&expr, &memo, &Control::default()).unwrap();
        let column = &stats.column_statistics[&ColumnId::new_for_test(701)];
        assert_eq!(column.nulls_fraction, 1.0);
        assert_eq!(column.min_value, f64::NEG_INFINITY);
        assert_eq!(column.max_value, f64::INFINITY);
        // Preserve the existing VALUES NDV floor, including all-NULL columns.
        assert_eq!(column.trusted_ndv_value(), Some(1.0));
    }
}

#[test]
fn values_constants_read_actual_signedness_float_width_scale_and_largeint_domain() {
    let raw_largeint: ArrayRef = Arc::new(
        FixedSizeBinaryArray::try_from_iter([(-9i128).to_be_bytes()].into_iter()).unwrap(),
    );
    let cases: Vec<(ArrayRef, ValueLogicalType, f64)> = vec![
        (
            Arc::new(Int64Array::from(vec![i64::MIN])),
            ValueLogicalType::Physical,
            i64::MIN as f64,
        ),
        (
            Arc::new(UInt64Array::from(vec![u64::MAX])),
            ValueLogicalType::Physical,
            u64::MAX as f64,
        ),
        (
            Arc::new(Float32Array::from(vec![0.1f32])),
            ValueLogicalType::Physical,
            0.1f32 as f64,
        ),
        (
            Arc::new(
                Decimal128Array::from(vec![1i128])
                    .with_precision_and_scale(18, -2)
                    .unwrap(),
            ),
            ValueLogicalType::Physical,
            100.0,
        ),
        (raw_largeint.clone(), ValueLogicalType::LargeInt, -9.0),
    ];
    for (array, logical, expected) in cases {
        let source = pool(array, logical).value(0).unwrap();
        let source_type = source.value_type().clone();
        let mut memo = Memo::new();
        let expr = values(&mut memo, &[source], false);
        let stats = derive(&expr, &memo, &Control::default()).unwrap();
        let column = &stats.column_statistics[&ColumnId::new_for_test(701)];
        assert_eq!(column.min_value.to_bits(), expected.to_bits());
        assert_eq!(column.max_value.to_bits(), expected.to_bits());
        let Operator::LogicalValues(values) = &expr.op else {
            unreachable!()
        };
        assert_eq!(memo.scalars.value_type(values.rows[0][0]), &source_type);
    }
    for (array, logical) in [
        (raw_largeint.clone(), ValueLogicalType::Physical),
        (raw_largeint, ValueLogicalType::Uuid),
        (
            Arc::new(LargeBinaryArray::from(vec![b"\x02\x46\x07".as_slice()])) as ArrayRef,
            ValueLogicalType::Json,
        ),
    ] {
        let source = pool(array, logical).value(0).unwrap();
        let mut memo = Memo::new();
        let expr = values(&mut memo, &[source], true);
        assert!(
            derive(&expr, &memo, &Control::default())
                .unwrap()
                .column_statistics
                .values()
                .all(|stat| stat.ndv_value().is_none() && stat.grounded.bounds.is_none())
        );
    }
}

#[test]
fn values_constants_every_original_control_refusal_keeps_published_group_properties() {
    for physical in [false, true] {
        let (mut baseline_memo, expr) = fixture(physical, false);
        let root = baseline_memo.new_group(expr);
        baseline_memo.groups[root].logical_props = Some(LogicalProperties::new(vec![], 999.0));
        let input = OptimizerStatsInput::from_test_table_statistics(&HashMap::new());
        let baseline = Control::default();
        derive_group_statistics_for(&mut baseline_memo, root, &input, &baseline).unwrap();
        let trace = baseline.trace.into_inner().unwrap();
        assert_eq!(
            baseline_memo.groups[root]
                .logical_props
                .as_ref()
                .unwrap()
                .row_count,
            4.0
        );
        for at in 0..trace.len() {
            for (cause, expected) in [
                (CompileControlError::Cancelled, SqlCompileError::Cancelled),
                (
                    CompileControlError::DeadlineExceeded,
                    SqlCompileError::DeadlineExceeded,
                ),
                (
                    CompileControlError::ResourceExhausted,
                    SqlCompileError::ResourceExhausted,
                ),
            ] {
                let (mut memo, expr) = fixture(physical, false);
                let root = memo.new_group(expr);
                memo.groups[root].logical_props = Some(LogicalProperties::new(vec![], 999.0));
                let control = Control {
                    refuse: Some((at, cause)),
                    ..Default::default()
                };
                assert_eq!(
                    derive_group_statistics_for(&mut memo, root, &input, &control).unwrap_err(),
                    expected
                );
                assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
                let props = memo.groups[root].logical_props.as_ref().unwrap();
                assert_eq!(props.row_count, 999.0);
                assert!(props.column_statistics.is_empty());
            }
        }
    }
}

#[test]
fn timestamp_values_count_distinct_ticks_even_when_coordinates_collide() {
    use novarocks_scalar_types::{
        TemporalMicros, TemporalPrecision, TemporalType, TemporalValue, ValueKind, ValueLayout,
        ValueTypeRef, ValueTypeStorageLifetime,
    };
    for declared in [
        TemporalType::Timestamp(TemporalPrecision::NANOSECONDS),
        TemporalType::TimestampWithTimeZone(TemporalPrecision::NANOSECONDS),
    ] {
        let ty = FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::Temporal(declared),
                false,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
            ValueLayout::try_new(&declared.carrier(), ValueTypeStorageLifetime::pure()).unwrap(),
        )
        .unwrap();
        let timestamp = |(n, zone): (i128, _)| {
            let instant = TemporalMicros::from_picos(n * 1000).unwrap();
            let value = if matches!(declared, TemporalType::Timestamp(_)) {
                TemporalValue::Timestamp(instant)
            } else {
                TemporalValue::TimestampWithTimeZone {
                    instant,
                    zone: novarocks_scalar_types::TimeZoneKey::from_offset_minutes(zone).unwrap(),
                }
            };
            ConstantValue::from_temporal(
                Arc::new(arrow::datatypes::Field::new(
                    "value",
                    ty.data_type().clone(),
                    false,
                )),
                ty.clone(),
                value,
                crate::constant::test_constant_policy(),
                CompilePhase::Validate,
                &Control::default(),
            )
            .unwrap()
        };
        let constants = [(100, 0), (101, 0), (100, 480)].map(timestamp);
        let mut arena = ScalarArena::new();
        let id = ColumnId::new_for_test(701);
        let probe = arena.intern(ScalarNode::ColumnRef(id), ty.clone());
        let [lo, other, duplicate, hi] = [(100, 0), (101, 0), (100, 480), (900, 0)].map(|v| {
            arena
                .intern_observed(
                    ScalarNode::Constant(timestamp(v)),
                    ty.clone(),
                    &Control::default(),
                )
                .unwrap()
        });
        let list = crate::common::binary_operator::intern_test_predicate(
            &mut arena,
            novarocks_scalar_types::OperatorFunction::InList,
            vec![probe, lo, other, duplicate],
        );
        let policy = novarocks_scalar_types::DecimalOverflowPolicy::OutputNull;
        let start = arena.test_intern_operator(BinOp::Ge, probe, lo, policy);
        let end = arena.test_intern_operator(BinOp::Lt, probe, hi, policy);
        let mut stat = ColumnStatistic::for_test_with_ndv(4., Confidence::Exact);
        stat.min_value = 0.;
        stat.max_value = 1.;
        stat.grounded = GroundedColumn {
            ndv: Some(4.),
            nulls: Some(0.),
            bounds: Some((0., 1.)),
        };
        let columns = HashMap::from([(id, stat)]);
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        for (ids, expected) in [(vec![list], 0.5), (vec![start, end], 0.25)] {
            let (cost, grounded) =
                filter::evaluate(&arena, &columns, None, &ids, &mut work).unwrap();
            assert_eq!(cost.ratio, expected);
            assert_eq!(grounded.ratio, expected);
        }
        // A ten-day interval with no NDV retains the middle five days in both lanes.
        let day = 86_400_000_000_000_i128;
        let [low, high] = [2, 7].map(|offset| {
            let value = timestamp(((19_723 + offset) * day, 0));
            arena
                .intern_observed(ScalarNode::Constant(value), ty.clone(), &control)
                .unwrap()
        });
        let start = arena.test_intern_operator(BinOp::Ge, probe, low, policy);
        let end = arena.test_intern_operator(BinOp::Lt, probe, high, policy);
        let unit = if matches!(declared, TemporalType::Timestamp(_)) {
            86_400_000_000.
        } else {
            86_400_000.
        };
        let bounds = (19_723. * unit, 19_733. * unit);
        let stat = ColumnStatistic {
            min_value: bounds.0,
            max_value: bounds.1,
            grounded: GroundedColumn {
                ndv: None,
                nulls: Some(0.),
                bounds: Some(bounds),
            },
            ..ColumnStatistic::unknown()
        };
        let input = Statistics {
            output_row_count: 10.,
            grounded_rows: GroundedRows::known(10.),
            column_statistics: HashMap::from([(id, stat)]),
            ..Default::default()
        };
        let stats = filter_statistics(&arena, input, &[start, end], &mut work).unwrap();
        assert_eq!(stats.output_row_count, 5.);
        assert_eq!(stats.grounded_rows.value(), Some(5.));
        assert_eq!(stats.column_statistics[&id].grounded.ndv, None);
        work.finish().unwrap();
        for physical in [false, true] {
            let mut memo = Memo::new();
            let expr = values(&mut memo, &constants, physical);
            let stats = derive(&expr, &memo, &Control::default()).unwrap();
            assert_eq!(stats.output_row_count, 3.);
            let c = &stats.column_statistics[&ColumnId::new_for_test(701)];
            assert_eq!(c.trusted_ndv_value(), Some(2.));
            assert_eq!(c.grounded.ndv, Some(2.));
            assert_eq!(c.grounded.bounds, Some((0., 0.)));
            assert_eq!(c.grounded.nulls, Some(0.));
        }
    }
}
