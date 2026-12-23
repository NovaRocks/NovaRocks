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
use novarocks_scalar_types::CompileControlError;
use std::sync::Mutex;

// Explicit fixture driver for the mandatory shared-work production entry.
fn derive_statistics(
    expr: &MExpr,
    memo: &Memo,
    input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<Statistics, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let statistics = super::super::derive_statistics(expr, memo, input, &mut work, control)?;
    work.finish()?;
    Ok(statistics)
}

struct Control {
    units: Mutex<Vec<u32>>,
    fail: Option<CompileControlError>,
    trigger: u32,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        self.units.lock().unwrap().push(units);
        if units == self.trigger {
            self.fail.clone().map_or(Ok(()), Err)
        } else {
            Ok(())
        }
    }
}
fn owner(trigger: u32, fail: Option<CompileControlError>) -> Control {
    Control {
        units: Mutex::new(vec![]),
        fail,
        trigger,
    }
}
fn input() -> OptimizerStatsInput {
    OptimizerStatsInput::from_test_table_statistics(&HashMap::new())
}
fn values(id: usize, rows: usize) -> MExpr {
    MExpr {
        id,
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![vec![]; rows],
            columns: vec![],
        }),
        children: vec![],
    }
}
fn assert_class(error: SqlCompileError, expected: CompileControlError) {
    assert!(matches!(
        (error, expected),
        (SqlCompileError::Cancelled, CompileControlError::Cancelled)
            | (
                SqlCompileError::DeadlineExceeded,
                CompileControlError::DeadlineExceeded
            )
            | (
                SqlCompileError::ResourceExhausted,
                CompileControlError::ResourceExhausted
            )
    ));
}
#[test]
fn statistics_control_entry_preserves_errors_even_for_empty_or_cached_groups() {
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let mut memo = Memo::new();
        let root = memo.new_group(values(0, 0));
        memo.groups[root].logical_props = Some(LogicalProperties::new(vec![], 999.0));
        let control = owner(0, Some(error.clone()));
        assert_class(
            derive_group_statistics(&mut memo, &input(), &control).unwrap_err(),
            error.clone(),
        );
        memo.groups[root].logical_exprs.clear();
        assert_class(
            pick_group_representative(&memo, root, &input(), &control).unwrap_err(),
            error.clone(),
        );
        assert_class(
            copy_in_join_tree(&mut memo, &JoinTree::Leaf(root), &input(), &control).unwrap_err(),
            error,
        );
        assert_eq!(
            memo.groups[root].logical_props.as_ref().unwrap().row_count,
            999.0
        );
    }
}
#[test]
fn statistics_control_observes_real_members_and_preserves_canonical_ties() {
    let mut memo = Memo::new();
    let root = memo.new_group(values(0, 5));
    for id in 1..320 {
        memo.add_expr_to_group(root, values(id, id + 9));
    }
    assert_eq!(memo.groups[root].logical_exprs.len(), 320);
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = owner(2, Some(error.clone()));
        assert_class(
            pick_group_representative(&memo, root, &input(), &control).unwrap_err(),
            error,
        );
        assert_eq!(
            control
                .units
                .lock()
                .unwrap()
                .iter()
                .copied()
                .filter(|u| *u > 0)
                .collect::<Vec<_>>(),
            vec![2]
        );
    }
    let control = owner(2, None);
    let (chosen, stats) = pick_group_representative(&memo, root, &input(), &control)
        .unwrap()
        .unwrap();
    assert_eq!(chosen.id, 0);
    assert_eq!(stats.output_row_count, 5.0);
    assert_eq!(
        control
            .units
            .lock()
            .unwrap()
            .iter()
            .copied()
            .filter(|u| *u > 0)
            .collect::<Vec<_>>(),
        vec![2; 320]
    );
}
#[test]
fn statistics_control_late_finish_keeps_previously_published_properties() {
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let mut memo = Memo::new();
        let root = memo.new_group(values(0, 7));
        memo.groups[root].logical_props = Some(LogicalProperties::new(vec![], 999.0));
        // Candidate, member, and actual per-expression derive each charge
        // one unit; this trigger observes the final completed candidate.
        let control = owner(3, Some(error.clone()));
        assert_class(
            derive_group_statistics_for(&mut memo, root, &input(), &control).unwrap_err(),
            error,
        );
        assert_eq!(
            memo.groups[root].logical_props.as_ref().unwrap().row_count,
            999.0
        );
        assert_eq!(control.units.lock().unwrap().last(), Some(&3));
        derive_group_statistics_for(
            &mut memo,
            root,
            &input(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        assert_eq!(
            memo.groups[root].logical_props.as_ref().unwrap().row_count,
            7.0
        );
    }
}
#[test]
fn statistics_control_observes_actual_cached_group_walk_and_short_finish() {
    let mut memo = Memo::new();
    for id in 0..320 {
        let group = memo.new_group(values(id, 0));
        memo.groups[group].logical_props = Some(LogicalProperties::new(vec![], id as f64));
    }
    let control = owner(256, Some(CompileControlError::ResourceExhausted));
    assert!(matches!(
        derive_group_statistics(&mut memo, &input(), &control),
        Err(SqlCompileError::ResourceExhausted)
    ));
    let control = owner(256, None);
    derive_group_statistics(&mut memo, &input(), &control).unwrap();
    assert_eq!(control.units.lock().unwrap().clone(), vec![0, 256, 64]);
    assert_eq!(
        memo.groups[319].logical_props.as_ref().unwrap().row_count,
        319.0
    );
}

fn literal_values(
    memo: &mut Memo,
    rows: Vec<Vec<LiteralValue>>,
    types: &[arrow::datatypes::DataType],
    physical: bool,
) -> MExpr {
    use crate::optimizer::scalar::HashableLiteral;
    use arrow::datatypes::DataType;
    let rows = rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|literal| {
                    let data_type = match &literal {
                        LiteralValue::Null => DataType::Null,
                        LiteralValue::Float(_) => DataType::Float64,
                        LiteralValue::Int(_) => DataType::Int64,
                        LiteralValue::String(_) => DataType::Utf8,
                        _ => panic!("test fixture requires an explicit literal carrier"),
                    };
                    let nullable = matches!(&literal, LiteralValue::Null);
                    memo.scalars.intern(
                        ScalarNode::Literal(HashableLiteral(literal)),
                        novarocks_scalar_types::FunctionValueType::new(data_type, nullable),
                    )
                })
                .collect()
        })
        .collect();
    let values = ValuesOp {
        rows,
        columns: types
            .iter()
            .enumerate()
            .map(|(ordinal, ty)| OutputColumn {
                column_id: ColumnId::new_for_test(ordinal as u32 + 1),
                name: format!("v{ordinal}"),
                value_type: novarocks_scalar_types::FunctionValueType::new(ty.clone(), true),

                is_internal: false,
            })
            .collect(),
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
fn wide_numeric_values(memo: &mut Memo, physical: bool) -> MExpr {
    literal_values(
        memo,
        (0..320)
            .map(|row| {
                vec![
                    LiteralValue::Float((row % 16) as f64),
                    if row % 4 == 0 {
                        LiteralValue::Null
                    } else {
                        LiteralValue::Float((row % 8) as f64)
                    },
                ]
            })
            .collect(),
        &[
            arrow::datatypes::DataType::Float64,
            arrow::datatypes::DataType::Float64,
        ],
        physical,
    )
}
fn positive_units(control: &Control) -> Vec<u32> {
    control
        .units
        .lock()
        .unwrap()
        .iter()
        .copied()
        .filter(|units| *units > 0)
        .collect()
}
#[test]
fn values_real_cells_keep_exact_rows_ndv_nulls_and_bounded_batches() {
    for physical in [false, true] {
        let mut memo = Memo::new();
        let expr = wide_numeric_values(&mut memo, physical);
        let control = owner(256, None);
        let statistics = derive_statistics(&expr, &memo, &input(), &control).unwrap();
        assert_eq!(statistics.output_row_count, 320.0);
        assert_eq!(statistics.row_count_confidence, Confidence::Exact);
        let first = &statistics.column_statistics[&ColumnId::new_for_test(1)];
        assert_eq!(first.min_value, 0.0);
        assert_eq!(first.max_value, 15.0);
        assert_eq!(first.ndv_or_legacy_unknown_sentinel_for_test(), 16.0);
        assert_eq!(first.nulls_fraction, 0.0);
        let nullable = &statistics.column_statistics[&ColumnId::new_for_test(2)];
        assert_eq!(nullable.min_value, 1.0);
        assert_eq!(nullable.max_value, 7.0);
        assert_eq!(nullable.ndv_or_legacy_unknown_sentinel_for_test(), 6.0);
        assert_eq!(nullable.nulls_fraction, 0.25);
        assert_eq!(nullable.confidence, Confidence::Exact);
        // Per-expression entry + columns + rows/cells + scalar reads +
        // numeric copy/dedup/reduction + emitted column facts: 3525 units.
        let mut expected = vec![256; 13];
        expected.push(197);
        assert_eq!(positive_units(&control), expected);
        assert!(
            control
                .units
                .lock()
                .unwrap()
                .iter()
                .all(|units| *units <= 256)
        );
    }
}
#[test]
fn values_typed_control_stops_inside_real_cells_and_postscan_passes() {
    for physical in [false, true] {
        let mut memo = Memo::new();
        let expr = wide_numeric_values(&mut memo, physical);
        for error in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            for trigger in [0, 256, 197] {
                let control = owner(trigger, Some(error.clone()));
                assert_class(
                    derive_statistics(&expr, &memo, &input(), &control).unwrap_err(),
                    error.clone(),
                );
                let units = control.units.lock().unwrap();
                assert!(units.iter().all(|units| *units <= 256));
                assert_eq!(units.last(), Some(&trigger));
                if trigger == 0 {
                    assert_eq!(units.len(), 1);
                }
            }
        }
    }
    // Failure during a complete VALUES derivation must reach the same
    // representative owner, rather than a surrounding legacy helper.
    let mut memo = Memo::new();
    let expr = wide_numeric_values(&mut memo, false);
    let root = memo.new_group(expr);
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = owner(256, Some(error.clone()));
        assert_class(
            pick_group_representative(&memo, root, &input(), &control).unwrap_err(),
            error,
        );
    }
}
#[test]
fn values_all_null_nonnumeric_and_missing_cells_keep_existing_oracle() {
    use arrow::datatypes::DataType;
    for physical in [false, true] {
        let mut memo = Memo::new();
        let expr = literal_values(
            &mut memo,
            vec![vec![LiteralValue::Null]; 320],
            &[DataType::Float64],
            physical,
        );
        let control = owner(256, None);
        let stats = derive_statistics(&expr, &memo, &input(), &control).unwrap();
        assert_eq!(stats.output_row_count, 320.0);
        let null = &stats.column_statistics[&ColumnId::new_for_test(1)];
        assert_eq!(null.min_value, f64::NEG_INFINITY);
        assert_eq!(null.max_value, f64::INFINITY);
        assert_eq!(null.nulls_fraction, 1.0);
        assert_eq!(null.ndv_or_legacy_unknown_sentinel_for_test(), 1.0);
        assert_eq!(positive_units(&control), vec![256, 256, 131]);
        let expr = literal_values(
            &mut memo,
            vec![
                vec![LiteralValue::String("first".into()), LiteralValue::Null],
                vec![LiteralValue::String("second".into())],
            ],
            &[DataType::Utf8, DataType::Float64],
            physical,
        );
        let stats = derive_statistics(
            &expr,
            &memo,
            &input(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        assert_eq!(stats.output_row_count, 2.0);
        assert_eq!(stats.row_count_confidence, Confidence::Exact);
        assert!(!stats.row_layout.is_empty());
        assert!(
            stats
                .column_statistics
                .values()
                .all(|stat| stat.ndv_value().is_none() && stat.grounded.nulls.is_none())
        );
        let expr = literal_values(&mut memo, vec![], &[DataType::Float64], physical);
        let stats = derive_statistics(
            &expr,
            &memo,
            &input(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        assert_eq!(stats.output_row_count, 0.0);
        assert_eq!(stats.avg_row_size(), 9.);
        assert!(
            stats
                .column_statistics
                .values()
                .all(|stat| stat.ndv_value().is_none())
        );
    }
}
#[test]
fn values_float_nan_signed_zero_and_epsilon_match_precontrol_baseline() {
    use arrow::datatypes::DataType;
    // This is the old library-sort/reduce oracle, including non-total NaN
    // comparison. It intentionally does not infer a new total float order.
    for source in [
        vec![0.0, -0.0, 0.0, -0.0],
        vec![f64::NAN, -0.0, 0.0, 1.0, f64::NAN, -1.0],
        vec![f64::from_bits(0x7ff8_0000_0000_0007)],
        vec![0.0, f64::EPSILON / 2.0, f64::EPSILON, f64::EPSILON * 2.0],
    ] {
        let mut distinct = source.clone();
        distinct.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        distinct.dedup_by(|a, b| (*a - *b).abs() < f64::EPSILON);
        let expected_ndv = (distinct.len() as f64).max(1.0);
        let expected_min = source.iter().copied().reduce(f64::min).unwrap();
        let expected_max = source.iter().copied().reduce(f64::max).unwrap();
        for physical in [false, true] {
            let mut memo = Memo::new();
            let rows = source
                .iter()
                .copied()
                .map(|value| vec![LiteralValue::Float(value)])
                .collect();
            let expr = literal_values(&mut memo, rows, &[DataType::Float64], physical);
            let stats = derive_statistics(
                &expr,
                &memo,
                &input(),
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            let column = &stats.column_statistics[&ColumnId::new_for_test(1)];
            assert_eq!(column.min_value.to_bits(), expected_min.to_bits());
            assert_eq!(column.max_value.to_bits(), expected_max.to_bits());
            assert_eq!(
                column.ndv_or_legacy_unknown_sentinel_for_test(),
                expected_ndv
            );
            assert_eq!(column.nulls_fraction, 0.0);
        }
    }
}
#[test]
fn values_actual_scalar_nesting_keeps_literal_and_nested_null_behavior() {
    use crate::optimizer::scalar::HashableLiteral;
    use arrow::datatypes::DataType;
    let mut memo = Memo::new();
    let literal = memo.scalars.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(7))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let mut nested = literal;
    for _ in 0..320 {
        nested = memo.scalars.intern(
            ScalarNode::Nested(nested),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        );
    }
    let column = OutputColumn {
        column_id: ColumnId::new_for_test(1),
        name: "nested".into(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    };
    let expr = MExpr {
        id: 0,
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![vec![nested]],
            columns: vec![column],
        }),
        children: vec![],
    };
    let control = owner(256, Some(CompileControlError::Cancelled));
    assert!(matches!(
        derive_statistics(&expr, &memo, &input(), &control),
        Err(SqlCompileError::Cancelled)
    ));
    let stats = derive_statistics(
        &expr,
        &memo,
        &input(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let stat = &stats.column_statistics[&ColumnId::new_for_test(1)];
    assert_eq!(stat.min_value, 7.0);
    assert_eq!(stat.max_value, 7.0);
    assert_eq!(stat.ndv_or_legacy_unknown_sentinel_for_test(), 1.0);
    let null = memo.scalars.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Null)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Null, true),
    );
    let nested_null = memo.scalars.intern(
        ScalarNode::Nested(null),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let cast_null = memo.scalars.intern(
        ScalarNode::Cast {
            cast_mode: None,
            child: null,
            target: DataType::Int64,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    for wrapped_null in [nested_null, cast_null] {
        let expr = MExpr {
            id: 1,
            op: Operator::LogicalValues(ValuesOp {
                rows: vec![vec![wrapped_null]],
                columns: vec![OutputColumn {
                    column_id: ColumnId::new_for_test(1),
                    name: "wrapped_null".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                }],
            }),
            children: vec![],
        };
        let stats = derive_statistics(
            &expr,
            &memo,
            &input(),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        assert!(!stats.row_layout.is_empty());
        assert!(
            stats
                .column_statistics
                .values()
                .all(|stat| stat.ndv_value().is_none() && stat.grounded.nulls.is_none())
        );
        assert_eq!(stats.output_row_count, 1.0);
    }
}
#[test]
fn values_wide_columns_share_one_counter_and_keep_every_exact_fact() {
    use arrow::datatypes::DataType;
    let mut memo = Memo::new();
    let types = vec![DataType::Float64; 320];
    let row = (0..320)
        .map(|value| LiteralValue::Float(value as f64))
        .collect();
    let expr = literal_values(&mut memo, vec![row], &types, false);
    let control = owner(256, None);
    let stats = derive_statistics(&expr, &memo, &input(), &control).unwrap();
    assert_eq!(stats.output_row_count, 1.0);
    assert_eq!(stats.column_statistics.len(), 320);
    let mut expected = vec![256; 10];
    expected.push(1);
    assert_eq!(positive_units(&control), expected);
    for value in 0..320 {
        let stat = &stats.column_statistics[&ColumnId::new_for_test(value + 1)];
        assert_eq!(stat.min_value, value as f64);
        assert_eq!(stat.max_value, value as f64);
        assert_eq!(stat.ndv_or_legacy_unknown_sentinel_for_test(), 1.0);
    }
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = owner(256, Some(error.clone()));
        assert_class(
            derive_statistics(&expr, &memo, &input(), &control).unwrap_err(),
            error,
        );
    }
}
#[test]
fn statistics_fixture_driver_and_shared_work_do_not_retain_control() {
    let mut memo = Memo::new();
    let expr = wide_numeric_values(&mut memo, false);
    let control = std::sync::Arc::new(owner(256, None));
    let weak = std::sync::Arc::downgrade(&control);
    let stats = derive_statistics(&expr, &memo, &input(), control.as_ref()).unwrap();
    drop(control);
    assert!(weak.upgrade().is_none());
    assert_eq!(stats.output_row_count, 320.0);
}
