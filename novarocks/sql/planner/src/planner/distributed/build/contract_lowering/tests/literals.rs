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

use super::super::super::fixtures::{column, dop, literal_int, stats, values, version};
use super::super::*;
use super::fixtures::{checked_constant_for_test, finish_for_test, literal_int32};
use crate::planner::payload::PlanGenerateSeriesNode;
use novarocks_physical_plan::NodeKind;

fn literal_largeint(value: i128) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::LargeInt(value)),
        value_type: novarocks_scalar_types::FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(novarocks_scalar_types::LARGEINT_BYTE_WIDTH),
            false,
            novarocks_scalar_types::ValueLogicalType::LargeInt,
        )
        .unwrap(),
    }
}

#[test]
fn lowers_generate_series_with_explicit_start_stop_and_step() {
    let output = column(1, "n", DataType::Int64, false);
    let series = PhysicalPlanNode {
        kind: PhysicalPlanKind::GenerateSeries(PlanGenerateSeriesNode {
            start: 2,
            end: 8,
            step: 2,
            column_name: "n".to_string(),
            alias: Some("series".to_string()),
            output_column_id: output.column_id,
        }),
        children: Vec::new(),
        output_columns: vec![output],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    let final_plan = finish_for_test(&series).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::GenerateSeries { start, stop, step } = &root.kind else {
        panic!("expected GenerateSeries root");
    };
    let literal = |expression| {
        let expression = fragment
            .root_expression(fragment.root(), expression)
            .unwrap();
        checked_constant_for_test(&final_plan, expression)
            .try_i64()
            .unwrap()
            .unwrap()
    };
    assert_eq!(literal(*start), 2);
    assert_eq!(literal(*stop), 8);
    assert_eq!(literal(step.unwrap()), 2);
}

#[test]
fn decimal_literals_are_lowered_to_exact_unscaled_values() {
    assert_eq!(parse_decimal128("12.30", 2).unwrap(), 1_230);
    assert_eq!(parse_decimal128("1200", -2).unwrap(), 12);
    assert!(parse_decimal128("12.34", 1).is_err());
    assert!(
        crate::constant::admit_syntax_constant(
            &LiteralValue::Decimal("999".to_string()),
            &ValueType::new(DataType::Decimal128(2, 0), false),
            crate::test_constants::policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .is_err()
    );
}

#[test]
fn largeint_literals_keep_their_semantic_contract_carrier() {
    let mut output = column(
        1,
        "large_number",
        DataType::FixedSizeBinary(novarocks_scalar_types::LARGEINT_BYTE_WIDTH),
        false,
    );
    output.value_type = novarocks_scalar_types::FunctionValueType::try_with_logical_type(
        output.value_type.data_type().clone(),
        output.value_type.nullable(),
        novarocks_scalar_types::ValueLogicalType::LargeInt,
    )
    .unwrap();
    let final_plan = finish_for_test(&values(
        vec![output],
        vec![vec![literal_largeint(i128::MIN)]],
    ))
    .unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Values { rows } = &root.kind else {
        panic!("expected Values root");
    };
    let expression = fragment
        .root_expression(fragment.root(), rows[0][0])
        .unwrap();
    assert_eq!(
        expression.ty.logical_type(),
        novarocks_scalar_types::ValueLogicalType::LargeInt
    );
    assert_eq!(
        checked_constant_for_test(&final_plan, expression)
            .try_largeint()
            .unwrap(),
        Some(i128::MIN)
    );
}

#[test]
fn comparison_and_simple_case_publish_the_original_typed_operands() {
    let sql =
        "SELECT CAST(7 AS BIGINT) = 7, CASE CAST(7 AS BIGINT) WHEN 7 THEN true ELSE false END";
    let parsed = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let (query, _, _) = crate::analyzer::analyze(
        sql_catalog![Value],
        &parsed,
        &crate::catalog::memory::PlannerMemoryCatalog::default(),
        "default",
    )
    .unwrap();
    let crate::analysis::QueryBody::Select(select) = query.body else {
        panic!("source SELECT");
    };
    let rows = select
        .projection
        .into_iter()
        .map(|item| item.expr)
        .collect::<Vec<_>>();
    let Some((crate::common::BinOp::Eq, comparison)) =
        crate::common::binary_operator::typed_comparison(&rows[0])
    else {
        panic!("selected comparison");
    };
    let ExprKind::Case {
        operand: Some(probe),
        when_then,
        ..
    } = &rows[1].kind
    else {
        panic!("simple CASE");
    };
    for [left, right] in [comparison, [probe.as_ref(), &when_then[0].0]] {
        assert_eq!(left.value_type, ValueType::new(DataType::Int64, false));
        assert_eq!(right.value_type, left.value_type);
    }
    let plan = finish_for_test(&values(
        vec![
            column(
                1,
                "comparison",
                DataType::Boolean,
                rows[0].value_type.nullable(),
            ),
            column(
                2,
                "simple_case",
                DataType::Boolean,
                rows[1].value_type.nullable(),
            ),
        ],
        vec![rows],
    ))
    .unwrap();
    let fragment = &plan.fragments()[&ROOT_FRAGMENT_ID];
    let node = &fragment.nodes()[&fragment.root()];
    let unit = node.expressions.as_ref().unwrap();
    let [comparison, case] = unit.roots() else {
        panic!("two expression roots");
    };
    let ContractExprKind::FunctionCall { args, .. } =
        &unit.definition(comparison.definition).unwrap().kind
    else {
        panic!("selected comparison was sealed");
    };
    let ContractExprKind::Case {
        operand: Some(probe),
        when_then,
        ..
    } = &unit.definition(case.definition).unwrap().kind
    else {
        panic!("simple CASE was sealed");
    };
    for id in [args[0], args[1], *probe, when_then[0].0] {
        assert_eq!(
            unit.definition(id).unwrap().ty,
            ValueType::new(DataType::Int64, false)
        );
    }
}

#[test]
fn largeint_literal_identity_cannot_be_authored_as_opaque_fixed_binary() {
    assert!(
        crate::constant::admit_syntax_constant(
            &LiteralValue::LargeInt(7),
            &ValueType::new(DataType::FixedSizeBinary(16), false),
            crate::test_constants::policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .is_err()
    );
}

#[test]
fn signed_literal_assignment_retains_its_cast_without_inventing_a_largeint_binding() {
    use novarocks_scalar_types::{DecimalOverflowPolicy, TrinoCastMode};

    let output = column(1, "number", DataType::Int32, false);
    let source = TypedExpr {
        kind: ExprKind::Cast {
            expr: novarocks_sql_parser::ast::AstBox::new(literal_int(7)),
            target: DataType::Int32,
            cast_mode: Some(TrinoCastMode::StoreAssignment),
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
        },
        value_type: output.value_type.clone(),
    };
    let final_plan = finish_for_test(&values(vec![output], vec![vec![source]])).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Values { rows } = &root.kind else {
        panic!("expected Values root");
    };
    let expression = fragment
        .root_expression(fragment.root(), rows[0][0])
        .unwrap();
    let ContractExprKind::Cast {
        expr,
        target: DataType::Int32,
        cast_mode: TrinoCastMode::StoreAssignment,
    } = &expression.kind
    else {
        panic!("expected the exact assignment CAST");
    };
    assert_eq!(expression.ty, ValueType::new(DataType::Int32, false));
    let original = fragment.unit(root.id).unwrap().definition(*expr).unwrap();
    assert_eq!(original.ty, ValueType::new(DataType::Int64, false));
    assert_eq!(
        checked_constant_for_test(&final_plan, original)
            .try_i64()
            .unwrap(),
        Some(7)
    );

    let mut retired = column(1, "large_number", DataType::FixedSizeBinary(16), false);
    retired.value_type = ValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        false,
        novarocks_scalar_types::ValueLogicalType::LargeInt,
    )
    .unwrap();
    let expected_retired = retired.value_type.clone();
    assert!(matches!(
        finish_for_test(&values(vec![retired], vec![vec![literal_int(7)]])),
        Err(ContractLoweringError::ExpressionTypeMismatch { expected, actual, .. })
            if expected == expected_retired && actual == ValueType::new(DataType::Int64, false)
    ));
}

#[test]
fn large_nullable_literal_values_fit_without_redundant_case_expressions() {
    let installation = installation![Identity];

    let columns = (1..=4)
        .map(|id| column(id, &format!("text_{id}"), DataType::Utf8, true))
        .collect();
    let rows = (0..16_384)
        .map(|row| {
            (0..4)
                .map(|col| TypedExpr {
                    kind: ExprKind::Literal(if row == 0 && col == 0 {
                        LiteralValue::Null
                    } else {
                        LiteralValue::String(format!("{row}_{col}"))
                    }),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Utf8,
                        row == 0 && col == 0,
                    ),
                })
                .collect()
        })
        .collect();
    let control = crate::compiler::SqlCompileControl::unbounded();
    let final_plan = lower_final_physical_plan(
        &values(columns, rows),
        version(),
        dop(),
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        novarocks_constant_types::ConstantValidation::INPUT_DERIVED,
        &control,
    )
    .unwrap()
    .finish_observed(&control)
    .unwrap()
    .plan()
    .clone();
    assert_eq!(final_plan.constants().entries().len(), 4);
    let mut occurrences = BTreeSet::new();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    assert_eq!(
        fragment.unit(fragment.root()).unwrap().definitions().len(),
        65_536
    );
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Values { rows } = &root.kind else {
        panic!("expected Values root");
    };
    assert_eq!(rows.len(), 16_384);
    for (row, expressions) in rows.iter().enumerate() {
        assert_eq!(expressions.len(), 4);
        for (col, expression) in expressions.iter().enumerate() {
            assert!(
                occurrences.insert(
                    fragment
                        .root_expression(fragment.root(), *expression)
                        .unwrap()
                        .id
                ),
                "each original cell retains its own expression occurrence"
            );
            let expression = fragment
                .root_expression(fragment.root(), *expression)
                .unwrap();
            assert_eq!(expression.ty, ValueType::new(DataType::Utf8, true));
            let value = checked_constant_for_test(&final_plan, expression);
            assert_eq!(value.ordinal(), row as u32);
            assert_eq!(value.pool().array().len(), 16_384);
            if row == 0 && col == 0 {
                assert_eq!(value.try_utf8().unwrap(), None);
            } else {
                assert_eq!(
                    value.try_utf8().unwrap(),
                    Some(format!("{row}_{col}").as_str())
                );
            }
        }
    }
}

#[test]
fn physical_values_first_literal_author_keeps_original_typed_refusals() {
    let installation = installation![Identity];

    use std::sync::atomic::{AtomicBool, Ordering};
    struct Control {
        cause: CompileControlError,
        refused: AtomicBool,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert!(
                !self.refused.load(Ordering::Relaxed),
                "no callbacks after original typed refusal"
            );
            if phase == CompilePhase::FunctionSpecialization && units == 256 {
                self.refused.store(true, Ordering::Relaxed);
                return Err(self.cause.clone());
            }
            Ok(())
        }
    }
    let input = values(
        vec![column(1, "text", DataType::Utf8, false)],
        (0..1024)
            .map(|row| {
                vec![TypedExpr {
                    kind: ExprKind::Literal(LiteralValue::String(format!("row{row}"))),
                    value_type: ValueType::new(DataType::Utf8, false),
                }]
            })
            .collect(),
    );
    let original = novarocks_failure_types::SharedFailureCause::new(
        novarocks_constant_types::ConstantError::Limit("original source refusal"),
    );
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
        CompileControlError::Source(original),
    ] {
        let control = Control {
            cause: cause.clone(),
            refused: AtomicBool::new(false),
        };
        let error = lower_final_physical_plan(
            &input,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &control,
        )
        .err()
        .expect("original owner must refuse");
        assert!(control.refused.load(Ordering::Relaxed));
        assert!(matches!(error,ContractLoweringError::Control(actual) if actual==cause));
    }
}

#[test]
fn values_runs_keep_permuted_columns_nonliteral_sites_and_admitted_backing() {
    use arrow::array::{Array, Int32Array};
    use novarocks_constant_types::ConstantPool;
    let declared = ValueType::new(DataType::Int32, false);
    let control = crate::compiler::SqlCompileControl::unbounded();
    let original = ConstantPool::try_new(
        Arc::new(arrow::datatypes::Field::new(
            "original",
            DataType::Int32,
            false,
        )),
        declared.clone(),
        Int32Array::from(vec![11, 22, 33]).to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        &control,
    )
    .unwrap();
    let mut rows = Vec::new();
    for row in 0..6 {
        let integer = match row {
            1 => TypedExpr {
                kind: ExprKind::Constant(original.value(1).unwrap()),
                value_type: declared.clone(),
            },
            2 => TypedExpr {
                kind: ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(literal_int32(2))),
                value_type: declared.clone(),
            },
            _ => literal_int32(row),
        };
        let text = TypedExpr {
            kind: ExprKind::Literal(if row == 2 {
                LiteralValue::Null
            } else {
                LiteralValue::String(format!("row{row}"))
            }),
            value_type: ValueType::new(DataType::Utf8, row == 2),
        };
        rows.push(vec![integer, text]);
    }
    let plan = finish_for_test(&values(
        vec![
            column(9, "second", DataType::Int32, false),
            column(3, "first", DataType::Utf8, true),
        ],
        rows,
    ))
    .unwrap();
    let fragment = plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let NodeKind::Values { rows } = &fragment.nodes().get(&fragment.root()).unwrap().kind else {
        panic!("expected original Values");
    };
    let mut occurrences = BTreeSet::new();
    for (row, cells) in rows.iter().enumerate() {
        for (column, expression) in cells.iter().enumerate() {
            assert!(
                occurrences.insert(
                    fragment
                        .root_expression(fragment.root(), *expression)
                        .unwrap()
                        .id
                )
            );
            let expression = fragment
                .root_expression(fragment.root(), *expression)
                .unwrap();
            let value = checked_constant_for_test(&plan, expression);
            if column == 0 {
                assert_eq!(
                    value.try_i64().unwrap(),
                    Some(if row == 1 { 22 } else { row as i64 })
                );
                if row == 1 {
                    assert_eq!(value.pool().backing_identity(), original.backing_identity());
                    assert_eq!(value.ordinal(), 1);
                    assert_eq!(value.pool().field_ref().name(), "original");
                } else {
                    assert_ne!(value.pool().backing_identity(), original.backing_identity());
                    assert_eq!(value.ordinal(), if row >= 3 { (row - 3) as u32 } else { 0 });
                }
            } else {
                assert_eq!(value.ordinal(), row as u32);
                let expected = format!("row{row}");
                assert_eq!(
                    value.try_utf8().unwrap(),
                    if row == 2 {
                        None
                    } else {
                        Some(expected.as_str())
                    }
                );
            }
        }
    }
}

#[test]
fn analyzed_integer_literals_freeze_as_exact_constant_references() {
    let catalog = crate::catalog::memory::PlannerMemoryCatalog::default();
    for (literal, carrier, expected) in [
        ("-2147483648", DataType::Int32, i64::from(i32::MIN)),
        ("2147483647", DataType::Int32, i64::from(i32::MAX)),
        ("2147483648", DataType::Int64, i64::from(i32::MAX) + 1),
        ("-9223372036854775808", DataType::Int64, i64::MIN),
    ] {
        let sql = format!("SELECT {literal}");
        let query = &novarocks_sql_parser::parser::parse_query(&sql).unwrap();
        let (resolved, _, _) =
            crate::analyzer::analyze(sql_catalog![Identity], query, &catalog, "default").unwrap();
        let crate::analysis::QueryBody::Select(select) = resolved.body else {
            panic!("select");
        };
        let source = select.projection[0].expr.clone();
        assert_eq!(source.value_type.data_type(), &carrier);
        let plan = finish_for_test(&values(
            vec![column(1, "value", carrier.clone(), false)],
            vec![vec![source]],
        ))
        .unwrap();
        let fragment = plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
        let root = fragment.nodes().get(&fragment.root()).unwrap();
        let NodeKind::Values { rows } = &root.kind else {
            panic!("values");
        };
        let expression = fragment
            .root_expression(fragment.root(), rows[0][0])
            .unwrap();
        assert_eq!(expression.ty, ValueType::new(carrier.clone(), false));
        let constant = checked_constant_for_test(&plan, expression);
        assert_eq!(constant.pool().array().data_type(), &carrier);
        assert_eq!(constant.try_i64().unwrap(), Some(expected));
    }
}

#[test]
fn narrowed_integer_literal_keeps_its_checked_width_without_guessed_source_cast() {
    let output = column(1, "small", DataType::Int32, false);
    let final_plan =
        finish_for_test(&values(vec![output.clone()], vec![vec![literal_int32(7)]])).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Values { rows } = &root.kind else {
        panic!("expected Values root")
    };
    let expression = fragment
        .root_expression(fragment.root(), rows[0][0])
        .unwrap();
    assert_eq!(expression.ty, ValueType::new(DataType::Int32, false));
    assert_eq!(
        checked_constant_for_test(&final_plan, expression)
            .try_i64()
            .unwrap(),
        Some(7)
    );
    assert!(
        matches!(
            finish_for_test(&values(vec![output], vec![vec![literal_int(7)]])),
            Err(ContractLoweringError::ExpressionTypeMismatch { .. })
        ),
        "an Int64 declaration cannot silently acquire the checked Int32 source width"
    );
}
