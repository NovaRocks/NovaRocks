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

use super::super::super::fixtures::{column, literal_int, values};
use super::super::*;
use super::fixtures::{checked_constant_for_test, finish_for_test, literal_float, literal_int32};
use novarocks_physical_plan::NodeKind;

#[test]
fn narrowed_integer_literal_uses_its_exact_checked_source_type() {
    let output = column(1, "small", DataType::Int32, false);
    let final_plan = finish_for_test(&values(vec![output], vec![vec![literal_int32(7)]])).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Values { rows } = &root.kind else {
        panic!("expected Values root");
    };
    let expression = fragment
        .root_expression(fragment.root(), rows[0][0])
        .unwrap();
    assert_eq!(expression.ty, ValueType::new(DataType::Int32, false));
    let value = checked_constant_for_test(&final_plan, expression);
    assert_eq!(value.value_type(), &expression.ty);
    assert_eq!(value.try_i64().unwrap(), Some(7));
}

#[test]
fn values_materializes_the_analyzed_common_type_and_nullability() {
    let output = column(1, "number", DataType::Float64, true);
    let final_plan = finish_for_test(&values(
        vec![output],
        vec![vec![literal_int(7)], vec![literal_float(1.5)]],
    ))
    .unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Values { rows } = &root.kind else {
        panic!("expected Values root");
    };
    let first = fragment
        .root_expression(fragment.root(), rows[0][0])
        .unwrap();
    assert_eq!(first.ty, ValueType::new(DataType::Float64, true));
    let ContractExprKind::Cast {
        expr: source,
        target,
        ..
    } = &first.kind
    else {
        panic!("Int64 row requires an actual carrier conversion")
    };
    assert_eq!(target, &DataType::Float64);
    let source = fragment.unit(root.id).unwrap().definition(*source).unwrap();
    assert_eq!(source.ty, ValueType::new(DataType::Int64, false));
    assert_eq!(
        checked_constant_for_test(&final_plan, source)
            .try_i64()
            .unwrap(),
        Some(7)
    );
    let second = fragment
        .root_expression(fragment.root(), rows[1][0])
        .unwrap();
    assert_eq!(second.ty, ValueType::new(DataType::Float64, true));
    let value = checked_constant_for_test(&final_plan, second);
    assert_eq!(value.value_type(), &second.ty);
    assert_eq!(value.try_f64_bits().unwrap(), Some(1.5_f64.to_bits()));
}

/// A NULL cell is typed by its column where it is lowered. Converting a
/// cell already lowered in its own type would replace it with a typed
/// NULL and leave the original definition in the arena, read by no
/// operator, which final validation refuses.
#[test]
fn values_null_cells_take_their_column_type_without_unread_definitions() {
    let untyped_null = || TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Null),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Null, true),
    };
    let narrower_null = TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Null),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
    };
    let text = |value: &str| TypedExpr {
        kind: ExprKind::Literal(LiteralValue::String(value.to_string())),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
    };
    let columns = vec![
        column(1, "a", DataType::Int64, true),
        column(2, "b", DataType::Float64, true),
        column(3, "c", DataType::Utf8, true),
        column(4, "d", DataType::Int64, true),
    ];
    let rows = vec![
        vec![literal_int(1), untyped_null(), text("x"), literal_int(4)],
        vec![
            literal_int(2),
            literal_int(3),
            untyped_null(),
            narrower_null,
        ],
        vec![
            untyped_null(),
            literal_float(4.5),
            text("y"),
            untyped_null(),
        ],
    ];
    let null_cells = [(0, 1), (1, 2), (1, 3), (2, 0), (2, 3)];

    // Finishing runs final validation, which refuses an arena definition
    // no operator root reaches.
    let final_plan = finish_for_test(&values(columns.clone(), rows)).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Values { rows } = &root.kind else {
        panic!("expected Values root");
    };
    for (row, column) in null_cells {
        let expression = fragment
            .root_expression(fragment.root(), rows[row][column])
            .unwrap();
        assert_eq!(
            expression.ty,
            ValueType::new(columns[column].value_type.data_type().clone(), true),
            "row {row} column {column}"
        );
        let value = checked_constant_for_test(&final_plan, expression);
        assert!(
            value
                .is_null_observed(
                    CompilePhase::Validate,
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap()
        );
    }
}
