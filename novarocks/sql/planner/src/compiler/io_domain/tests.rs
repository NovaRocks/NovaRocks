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
use crate::{
    analysis::{BinOp, ExprKind, LiteralValue},
    column_id::ColumnId,
    common::{
        BooleanOp,
        binary_operator::{test_operator, test_predicate},
    },
    compiler::{
        SqlCompileControl,
        completion_predicate::tests::{column_ref, comparison, integer, scan},
    },
};
use arrow::datatypes::DataType;
use novarocks_connector_types::ConnectorValue;
use novarocks_scalar_types::{FunctionValueType, OperatorFunction};
use novarocks_sql_parser::ast::AstBox;
use serde_json::json;

fn project(
    scan: &PlanScanNode,
    filters: &[&TypedExpr],
    reader: Option<&[TypedExpr]>,
) -> Result<IoConstraint> {
    scan_constraint(
        scan,
        filters,
        reader,
        &ScalarEffectQuery {
            functions: Some(sql_catalog![Numeric, Text, Value]),
            control: &SqlCompileControl::unbounded(),
        },
    )
}

fn cmp(op: BinOp, value: i64) -> TypedExpr {
    comparison(op, column_ref(), integer(value))
}

fn is_null(negated: bool) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::IsNull {
            expr: AstBox::new(column_ref()),
            negated,
        },
        value_type: FunctionValueType::new(DataType::Boolean, false),
    }
}

fn bigint(mut value: TypedExpr) -> TypedExpr {
    value.value_type = FunctionValueType::new(DataType::Int64, false);
    value
}

fn orders() -> PlanScanNode {
    let mut t = scan(vec![]);
    t.columns[0].value_type = bigint(column_ref()).value_type;
    t.table.columns[0].data_type = DataType::Int64;
    t
}

#[test]
fn scan_and_unoffered_adjacent_filter_form_one_range() {
    let mut t = orders();
    let lower = comparison(BinOp::Ge, bigint(column_ref()), bigint(integer(100)));
    let upper = comparison(BinOp::Gt, bigint(integer(200)), bigint(column_ref()));
    let separate = project(&t, &[&lower, &upper], None).unwrap();
    t.predicates.push(lower);
    let merged = project(&t, &[&upper], None).unwrap();
    assert_eq!(separate, merged);
    assert_eq!(merged.columns(), ["k"]);
    assert_eq!(
        serde_json::to_value(merged).unwrap(),
        json!({
            "none":false,
            "columnConstraints":[{"columnName":"k","type":"bigint","domain":{
                "nullsAllowed":false,
                "ranges":[{"low":{"bound":"EXACTLY","value":"100"},"high":{"bound":"BELOW","value":"200"}}]
            }}]
        })
    );
}

#[test]
fn empty_unrestricted_and_null_domains_remain_distinct() {
    let t = scan(vec![]);
    let get =
        |filters: &[&TypedExpr]| serde_json::to_value(project(&t, filters, None).unwrap()).unwrap();
    assert_eq!(get(&[]), json!({"none":false,"columnConstraints":[]}));
    assert_eq!(
        get(&[&cmp(BinOp::Ge, 100), &cmp(BinOp::Lt, 100)]),
        json!({"none":true,"columnConstraints":[]})
    );
    assert_eq!(
        get(&[&is_null(false)])["columnConstraints"][0]["domain"],
        json!({"nullsAllowed":true,"ranges":[]})
    );
    assert_eq!(
        get(&[&is_null(true)])["columnConstraints"][0]["domain"],
        json!({
            "nullsAllowed":false,"ranges":[{"low":{"bound":"ABOVE"},"high":{"bound":"BELOW"}}]
        })
    );
    assert!(
        project(&t, &[&is_null(true), &is_null(false)], None)
            .unwrap()
            .none
    );
}

fn odd_points(count: i64) -> TypedExpr {
    test_predicate(
        OperatorFunction::InList,
        std::iter::once(bigint(column_ref()))
            .chain((0..count).rev().map(|i| bigint(integer(2 * i + 1))))
            .collect(),
    )
}

#[test]
fn compact_after_intersection_even_beyond_connector_capacity() {
    let t = orders();
    let ranges = |filters: &[&TypedExpr]| {
        let io = project(&t, filters, None).unwrap();
        io.column_constraints
            .into_iter()
            .next()
            .unwrap()
            .domain
            .ranges
    };
    assert_eq!(ranges(&[&odd_points(32)]).len(), 32);
    let span = ranges(&[&odd_points(33)]);
    assert_eq!(span.len(), 1);
    assert_eq!(span[0].low.value.as_deref(), Some("1"));
    assert_eq!(span[0].high.value.as_deref(), Some("65"));
    let short = comparison(BinOp::Le, bigint(column_ref()), bigint(integer(3)));
    for count in [33, 4097] {
        let points = odd_points(count);
        let selected = ranges(&[&points, &short]);
        assert_eq!(selected, ranges(&[&odd_points(2)]));
        assert_eq!(selected, ranges(&[&short, &points]));
    }
}

#[test]
fn equality_only_compaction_preserves_null_membership() {
    let domain = ranges::Domain {
        nulls: true,
        ranges: (0..33)
            .map(|i| ranges::Interval::point(ConnectorValue::Integer(i)))
            .collect(),
    };
    assert_eq!(&*domain.simplified(false), &[ranges::Interval::ALL]);
    assert!(domain.nulls);
}

#[test]
fn unknown_branches_do_not_hide_independent_conjuncts_or_restrict_disjunctions() {
    let t = scan(vec![]);
    let unknown = comparison(BinOp::Gt, column_ref(), column_ref());
    let filter = |op| {
        test_operator(
            op,
            unknown.clone(),
            cmp(BinOp::Eq, 1),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        )
    };
    assert_eq!(
        project(&t, &[&filter(BooleanOp::And)], None).unwrap(),
        project(&t, &[&cmp(BinOp::Eq, 1)], None).unwrap()
    );
    assert_eq!(
        project(&t, &[&filter(BooleanOp::Or)], None).unwrap(),
        IoConstraint::default()
    );
    let both = test_operator(
        BooleanOp::Or,
        is_null(false),
        cmp(BinOp::Eq, 1),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let io = project(&t, &[&both], None).unwrap();
    assert!(io.column_constraints[0].domain.nulls_allowed);
    assert_eq!(io.column_constraints[0].domain.ranges.len(), 1);
}

#[test]
fn policy_bounds_require_independent_evidence_on_the_exact_column_or_an_equal_join_key() {
    let t = scan(vec![cmp(BinOp::Eq, 5)]);
    let mut other = column_ref();
    let ExprKind::ColumnRef { column_id, .. } = &mut other.kind else {
        unreachable!()
    };
    *column_id = ColumnId(2);
    let join = comparison(BinOp::Eq, column_ref(), other.clone());
    let opposite = comparison(BinOp::Eq, other, integer(5));
    let denied = Err(visibility::denied());
    assert_eq!(project(&t, &[], Some(&[])), denied);
    assert_eq!(project(&t, &[], Some(std::slice::from_ref(&join))), denied);
    assert_eq!(
        project(&t, &[], Some(std::slice::from_ref(&opposite))),
        denied
    );
    assert_eq!(project(&t, &[], Some(&[cmp(BinOp::Ge, 5)])), denied);
    let expected = project(&t, &[], None).unwrap();
    assert_eq!(
        project(&t, &[], Some(&[cmp(BinOp::Eq, 5)])).unwrap(),
        expected
    );
    assert_eq!(project(&t, &[], Some(&[join, opposite])).unwrap(), expected);
}

#[test]
fn exact_endpoint_spelling_preserves_decimal_scale_and_timestamp_zone() {
    let ty = FunctionValueType::new(DataType::Decimal128(12, 2), false);
    let decimal = TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Decimal("-12.30".into())),
        value_type: ty.clone(),
    };
    let control = SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let Some(endpoints::Endpoint::Value(v)) = endpoints::read(
        &decimal,
        novarocks_connector_types::ConnectorValueType::Decimal {
            precision: 12,
            scale: 2,
        },
        None,
        &mut work,
    )
    .unwrap() else {
        panic!("decimal endpoint")
    };
    assert_eq!(endpoints::render(&v, &ty).unwrap(), "-12.30");
    let timestamp = "2026-01-02 03:04:05.123456789012 Asia/Shanghai";
    let parsed = novarocks_functions::temporal_value::parse_timestamp_literal(timestamp).unwrap();
    let value = ConnectorValue::Temporal {
        data_type: parsed.ty,
        value: parsed.value,
    };
    let ty = FunctionValueType::try_from_typed_binding(
        crate::execution_value_type::execution_value_type_from_declaration(
            &novarocks_catalog_types::schema::SqlType::Temporal(parsed.ty),
            &parsed.ty.carrier(),
            false,
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(endpoints::render(&value, &ty).unwrap(), timestamp);
    work.finish().unwrap();
}
