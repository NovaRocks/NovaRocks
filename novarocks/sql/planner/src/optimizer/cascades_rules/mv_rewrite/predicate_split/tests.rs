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

//! Containment retains the exact private scalar occurrences owed by the query.

use super::*;
use crate::analysis::{BinOp, ExprKind, LiteralValue, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::scalar::{ScalarArena, ScalarId};

use crate::planner::optimizer_bridge::scalar::intern_typed;
use arrow::datatypes::DataType;
use std::collections::HashMap;

// --- expression-construction helpers (file-local, mirror Task 3 tests) ---

fn col(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        is_internal: false,
    }
}

fn col_ref(c: &OutputColumn) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: c.column_id,
            qualifier: None,
            column: c.name.clone(),
        },
        value_type: c.value_type.clone(),
    }
}

fn int_lit(v: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn string_lit(v: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::String(v.to_string())),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
    }
}

fn bin(
    left: TypedExpr,
    op: impl Into<crate::common::binary_operator::TestOperator>,
    right: TypedExpr,
) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

/// The single base column `a` used by every single-column case below.
fn a() -> OutputColumn {
    col(1, "a")
}

/// `a >= v`
fn ge_a(v: i64) -> TypedExpr {
    bin(col_ref(&a()), BinOp::Ge, int_lit(v))
}

/// `a > v`
fn gt_a(v: i64) -> TypedExpr {
    bin(col_ref(&a()), BinOp::Gt, int_lit(v))
}

/// `a != v`
fn ne_a(v: i64) -> TypedExpr {
    bin(col_ref(&a()), BinOp::Ne, int_lit(v))
}

/// The query's same-named `a` resolved in a different, string domain.
fn ge_a_str(v: &str) -> TypedExpr {
    let mut source = col_ref(&a());
    source.value_type = novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, true);
    bin(source, BinOp::Ge, string_lit(v))
}

/// `a LIKE 'pat'`
fn like_a(pat: &str) -> TypedExpr {
    let mut source = col_ref(&a());
    source.value_type = novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, true);
    crate::common::binary_operator::test_predicate(
        novarocks_scalar_types::OperatorFunction::Like,
        vec![source, string_lit(pat)],
    )
}

/// `a BETWEEN lo AND hi`
fn between_a(lo: i64, hi: i64) -> TypedExpr {
    crate::common::binary_operator::test_inclusive_range(col_ref(&a()), int_lit(lo), int_lit(hi))
}

/// Base-name map `{ c1 -> "a" }`, used for BOTH sides in single-column cases.
fn names() -> HashMap<ColumnId, String> {
    let mut m = HashMap::new();
    m.insert(ColumnId(1), "a".to_string());
    m
}

fn check_containment(
    query_conjuncts: &[TypedExpr],
    mv_conjuncts: &[TypedExpr],
    query_base_names: &HashMap<ColumnId, String>,
    mv_base_names: &HashMap<ColumnId, String>,
) -> Option<ContainmentResult> {
    let mut query_arena = ScalarArena::new();
    let query_ids: Vec<ScalarId> = query_conjuncts
        .iter()
        .map(|expr| {
            intern_typed(
                &mut query_arena,
                expr,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap()
        })
        .collect();
    let mut mv_arena = ScalarArena::new();
    let mv_ids: Vec<ScalarId> = mv_conjuncts
        .iter()
        .map(|expr| {
            intern_typed(
                &mut mv_arena,
                expr,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap()
        })
        .collect();
    super::check_ordered_containment(
        &query_ids,
        &query_arena,
        &mv_ids,
        &mv_arena,
        query_base_names,
        mv_base_names,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
}

#[test]
fn all_conjuncts_prove_containment_and_compensation_keeps_order_and_duplicates() {
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, TrinoCastMode};

    let control = crate::optimizer::test_optimizer_control();
    let mut arena = ScalarArena::new();
    let names = HashMap::from([(ColumnId(1), "a".into()), (ColumnId(2), "s".into())]);
    let text = OutputColumn {
        value_type: FunctionValueType::new(DataType::Utf8, true),
        ..col(2, "s")
    };
    let conversion = TypedExpr {
        kind: ExprKind::Cast {
            cast_mode: Some(TrinoCastMode::Explicit),
            expr: novarocks_sql_parser::ast::AstBox::new(col_ref(&text)),
            target: DataType::Int64,
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        },
        value_type: FunctionValueType::new(DataType::Int64, true),
    };
    let guard = intern_typed(&mut arena, &gt_a(0), control).unwrap();
    let tighter = intern_typed(&mut arena, &gt_a(4), control).unwrap();
    let residual = intern_typed(&mut arena, &ne_a(8), control).unwrap();
    let failing =
        intern_typed(&mut arena, &bin(conversion, BinOp::Gt, int_lit(0)), control).unwrap();
    assert!(arena.effects(failing).may_fail());
    assert!(arena.effects(failing).is_deterministic());

    let check = |query: &[ScalarId]| {
        check_ordered_containment(query, &arena, &[guard], &arena, &names, &names, control).unwrap()
    };
    assert_eq!(check(&[failing, guard]).unwrap().compensation, [failing]);
    assert_eq!(
        check(&[failing, guard, failing]).unwrap().compensation,
        [failing, failing]
    );
    assert_eq!(check(&[guard, failing]).unwrap().compensation, [failing]);
    assert_eq!(
        check(&[residual, guard, tighter, failing, guard, failing])
            .unwrap()
            .compensation,
        [residual, guard, tighter, failing, guard, failing],
    );
}

#[test]
fn equal_ranges_need_no_compensation() {
    // MV: a >= 5      query: a >= 5
    let n = names();
    let r = check_containment(&[ge_a(5)], &[ge_a(5)], &n, &n).expect("contained");
    assert!(r.compensation.is_empty());
}

#[test]
fn tighter_query_range_compensates() {
    // MV: a >= 5      query: a >= 10  -> contained, compensation [a >= 10]
    let n = names();
    let r = check_containment(&[ge_a(10)], &[ge_a(5)], &n, &n).expect("contained");
    assert_eq!(r.compensation.len(), 1);
}

#[test]
fn wider_query_range_fails() {
    // MV: a >= 10     query: a >= 5  -> NOT contained
    let n = names();
    assert!(check_containment(&[ge_a(5)], &[ge_a(10)], &n, &n).is_none());
}

#[test]
fn open_closed_boundary_inclusivity() {
    // Exercises the inclusivity arm of interval containment at a shared
    // endpoint (the subtlest part of low_contained/high_contained).
    let n = names();
    // MV `a > 5` excludes 5; query `a >= 5` includes it -> NOT contained.
    assert!(check_containment(&[ge_a(5)], &[gt_a(5)], &n, &n).is_none());
    // MV `a >= 5` includes 5; query `a > 5` excludes it -> contained, and
    // the tighter (exclusive) query bound is re-applied as compensation.
    let r = check_containment(&[gt_a(5)], &[ge_a(5)], &n, &n).expect("contained");
    assert_eq!(r.compensation.len(), 1);
}

#[test]
fn mv_range_can_discard_rows_on_either_side_of_a_required_conversion() {
    let mut n = names();
    n.insert(ColumnId(2), "s".into());
    let text = OutputColumn {
        column_id: ColumnId(2),
        name: "s".into(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, true),
        is_internal: false,
    };
    let checked = bin(
        TypedExpr {
            kind: ExprKind::Cast {
                cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Explicit),
                expr: novarocks_sql_parser::ast::AstBox::new(col_ref(&text)),
                target: DataType::Int64,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            value_type: a().value_type,
        },
        BinOp::Gt,
        int_lit(0),
    );
    let mv = [gt_a(0)];
    assert_eq!(
        check_containment(&[checked.clone(), gt_a(0)], &mv, &n, &n)
            .unwrap()
            .compensation
            .len(),
        1
    );
    let accepted = check_containment(&[gt_a(0), checked], &mv, &n, &n)
        .expect("the same range rejects the row before the conversion");
    assert_eq!(accepted.compensation.len(), 1);
}

#[test]
fn mv_residual_must_appear_in_query() {
    let n = names();
    // MV: a LIKE 'x%'   query: (no like) -> fail
    assert!(check_containment(&[], &[like_a("x%")], &n, &n).is_none());
    // MV: a LIKE 'x%'   query: a LIKE 'x%' AND a >= 5 -> ok, comp [a >= 5]
    let r =
        check_containment(&[like_a("x%"), ge_a(5)], &[like_a("x%")], &n, &n).expect("contained");
    assert_eq!(r.compensation.len(), 1);
}

#[test]
fn ne_is_residual_not_range() {
    let n = names();
    // MV: a != 5    query: a > 5 -> must FAIL (no punctured-interval logic)
    assert!(check_containment(&[gt_a(5)], &[ne_a(5)], &n, &n).is_none());
    // exact match passes
    assert!(check_containment(&[ne_a(5)], &[ne_a(5)], &n, &n).is_some());
}

#[test]
fn between_expands_to_range() {
    let n = names();
    // MV: a BETWEEN 0 AND 100   query: a BETWEEN 10 AND 20 -> contained
    let r =
        check_containment(&[between_a(10, 20)], &[between_a(0, 100)], &n, &n).expect("contained");
    assert_eq!(r.compensation.len(), 1); // the tighter BETWEEN re-applied
}

#[test]
fn varchar_ranges_match_folded_constants_and_declaration_only_casts() {
    for layout in [DataType::Utf8, DataType::Utf8View] {
        check_varchar_ranges(layout);
    }
}

fn check_varchar_ranges(layout: DataType) {
    use novarocks_scalar_types::{
        CharacterType, FunctionValueType, TrinoCastMode, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };

    let unbounded = FunctionValueType::new(layout.clone(), false);
    let mut column = a();
    column.value_type = FunctionValueType::new(layout.clone(), true);
    let storage = ValueTypeStorageLifetime::pure();
    let bounded = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(
            ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 10).unwrap()),
            false,
            storage.clone(),
        )
        .unwrap(),
        ValueLayout::try_new(&layout, storage).unwrap(),
    )
    .unwrap();
    let cast = |text: &str| TypedExpr {
        kind: ExprKind::Cast {
            cast_mode: Some(TrinoCastMode::Implicit),
            expr: novarocks_sql_parser::ast::AstBox::new(TypedExpr {
                kind: ExprKind::Literal(LiteralValue::String(text.into())),
                value_type: bounded.clone(),
            }),
            target: layout.clone(),
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        },
        value_type: unbounded.clone(),
    };
    let folded = |text: &str| TypedExpr {
        kind: ExprKind::Constant(
            crate::constant::admit_syntax_constant(
                &LiteralValue::String(text.into()),
                &unbounded,
                crate::constant::test_constant_policy(),
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
        ),
        value_type: unbounded.clone(),
    };
    let mv = [
        bin(col_ref(&column), BinOp::Ge, cast("2021-08-01")),
        bin(col_ref(&column), BinOp::Lt, cast("2021-09-01")),
    ];
    let query = [
        bin(col_ref(&column), BinOp::Ge, folded("2021-08-01")),
        bin(col_ref(&column), BinOp::Lt, folded("2021-09-01")),
    ];
    let n = names();
    assert!(
        check_containment(&query, &mv, &n, &n)
            .expect("equal VARCHAR ranges")
            .compensation
            .is_empty()
    );
    let between = |upper: &str| {
        crate::common::binary_operator::test_inclusive_range(
            col_ref(&column),
            folded("2021-08-05"),
            folded(upper),
        )
    };
    assert_eq!(
        check_containment(&[between("2021-08-20")], &mv, &n, &n)
            .expect("contained VARCHAR range")
            .compensation
            .len(),
        1
    );
    assert!(check_containment(&[between("2021-09-01")], &mv, &n, &n).is_none());
}

#[test]
fn incomparable_literals_fail_closed() {
    let n = names();
    // MV: a >= 5 (Int)   query: a >= 'x' (String) -> cannot compare -> fail
    assert!(check_containment(&[ge_a_str("x")], &[ge_a(5)], &n, &n).is_none());
}

#[test]
fn membership_containment_matches_the_same_column_in_either_order() {
    use crate::common::binary_operator::test_predicate;
    use novarocks_scalar_types::OperatorFunction;

    let column = col_ref(&a());
    let membership = test_predicate(
        OperatorFunction::InList,
        vec![column.clone(), int_lit(1), int_lit(2)],
    );
    let division = test_predicate(OperatorFunction::Divide, vec![int_lit(10), column]);
    let required = test_predicate(OperatorFunction::GreaterThan, vec![division, int_lit(0)]);
    let mut base = names();
    base.insert(ColumnId(2), "b".into());
    let mv = std::slice::from_ref(&membership);
    for query in [
        [required.clone(), membership.clone()],
        [membership.clone(), required.clone()],
    ] {
        assert_eq!(
            check_containment(&query, mv, &base, &base)
                .unwrap()
                .compensation
                .len(),
            1
        );
    }
    for other in [
        test_predicate(
            OperatorFunction::InList,
            vec![col_ref(&col(2, "b")), int_lit(1), int_lit(2)],
        ),
        test_predicate(
            OperatorFunction::InList,
            vec![col_ref(&a()), int_lit(1), int_lit(3)],
        ),
    ] {
        assert!(check_containment(&[required.clone(), other], mv, &base, &base).is_none());
    }
    assert!(check_containment(&[required], mv, &base, &base).is_none());
}

#[test]
fn volatile_predicates_cannot_be_discarded_or_compensated() {
    use crate::functions::FunctionVolatility::Volatile;
    use novarocks_scalar_types::FunctionValueType;
    let random = TypedExpr {
        kind: ExprKind::FunctionCall {
            binding: crate::analysis::test_function_binding(
                "rand",
                &[],
                DataType::Float64,
                false,
                Volatile,
            ),
            volatility: Volatile,
            name: "rand".into(),
            args: vec![].into(),
            distinct: false,
        },
        value_type: FunctionValueType::new(DataType::Float64, false),
    };
    let query = [TypedExpr {
        kind: ExprKind::IsNull {
            expr: novarocks_sql_parser::ast::AstBox::new(random),
            negated: true,
        },
        value_type: FunctionValueType::new(DataType::Boolean, false),
    }];
    let n = names();
    assert!(check_containment(&query, &[], &n, &n).is_none());
    assert!(check_containment(&query, &query, &n, &n).is_none());
}
