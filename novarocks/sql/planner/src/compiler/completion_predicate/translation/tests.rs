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

//! White-box checks for original-position precision, lexical bindings and
//! representability before a connector can answer a negotiation request.

use std::sync::atomic::{AtomicU32, Ordering as AtomicOrdering};

use novarocks_scalar_types::{
    CompileControlError, CompilePhase, DecimalOverflowPolicy, FunctionValueType,
    MAX_UNOBSERVED_COMPILE_WORK, PureCompileControl,
};
use novarocks_sql_parser::ast::AstBox;

use super::super::tests::{column, column_ref, columns, comparison, integer, scan};
use super::*;
use crate::common::binary_operator::{test_operator, test_predicate};
use crate::compiler::SqlCompileControl;
use Bound::{Exclusive, Inclusive, Unbounded};
use ConnectorValue::Integer;
use novarocks_scalar_types::OperatorFunction;

const VALUES: [Option<i32>; 7] = [None, Some(0), Some(1), Some(2), Some(3), Some(4), Some(6)];

fn input(id: u32) -> TypedExpr {
    let mut expr = column_ref();
    expr.value_type = expr.value_type.with_nullable(true).unwrap();
    let ExprKind::ColumnRef { column_id, .. } = &mut expr.kind else {
        unreachable!()
    };
    *column_id = ColumnId(id);
    expr
}

fn d() -> TypedExpr {
    input(1)
}
fn q() -> TypedExpr {
    input(2)
}

fn connective(op: BooleanOp, a: TypedExpr, b: TypedExpr) -> TypedExpr {
    test_operator(op, a, b, DecimalOverflowPolicy::OutputNull)
}

fn and(a: TypedExpr, b: TypedExpr) -> TypedExpr {
    connective(BooleanOp::And, a, b)
}
fn or(a: TypedExpr, b: TypedExpr) -> TypedExpr {
    connective(BooleanOp::Or, a, b)
}
fn not(a: TypedExpr) -> TypedExpr {
    test_predicate(OperatorFunction::BooleanNot, vec![a])
}
fn eq(a: TypedExpr, n: i64) -> TypedExpr {
    comparison(BinOp::Eq, a, integer(n))
}
fn is_null(a: TypedExpr, negated: bool) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::IsNull {
            expr: AstBox::new(a),
            negated,
        },
        value_type: FunctionValueType::new(DataType::Boolean, false),
    }
}

fn null() -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Null),
        value_type: FunctionValueType::new(DataType::Int32, true),
    }
}

fn membership(values: impl IntoIterator<Item = TypedExpr>) -> TypedExpr {
    test_predicate(
        OperatorFunction::InList,
        std::iter::once(d()).chain(values).collect(),
    )
}

fn translate(expr: &TypedExpr, work: &mut CompileCheckpoints<'_>) -> Translation<Extraction> {
    let mut scan = scan(Vec::new());
    scan.columns = [1, 2]
        .map(|id| crate::analysis::OutputColumn {
            column_id: ColumnId(id),
            value_type: input(id).value_type,
            ..column()
        })
        .into();
    let mut columns = columns();
    columns.insert(
        ColumnId(2),
        ConnectorPredicateColumn {
            ordinal: 1,
            value_type: ConnectorValueType::Integer,
        },
    );
    translate_connector(&scan, &columns, expr, work)
}

fn run(expr: &TypedExpr) -> TranslationOutcome<Extraction> {
    let control = SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let result = translate(expr, &mut work).unwrap();
    work.finish().unwrap();
    result
}

fn extract(expr: &TypedExpr) -> Extraction {
    let Translated(result) = run(expr) else {
        panic!("unexpected capacity refusal")
    };
    result
}

type Intervals = Vec<(Bound, Bound)>;
type Column = (u32, bool, Intervals);
enum Shape {
    All,
    Empty,
    Columns(Vec<Column>),
}
use Shape::{All, Columns, Empty};

fn point(value: i32) -> (Bound, Bound) {
    (Inclusive(Integer(value)), Inclusive(Integer(value)))
}

fn except(value: i32) -> Intervals {
    vec![
        (Unbounded, Exclusive(Integer(value))),
        (Exclusive(Integer(value)), Unbounded),
    ]
}

fn only_d(ranges: Intervals) -> Shape {
    Columns(vec![(0, false, ranges)])
}

fn check_shape(result: &Extraction, shape: Shape, exact: bool) {
    assert_eq!(result.exact, exact, "{result:?}");
    match shape {
        All => assert!(result.summary.is_all(), "{result:?}"),
        Empty => assert!(result.summary.is_none(), "{result:?}"),
        Columns(columns) => {
            assert_eq!(
                result.summary.columns().count(),
                columns.len(),
                "{result:?}"
            );
            for (column, nullable, bounds) in columns {
                let domain = result.summary.domain_for(&column).unwrap();
                assert_eq!(domain.null_allowed(), nullable);
                assert_eq!(domain.value_type(), ConnectorValueType::Integer);
                let actual = domain
                    .values()
                    .ranges()
                    .iter()
                    .map(|r| (r.low().clone(), r.high().clone()))
                    .collect::<Vec<_>>();
                assert_eq!(actual, bounds);
            }
        }
    }
}

fn admits(result: &Extraction, d: Option<i32>, q: Option<i32>) -> bool {
    result.summary.domains().is_some_and(|columns| {
        columns
            .iter()
            .all(|(id, domain)| match [d, q][*id as usize] {
                Some(n) => domain.values().contains_value(&Integer(n)).unwrap(),
                None => domain.null_allowed(),
            })
    })
}

fn check_pair(
    expr: TypedExpr,
    positive: (Shape, bool),
    negative: (Shape, bool),
    truth: impl Fn(Option<i32>, Option<i32>) -> Option<bool>,
) {
    for (negated, (shape, exact)) in [(false, positive), (true, negative)] {
        let result = if negated {
            extract(&not(expr.clone()))
        } else {
            extract(&expr)
        };
        check_shape(&result, shape, exact);
        for d in VALUES {
            for q in VALUES {
                let expected = truth(d, q).map(|value| value != negated);
                let admitted = admits(&result, d, q);
                if exact || expected == Some(true) {
                    assert_eq!(
                        admitted,
                        expected == Some(true),
                        "d={d:?}, q={q:?}, negated={negated}, truth={expected:?}"
                    );
                }
            }
        }
    }
}

fn sql_and(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

fn sql_or(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

#[test]
fn between_expansions_in_both_directions_keep_open_complements_and_unknowns() {
    for op in [
        BooleanOp::And,
        BooleanOp::ExpandedConjunction,
        BooleanOp::ExpandedNegatedConjunction,
    ] {
        let expr = connective(
            op,
            comparison(BinOp::Le, integer(1), d()),
            comparison(BinOp::Le, d(), integer(3)),
        );
        let nested = TypedExpr {
            value_type: expr.value_type.clone(),
            kind: ExprKind::Nested(AstBox::new(expr)),
        };
        assert!(!exact_atom(&nested));
        for predicate in [nested.clone(), not(not(nested))] {
            check_pair(
                predicate,
                (
                    only_d(vec![(Inclusive(Integer(1)), Inclusive(Integer(3)))]),
                    true,
                ),
                (
                    only_d(vec![
                        (Unbounded, Exclusive(Integer(1))),
                        (Exclusive(Integer(3)), Unbounded),
                    ]),
                    true,
                ),
                |d, _| d.map(|n| (1..=3).contains(&n)),
            );
        }
    }
    check_pair(
        and(
            comparison(BinOp::Ge, d(), null()),
            comparison(BinOp::Le, d(), integer(3)),
        ),
        (only_d(vec![(Unbounded, Inclusive(Integer(3)))]), false),
        (All, false),
        |d, _| sql_and(None, d.map(|n| n <= 3)),
    );
}

#[test]
fn discrete_and_null_atoms_use_sql_complements() {
    for expr in [
        or(eq(d(), 1), eq(d(), 3)),
        membership([integer(3), integer(1), integer(1)]),
    ] {
        check_pair(
            expr,
            (only_d(vec![point(1), point(3)]), true),
            (
                only_d(vec![
                    (Unbounded, Exclusive(Integer(1))),
                    (Exclusive(Integer(1)), Exclusive(Integer(3))),
                    (Exclusive(Integer(3)), Unbounded),
                ]),
                true,
            ),
            |d, _| d.map(|n| n == 1 || n == 3),
        );
    }
    check_pair(
        membership([integer(1), null()]),
        (All, false),
        (All, false),
        |d, _| sql_or(d.map(|n| n == 1), None),
    );
    for negated in [false, true] {
        let nulls = || Columns(vec![(0, true, vec![])]);
        let non_null = || only_d(vec![(Unbounded, Unbounded)]);
        check_pair(
            is_null(d(), negated),
            (if negated { non_null() } else { nulls() }, true),
            (if negated { nulls() } else { non_null() }, true),
            |d, _| Some(d.is_none() != negated),
        );
    }
    check_pair(
        or(is_null(d(), false), comparison(BinOp::Gt, d(), integer(5))),
        (
            Columns(vec![(0, true, vec![(Exclusive(Integer(5)), Unbounded)])]),
            true,
        ),
        (only_d(vec![(Unbounded, Inclusive(Integer(5)))]), true),
        |d, _| sql_or(Some(d.is_none()), d.map(|n| n > 5)),
    );
    check_pair(
        or(is_null(d(), false), is_null(d(), true)),
        (All, true),
        (Empty, true),
        |_, _| Some(true),
    );
}

#[test]
fn disjunction_proof_accounts_for_lost_correlations_unknowns_and_empty_branches() {
    check_pair(
        or(eq(d(), 1), eq(q(), 2)),
        (All, false),
        (
            Columns(vec![(0, false, except(1)), (1, false, except(2))]),
            true,
        ),
        |d, q| sql_or(d.map(|n| n == 1), q.map(|n| n == 2)),
    );
    let correlated = or(and(eq(d(), 1), eq(q(), 2)), and(eq(d(), 3), eq(q(), 4)));
    assert!(admits(&extract(&correlated), Some(1), Some(4)));
    check_pair(
        correlated,
        (
            Columns(vec![
                (0, false, vec![point(1), point(3)]),
                (1, false, vec![point(2), point(4)]),
            ]),
            false,
        ),
        (All, false),
        |d, q| {
            sql_or(
                sql_and(d.map(|n| n == 1), q.map(|n| n == 2)),
                sql_and(d.map(|n| n == 3), q.map(|n| n == 4)),
            )
        },
    );
    check_pair(
        or(and(eq(d(), 1), eq(q(), 2)), eq(d(), 3)),
        (only_d(vec![point(1), point(3)]), false),
        (only_d(except(3)), false),
        |d, q| {
            sql_or(
                sql_and(d.map(|n| n == 1), q.map(|n| n == 2)),
                d.map(|n| n == 3),
            )
        },
    );
    let contradiction = and(eq(d(), 1), eq(d(), 2));
    check_pair(
        contradiction.clone(),
        (Empty, true),
        (only_d(vec![(Unbounded, Unbounded)]), true),
        |d, _| d.map(|_| false),
    );
    check_pair(
        or(contradiction.clone(), eq(d(), 3)),
        (only_d(vec![point(3)]), true),
        (only_d(except(3)), true),
        |d, _| d.map(|n| n == 3),
    );
    let unknown = comparison(
        BinOp::Gt,
        comparison(BinOp::Div, integer(100), q()),
        integer(1),
    );
    check_shape(
        &extract(&and(contradiction.clone(), unknown.clone())),
        Empty,
        false,
    );
    check_shape(
        &extract(&or(and(contradiction, unknown.clone()), eq(d(), 1))),
        only_d(vec![point(1)]),
        false,
    );
    check_shape(&extract(&or(eq(d(), 1), unknown.clone())), All, false);
    check_shape(
        &extract(&and(unknown, comparison(BinOp::Lt, d(), integer(3)))),
        only_d(vec![(Unbounded, Exclusive(Integer(3)))]),
        false,
    );
}

fn local(id: u32, source: &TypedExpr) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::LocalValue(LocalBindingId(id)),
        value_type: source.value_type.clone(),
    }
}

fn bind(id: u32, init: TypedExpr, body: TypedExpr) -> TypedExpr {
    TypedExpr {
        value_type: body.value_type.clone(),
        kind: ExprKind::Let {
            binding: LocalBindingId(id),
            initializer: AstBox::new(init),
            body: AstBox::new(body),
        },
    }
}

#[test]
fn let_references_use_the_initializer_environment_at_roots_and_inside_atoms() {
    let predicate = comparison(BinOp::Ge, local(2, &d()), local(3, &integer(1)));
    let expr = bind(
        1,
        d(),
        bind(
            2,
            local(1, &d()),
            bind(
                1,
                q(),
                bind(
                    3,
                    integer(1),
                    bind(4, predicate.clone(), local(4, &predicate)),
                ),
            ),
        ),
    );
    assert!(!exact_atom(&expr));
    check_pair(
        expr,
        (only_d(vec![(Inclusive(Integer(1)), Unbounded)]), true),
        (only_d(vec![(Unbounded, Exclusive(Integer(1)))]), true),
        |d, _| d.map(|n| n >= 1),
    );
    check_shape(&extract(&eq(local(9, &d()), 1)), All, false);
    check_pair(
        bind(1, d(), bind(1, local(1, &d()), eq(local(1, &d()), -1))),
        (only_d(vec![point(-1)]), true),
        (only_d(except(-1)), true),
        |d, _| d.map(|n| n == -1),
    );
}

#[test]
fn signed_widening_and_boolean_points_have_exact_non_null_complements() {
    use novarocks_scalar_types::TrinoCastMode;
    let small = TypedExpr {
        value_type: FunctionValueType::new(DataType::Int16, false),
        ..integer(-2)
    };
    let widened = TypedExpr {
        kind: ExprKind::Cast {
            expr: AstBox::new(small),
            target: DataType::Int32,
            cast_mode: Some(TrinoCastMode::Explicit),
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        },
        value_type: integer(-2).value_type,
    };
    let expr = comparison(BinOp::Eq, widened, d());
    assert!(!exact_atom(&expr));
    check_pair(
        expr,
        (only_d(vec![point(-2)]), true),
        (only_d(except(-2)), true),
        |d, _| d.map(|n| n == -2),
    );

    let mut scan = scan(Vec::new());
    let mut columns = columns();
    columns.get_mut(&ColumnId(1)).unwrap().value_type = ConnectorValueType::Boolean;
    let mut probe = d();
    probe.value_type = FunctionValueType::new(DataType::Boolean, true);
    scan.columns[0].value_type = probe.value_type.clone();
    let boolean = |value| TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Bool(value)),
        value_type: FunctionValueType::new(DataType::Boolean, false),
    };
    let control = SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let mut check = |expr: TypedExpr| {
        let Translated(result) = translate_connector(&scan, &columns, &expr, &mut work).unwrap()
        else {
            panic!("boolean points fit")
        };
        result
    };
    for expr in [
        not(comparison(BinOp::Eq, probe.clone(), boolean(true))),
        not(test_predicate(
            OperatorFunction::InList,
            vec![probe.clone(), boolean(true), boolean(true)],
        )),
    ] {
        let result = check(expr);
        assert!(result.exact);
        assert_eq!(
            result.summary.domain_for(&0),
            Some(&Domain::single_value(ConnectorValue::Boolean(false)).unwrap())
        );
    }
    let both = check(not(test_predicate(
        OperatorFunction::InList,
        vec![probe.clone(), boolean(false), boolean(true)],
    )));
    check_shape(&both, Empty, true);
    check_shape(&check(probe), All, false);
    work.finish().unwrap();
}

#[test]
fn approximate_leaf_negation_and_compiler_refusal_do_not_become_exact() {
    let control = SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let approximate = || AtomDomain {
        column: 0,
        domain: Domain::not_null(ConnectorValueType::Integer),
        exact_true_set: false,
        null_check: false,
    };
    let Translated(positive) = approximate().extract(false, &mut work).unwrap() else {
        unreachable!()
    };
    check_shape(&positive, only_d(vec![(Unbounded, Unbounded)]), false);
    let Translated(negative) = approximate().extract(true, &mut work).unwrap() else {
        unreachable!()
    };
    check_shape(&negative, All, false);
    let a = tuple(0, Domain::not_null(ConnectorValueType::Integer));
    let b = tuple(0, Domain::not_null(ConnectorValueType::BigInt));
    assert!(matches!(
        checked_intersect(&a, &b, &mut work),
        Err(SqlCompileError::CompilationSource(_))
    ));
    work.finish().unwrap();
}

fn tuple(id: u32, domain: Domain) -> TupleDomain<u32> {
    TupleDomain::with_column_domains(BTreeMap::from([(id, domain)])).unwrap()
}

fn points(numbers: impl IntoIterator<Item = i32>) -> Domain {
    Domain::new(
        ValueSet::of_values(
            ConnectorValueType::Integer,
            numbers.into_iter().map(Integer).collect(),
        )
        .unwrap(),
        false,
    )
}

#[test]
fn range_preflight_counts_outputs_and_preserves_the_spi_empty_shortcut() {
    let control = SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let limit = i32::try_from(MAX_VALUE_SET_RANGES).unwrap();
    let full = points(0..limit);
    let tile = tuple(0, full.clone());
    let Translated(merged) = checked_union(&full, &full, &mut work).unwrap() else {
        panic!("duplicate points fit")
    };
    assert_eq!(merged, full);
    let Translated(overlap) = checked_intersect(&tile, &tile, &mut work).unwrap() else {
        panic!("same set fits")
    };
    assert_eq!(overlap, tile);
    assert!(matches!(
        checked_union(&full, &points([limit]), &mut work),
        Ok(Capacity)
    ));
    let Translated(complement) = complement_non_null(points(1..limit).values(), &mut work).unwrap()
    else {
        panic!("4095 points leave 4096 gaps")
    };
    assert_eq!(complement.ranges().len(), MAX_VALUE_SET_RANGES);
    assert!(matches!(
        complement_non_null(full.values(), &mut work),
        Ok(Capacity)
    ));
    let gaps = tuple(0, Domain::new(complement, false));
    let Translated(result) = checked_intersect(&gaps, &gaps, &mut work).unwrap() else {
        panic!("same gaps fit")
    };
    assert_eq!(result, gaps);
    let columns = u32::try_from(MAX_TUPLE_DOMAIN_COLUMNS).unwrap();
    let many =
        |n| TupleDomain::with_column_domains((0..n).map(|i| (i, points([1]))).collect()).unwrap();
    let extra = tuple(columns, points([2]));
    let Translated(at_limit) = checked_intersect(&many(columns - 1), &extra, &mut work).unwrap()
    else {
        panic!("at column capacity")
    };
    assert_eq!(at_limit.columns().count(), MAX_TUPLE_DOMAIN_COLUMNS);
    let full = many(columns);
    assert!(matches!(
        checked_intersect(&full, &extra, &mut work),
        Ok(Capacity)
    ));
    let contradiction = TupleDomain::with_column_domains(BTreeMap::from([
        (0, points([2])),
        (columns, points([2])),
    ]))
    .unwrap();
    let Translated(empty) = checked_intersect(&full, &contradiction, &mut work).unwrap() else {
        panic!("empty comes first")
    };
    assert!(empty.is_none());
    work.finish().unwrap();
}

#[test]
fn membership_limits_apply_before_deduplication_and_after_complement() {
    let limit = MAX_VALUE_SET_DISCRETE_VALUES;
    for size in [limit - 1, limit, limit + 1] {
        let repeated = membership(std::iter::repeat_with(|| integer(1)).take(size));
        if size <= limit {
            check_shape(&extract(&repeated), only_d(vec![point(1)]), true);
            check_shape(&extract(&not(repeated)), only_d(except(1)), true);
        } else {
            assert!(matches!(run(&and(eq(q(), 2), repeated)), Capacity));
        }
    }
    let distinct = membership((0..limit as i64).map(integer));
    assert_eq!(
        extract(&distinct)
            .summary
            .domain_for(&0)
            .unwrap()
            .values()
            .ranges()
            .len(),
        limit
    );
    assert!(matches!(run(&not(distinct)), Capacity));
    let excluded = |first: i64, n: i64| not(membership((0..n).map(|i| integer(2 * i + first))));
    let evens = excluded(2, 2048);
    let exact = extract(&and(evens.clone(), excluded(1, 2047)));
    assert!(exact.exact);
    assert_eq!(
        exact
            .summary
            .domain_for(&0)
            .unwrap()
            .values()
            .ranges()
            .len(),
        4096
    );
    assert!(matches!(run(&and(evens, excluded(1, 2048))), Capacity));
}

#[test]
fn endpoint_capacity_is_separate_from_an_unknown_literal() {
    let control = SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let mut text = d();
    text.value_type = FunctionValueType::new(DataType::Utf8, true);
    let mut scan = scan(Vec::new());
    scan.columns[0].value_type = text.value_type.clone();
    let mut columns = columns();
    columns.get_mut(&ColumnId(1)).unwrap().value_type = ConnectorValueType::Varchar;
    for n in [
        MAX_CONNECTOR_VALUE_BYTES - 1,
        MAX_CONNECTOR_VALUE_BYTES,
        MAX_CONNECTOR_VALUE_BYTES + 1,
    ] {
        let expr = comparison(
            BinOp::Eq,
            text.clone(),
            TypedExpr {
                kind: ExprKind::Literal(LiteralValue::String("x".repeat(n))),
                value_type: FunctionValueType::new(DataType::Utf8, false),
            },
        );
        match translate_connector(&scan, &columns, &expr, &mut work).unwrap() {
            Capacity => assert!(n > MAX_CONNECTOR_VALUE_BYTES),
            Translated(result) => {
                assert!(n <= MAX_CONNECTOR_VALUE_BYTES && result.exact);
                let bound = result.summary.domain_for(&0).unwrap().values().ranges()[0]
                    .single_value()
                    .unwrap();
                assert_eq!(bound.payload_bytes(), n);
            }
        }
    }
    work.finish().unwrap();
}

#[derive(Default)]
struct Observation {
    units: AtomicU32,
    stop: Option<CompileControlError>,
}

impl PureCompileControl for Observation {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        self.units.fetch_add(units, AtomicOrdering::Relaxed);
        if units > 0
            && let Some(error) = &self.stop
        {
            return Err(error.clone());
        }
        Ok(())
    }
}

fn balanced(mut terms: Vec<TypedExpr>) -> TypedExpr {
    while terms.len() > 1 {
        let mut iter = terms.into_iter();
        let mut next = Vec::new();
        while let Some(left) = iter.next() {
            next.push(match iter.next() {
                Some(right) => or(left, right),
                None => left,
            });
        }
        terms = next;
    }
    terms.pop().unwrap()
}

#[test]
fn effective_or_work_is_shape_independent_and_honors_original_control() {
    let n = i64::from(MAX_UNOBSERVED_COMPILE_WORK) + 1;
    let terms = || (0..n).map(|i| eq(d(), i));
    let forms = [
        terms().reduce(or).unwrap(),
        terms().rev().reduce(|right, left| or(left, right)).unwrap(),
        balanced(terms().collect()),
    ];
    let mut observed = Vec::new();
    for expr in &forms {
        let control = Observation::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let Translated(result) = translate(expr, &mut work).unwrap() else {
            panic!("long OR fits")
        };
        work.finish().unwrap();
        assert!(result.exact);
        assert_eq!(
            result
                .summary
                .domain_for(&0)
                .unwrap()
                .values()
                .ranges()
                .len(),
            n as usize
        );
        observed.push(control.units.load(AtomicOrdering::Relaxed));
    }
    assert!(observed[0] > 0 && observed.windows(2).all(|pair| pair[0] == pair[1]));
    let repeated = balanced((0..n).map(|_| eq(d(), 1)).collect());
    check_shape(&extract(&repeated), only_d(vec![point(1)]), true);
    let negated_and = not((0..n)
        .map(|i| comparison(BinOp::Ne, d(), integer(i)))
        .reduce(and)
        .unwrap());
    assert_eq!(extract(&negated_and).summary, extract(&forms[0]).summary);
    let unknown = comparison(
        BinOp::Gt,
        comparison(BinOp::Div, integer(100), q()),
        integer(1),
    );
    check_shape(&extract(&or(repeated, unknown)), All, false);
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = Observation {
            stop: Some(error.clone()),
            ..Observation::default()
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        assert_eq!(
            translate(&forms[0], &mut work).unwrap_err(),
            SqlCompileError::from(error.clone())
        );
        assert_eq!(work.finish(), Err(error));
        assert_eq!(
            control.units.load(AtomicOrdering::Relaxed),
            MAX_UNOBSERVED_COMPILE_WORK
        );
    }
}

#[test]
fn temporal_widening_keeps_the_selected_cast_and_promotes_exact_bounds_before_combining() {
    let catalog = crate::catalog::memory::PlannerMemoryCatalog::default();
    let query = novarocks_sql_parser::parser::parse_query(
        "SELECT ts, CAST(ts AS timestamp(9)), CAST(ts AS timestamp(3)), \
         TIMESTAMP '1970-01-01 00:00:00.000001', TIMESTAMP '1970-01-01 00:00:00.000001001', TRY_CAST(ts AS timestamp(9)) \
         FROM (VALUES TIMESTAMP '1970-01-01 00:00:00.000000', CAST(NULL AS timestamp(6))) AS t(ts)",
    )
    .unwrap();
    let (resolved, _, _) =
        crate::analyzer::analyze(sql_catalog![Value, Conversion], &query, &catalog, "default")
            .unwrap();
    let crate::analysis::QueryBody::Select(select) = resolved.body else {
        panic!("expected a projection");
    };
    let expr = |index: usize| select.projection[index].expr.clone();
    let column = expr(0);
    let ExprKind::ColumnRef { column_id, .. } = &column.kind else {
        panic!("expected the original column");
    };
    let mut scan = scan(Vec::new());
    scan.columns[0].column_id = *column_id;
    scan.columns[0].value_type = column.value_type.clone();
    let columns = BTreeMap::from([(
        *column_id,
        ConnectorPredicateColumn {
            ordinal: 0,
            value_type: ConnectorValueType::Temporal(TemporalType::Timestamp(
                TemporalPrecision::MICROSECONDS,
            )),
        },
    )]);
    assert!(lower_column(&scan, &columns, &expr(2), None).is_none());

    assert!(expr(0).value_type.nullable());
    assert_eq!(expr(1).value_type, expr(5).value_type);
    for (index, purpose) in [
        (
            1,
            novarocks_functions::value_conversion::Conversion::TemporalWiden,
        ),
        (
            2,
            novarocks_functions::value_conversion::Conversion::Temporal,
        ),
        (
            5,
            novarocks_functions::value_conversion::Conversion::TryTemporal,
        ),
    ] {
        let projected = expr(index);
        let ExprKind::FunctionCall { binding, args, .. } = &projected.kind else {
            panic!("expected an installed temporal conversion");
        };
        assert_eq!(args[0].value_type, column.value_type);
        assert_eq!(
            binding.selected.overload,
            novarocks_functions::authoring::ExactPattern::Conversion(purpose)
                .identity()
                .unwrap()
        );
        assert_eq!(
            lower_column(&scan, &columns, &projected, None).is_some(),
            index == 1
        );
    }
    let lower = comparison(BinOp::Ge, column, expr(3));
    let upper = comparison(BinOp::Lt, expr(1), expr(4));
    assert!(!exact_atom(&upper));
    let control = SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let Translated(result) =
        translate_connector(&scan, &columns, &and(lower, upper), &mut work).unwrap()
    else {
        panic!("two temporal bounds fit");
    };
    assert!(result.exact);
    let domain = result.summary.domain_for(&0).unwrap();
    let [segment] = domain.values().ranges() else {
        panic!("one bounded interval")
    };
    let point = |picos| ConnectorValue::Temporal {
        data_type: TemporalType::Timestamp(TemporalPrecision::PICOSECONDS),
        value: novarocks_scalar_types::TemporalValue::Timestamp(
            novarocks_scalar_types::TemporalMicros::from_picos(picos).unwrap(),
        ),
    };
    assert!(!domain.null_allowed());
    assert_eq!(segment.low(), &Inclusive(point(1_000_000)));
    assert_eq!(segment.high(), &Exclusive(point(1_001_000)));
    work.finish().unwrap();
}

#[test]
fn membership_requires_the_original_group_domain_and_operator() {
    let positive = membership([integer(2)]);
    assert!(extract(&positive).exact);
    let nullable_member = TypedExpr {
        value_type: FunctionValueType::new(DataType::Int32, true),
        ..integer(3)
    };
    check_shape(
        &extract(&membership([integer(2), nullable_member])),
        only_d(vec![point(2), point(3)]),
        true,
    );
    let smallint = |value| TypedExpr {
        value_type: FunctionValueType::new(DataType::Int16, false),
        ..integer(value)
    };
    let other = test_predicate(OperatorFunction::InList, vec![smallint(1), smallint(2)]);
    for replacement in [
        other,
        test_predicate(OperatorFunction::Add, vec![d(), integer(2)]),
    ] {
        let mut changed = positive.clone();
        let ExprKind::FunctionCall { binding, .. } = &mut changed.kind else {
            unreachable!()
        };
        let ExprKind::FunctionCall { binding: other, .. } = replacement.kind else {
            unreachable!()
        };
        *binding = other;
        check_shape(&extract(&changed), All, false);
    }
}
