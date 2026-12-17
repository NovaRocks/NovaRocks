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

// Inspect the private provider request before negotiation can alter its disposition.

use std::num::{NonZeroU32, NonZeroU64};

use arrow::datatypes::DataType;

use super::*;
fn offered(
    scan: &PlanScanNode,
    columns: &BTreeMap<ColumnId, ProviderPredicateColumn>,
) -> Box<[ProviderReadPredicateNeed]> {
    offered_for(scan, columns, false)
}

fn offered_for(
    scan: &PlanScanNode,
    columns: &BTreeMap<ColumnId, ProviderPredicateColumn>,
    mutation: bool,
) -> Box<[ProviderReadPredicateNeed]> {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &control,
        novarocks_scalar_types::CompilePhase::Validate,
    )
    .unwrap();
    let effects = ScalarEffectQuery {
        functions: Some(sql_catalog![Numeric, Text, Value]),
        control: &control,
    };
    let result = lower_provider_predicates(scan, columns, mutation, &effects, &mut work).unwrap();
    work.finish().unwrap();
    result
}

use crate::analysis::OutputColumn;
use crate::binding::{SqlTableBindingId, SqlTableBindingScopeId};
use crate::planner::table::{ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, TableDef};

#[test]
fn provider_signed_literal_widening_keeps_exact_value_and_rejects_narrowing() {
    let catalog = crate::catalog::memory::PlannerMemoryCatalog::default();
    for (sql, expected) in [
        (
            "SELECT CAST(2147483647 AS BIGINT)",
            Some(ConnectorValue::BigInt(2147483647)),
        ),
        ("SELECT CAST(2147483648 AS INTEGER)", None),
        ("SELECT CAST(1.0 AS BIGINT)", None),
        ("SELECT CAST(NULL AS BIGINT)", None),
    ] {
        let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let (resolved, _, _) =
            crate::analyzer::analyze(sql_catalog![Identity], query, &catalog, "default").unwrap();
        let crate::analysis::QueryBody::Select(select) = resolved.body else {
            panic!("select");
        };
        let expression = &select.projection[0].expr;
        assert_eq!(
            lower_literal(expression, ConnectorValueType::BigInt, None).unwrap(),
            expected,
            "{sql}"
        );
    }
}

pub(super) fn column() -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(1),
        name: "k".to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

        is_internal: false,
    }
}

pub(super) fn column_ref() -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(1),
            qualifier: None,
            column: "k".to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    }
}

pub(super) fn integer(value: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(value)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    }
}

pub(super) fn comparison(op: BinOp, left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

pub(super) fn scan(predicates: Vec<TypedExpr>) -> PlanScanNode {
    let binding = SqlTableBindingId::new(
        SqlTableBindingScopeId::new(NonZeroU64::new(1).expect("scope")),
        NonZeroU32::new(1).expect("ordinal"),
    );
    PlanScanNode {
        database: "db".to_string(),
        table: TableDef {
            name: "t".to_string(),
            columns: vec![novarocks_catalog_types::schema::ColumnDef {
                name: "k".to_string(),
                data_type: DataType::Int32,
                nullable: false,
                write_default: None,
                logical_type: None,
            }],
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: ScanSource::Sql(SqlScanSource::new(
                binding,
                SqlTableIdentity {
                    catalog: "iceberg".to_string(),
                    namespace: "db".to_string(),
                    table: "t".to_string(),
                },
                SqlScanKind::Data {
                    version: crate::planner::table::SqlTableVersionSelector::Current,
                },
            )),
        },
        alias: None,
        columns: vec![column()],
        predicates,
        required_columns: None,
        mv_rewritten_from: None,
    }
}

pub(super) fn columns() -> BTreeMap<ColumnId, ProviderPredicateColumn> {
    BTreeMap::from([(
        ColumnId(1),
        ProviderPredicateColumn {
            ordinal: 0,
            value_type: ConnectorValueType::Integer,
        },
    )])
}

#[test]
fn provider_offers_exact_text_and_binary_from_canonical_views() {
    use arrow::datatypes::Field;
    use novarocks_scalar_types::{CompilePhase, FunctionValueType};

    let control = crate::compiler::SqlCompileControl::unbounded();
    for (data_type, bound, expected) in [
        (
            DataType::Utf8,
            LiteralValue::String("R".to_owned()),
            ConnectorValue::Varchar(Arc::from("R")),
        ),
        (
            DataType::Utf8View,
            LiteralValue::String("R".to_owned()),
            ConnectorValue::Varchar(Arc::from("R")),
        ),
        (
            DataType::Binary,
            LiteralValue::Binary(vec![0, 255]),
            ConnectorValue::Varbinary(Arc::from([0, 255])),
        ),
        (
            DataType::BinaryView,
            LiteralValue::Binary(vec![0, 255]),
            ConnectorValue::Varbinary(Arc::from([0, 255])),
        ),
    ] {
        let value_type = FunctionValueType::new(data_type.clone(), false);
        let mut scan = scan(Vec::new());
        scan.table.columns[0].name = "l_returnflag".to_owned();
        scan.table.columns[0].data_type = data_type.clone();
        scan.columns[0].name = "l_returnflag".to_owned();
        scan.columns[0].value_type = value_type.clone();
        let column = TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId(1),
                qualifier: None,
                column: "l_returnflag".to_owned(),
            },
            value_type: value_type.clone(),
        };
        let mut bindings = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let (_, columns) =
            super::super::completion_driver::provider_columns(&scan.columns, &scan, &mut bindings)
                .unwrap();
        bindings.finish().unwrap();

        let mut bounds = vec![ExprKind::Literal(bound)];
        if let ConnectorValue::Varchar(text) = &expected {
            let folded = novarocks_functions::ConstantValue::from_utf8(
                Arc::new(Field::new("literal", data_type, false)),
                value_type.clone(),
                text,
                crate::constant::test_constant_policy(),
                CompilePhase::Validate,
                &control,
            )
            .unwrap();
            bounds.push(ExprKind::Constant(folded));
        }
        for kind in bounds {
            let literal = TypedExpr {
                kind,
                value_type: value_type.clone(),
            };
            if matches!(literal.kind, ExprKind::Constant(_)) {
                assert!(
                    lower_row_mutation_literal(&literal, ConnectorValueType::Varchar, None)
                        .unwrap()
                        .is_none()
                );
            }
            scan.predicates = vec![comparison(BinOp::Eq, column.clone(), literal)];
            let needs = offered(&scan, &columns);
            let [need] = needs.as_ref() else {
                panic!("expected one exact provider offer for {value_type:?}");
            };
            assert_eq!(need.occurrence().get(), 0);
            assert!(need.exact_eligible());
            assert!(need.constraint().expression().is_constant_true());
            assert_eq!(
                need.constraint().summary().domain_for(&0),
                Some(&Domain::single_value(expected.clone()).unwrap()),
            );
        }
    }
}

#[test]
fn division_does_not_hide_a_later_domain() {
    let mut division = comparison(BinOp::Div, integer(12), column_ref());
    division.value_type = column_ref().value_type.with_nullable(true).unwrap();
    let fallible = comparison(BinOp::Gt, division, integer(3));
    let guard = comparison(BinOp::Eq, column_ref(), integer(1));
    for (expected, items) in [
        (1, vec![fallible.clone(), guard.clone()]),
        (0, vec![guard, fallible]),
    ] {
        let needs = offered(&scan(items), &columns());
        assert_eq!(needs.len(), 1);
        assert_eq!(needs[0].occurrence().get(), expected);
    }
}

#[test]
fn exact_occurrences_keep_original_predicate_ordinals() {
    let unsupported = TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Bool(true)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    };
    let scan = scan(vec![
        comparison(BinOp::Ge, column_ref(), integer(7)),
        unsupported,
        comparison(BinOp::Lt, integer(10), column_ref()),
    ]);

    let offered = offered(&scan, &columns());

    assert_eq!(offered.len(), 2);
    assert_eq!(offered[0].occurrence().get(), 0);
    assert_eq!(offered[1].occurrence().get(), 2);
    assert_eq!(offered[0].constraint().summary().columns().count(), 1);
    assert!(offered[0].constraint().expression().is_constant_true());
}

#[test]
fn checked_cast_does_not_hide_later_offers() {
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, TrinoCastMode};

    let cast = |expr: TypedExpr, target: DataType| TypedExpr {
        kind: ExprKind::Cast {
            cast_mode: Some(TrinoCastMode::Explicit),
            expr: novarocks_sql_parser::ast::AstBox::new(expr),
            target: target.clone(),
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        },
        value_type: FunctionValueType::new(target, false),
    };
    let smallint = |value| TypedExpr {
        value_type: FunctionValueType::new(DataType::Int16, false),
        ..integer(value)
    };
    let checked = comparison(BinOp::Gt, cast(column_ref(), DataType::Int16), smallint(0));
    for (qualifying, exact) in [
        (comparison(BinOp::Gt, column_ref(), integer(10)), true),
        (
            comparison(BinOp::Lt, cast(smallint(10), DataType::Int32), column_ref()),
            false,
        ),
    ] {
        let unsafe_order = scan(vec![checked.clone(), qualifying.clone()]);
        let later = offered(&unsafe_order, &columns());
        assert_eq!(later.len(), 1);
        assert_eq!(later[0].occurrence().get(), 1);
        assert_eq!(later[0].exact_eligible(), exact);

        let safe_order = scan(vec![qualifying, checked.clone()]);
        let needs = offered(&safe_order, &columns());
        let [need] = needs.as_ref() else {
            panic!("expected only the leading safe scan predicate")
        };
        assert_eq!(need.occurrence().get(), 0);
        assert_eq!(need.exact_eligible(), exact);
        let domain = need.constraint().summary().domain_for(&0).unwrap();
        assert!(!domain.null_allowed());
        let [range] = domain.values().ranges() else {
            panic!("expected the same simple range in either operand orientation")
        };
        assert_eq!(range.low(), &Bound::Exclusive(ConnectorValue::Integer(10)));
        assert_eq!(range.high(), &Bound::Unbounded);
    }
    let membership = crate::common::binary_operator::test_predicate(
        novarocks_scalar_types::OperatorFunction::InList,
        vec![column_ref(), integer(1), integer(2)],
    );
    let mut mismatched = membership.clone();
    let ExprKind::FunctionCall { args, .. } = &mut mismatched.kind else {
        unreachable!()
    };
    args[1] = smallint(1);
    assert!(offered(&scan(vec![mismatched]), &columns()).is_empty());
    let later = offered(&scan(vec![checked.clone(), membership.clone()]), &columns());
    assert_eq!(later.len(), 1);
    assert_eq!(later[0].occurrence().get(), 1);
    assert!(later[0].exact_eligible());
    let needs = offered(&scan(vec![membership, checked]), &columns());
    let [need] = needs.as_ref() else {
        panic!("expected a single leading exact membership offer");
    };
    assert_eq!(need.occurrence().get(), 0);
    assert!(need.exact_eligible());
    assert_eq!(later[0].constraint(), need.constraint());
    assert!(
        !need
            .constraint()
            .summary()
            .domain_for(&0)
            .unwrap()
            .null_allowed()
    );
}

#[test]
fn datetime_predicate_need_proves_plain_micro_and_nanosecond_comparisons() {
    use arrow::datatypes::Field;
    use novarocks_scalar_types::{
        CompilePhase, FunctionValueType, TemporalMicros, TemporalValue, ValueKind, ValueLayout,
        ValueTypeRef, ValueTypeStorageLifetime,
    };
    let control = crate::compiler::SqlCompileControl::unbounded();
    for precision in [
        TemporalPrecision::MICROSECONDS,
        TemporalPrecision::NANOSECONDS,
    ] {
        let declared = TemporalType::Timestamp(precision);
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
        let constant = novarocks_functions::ConstantValue::from_temporal(
            Arc::new(Field::new("literal", ty.data_type().clone(), false)),
            ty.clone(),
            TemporalValue::Timestamp(TemporalMicros::from_picos(0).unwrap()),
            crate::constant::test_constant_policy(),
            CompilePhase::Validate,
            &control,
        )
        .unwrap();
        let literal = TypedExpr {
            kind: ExprKind::Constant(constant),
            value_type: ty.clone(),
        };
        let column = TypedExpr {
            value_type: ty.clone(),
            ..column_ref()
        };
        let mut scan = scan(vec![comparison(BinOp::Ge, column, literal)]);
        scan.columns[0].value_type = ty;
        let columns = BTreeMap::from([(
            ColumnId(1),
            ProviderPredicateColumn {
                ordinal: 0,
                value_type: ConnectorValueType::Temporal(declared),
            },
        )]);
        let needs = offered(&scan, &columns);
        let [need] = needs.as_ref() else {
            panic!("expected one complete timestamp comparison")
        };
        assert!(need.exact_eligible());
        let domain = need.constraint().summary().domain_for(&0).unwrap();
        assert_eq!(
            domain.value_type(),
            ConnectorValueType::Temporal(TemporalType::Timestamp(TemporalPrecision::PICOSECONDS))
        );
    }
}

#[test]
fn datetime_comparison_offers_of_mixed_precisions_intersect_exactly() {
    use novarocks_scalar_types::{CompilePhase, TemporalMicros, TemporalValue};

    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let timestamp = |precision| TemporalType::Timestamp(TemporalPrecision::new(precision).unwrap());
    let point = |data_type, picos| ConnectorValue::Temporal {
        data_type,
        value: TemporalValue::Timestamp(TemporalMicros::from_picos(picos).unwrap()),
    };
    let greater = comparison_domain(
        ConnectorValueType::Temporal(timestamp(9)),
        BinOp::Gt,
        point(timestamp(9), -1_001_000),
    )
    .unwrap();
    let less = comparison_domain(
        ConnectorValueType::Temporal(timestamp(7)),
        BinOp::Lt,
        point(timestamp(7), 400_000),
    )
    .unwrap();
    let non_null = Domain::not_null(ConnectorValueType::Temporal(timestamp(6)));
    let combined = complete_datetime_offer(greater, &mut work)
        .unwrap()
        .intersect(&complete_datetime_offer(less, &mut work).unwrap())
        .unwrap()
        .intersect(&complete_datetime_offer(non_null, &mut work).unwrap())
        .unwrap();

    assert_eq!(
        combined.value_type(),
        ConnectorValueType::Temporal(timestamp(12))
    );
    assert!(!combined.null_allowed());
    let [range] = combined.values().ranges() else {
        panic!("the combined temporal filter must be one exact bounded range");
    };
    assert_eq!(
        range.low(),
        &Bound::Exclusive(point(timestamp(12), -1_001_000))
    );
    assert_eq!(
        range.high(),
        &Bound::Exclusive(point(timestamp(12), 400_000))
    );
    work.finish().unwrap();
}

#[test]
fn column_identity_is_not_recovered_from_expression_name() {
    let expression = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(9),
            qualifier: None,
            column: "k".to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    };
    let scan = scan(vec![comparison(BinOp::Eq, expression, integer(1))]);

    assert!(offered(&scan, &columns()).is_empty());
}

#[test]
fn composite_null_checks_remain_engine_residuals() {
    use arrow::datatypes::Field;

    let composite_types = [
        DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
        DataType::Struct(vec![Field::new("k", DataType::Int32, true)].into()),
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Int32, false),
                        Field::new("value", DataType::Int32, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        ),
    ];
    for data_type in composite_types {
        for negated in [false, true] {
            let mut expression = column_ref();
            expression.value_type =
                novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                    data_type.clone(),
                    expression.value_type.nullable(),
                    expression.value_type.logical_type(),
                )
                .unwrap();
            expression.value_type = expression.value_type.with_nullable(true).unwrap();
            let predicate = TypedExpr {
                kind: ExprKind::IsNull {
                    expr: novarocks_sql_parser::ast::AstBox::new(expression),
                    negated,
                },
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    DataType::Boolean,
                    false,
                ),
            };
            let mut scan = scan(vec![predicate]);
            scan.columns[0].value_type =
                novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                    data_type.clone(),
                    scan.columns[0].value_type.nullable(),
                    scan.columns[0].value_type.logical_type(),
                )
                .unwrap();
            scan.columns[0].value_type = scan.columns[0].value_type.with_nullable(true).unwrap();
            let columns = BTreeMap::from([(
                ColumnId(1),
                ProviderPredicateColumn {
                    ordinal: 0,
                    value_type: ConnectorValueType::NonComparable,
                },
            )]);
            assert!(offered(&scan, &columns).is_empty());
            assert_eq!(scan.predicates.len(), 1, "SQL residual is retained");
        }
    }
}

#[test]
fn negated_in_offers_non_null_complement() {
    let predicate = crate::common::binary_operator::test_predicate(
        novarocks_scalar_types::OperatorFunction::BooleanNot,
        vec![crate::common::binary_operator::test_predicate(
            novarocks_scalar_types::OperatorFunction::InList,
            std::iter::once(column_ref())
                .chain(vec![integer(1), integer(2)])
                .collect(),
        )],
    );

    let needs = offered(&scan(vec![predicate]), &columns());
    assert_eq!(needs.len(), 1);
    assert!(!needs[0].exact_eligible());
    let d = needs[0].constraint().summary().domain_for(&0).unwrap();
    assert!(!d.null_allowed());
    for i in 0..4 {
        assert_eq!(
            d.values()
                .contains_value(&ConnectorValue::Integer(i))
                .unwrap(),
            i == 0 || i == 3
        );
    }
}
fn excluded(probe: TypedExpr, values: impl Iterator<Item = TypedExpr>) -> TypedExpr {
    use crate::common::binary_operator::test_predicate;
    use novarocks_scalar_types::OperatorFunction;
    test_predicate(
        OperatorFunction::BooleanNot,
        vec![test_predicate(
            OperatorFunction::InList,
            std::iter::once(probe).chain(values).collect(),
        )],
    )
}

fn other_key(scan: &mut PlanScanNode) -> BTreeMap<ColumnId, ProviderPredicateColumn> {
    let mut other = column();
    other.column_id = ColumnId(2);
    other.name = "other".into();
    scan.columns.push(other);
    let mut def = scan.table.columns[0].clone();
    def.name = "other".into();
    def.data_type = DataType::Int32;
    scan.table.columns.push(def);
    let mut probe = column_ref();
    probe.kind = ExprKind::ColumnRef {
        column_id: ColumnId(2),
        qualifier: None,
        column: "other".into(),
    };
    scan.predicates
        .push(comparison(BinOp::Eq, probe, integer(7)));
    let mut map = columns();
    map.insert(
        ColumnId(2),
        ProviderPredicateColumn {
            ordinal: 1,
            value_type: ConnectorValueType::Integer,
        },
    );
    map
}

#[test]
fn range_capacity_skips_whole_occurrences_and_keeps_later_ordinals() {
    use crate::common::{BooleanOp, binary_operator::test_operator};
    use novarocks_scalar_types::DecimalOverflowPolicy;
    for (n, expected) in [(2047, vec![0, 1, 2]), (2048, vec![0, 2])] {
        let even = excluded(column_ref(), (1..=2048).map(|i| integer(2 * i)));
        let odd = excluded(column_ref(), (1..=n).map(|i| integer(2 * i - 1)));
        let mut separate = scan(vec![even.clone(), odd.clone()]);
        let map = other_key(&mut separate);
        let occurrences = |s| {
            offered(s, &map)
                .iter()
                .map(|p| p.occurrence().get())
                .collect::<Vec<_>>()
        };
        assert_eq!(occurrences(&separate), expected);
        let mut compound = scan(vec![test_operator(
            BooleanOp::And,
            even,
            odd,
            DecimalOverflowPolicy::OutputNull,
        )]);
        other_key(&mut compound);
        assert_eq!(
            occurrences(&compound),
            if n == 2047 { vec![0, 1] } else { vec![1] }
        );
    }
}

#[test]
fn complement_charges_both_text_endpoints_before_offering_the_root() {
    use novarocks_scalar_types::FunctionValueType;
    let ty = FunctionValueType::new(DataType::Utf8, false);
    let mut probe = column_ref();
    probe.value_type = ty.clone();
    for (count, expected) in [(255, vec![0, 1]), (256, vec![1])] {
        let values = (0..count).map(|i| TypedExpr {
            kind: ExprKind::Literal(LiteralValue::String(format!("{i:032768}"))),
            value_type: ty.clone(),
        });
        let mut s = scan(vec![excluded(probe.clone(), values)]);
        s.columns[0].value_type = ty.clone();
        s.table.columns[0].data_type = DataType::Utf8;
        let mut map = other_key(&mut s);
        map.get_mut(&ColumnId(1)).unwrap().value_type = ConnectorValueType::Varchar;
        assert_eq!(
            offered(&s, &map)
                .iter()
                .map(|p| p.occurrence().get())
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn mutation_necessary_domain_keeps_every_match_and_does_not_authorize_mismatched_pairs() {
    use crate::common::{BooleanOp, binary_operator::test_operator};
    use novarocks_scalar_types::DecimalOverflowPolicy;
    let mut s = scan(vec![]);
    let map = other_key(&mut s);
    s.predicates.clear();
    let mut q = column_ref();
    q.kind = ExprKind::ColumnRef {
        column_id: ColumnId(2),
        qualifier: None,
        column: "other".into(),
    };
    let pair = |d, v| {
        test_operator(
            BooleanOp::And,
            comparison(BinOp::Eq, column_ref(), integer(d)),
            comparison(BinOp::Eq, q.clone(), integer(v)),
            DecimalOverflowPolicy::OutputNull,
        )
    };
    s.predicates.push(test_operator(
        BooleanOp::Or,
        pair(1, 2),
        pair(3, 4),
        DecimalOverflowPolicy::OutputNull,
    ));
    for mutation in [true, false] {
        let offers = offered_for(&s, &map, mutation);
        assert_eq!(offers.len(), 1);
        assert!(!offers[0].exact_eligible());
        let domain = offers[0].constraint().summary();
        let accepts = |k, v| {
            domain
                .domain_for(&k)
                .unwrap()
                .values()
                .contains_value(&ConnectorValue::Integer(v))
                .unwrap()
        };
        for (d, q) in [(1, 2), (3, 4), (1, 4)] {
            assert!(accepts(0, d) && accepts(1, q));
        }
        assert!(!accepts(0, 2));
    }
}

#[test]
fn mandatory_domain_bytes_gate_individual_and_combined_offers_at_the_exact_limit() {
    use crate::common::{BooleanOp, binary_operator::test_operator};
    use novarocks_connector_types::{MAX_STATIC_SCAN_RETAINED_BYTES, ScanColumnId};
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};

    let ty = FunctionValueType::new(DataType::Utf8, false);
    let mut probe = column_ref();
    probe.value_type = ty.clone();
    let text = |value| TypedExpr {
        kind: ExprKind::Literal(LiteralValue::String(value)),
        value_type: ty.clone(),
    };
    let entry = size_of::<ScanColumnId>() + size_of::<Domain>();
    for combined in [false, true] {
        // A separate Int32 equality adds a column, one range and two finite bounds.
        let prefix = if combined {
            entry + size_of::<Range>() + 8
        } else {
            0
        };
        // Excluding 256 points above one finite lower bound contributes 257
        // ranges. Each excluded string is charged twice, the lower bound once.
        let fixed =
            size_of::<TupleDomain<ScanColumnId>>() + prefix + entry + 257 * size_of::<Range>();
        let remaining = MAX_STATIC_SCAN_RETAINED_BYTES - fixed;
        let width = remaining / 513;
        for bytes in [remaining - 1, remaining, remaining + 1] {
            let mut s = scan(vec![]);
            s.columns[0].value_type = ty.clone();
            s.table.columns[0].data_type = DataType::Utf8;
            let mut map = if combined {
                other_key(&mut s)
            } else {
                columns()
            };
            map.get_mut(&ColumnId(1)).unwrap().value_type = ConnectorValueType::Varchar;
            let points = (1..=256).map(|i| text(format!("{i:0width$}")));
            s.predicates.push(test_operator(
                BooleanOp::And,
                excluded(probe.clone(), points),
                comparison(
                    BinOp::Gt,
                    probe.clone(),
                    text("!".repeat(bytes - width * 512)),
                ),
                DecimalOverflowPolicy::OutputNull,
            ));
            s.predicates
                .push(comparison(BinOp::Eq, probe.clone(), text("x".into())));
            let mut expected = Vec::new();
            if combined {
                expected.push(0);
            }
            let position = u32::from(combined);
            if bytes <= remaining {
                expected.push(position);
            }
            expected.push(position + 1);
            for mutation in [false, true] {
                assert_eq!(
                    offered_for(&s, &map, mutation)
                        .iter()
                        .map(|p| p.occurrence().get())
                        .collect::<Vec<_>>(),
                    expected,
                    "combined={combined} bytes={bytes} mutation={mutation}"
                );
            }
        }
    }
}
