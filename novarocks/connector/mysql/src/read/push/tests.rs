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
use crate::config::tests::parse;
use crate::read::tests::table;
use arrow_schema::DataType as T;
use novarocks_scalar_types::DecimalOverflowPolicy::ReportError;

fn ty() -> FunctionValueType {
    FunctionValueType::new(T::Int32, false)
}
fn field(position: usize) -> RelationExpression {
    RelationExpression {
        value_type: ty(),
        expression: S::Input { side: 0, position },
    }
}
fn compare(position: usize, value: i128) -> RelationExpression {
    RelationExpression {
        value_type: FunctionValueType::new(T::Boolean, false),
        expression: S::Equal(
            Box::new(field(position)),
            Box::new(RelationExpression {
                value_type: ty(),
                expression: S::Literal(RelationValue::Integer(value)),
            }),
        ),
    }
}
fn unary(
    t: &Table,
    operation: Operation,
    outputs: Vec<FunctionValueType>,
) -> Option<AppliedRelation<Table, Key>> {
    let keys = t.keys();
    let types = t
        .bound()
        .unwrap()
        .iter()
        .map(|c| {
            crate::discovery::typed(
                c,
                &mut crate::read::ConnectorReadSchemaCreation::new(
                    novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                    &mut |_| Ok(()),
                    &mut |_| Ok(()),
                ),
            )
            .unwrap()
            .1
        })
        .collect::<Vec<_>>();
    let input = Input {
        table: t,
        columns: keys.iter().collect(),
        types: &types,
        estimate: &RelationEstimate::default(),
    };
    apply(
        &[input],
        &RelationProposal {
            outputs,
            operation,
            output_estimate: RelationEstimate::default(),
        },
        parse(&[]).unwrap().pushdown,
    )
    .unwrap()
}
#[test]
fn predicates_stay_inside_their_own_limit_and_preserve_parameters() {
    let a = unary(
        &table(),
        Operation::Filter(vec![compare(1, 77)]),
        vec![ty(), ty()],
    )
    .unwrap();
    let b = unary(&a.table, Operation::Limit(5), a.types).unwrap();
    let c = unary(&b.table, Operation::Filter(vec![compare(0, 99)]), b.types).unwrap();
    let (sql, parameters) = c.table.plan.unwrap().query().finish();
    let (inner, outer) = sql.split_once(" LIMIT 5").unwrap();
    assert!(inner.ends_with("WHERE (t0.c1 = ?)\n) AS t0"), "{sql}");
    assert_eq!(outer, "\n) AS t0 WHERE (t0.c0 = ?)");
    assert_eq!(
        parameters,
        [crate::Bind::Signed(77), crate::Bind::Signed(99)]
    );
}
#[test]
fn full_group_then_null_ordering() {
    let count = FunctionValueType::new(T::Int64, false);
    let a = unary(
        &table(),
        Operation::Aggregate {
            keys: vec![field(0)],
            outputs: vec![
                RelationAggregateOutput::Group(0),
                RelationAggregateOutput::Function {
                    name: "count".into(),
                    arguments: vec![],
                    overflow: ReportError,
                },
            ],
        },
        vec![ty(), count.clone()],
    )
    .unwrap();
    let b = unary(
        &a.table,
        Operation::TopN {
            limit: 2,
            ordering: vec![RelationOrdering {
                key: RelationExpression {
                    value_type: count,
                    ..field(1)
                },
                ascending: false,
                nulls_first: true,
            }],
        },
        a.types,
    )
    .unwrap();
    let sql = b.table.plan.unwrap().query().finish().0;
    assert!(sql.contains("COUNT(*) AS c1"));
    assert!(sql.contains("GROUP BY t0.c0"));
    assert!(sql.ends_with("ORDER BY ISNULL(t0.c1) DESC, t0.c1 DESC LIMIT 2"));
}
#[test]
fn automatic_join_needs_three_real_sizes() {
    let e = |bytes| RelationEstimate {
        bytes: Some(bytes),
        ..Default::default()
    };
    let mut p = parse(&[]).unwrap().pushdown;
    assert!(benefit(p, &e(80), &e(20), &e(125)).is_err());
    assert!(benefit(p, &e(80), &e(20), &e(124)).is_ok());
    assert!(benefit(p, &e(80), &e(20), &RelationEstimate::default()).is_err());
    p.strategy = "EAGER";
    assert!(benefit(p, &e(80), &e(20), &RelationEstimate::default()).is_ok());
}

#[test]
fn dynamic_snapshot_is_frozen_once_before_opening_mysql() {
    use crate::read::{DynamicFilterSnapshot, Single, Split, TypedConnectorSplitSource};
    use novarocks_connector_types::{ConnectorValue, Domain, TupleDomain};
    let t = table();
    let k = t.keys()[0].clone();
    let settings = parse(&[]).unwrap().pushdown;
    let domain = |n| {
        TupleDomain::with_column_domains(
            [(
                k.clone(),
                Domain::single_value(ConnectorValue::Integer(n)).unwrap(),
            )]
            .into(),
        )
        .unwrap()
    };
    let targets = |t, constraint| {
        dynamic::Targets::new(t, &[k.clone()].into(), settings, constraint).unwrap()
    };
    let single = |constraint| Single(Some(Split(t.id, None)), targets(&t, constraint));
    let all = TupleDomain::all();
    let mut source = single(&all);
    let wanted = source.dynamic_filter_targets();
    assert_eq!(wanted.columns, [k.clone()].into());
    assert_eq!(wanted.wait.as_secs(), 20);
    let now = DynamicFilterSnapshot::new(domain(7), true);
    let pending = DynamicFilterSnapshot::new(TupleDomain::all(), false);
    assert!(source.next_batch(0, &pending).unwrap().is_empty());
    let first = source.next_batch(1, &now).unwrap();
    let expr = first.splits()[0].1.as_ref().unwrap();
    assert_eq!(
        expr.sql().finish(),
        ("t0.c0 IN (?)".into(), vec![crate::Bind::Signed(7)])
    );
    let mut late = single(&all);
    assert!(
        late.next_batch(1, &pending).unwrap().splits()[0]
            .1
            .is_none()
    );
    assert!(late.next_batch(1, &now).unwrap().is_empty());
    assert!(single(&domain(9)).next_batch(1, &now).unwrap().is_empty());
    let limited = unary(&t, Operation::Limit(1), vec![ty(), ty()]).unwrap();
    assert!(
        dynamic::Targets::new(
            &limited.table,
            &limited.columns.into_iter().collect(),
            settings,
            &TupleDomain::all()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn character_equality_only_prunes_and_rounded_numeric_cannot_prune() {
    use crate::{Bind, config::tests::column};
    use predicates::{comparison, null_preserving};
    let mut t = table();
    let mut s = column("varchar", "varchar(8)");
    s.collation = Some("utf8mb4_general_ci".into());
    s.characters = Some(8);
    t.columns = vec![
        s,
        column("decimal", "decimal(40,8)"),
        column("date", "date"),
    ];
    t.columns[1].ordinal = 2;
    t.columns[2].ordinal = 3;
    t.decimals = "ALLOW_OVERFLOW".into();
    t.rounding = "HALF_UP".into();
    t.zero = true;
    let cols = t.bound().unwrap();
    let text = Bind::Text("PAID".into());
    assert_eq!(comparison(&cols[0], Op::Eq, &text), Some(Decision::Pruning));
    for op in [Op::Lt, Op::Ge, Op::Ne] {
        assert_eq!(comparison(&cols[0], op, &text), None);
    }
    assert!(!groupable(&cols[0]));
    assert!(!ordered(&cols[0]));
    assert_eq!(comparison(&cols[1], Op::Eq, &Bind::Signed(12)), None);
    assert!(!groupable(&cols[1]));
    assert!(!null_preserving(&cols[2]));
    let date = RelationExpression {
        expression: S::Literal(RelationValue::Date(19782)),
        value_type: FunctionValueType::new(T::Date32, false),
    };
    assert!(predicates::parameter(&date).is_none());
    t.zero = false;
    assert!(!null_preserving(&t.bound().unwrap()[2]));
    let date_key = t.keys()[2].clone();
    assert!(
        dynamic::Targets::new(
            &t,
            &[date_key].into(),
            parse(&[]).unwrap().pushdown,
            &novarocks_connector_types::TupleDomain::all()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn sum_requires_result_check_before_outer_operations() {
    let operation = Operation::Aggregate {
        keys: vec![],
        outputs: vec![RelationAggregateOutput::Function {
            name: "sum".into(),
            arguments: vec![field(0)],
            overflow: ReportError,
        }],
    };
    let types = vec![FunctionValueType::new(T::Int64, true)];
    assert!(unary(&table(), operation.clone(), types.clone()).is_none());
    let limited = unary(&table(), Operation::Limit(4), vec![ty(), ty()]).unwrap();
    let sum = unary(&limited.table, operation, types).unwrap();
    assert!(sum.table.requires_result_check());
    assert!(unary(&sum.table, Operation::Limit(1), sum.types).is_none());
    assert!(
        sum.table
            .plan
            .unwrap()
            .query()
            .finish()
            .0
            .contains("SUM(t0.c0)")
    );
}

#[test]
fn decimal_average_rounds_only_the_final_remainder() {
    let mut t = table();
    let mut c = crate::config::tests::column("decimal", "decimal(15,2)");
    c.precision = Some(15);
    c.scale = Some(2);
    t.columns = vec![c];
    let input = FunctionValueType::new(T::Decimal128(15, 2), false);
    let expr = RelationExpression {
        value_type: input,
        ..field(0)
    };
    let avg = unary(
        &t,
        Operation::Aggregate {
            keys: vec![],
            outputs: vec![RelationAggregateOutput::Function {
                name: "avg".into(),
                arguments: vec![expr],
                overflow: ReportError,
            }],
        },
        vec![FunctionValueType::new(T::Decimal128(15, 2), true)],
    )
    .unwrap();
    let sql = avg.table.plan.unwrap().query().finish().0;
    assert!(
        sql.contains("MOD(SUM(")
            && sql.contains("NULLIF(COUNT(t0.c0), 0)")
            && sql.contains("THEN -0.01 ELSE 0.01")
    );
}

#[test]
fn grouped_keys_retain_join_estimates_without_inventing_missing_ndv() {
    use novarocks_connector_types::StatementColumnEstimate;
    let input = RelationEstimate {
        rows: Some(500),
        columns: vec![StatementColumnEstimate::new(Some(4), None)],
        ..Default::default()
    };
    let outputs = [
        RelationAggregateOutput::Group(0),
        RelationAggregateOutput::Function {
            name: "count".into(),
            arguments: vec![],
            overflow: ReportError,
        },
    ];
    let types = [ty(), FunctionValueType::new(T::Int64, false)];
    let estimate = aggregate::estimate(&input, &[field(0)], &outputs, &types).unwrap();
    assert_eq!((estimate.rows, estimate.bytes), (Some(4), Some(56)));
    assert_eq!(estimate.columns[0].distinct, Some(4));
    assert!(
        benefit(
            parse(&[]).unwrap().pushdown,
            &estimate,
            &estimate,
            &estimate
        )
        .is_ok()
    );
    assert!(
        aggregate::estimate(&RelationEstimate::default(), &[field(0)], &outputs, &types).is_none()
    );
    let global = aggregate::estimate(
        &RelationEstimate::default(),
        &[],
        &outputs[1..],
        &types[1..],
    )
    .unwrap();
    assert_eq!((global.rows, global.bytes), (Some(1), Some(9)));
}
