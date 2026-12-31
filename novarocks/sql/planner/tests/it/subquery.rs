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

//! Subquery result and join contracts after lowering and distribution.

use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::{HashJoinCondition, JoinKind, NodeKind};
use novarocks_scalar_types::KeyRelation;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

#[test]
fn restored_counts_keep_the_scalar_declaration_in_every_parent() {
    let compiled = sql_source_with_declared_fields_in(
        installed![Aggregate, Numeric, Value, Conversion, Window, System],
        "SELECT (SELECT count(*) FROM t r WHERE r.k=l.k) AS n,
                (SELECT count(*) FROM t r WHERE r.k=l.k)>0 AS present,
                (SELECT count(v)+1 FROM t r WHERE r.k=l.k) AS inc,
                (SELECT count(*) FROM t r WHERE r.k=l.k GROUP BY r.k) AS grouped_n
         FROM t l ORDER BY n",
        &[
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ],
    );
    let fields = &compiled.plan().result_port().unwrap().fields;
    let expected = [
        DataType::Int64,
        DataType::Boolean,
        DataType::Int64,
        DataType::Int64,
    ];
    assert_eq!(fields.len(), expected.len());
    for (field, ty) in fields.iter().zip(expected) {
        assert_eq!(field.ty.data_type(), &ty);
        assert!(field.ty.nullable());
    }
}

#[test]
fn membership_partitions_only_on_the_two_correlation_keys() {
    for (sql, expected) in [
        (
            "SELECT l.v IN (SELECT r.v FROM t r WHERE r.a=l.a
                 AND r.b IS NOT DISTINCT FROM l.b) FROM t l",
            JoinKind::LeftMark,
        ),
        (
            "SELECT l.a FROM t l WHERE l.v NOT IN (SELECT r.v FROM t r
                 WHERE r.a=l.a AND r.b IS NOT DISTINCT FROM l.b)",
            JoinKind::NullAwareLeftAnti,
        ),
    ] {
        let compiled = sql_source_with_declared_fields_in(
            installed![Aggregate, Numeric, Value, Conversion, Window, Text],
            sql,
            &[
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Int64, true),
                Field::new("v", DataType::Int64, true),
            ],
        );
        let mut joins = Vec::new();
        for fragment in compiled.plan().fragments().values() {
            for node in fragment.nodes().values() {
                if let NodeKind::HashJoin {
                    kind, condition, ..
                } = &node.kind
                    && let HashJoinCondition::NullAwareEqual {
                        member_relation,
                        eligibility,
                        ..
                    } = condition
                {
                    joins.push(*kind);
                    assert_eq!(*member_relation, KeyRelation::Equal);
                    assert!(eligibility.is_none());
                    assert_eq!(condition.keys().len(), 1);
                    let scope = condition.partition_keys();
                    assert_eq!(scope.len(), 2);
                    assert_ne!(scope[0].null_safe, scope[1].null_safe);
                }
            }
        }
        assert_eq!(joins, [expected], "{sql}");
    }
}

#[test]
fn only_two_non_null_members_remove_the_unknown_blocker() {
    for (probe, build) in [(false, false), (true, false), (false, true), (true, true)] {
        let compiled = sql_source_with_declared_fields_in(
            installed![Numeric, Value, Conversion, Text],
            "SELECT a FROM t WHERE a NOT IN (SELECT b FROM t)",
            &[
                Field::new("a", DataType::Int64, probe),
                Field::new("b", DataType::Int64, build),
            ],
        );
        let expected = if probe || build {
            JoinKind::NullAwareLeftAnti
        } else {
            JoinKind::LeftAnti
        };
        assert!(
            compiled.plan().fragments().values().any(|fragment| {
                fragment.nodes().values().any(|node| {
                matches!(&node.kind, NodeKind::HashJoin { kind, .. } if *kind == expected)
            })
            }),
            "nullable probe={probe}, build={build}"
        );
    }
}

#[test]
fn nearest_marks_follow_the_actual_filter_consumer_and_session() {
    use novarocks_sql::compiler::SessionOptimizerSettings;
    use novarocks_sql_testkit::try_sql_source_with_optimizer_in;
    for enabled in [true, false] {
        for (join, predicate, filtering) in [
            ("LEFT JOIN", "q.x IN (SELECT x FROM r)", true),
            ("LEFT JOIN", "q.x IN (SELECT x FROM r) OR FALSE", true),
            ("LEFT JOIN", "FALSE OR q.x IN (SELECT x FROM r)", true),
            (
                "LEFT JOIN",
                "(q.x IN (SELECT x FROM r) AND q.k = 1) OR FALSE",
                true,
            ),
            ("JOIN", "q.x IN (SELECT x FROM r)", true),
            ("LEFT JOIN", "q.x IN (SELECT x FROM r) OR q.k=2", false),
            ("LEFT JOIN", "t.x IN (SELECT x FROM r)", false),
        ] {
            let sql = format!(
                "SELECT t.k, q.k FROM trades t {join} NEAREST (
                FROM quotes q WHERE {predicate} MATCH q.k <= t.k) ON TRUE"
            );
            let compiled = try_sql_source_with_optimizer_in(
                installed![Aggregate, Numeric, Value, Conversion, Window, System],
                &sql,
                &[
                    Field::new("k", DataType::Int64, false),
                    Field::new("x", DataType::Float64, true),
                ],
                Default::default(),
                SessionOptimizerSettings {
                    enable_materialized_view_rewrite: Some(false),
                    rewrite_filtering_semi_join_to_inner_join: Some(enabled),
                    ..Default::default()
                },
            )
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
            let joins = compiled
                .plan()
                .fragments()
                .values()
                .flat_map(|f| f.nodes().values())
                .filter_map(|node| match &node.kind {
                    NodeKind::HashJoin {
                        kind, condition, ..
                    } => Some((*kind, condition)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let [(kind, condition)] = joins.as_slice() else {
                panic!("{sql}: {joins:?}")
            };
            if filtering {
                assert!(matches!(
                    kind,
                    JoinKind::LeftSemi | JoinKind::RightSemi | JoinKind::Inner
                ));
                assert_eq!(condition.keys()[0].null_safe, !enabled, "{sql}");
            } else {
                assert_eq!(*kind, JoinKind::LeftMark, "{sql}");
                assert!(matches!(
                    condition,
                    HashJoinCondition::NullAwareEqual {
                        member_relation: KeyRelation::Identical,
                        ..
                    }
                ));
            }
        }
    }
}

#[test]
fn nearest_row_ordering_binds_nullable_fields_after_a_left_join() {
    for candidate in [
        "FROM (SELECT 1 AS k) q MATCH ROW(q.k, 1) <= ROW(t.k, 1)",
        "FROM (SELECT 1 AS k) q MATCH ROW(q.k + 1, 1) <= ROW(t.k, 1)",
        "FROM (VALUES 1,2) q(k) MATCH ROW(q.k, EXISTS (SELECT 1)) <= ROW(t.k, TRUE)",
    ] {
        let sql =
            format!("SELECT t.k, q.k FROM (VALUES 0) t(k) LEFT JOIN NEAREST ({candidate}) ON TRUE");
        let compiled = sql_source_with_declared_fields_in(
            installed![
                Aggregate, Numeric, Value, Conversion, Window, Collection, System
            ],
            &sql,
            &[],
        );
        let fields = &compiled.plan().result_port().unwrap().fields;
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[1].ty.data_type(), &DataType::Int32);
        assert!(fields[1].ty.nullable());
    }
}
