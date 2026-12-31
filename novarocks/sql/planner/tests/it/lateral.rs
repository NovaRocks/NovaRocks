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

//! LATERAL queries become joins, and their left columns resolve by scope.

use arrow::datatypes::{DataType, Field};
use novarocks_expression_types::ExprKind;
use novarocks_functions::testkit::bundle_metadata;
use novarocks_physical_plan::{JoinKind, NodeKind, PartitionTopNType, SortMode};
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql::compiler::{SqlCompileControl, SqlCompileError, SqlPlannerTableSnapshot};
use novarocks_sql::testkit::EmptyCatalog;
use novarocks_sql_parser::parser::parse_query;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

use crate::fixtures::analyze_query;
use crate::fixtures::authors::{Conversion, Numeric, Value, Window};

/// The scans and joins of a plan. A hash join has keys.
#[track_caller]
fn joins(sql: &str) -> (usize, Vec<(&'static str, JoinKind)>) {
    let compiled = sql_source_with_declared_fields_in(
        installed![Numeric, Value, Conversion, Window],
        sql,
        &[
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ],
    );
    let (mut scans, mut joins) = (0, Vec::new());
    for fragment in compiled.plan().fragments().values() {
        for node in fragment.nodes().values() {
            match &node.kind {
                NodeKind::Scan { .. } => scans += 1,
                NodeKind::HashJoin { kind, .. } => joins.push(("hash", *kind)),
                NodeKind::NestLoopJoin { kind, .. } => joins.push(("loop", *kind)),
                _ => {}
            }
        }
    }
    (scans, joins)
}

#[test]
fn a_lateral_query_costs_the_joins_of_its_flat_form() {
    for (lateral, flat) in [
        (
            "SELECT o.a, u.b FROM t o, LATERAL (SELECT r.b FROM t r WHERE r.a = o.a) u",
            "SELECT o.a, r.b FROM t o JOIN t r ON r.a = o.a",
        ),
        (
            "SELECT o.a, u.s FROM t o, LATERAL (SELECT o.a + o.b AS s) u",
            "SELECT o.a, o.a + o.b AS s FROM t o",
        ),
        (
            "SELECT o.a, u.b FROM t o LEFT JOIN LATERAL (SELECT r.b FROM t r WHERE r.a = o.a) u ON u.b > 5",
            "SELECT o.a, r.b FROM t o LEFT JOIN t r ON r.a = o.a AND r.b > 5",
        ),
        (
            "SELECT o.a, u.s FROM t o LEFT JOIN LATERAL (SELECT r.b + o.b AS s FROM t r WHERE r.a = o.a) u ON TRUE",
            "SELECT o.a, r.b + o.b FROM t o LEFT JOIN t r ON r.a = o.a",
        ),
        (
            "SELECT o.a, u.s FROM t o LEFT JOIN LATERAL (SELECT o.a + 1 AS s) u ON TRUE",
            "SELECT o.a, o.a + 1 FROM t o",
        ),
    ] {
        assert_eq!(joins(lateral), joins(flat), "{lateral}");
    }
}

#[track_caller]
fn rejection(sql: &str) -> AnalyzeError {
    match analyze_query(
        parse_query(sql).unwrap(),
        &SqlPlannerTableSnapshot::new(&EmptyCatalog),
        &bundle_metadata(&[&Numeric, &Value, &Conversion, &Window]),
        SqlCompileControl::unbounded(),
    ) {
        Err(SqlCompileError::Analyze(error)) => error,
        Err(error) => panic!("{sql}: {error}"),
        Ok(_) => panic!("{sql}: analysis succeeded"),
    }
}

#[test]
fn only_a_lateral_query_after_the_relation_reads_it() {
    use AnalyzeErrorKind as Kind;
    let relations = "FROM (VALUES (1, 2)) o(k, j)";
    for (from, kind, text) in [
        (", (SELECT o.k) u", Kind::UnknownColumn, "o.k"),
        (
            " CROSS JOIN ((VALUES 1) p(i) CROSS JOIN LATERAL (SELECT o.k) u)",
            Kind::UnknownColumn,
            "o.k",
        ),
        (
            ", LATERAL (SELECT k, o.missing) u",
            Kind::UnknownColumn,
            "o.missing",
        ),
        (
            ", (VALUES 1) p(k), LATERAL (SELECT k) u",
            Kind::AmbiguousName,
            "k) u",
        ),
        (
            " RIGHT JOIN LATERAL (SELECT o.k) u ON TRUE",
            Kind::InvalidColumnReference,
            "o.k",
        ),
        (
            " FULL JOIN LATERAL (SELECT 1 WHERE j = 2) u ON TRUE",
            Kind::InvalidColumnReference,
            "j",
        ),
        (
            ", LATERAL (SELECT k, 2) u(a)",
            Kind::MismatchedColumnAliases,
            "LATERAL",
        ),
    ] {
        let sql = format!("SELECT 1 {relations}{from}");
        let error = rejection(&sql);
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        let start = error.span().unwrap().start();
        assert!(sql[start..].starts_with(text), "{sql}: {start}");
    }
}

/// The joins of a plan and the key counts of its aggregates. Both stages of a
/// split aggregate have the same keys.
#[track_caller]
fn aggregation(
    sql: &str,
    expected_identities: usize,
) -> (Vec<(&'static str, JoinKind)>, Vec<usize>) {
    let compiled = sql_source_with_declared_fields_in(
        installed![Aggregate, Numeric, Value, Conversion, Window],
        sql,
        &[
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ],
    );
    let (mut joins, mut keys) = (Vec::new(), Vec::new());
    let mut identities = 0;
    for fragment in compiled.plan().fragments().values() {
        for node in fragment.nodes().values() {
            identities += node
                .expressions
                .iter()
                .flat_map(|unit| unit.definitions())
                .filter(|definition| {
                    matches!(&definition.kind, ExprKind::FunctionCall { function, .. }
                        if function.function_id.as_str().starts_with("builtin.scalar/uuid/"))
                })
                .count();
            match &node.kind {
                NodeKind::HashJoin { kind, .. } => joins.push(("hash", *kind)),
                NodeKind::NestLoopJoin { kind, .. } => joins.push(("loop", *kind)),
                NodeKind::Aggregate { group_by, .. } => keys.push(group_by.len()),
                _ => {}
            }
        }
    }
    assert_eq!(identities, expected_identities, "{sql}");
    keys.dedup();
    (joins, keys)
}

#[test]
fn a_lateral_aggregate_shares_the_right_group_only_for_equality_keys() {
    use JoinKind::{Inner, LeftOuter};
    let global = "(SELECT count(*) AS n FROM t r WHERE r.a = o.a) u";
    let grouped = "(SELECT r.b, count(*) AS n FROM t r WHERE r.a = o.a GROUP BY r.b) u";
    for (sql, join, keys, identities) in [
        // An outer payload does not change the right grouping domain.
        (
            format!("SELECT u.n FROM t o, LATERAL {global}"),
            LeftOuter,
            1,
            0,
        ),
        (
            format!("SELECT o.b, u.n FROM t o, LATERAL {global}"),
            LeftOuter,
            1,
            0,
        ),
        // The residual splits instances of one key. Carry the UUID and b.
        (
            "SELECT o.b, u.n FROM t o, LATERAL (SELECT count(*) AS n FROM t r
                WHERE r.a = o.a AND r.b < o.b) u"
                .to_owned(),
            LeftOuter,
            2,
            1,
        ),
        (
            format!("SELECT u.n FROM t o LEFT JOIN LATERAL {global} ON TRUE"),
            LeftOuter,
            1,
            0,
        ),
        (
            format!("SELECT u.n FROM t o, LATERAL {grouped}"),
            Inner,
            2,
            0,
        ),
        // Grouped before the join, by its own key and the correlated one.
        (
            format!("SELECT o.b, u.n FROM t o LEFT JOIN LATERAL {grouped} ON u.n > 1"),
            LeftOuter,
            2,
            0,
        ),
    ] {
        assert_eq!(
            aggregation(&sql, identities),
            (vec![("hash", join)], vec![keys]),
            "{sql}"
        );
    }
}

/// The scans and joins of a plan, and the limits of its partitioned sorts
/// with the widths of their partition keys.
#[track_caller]
fn partition_limits(sql: &str) -> (usize, usize, Vec<(PartitionTopNType, u64, usize)>) {
    let compiled = sql_source_with_declared_fields_in(
        installed![Aggregate, Numeric, Value, Conversion, Window],
        sql,
        &[
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ],
    );
    let (mut scans, mut joins, mut limits) = (0, 0, Vec::new());
    for fragment in compiled.plan().fragments().values() {
        for node in fragment.nodes().values() {
            match &node.kind {
                NodeKind::Scan { .. } => scans += 1,
                NodeKind::HashJoin { .. } | NodeKind::NestLoopJoin { .. } => joins += 1,
                NodeKind::Sort {
                    mode:
                        SortMode::PartitionTopN {
                            partition_by,
                            limit,
                            kind,
                        },
                    ..
                } => limits.push((*kind, *limit, partition_by.len())),
                _ => {}
            }
        }
    }
    (scans, joins, limits)
}

#[test]
fn a_lateral_limit_ranks_the_rows_of_one_left_row() {
    use PartitionTopNType::{Rank, RowNumber};
    let query = "SELECT r.b FROM t r WHERE r.a = o.a ORDER BY r.b";
    for (join, limit, plan) in [
        ("CROSS", "LIMIT 2", (2, 1, vec![(RowNumber, 2, 1)])),
        ("LEFT", "LIMIT 2", (2, 1, vec![(RowNumber, 2, 1)])),
        (
            "CROSS",
            "FETCH FIRST 2 ROWS WITH TIES",
            (2, 1, vec![(Rank, 2, 1)]),
        ),
        ("LEFT", "OFFSET 3 LIMIT 2", (2, 1, vec![(RowNumber, 5, 1)])),
        // Without a last position every row is ranked.
        ("CROSS", "OFFSET 3", (2, 1, vec![])),
        // The right side is not read.
        ("LEFT", "LIMIT 0", (1, 1, vec![])),
    ] {
        let on = if join == "LEFT" { " ON TRUE" } else { "" };
        let sql = format!("SELECT o.b, u.b FROM t o {join} JOIN LATERAL ({query} {limit}) u{on}");
        assert_eq!(partition_limits(&sql), plan, "{sql}");
    }
}

#[test]
fn a_lateral_aggregate_carries_opaque_left_columns_without_a_right_mask() {
    use novarocks_physical_plan::ResultValueDomain;

    let source = sql_source_with_declared_fields_in(
        installed![
            Aggregate, Numeric, Value, Conversion, Collection, Json, Digest, Text, Window
        ],
        "SELECT o.a, o.b, o.c, o.h, u.n FROM
             (VALUES (1, ARRAY[JSON '1'], ROW(JSON '1'), map(ARRAY['k'], ARRAY[JSON '1']),
                         CAST(X'00' AS HyperLogLog)),
                     (2, NULL, NULL, NULL, NULL)) o(k,a,b,c,h)
             CROSS JOIN LATERAL (SELECT count(*) AS n FROM t r WHERE r.x < o.k) u",
        &[Field::new("x", DataType::Int32, true)],
    );
    let plan = source.plan();
    let fields = &plan.result_port().unwrap().fields;
    assert_eq!(fields.len(), 5);
    assert!(matches!(fields[0].ty.data_type(), DataType::List(_)));
    assert!(matches!(fields[1].ty.data_type(), DataType::Struct(_)));
    assert!(matches!(fields[2].ty.data_type(), DataType::Map(_, _)));
    assert_eq!(fields[3].domain, ResultValueDomain::HyperLogLog);
    let mut carried = Vec::new();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::Aggregate {
                calls, group_by, ..
            } = &node.kind
            {
                for call in calls {
                    if call.binding.phase.consumes_logical_arguments()
                        && call.binding.function.function_id.as_str()
                            == "builtin.aggregate/any_value/v1"
                    {
                        assert!(call.filter_root.is_none());
                        assert_eq!(group_by.len(), 1);
                        let argument = fragment
                            .root_expression(node.id, call.arguments[0])
                            .unwrap();
                        carried.push(argument.ty.clone());
                    }
                }
            }
        }
    }
    assert_eq!(carried.len(), 4);
    for field in &fields[..4] {
        assert!(field.ty.nullable());
        assert!(carried.contains(&field.ty));
    }
}
