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
use arrow::datatypes::{DataType, Field};
use novarocks_functions::testkit::bundle_metadata;
use novarocks_physical_plan::{
    Distribution, NodeKind, PhysicalPlan, RowMultiplicity, SetOperationKind, StagePlacementPolicy,
    ValueOrigin,
};
use novarocks_sql::analyze_error::AnalyzeErrorKind;
use novarocks_sql::compiler::{SqlCompileControl, SqlCompileError};
use novarocks_sql::testkit::NoCatalog;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

/// The set operations of a plan, with the number of inputs and output columns.
fn set_nodes(plan: &PhysicalPlan) -> Vec<(SetOperationKind, usize, usize)> {
    plan.fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter_map(|node| {
            let NodeKind::SetOp { kind, .. } = &node.kind else {
                return None;
            };
            Some((*kind, node.inputs.len(), node.output.columns.len()))
        })
        .collect()
}

#[test]
fn all_keeps_every_input_column_and_groups_from_the_left() {
    let fields = [
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ];
    for (operator, all, distinct) in [
        (
            "INTERSECT",
            SetOperationKind::IntersectAll,
            SetOperationKind::Intersect,
        ),
        (
            "EXCEPT",
            SetOperationKind::ExceptAll,
            SetOperationKind::Except,
        ),
    ] {
        let kinds = |sql: &str| {
            let compiled = sql_source_with_declared_fields_in(
                crate::fixtures::without_builtins(),
                sql,
                &fields,
            );
            set_nodes(compiled.plan())
        };
        // The dropped column still tells rows apart.
        let pair = format!("SELECT a, b FROM t {operator} ALL SELECT b, a FROM t");
        assert_eq!(kinds(&format!("SELECT a FROM ({pair}) s")), [(all, 2, 2)]);
        // ALL is part of the operation: DISTINCT around it stays a second one.
        let mixed = kinds(&format!(
            "SELECT a FROM t {operator} ALL SELECT b FROM t {operator} SELECT b FROM t"
        ));
        assert_eq!(mixed.len(), 2);
        assert!(mixed.contains(&(all, 2, 1)) && mixed.contains(&(distinct, 2, 1)));
    }
}

#[test]
fn corresponding_aligns_one_operation_of_a_chain_by_name() {
    let fields = [
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Boolean, false),
    ];
    let compile = |sql: &str| {
        let compiled =
            sql_source_with_declared_fields_in(crate::fixtures::without_builtins(), sql, &fields);
        let port = compiled.plan().result_port().unwrap();
        let output = port
            .fields
            .iter()
            .map(|field| (field.name.to_string(), field.ty.data_type().clone()))
            .collect::<Vec<_>>();
        (output, set_nodes(compiled.plan()))
    };
    let both = [
        ("a".to_string(), DataType::Int64),
        ("b".to_string(), DataType::Boolean),
    ];
    // The two types have no common type, so a pairing by position cannot
    // compile. The operations around the middle one still pair by position.
    let (output, nodes) = compile(
        "SELECT a, b FROM t UNION ALL SELECT a AS x, b AS y FROM t \
         UNION ALL CORRESPONDING SELECT b, a AS extra, a FROM t \
         UNION ALL SELECT a AS x, b AS y FROM t",
    );
    assert_eq!(output, both);
    assert!(!nodes.is_empty());
    assert!(
        nodes
            .iter()
            .all(|(kind, _, width)| (*kind, *width) == (SetOperationKind::UnionAll, 2)),
        "{nodes:?}"
    );

    let (output, nodes) = compile(
        "SELECT a, b FROM t EXCEPT CORRESPONDING SELECT b, a AS extra, a FROM t \
         UNION ALL SELECT a AS x, b AS y FROM t",
    );
    assert_eq!(output, both);
    assert!(
        nodes.contains(&(SetOperationKind::Except, 2, 2)),
        "{nodes:?}"
    );

    // Each operation keeps only what its two sides share.
    let (output, _) = compile(
        "SELECT a, b, a AS c FROM t UNION CORRESPONDING SELECT b AS \"B\", a FROM t \
         INTERSECT CORRESPONDING SELECT a, b, a AS c FROM t \
         EXCEPT ALL CORRESPONDING SELECT a AS other, b FROM t",
    );
    assert_eq!(output, both[1..]);
}

#[test]
fn corresponding_errors_point_at_the_set_operator() {
    for (sql, kind, message) in [
        (
            "SELECT 1 AS a UNION CORRESPONDING SELECT 2 AS b",
            AnalyzeErrorKind::MismatchedColumnAliases,
            "No corresponding columns",
        ),
        // The repeated name does not have to be a shared one.
        (
            "SELECT 1 AS a, 2 AS \"A\", 3 AS b UNION CORRESPONDING SELECT 4 AS b",
            AnalyzeErrorKind::AmbiguousName,
            "Duplicate columns found when using CORRESPONDING in set operations: a",
        ),
        (
            "SELECT 4 AS b UNION CORRESPONDING SELECT 1 AS a, 2 AS a, 3 AS b",
            AnalyzeErrorKind::AmbiguousName,
            "Duplicate columns found when using CORRESPONDING in set operations: a",
        ),
        (
            "SELECT 1 AS a UNION CORRESPONDING SELECT 2 AS a, 3",
            AnalyzeErrorKind::MissingColumnName,
            "Anonymous columns are not allowed in set operations with CORRESPONDING",
        ),
        (
            "SELECT x FROM missing UNION CORRESPONDING BY (x) SELECT 2 AS x",
            AnalyzeErrorKind::UnsupportedExpression,
            "CORRESPONDING with columns is unsupported",
        ),
    ] {
        let error = analysis_error(sql);
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        assert_eq!(error.message(), message, "{sql}");
        let span = error.span().expect("the position of the operator");
        assert_eq!(Some(span.start()), sql.find("UNION"), "{sql}");
    }
    let sql = "SELECT 1 AS a, 2 AS b UNION CORRESPONDING SELECT true AS b, 3 AS a";
    let error = analysis_error(sql);
    assert_eq!(error.kind(), AnalyzeErrorKind::TypeMismatch, "{error}");
    let span = error.span().expect("the position of the operator");
    assert_eq!(Some(span.start()), sql.find("UNION"));
}

fn analysis_error(sql: &str) -> novarocks_sql::analyze_error::AnalyzeError {
    let result = crate::fixtures::analyze_query(
        novarocks_sql_parser::parser::parse_query(sql).unwrap(),
        &NoCatalog,
        &bundle_metadata(&[&crate::fixtures::authors::Value]),
        SqlCompileControl::unbounded(),
    );
    match result {
        Err(SqlCompileError::Analyze(error)) => error,
        Err(error) => panic!("{sql}: expected an analysis error, got {error:?}"),
        Ok(_) => panic!("{sql}: query reached analysis success"),
    }
}

#[test]
fn union_all_of_constants_stays_in_one_instance() {
    let compiled = sql_source_with_declared_fields_in(
        crate::fixtures::without_builtins(),
        "SELECT 1 UNION ALL SELECT 1",
        &[],
    );
    let plan = compiled.plan();
    assert!(plan.edges().values().all(|edge| {
        edge.partitioning.source == Distribution::Singleton
            && edge.partitioning.destination == Distribution::Singleton
    }));
    assert!(plan.fragments().values().any(|fragment| {
        fragment.stage_placement() == &StagePlacementPolicy::Singleton
            && fragment.nodes().values().any(|node| {
                matches!(
                    &node.kind,
                    NodeKind::SetOp {
                        kind: SetOperationKind::UnionAll,
                        ..
                    }
                ) && node.output_properties.distribution == Distribution::Singleton
            })
    }));
}

#[test]
fn union_all_under_count_preserves_compiled_branch_declarations() {
    let compiled = sql_source_with_declared_fields_in(
        installed![Aggregate],
        "SELECT count(*) AS union_rows FROM (SELECT 1 UNION ALL SELECT 1) s",
        &[],
    );
    let result = compiled.plan().result_port().unwrap();
    assert_eq!(result.fields.len(), 1);
    assert_eq!(result.fields[0].ty.data_type(), &DataType::Int64);
}

#[test]
fn distributed_except_hashes_the_widened_comparison_value_at_the_sender() {
    let compiled = sql_source_with_declared_fields_in(
        crate::fixtures::without_builtins(),
        "SELECT narrow_key FROM t EXCEPT SELECT wide_key FROM t",
        &[
            Field::new("narrow_key", DataType::Int32, false),
            Field::new("wide_key", DataType::Int64, false),
        ],
    );
    let plan = compiled.plan();
    let (stage, set_op) = plan
        .fragments()
        .iter()
        .find_map(|(fragment_id, fragment)| {
            fragment.nodes().values().find_map(|node| {
                matches!(
                    &node.kind,
                    NodeKind::SetOp {
                        kind: SetOperationKind::Except,
                        ..
                    }
                )
                .then_some((fragment_id, node))
            })
        })
        .expect("EXCEPT comparison stage");
    let mut scheme = None;
    for (ordinal, input) in set_op.inputs.iter().enumerate() {
        let edge = plan
            .edges()
            .values()
            .find(|edge| edge.destination.fragment == *stage && edge.destination.node == *input)
            .expect("each comparison input arrives through its hash exchange");
        let Distribution::Hash {
            keys,
            scheme: current,
        } = &edge.partitioning.source
        else {
            panic!("comparison input is not hash partitioned");
        };
        assert_eq!(keys.as_ref(), edge.source.projection.as_ref());
        assert!(scheme.is_none_or(|previous| previous == current));
        scheme = Some(current);

        let sender = &plan.fragments()[&edge.source.fragment];
        let key = &sender.values()[&keys[0]];
        assert_eq!(key.ty.data_type(), &DataType::Int64);
        let receiving_key = edge.destination.receive_mapping[0].1;
        assert_eq!(
            plan.fragments()[stage].values()[&receiving_key]
                .ty
                .data_type(),
            &DataType::Int64
        );
        if ordinal == 0 {
            let ValueOrigin::Expr { node, .. } = key.origin else {
                panic!("the integer input must be converted at the sender");
            };
            assert_eq!(node, sender.root());
            let projection = &sender.nodes()[&node];
            assert!(matches!(&projection.kind, NodeKind::Project { .. }));
            let before_cast = &sender.nodes()[&projection.inputs[0]];
            assert_eq!(
                sender.values()[&before_cast.output.columns[0]]
                    .ty
                    .data_type(),
                &DataType::Int32
            );
        }
    }
}

#[test]
fn values_enters_the_scan_union_through_a_single_copy_round_robin_edge() {
    let compiled = sql_source_with_declared_fields_in(
        crate::fixtures::without_builtins(),
        "SELECT k FROM t UNION ALL VALUES ROW(7)",
        &[Field::new("k", DataType::Int32, false)],
    );
    let plan = compiled.plan();
    let round_robin: Vec<_> = plan
        .edges()
        .values()
        .filter(|edge| {
            edge.partitioning.source == Distribution::RoundRobin
                && edge.partitioning.destination == Distribution::RoundRobin
        })
        .collect();
    let [edge] = round_robin.as_slice() else {
        panic!("one singleton VALUES producer must use a RoundRobin edge");
    };
    assert_eq!(
        edge.partitioning.source_multiplicity,
        RowMultiplicity::SingleCopy
    );
    assert_eq!(
        edge.partitioning.destination_multiplicity,
        RowMultiplicity::SingleCopy
    );
    let source = &plan.fragments()[&edge.source.fragment];
    assert_eq!(source.stage_placement(), &StagePlacementPolicy::Singleton);
    assert!(
        source
            .nodes()
            .values()
            .any(|node| { matches!(&node.kind, NodeKind::Values { .. }) })
    );

    let destination = &plan.fragments()[&edge.destination.fragment];
    assert_eq!(
        destination.stage_placement(),
        &StagePlacementPolicy::ScanWork
    );
    assert!(destination.nodes().values().any(|node| {
        matches!(
            &node.kind,
            NodeKind::SetOp {
                kind: SetOperationKind::UnionAll,
                ..
            }
        ) && node.inputs.contains(&edge.destination.node)
    }));
}

#[test]
fn comparison_set_operations_reuse_both_exact_join_outputs() {
    use super::join_distribution::{hash_edges, partitioned_query};
    for op in ["INTERSECT", "EXCEPT", "INTERSECT ALL", "EXCEPT ALL"] {
        let compiled = partitioned_query(
            &format!(
                "SELECT a.ak FROM a JOIN b ON a.ak=b.bk {op} SELECT c.ck FROM c JOIN d ON c.ck=d.dk"
            ),
            &["ak", "bk", "ck", "dk"],
        );
        let plan = compiled.plan();
        assert_eq!(
            hash_edges(plan),
            [vec!["ak"], vec!["bk"], vec!["ck"], vec!["dk"]]
        );
        let stage = plan
            .fragments()
            .values()
            .find(|f| {
                f.nodes()
                    .values()
                    .any(|n| matches!(n.kind, NodeKind::SetOp { .. }))
            })
            .unwrap();
        assert_eq!(
            stage
                .nodes()
                .values()
                .filter(|n| matches!(n.kind, NodeKind::HashJoin { .. }))
                .count(),
            2
        );
    }
}

#[test]
fn intersection_repartitions_above_window_and_ordered_aggregate() {
    use super::join_distribution::partitioned_query;
    for (statement, window) in [
        (
            "SELECT k,n,row_number() OVER (PARTITION BY k,n ORDER BY k) AS rn FROM g",
            true,
        ),
        (
            "SELECT k,n,array_agg(k ORDER BY k) AS items FROM g GROUP BY k,n",
            false,
        ),
    ] {
        let predicate = if window {
            "rn=1"
        } else {
            "cardinality(items)=1"
        };
        let sql = format!(
            "WITH g AS (SELECT k,count(*) AS n FROM a GROUP BY k), w AS ({statement})
            SELECT k,n FROM w WHERE {predicate} INTERSECT SELECT k,v FROM b"
        );
        let compiled = partitioned_query(&sql, &["k", "v"]);
        let plan = compiled.plan();
        let stage = plan
            .fragments()
            .values()
            .find(|f| {
                f.nodes().values().any(|node| match &node.kind {
                    NodeKind::Window(_) => window,
                    NodeKind::Aggregate { group_by, .. } => !window && group_by.len() == 2,
                    _ => false,
                })
            })
            .expect("second grouping or window");
        assert!(stage.nodes().values().any(
            |node| matches!(&node.kind,NodeKind::Aggregate{group_by,..} if group_by.len()==1)
        ));
        let outgoing = plan
            .edges()
            .values()
            .find(|edge| edge.source.fragment == stage.id())
            .unwrap();
        let Distribution::Hash { keys, .. } = &outgoing.partitioning.source else {
            panic!("comparison requires both keys")
        };
        assert_eq!(keys.len(), 2);
        assert_eq!(keys.as_ref(), outgoing.source.projection.as_ref());
        let target = &plan.fragments()[&outgoing.destination.fragment];
        assert!(
            target
                .nodes()
                .values()
                .any(|node| matches!(node.kind, NodeKind::SetOp { .. }))
        );
    }
}
