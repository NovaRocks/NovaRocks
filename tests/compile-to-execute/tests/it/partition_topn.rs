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

//! Real SQL -> frozen package -> LocalCompiler partition ranking contract.
use crate::programs::programs_with_catalogue;
use arrow::datatypes::DataType;
use novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue;
use novarocks_expression::StaticExprKind;
use novarocks_local_program::{LocalSortMode, PartitionRank, ProgramNodeKind};
use novarocks_sql_testkit::sql_source_in;

#[test]
fn partition_topn_preserves_actual_sql_rank_limit_and_key_roots() {
    for (function, keep, expected_rank) in [
        ("rank", 2, PartitionRank::Rank),
        ("dense_rank", 2, PartitionRank::DenseRank),
        ("row_number", 1, PartitionRank::RowNumber),
    ] {
        // One source field satisfies the existing frozen-read fixture. Explicit
        // order flags differ from the partition prefix and must survive lowering.
        let sql = format!(
            "SELECT k, r FROM (SELECT k, {function}() OVER \
             (PARTITION BY k ORDER BY k DESC NULLS LAST) AS r \
             FROM fixture.source) AS ranked WHERE r <= {keep}"
        );
        let source = sql_source_in(crate::fixtures::product_functions(), &sql, DataType::Int64);
        let catalogue = installed_builtin_owner_catalogue();
        let programs = programs_with_catalogue(&source, &catalogue);
        let mut found = 0;
        for program in programs.values() {
            for node in program.graph().nodes() {
                let ProgramNodeKind::Sort {
                    input,
                    order_by,
                    mode:
                        LocalSortMode::PartitionTopN {
                            partition_by,
                            limit,
                            rank,
                        },
                } = node.kind()
                else {
                    continue;
                };
                found += 1;
                assert_eq!(limit.get(), keep);
                assert_eq!(*rank, expected_rank);
                assert_eq!(partition_by.len(), 1);
                assert_eq!(order_by.len(), 1);
                assert!(partition_by[0].asc);
                assert!(partition_by[0].nulls_first);
                assert!(!order_by[0].asc);
                assert!(!order_by[0].nulls_first);

                let layout = program.graph().nodes()[input.index()].output_layout();
                assert_eq!(layout.schema().fields().len(), 1);
                assert_eq!(layout.schema().field(0).data_type(), &DataType::Int64);
                assert_eq!(partition_by[0].expr.unit, order_by[0].expr.unit);
                assert_ne!(partition_by[0].expr.root, order_by[0].expr.root);
                for expression in [partition_by[0].expr, order_by[0].expr] {
                    let unit = program.unit(expression.unit).unwrap();
                    let root = unit.root(expression.root).unwrap();
                    let definition = unit.definitions().node(root.definition).unwrap();
                    assert!(matches!(definition.kind(), StaticExprKind::Input));
                    let binding = unit
                        .input(root.use_id)
                        .expect("SQL k remains the declared source input");
                    assert_eq!(binding.ordinal, 0);
                    assert_eq!(binding.scope, root.scope);
                    assert_eq!(
                        unit.scope(binding.scope).unwrap().schema().as_ref(),
                        layout.schema().as_ref()
                    );
                    assert_eq!(
                        definition.value_type().unwrap().data_type(),
                        &DataType::Int64
                    );
                    assert!(!definition.value_type().unwrap().nullable());
                }
            }
        }
        assert_eq!(
            found, 1,
            "{function} must lower the original partition limit"
        );
    }
}

#[test]
fn analytic_sort_and_calls_share_the_original_named_key_projection() {
    for (windows, expected_keys) in [
        (
            "WINDOW w AS (PARTITION BY k ORDER BY random()), w2 AS (w)",
            1,
        ),
        (
            "WINDOW w AS (PARTITION BY k ORDER BY random()), w2 AS (PARTITION BY k ORDER BY random())",
            2,
        ),
    ] {
        let sql = format!(
            "SELECT k, row_number() OVER w AS r, dense_rank() OVER w2 AS d
             FROM fixture.source {windows}"
        );
        let source = sql_source_in(crate::fixtures::product_functions(), &sql, DataType::Int64);
        let catalogue = installed_builtin_owner_catalogue();
        let programs = programs_with_catalogue(&source, &catalogue);
        let mut producers = 0;
        let mut groups = 0;
        let mut calls = 0;
        for program in programs.values() {
            for node in program.graph().nodes() {
                match node.kind() {
                    ProgramNodeKind::Project { exprs, .. } => {
                        for expr in exprs {
                            let unit = program.unit(expr.unit).unwrap();
                            let root = unit.root(expr.root).unwrap();
                            let definition = unit.definitions().node(root.definition).unwrap();
                            if !matches!(definition.kind(), StaticExprKind::Input)
                                && definition.value_type().unwrap().data_type()
                                    == &DataType::Float64
                            {
                                // Only random() produces a DOUBLE in this query.
                                producers += 1;
                            }
                        }
                    }
                    ProgramNodeKind::Analytic {
                        input,
                        partition_exprs,
                        order_by_exprs,
                        functions,
                        ..
                    } => {
                        groups += 1;
                        calls += functions.len();
                        assert_eq!(partition_exprs.len(), 1);
                        assert_eq!(order_by_exprs.len(), 1);
                        assert!(partition_exprs[0].asc && partition_exprs[0].nulls_first);
                        assert!(order_by_exprs[0].asc && !order_by_exprs[0].nulls_first);
                        let layout = program.graph().nodes()[input.index()].output_layout();
                        for (key, ty) in [
                            (&partition_exprs[0], DataType::Int64),
                            (&order_by_exprs[0], DataType::Float64),
                        ] {
                            let unit = program.unit(key.expr.unit).unwrap();
                            let root = unit.root(key.expr.root).unwrap();
                            let binding = unit
                                .input(root.use_id)
                                .expect("window keys are projected inputs");
                            assert_eq!(
                                layout.schema().field(binding.ordinal as usize).data_type(),
                                &ty
                            );
                        }
                    }
                    ProgramNodeKind::Sort { order_by, .. } => {
                        for key in order_by {
                            let unit = program.unit(key.expr.unit).unwrap();
                            let root = unit.root(key.expr.root).unwrap();
                            assert!(unit.input(root.use_id).is_some());
                        }
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(
            (producers, groups, calls),
            (expected_keys, expected_keys, 2),
            "{windows}"
        );
    }
}

#[test]
fn unordered_row_number_binds_hash_slots_original_call_and_only_a_safe_upper_bound() {
    for (sql, bound) in [
        (
            "SELECT k,rn FROM (SELECT k,row_number() OVER (PARTITION BY k) rn FROM fixture.source) t WHERE rn = 2",
            Some(2),
        ),
        (
            "SELECT k,row_number() OVER (PARTITION BY k) rn FROM fixture.source",
            None,
        ),
    ] {
        let source = novarocks_sql_testkit::try_sql_source_with_dop_in(
            crate::fixtures::product_functions(),
            sql,
            &[arrow::datatypes::Field::new("k", DataType::Int64, false)],
            Default::default(),
            novarocks_sql_testkit::fixture_optimizer_settings(),
            4,
        )
        .unwrap();
        let catalogue = installed_builtin_owner_catalogue();
        let programs = crate::programs::programs_at_dop(&source, &catalogue, 4);
        let mut found = 0;
        for program in programs.values() {
            let nodes = program.graph().nodes();
            for node in nodes {
                if let ProgramNodeKind::RowNumber { input, spec } = node.kind() {
                    found += 1;
                    assert_eq!(program.graph().profile().pipeline_dop().get(), 4);
                    assert_eq!(spec.limit.map(|k| k.get()), bound);
                    assert_eq!(spec.partition_exprs.len(), 1);
                    assert_eq!(spec.function.return_type, DataType::Int64);
                    assert_eq!(spec.output_columns.len(), 2);
                    let source = &nodes[input.index()];
                    let ProgramNodeKind::LocalExchange {
                        action: novarocks_local_program::LocalExchangeAction::HashToLanes(keys),
                        ..
                    } = source.kind()
                    else {
                        panic!("missing lane routing")
                    };
                    assert_eq!(keys.as_slice(), source.output_layout().slots());
                    assert_eq!(node.stream().hash_slots, *keys);
                    assert_eq!(node.physical_sources().len(), 1);
                    assert_ne!(node.physical_sources(), source.physical_sources());
                }
                assert!(!matches!(node.kind(), ProgramNodeKind::Sort { .. }));
            }
        }
        assert_eq!(found, 1);
    }
}

#[test]
fn switching_from_numbering_to_ranking_only_resorts_after_a_multisource_exchange() {
    use novarocks_local_program::LocalExchangeAction;
    for requested in [1, 4] {
        let source = novarocks_sql_testkit::try_sql_source_with_dop_in(
            crate::fixtures::product_functions(),
            "SELECT a,b,rn,rank() OVER (PARTITION BY b ORDER BY a) AS r
                FROM (
                    SELECT a,b,row_number() OVER (PARTITION BY a) AS rn
                    FROM (SELECT a,b FROM (VALUES (3,1),(2,2),(1,1),(3,2),(2,1),(1,2)) t(a,b)
                          ORDER BY b NULLS FIRST,a LIMIT 100) s
                ) numbered",
            &[arrow::datatypes::Field::new("k", DataType::Int64, false)],
            Default::default(),
            novarocks_sql_testkit::fixture_optimizer_settings(),
            requested,
        )
        .unwrap();
        let catalogue = installed_builtin_owner_catalogue();
        let programs = crate::programs::programs_at_dop(&source, &catalogue, requested);
        let mut groups = 0;
        for program in programs.values() {
            let nodes = program.graph().nodes();
            let Some(rank) = nodes
                .iter()
                .find(|n| matches!(n.kind(), ProgramNodeKind::Analytic { .. }))
            else {
                continue;
            };
            groups += 1;
            assert_eq!(
                program.graph().profile().pipeline_dop().get(),
                requested as usize
            );
            let counter = nodes
                .iter()
                .find(|n| matches!(n.kind(), ProgramNodeKind::RowNumber { .. }))
                .unwrap();
            assert_eq!(counter.stream().ordering.len(), 2);
            assert_eq!(rank.stream().ordering.len(), 2);
            let mut routes = 0;
            let mut sorts = 0;
            for node in nodes {
                match node.kind() {
                    ProgramNodeKind::LocalExchange {
                        action: LocalExchangeAction::HashToLanes(keys),
                        ..
                    } => {
                        routes += 1;
                        assert_eq!(keys.len(), 1);
                    }
                    ProgramNodeKind::Sort {
                        input,
                        mode: LocalSortMode::Partitioned { known_prefix, .. },
                        ..
                    } => {
                        sorts += 1;
                        assert_eq!(*known_prefix, 0);
                        assert!(nodes[input.index()].stream().ordering.is_empty());
                    }
                    _ => {}
                }
            }
            if requested == 1 {
                assert_eq!((routes, sorts), (0, 0));
                assert!(counter.stream().single && rank.stream().single);
            } else {
                assert_eq!((routes, sorts), (2, 1));
                assert_eq!(
                    counter.stream().hash_slots,
                    [counter.stream().ordering[1].slot]
                );
                assert_eq!(rank.stream().hash_slots, [rank.stream().ordering[0].slot]);
            }
        }
        assert_eq!(groups, 1);
    }
}
