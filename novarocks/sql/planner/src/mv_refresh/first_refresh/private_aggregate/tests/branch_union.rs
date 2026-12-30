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

const BRANCH_UNION: &str = "SELECT region, count(*) AS n, sum(amount) AS total
    FROM ice.db.fact GROUP BY region
    UNION ALL
    SELECT region, count(*) AS n, sum(amount) AS total
    FROM ice.db.fact GROUP BY region";
const JOIN_UNION: &str = "SELECT r.region, count(*) AS n, sum(l.amount) AS total
    FROM ice.db.fact l JOIN ice.db.fact r ON l.k = r.k GROUP BY r.region
    UNION ALL
    SELECT r.region, count(*) AS n, sum(r.amount) AS total
    FROM ice.db.fact l JOIN ice.db.fact r ON l.k = r.k GROUP BY r.region";
const MIXED_UNION: &str = "SELECT region, count(*) AS n, sum(amount) AS total
    FROM ice.db.fact GROUP BY region
    UNION ALL
    SELECT r.region, count(*) AS n, sum(l.amount) AS total
    FROM ice.db.fact l JOIN ice.db.fact r ON l.k = r.k GROUP BY r.region";

#[test]
fn private_aggregate_union_build_hashes_a_typed_branch_before_the_original_keys() {
    for sql in [BRANCH_UNION, JOIN_UNION, MIXED_UNION] {
        let (query, catalog, layout) = fixture_with_sql(sql);
        assert_eq!(
            private_aggregate_plan_availability(
                sql_catalog![Collection, Mv, Aggregate],
                &query,
                &layout
            ),
            SqlMvPrivateAggregatePlanAvailability::Complete,
        );
        let catalog = SqlPlannerTableSnapshot::new(&catalog);
        let artifact = prepare_private_aggregate_state_build(
            sql_catalog![Collection, Mv, Aggregate],
            &query,
            &SqlMvSnapshotPin::default().with_captured_sources(),
            &layout,
            Some("ice"),
            "db",
        )
        .unwrap();
        assert!(artifact.uses_captured_sources());
        let mut analyzed = super::super::super::analyze_private_aggregate_producer(
            artifact.physical,
            artifact.private_aggregate.unwrap(),
            context(&catalog),
        )
        .unwrap();
        let plan = analyzed.logical_plan_mut_for_mv_partition_sources();
        let LogicalPlanKind::Union(union) = &plan.kind else {
            panic!("expected exact T branches joined by bag union");
        };
        assert!(union.all);
        assert_eq!(union.output_columns.len(), layout.state_columns.len());
        for (actual, expected) in union.output_columns.iter().zip(&layout.state_columns) {
            assert_eq!(actual.name, expected.ddl.name);
            assert_eq!(actual.value_type, expected.value_type);
        }
        assert_eq!(plan.children.len(), 2);
        for (ordinal, branch) in plan.children.iter().enumerate() {
            let LogicalPlanKind::PersistentGroupingHash(hash) = &branch.child(0).kind else {
                panic!("expected a durable hash in every branch");
            };
            assert_eq!(hash.key_columns.len(), 2);
            assert_eq!(hash.algorithm, layout.hash);
            let LogicalPlanKind::Project(key) = &branch.child(0).child(0).kind else {
                panic!("expected typed discriminator projection before the hash");
            };
            let branch_key = key
                .items
                .iter()
                .find(|item| item.output_name == "_mv_branch")
                .unwrap();
            assert_eq!(hash.key_columns[0], branch_key.output_column_id);
            assert_eq!(
                branch_key.expr.value_type,
                FunctionValueType::new(DataType::Int32, false)
            );
            assert!(matches!(
                branch_key.expr.kind,
                ExprKind::Literal(LiteralValue::Int(value)) if value == ordinal as i64
            ));
        }
        let optimized = optimize(analyzed);
        crate::planner::optimizer_bridge::to_physical_plan(
            &optimized.optimized_tree,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    }
}

#[test]
fn private_aggregate_union_reads_one_exact_state_bag_and_hides_branch_identity() {
    let (query, catalog, layout) = fixture_with_sql(JOIN_UNION);
    let table = TableIdentity::new("ice", "db", "state");
    let window = prepare_private_aggregate_result_window(
        sql_catalog![Mv, Aggregate],
        &query,
        &table,
        700,
        701,
        &layout,
    )
    .unwrap();
    let artifact = prepare_private_aggregate_result_projection(
        sql_catalog![Mv, Aggregate],
        &query,
        &table,
        701,
        &layout,
    )
    .unwrap();
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let mut analyzed = super::super::super::analyze_private_aggregate_producer(
        artifact.physical,
        artifact.private_aggregate.unwrap(),
        context(&catalog),
    )
    .unwrap();
    let plan = analyzed.logical_plan_mut_for_mv_partition_sources();
    let LogicalPlanKind::Project(result) = &plan.kind else {
        panic!("expected the state finish projection");
    };
    assert_eq!(
        result
            .items
            .iter()
            .map(|item| item.output_name.as_str())
            .collect::<Vec<_>>(),
        ["region", "n", "total"]
    );
    assert!(matches!(
        &result.items[0].expr.kind,
        ExprKind::ColumnRef { column, .. } if column == "_mv_key_0"
    ));
    let mut input = &*plan;
    while let [child] = input.children.as_slice() {
        assert!(matches!(input.kind, LogicalPlanKind::Project(_)));
        input = child;
    }
    let LogicalPlanKind::Scan(scan) = &input.kind else {
        panic!("expected one exact T bag, with no DISTINCT, aggregation or filter");
    };
    let ScanSource::Sql(source) = &scan.table.source;
    assert_eq!(source.table.table, "state");
    assert_eq!(
        source.kind,
        SqlScanKind::Data {
            version: SqlTableVersionSelector::Snapshot(701)
        }
    );
    let mut signed =
        super::super::super::analyze_private_aggregate_result_window(window, context(&catalog))
            .unwrap();
    let mut input = &*signed.logical_plan_mut_for_mv_partition_sources();
    assert!(
        ImvActionColumn::declared(&crate::planner::plan_output_columns(input).unwrap())
            .unwrap()
            .is_some()
    );
    while let [child] = input.children.as_slice() {
        input = child;
    }
    let LogicalPlanKind::Scan(scan) = &input.kind else {
        panic!("expected one signed T scan")
    };
    let ScanSource::Sql(source) = &scan.table.source;
    assert_eq!(source.table.table, "state");
    assert_eq!(
        source.kind,
        SqlScanKind::Delta {
            from_snapshot_id: 700,
            to_snapshot_id: 701
        }
    );
    optimize(signed);
    optimize(analyzed);
}

#[test]
fn private_aggregate_union_requires_the_bound_discriminator_and_common_visible_ordinals() {
    let (query, _, mut layout) = fixture_with_sql(BRANCH_UNION);
    let branch = layout.relations[0].group_keys[0].column;
    layout.state_columns[branch].value_type = FunctionValueType::new(DataType::Int64, false);
    assert_eq!(
        private_aggregate_plan_availability(sql_catalog![Aggregate], &query, &layout),
        SqlMvPrivateAggregatePlanAvailability::Unsupported
    );

    let (query, _, layout) = fixture_with_sql(
        "SELECT k, value, count(*) AS n FROM ice.db.fact GROUP BY k, value
         UNION ALL
         SELECT value, k, count(*) AS n FROM ice.db.fact GROUP BY k, value",
    );
    assert_eq!(
        private_aggregate_plan_availability(sql_catalog![Aggregate], &query, &layout),
        SqlMvPrivateAggregatePlanAvailability::Unsupported
    );
}

fn signed_fixture(
    sql: &str,
    join: bool,
    left_active: bool,
) -> (
    SqlMvFirstRefreshArtifact,
    Catalog,
    SqlMvAggregateStateTableLayout,
    Vec<super::super::branch_union::SqlMvPrivateAggregateBranchWindow>,
) {
    use super::super::branch_union::{
        SqlMvPrivateAggregateBranchWindow, private_aggregate_union_incremental_available,
    };
    let (query, catalog, layout) = fixture_with_sql(sql);
    let (resolved, _, _) = crate::analyzer::analyze(
        sql_catalog![Collection, Value, Mv, Aggregate],
        &query,
        &catalog,
        "db",
    )
    .unwrap();
    let facts = SqlResolvedMvRefreshInput::checked_for_test(resolved)
        .unwrap()
        .create_persistence_facts()
        .unwrap();
    let roster = facts.union_branches();
    assert!(private_aggregate_union_incremental_available(
        sql_catalog![Collection, Value, Mv, Aggregate],
        &query,
        &layout,
        roster
    ));
    assert!(!private_aggregate_union_incremental_available(
        sql_catalog![Collection, Value, Mv, Aggregate],
        &query,
        &layout,
        &roster[..1]
    ));
    let windows = roster
        .iter()
        .enumerate()
        .map(|(ordinal, branch)| {
            let source = |occurrence, qualifier: &str, changed| {
                super::super::join_delta_source::SqlMvPrivateAggregateSourceWindow {
                    occurrence,
                    table: TableIdentity::new("ice", "db", "fact"),
                    qualifier: qualifier.to_owned(),
                    from_snapshot: 42,
                    to_snapshot: if changed { 43 } else { 42 },
                    has_delta: changed,
                    equivalent_context_from: None,
                }
            };
            let changed = ordinal != 0 || left_active;
            if join {
                let [left, right] = branch.relation_occurrence_ids() else {
                    panic!("expected two JOIN occurrences")
                };
                SqlMvPrivateAggregateBranchWindow::Join([
                    source(*left, "l", changed),
                    source(*right, "r", changed),
                ])
            } else {
                let [occurrence] = branch.relation_occurrence_ids() else {
                    panic!("expected one source")
                };
                SqlMvPrivateAggregateBranchWindow::Single(source(*occurrence, "fact", changed))
            }
        })
        .collect();
    let artifact = prepare_private_aggregate_state_build(
        sql_catalog![Collection, Value, Mv, Aggregate],
        &query,
        &SqlMvSnapshotPin::default().with_captured_sources(),
        &layout,
        Some("ice"),
        "db",
    )
    .unwrap();
    (artifact, catalog, layout, windows)
}

#[test]
fn private_aggregate_signed_union_skips_a_net_zero_arm_without_renumbering() {
    let (malformed, catalog, layout, mut windows) = signed_fixture(BRANCH_UNION, false, false);
    let super::super::branch_union::SqlMvPrivateAggregateBranchWindow::Single(inactive) =
        &mut windows[0]
    else {
        panic!("expected the original one-source arm");
    };
    inactive.qualifier = "foreign".into();
    let target = state_target(&catalog);
    let snapshot = SqlPlannerTableSnapshot::new(&catalog);
    let rejected = super::super::super::analyze_private_aggregate_producer(
        malformed.physical,
        PrivateAggregateComputation::UnionIncremental {
            layout,
            windows,
            target,
        },
        context(&snapshot),
    );
    assert!(rejected.is_err());

    let (artifact, catalog, layout, windows) = signed_fixture(BRANCH_UNION, false, false);
    let expected = windows[1].sources()[0].occurrence;
    let target = state_target(&catalog);
    let snapshot = SqlPlannerTableSnapshot::new(&catalog);
    let mut analyzed = super::super::super::analyze_private_aggregate_producer(
        artifact.physical,
        PrivateAggregateComputation::UnionIncremental {
            layout,
            windows,
            target: target.clone(),
        },
        context(&snapshot),
    )
    .unwrap();
    let plan = analyzed.logical_plan_mut_for_mv_partition_sources();
    let outputs = crate::planner::plan_output_columns(plan).unwrap();
    assert!(ImvActionColumn::declared(&outputs).unwrap().is_some());
    let mut nodes = vec![&*plan];
    let mut scans = Vec::new();
    let mut branch_value = None;
    while let Some(node) = nodes.pop() {
        if let LogicalPlanKind::Scan(scan) = &node.kind {
            let ScanSource::Sql(source) = &scan.table.source;
            scans.push((
                source.table.table.as_str(),
                source.kind.clone(),
                source.mv_occurrence,
            ));
        }
        if let LogicalPlanKind::Project(project) = &node.kind {
            for item in &project.items {
                if item.output_name == "_mv_branch"
                    && let ExprKind::Literal(LiteralValue::Int(value)) = item.expr.kind
                {
                    assert_eq!(
                        item.expr.value_type,
                        FunctionValueType::new(DataType::Int32, false)
                    );
                    branch_value = Some(value);
                }
            }
        }
        nodes.extend(&node.children);
    }
    assert_eq!(branch_value, Some(1));
    assert_eq!(scans.len(), 2);
    assert!(scans.contains(&(
        "fact",
        SqlScanKind::Delta {
            from_snapshot_id: 42,
            to_snapshot_id: 43
        },
        Some(expected)
    )));
    assert!(scans.contains(&(
        "state",
        SqlScanKind::Data {
            version: SqlTableVersionSelector::Snapshot(701)
        },
        None
    )));
    let analyzed = analyzed
        .into_mv_content_change_stream(&target, &SqlCompileControl::unbounded())
        .unwrap();
    let optimized = optimize(analyzed);
    crate::planner::optimizer_bridge::to_physical_plan(
        &optimized.optimized_tree,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
}

#[test]
fn private_aggregate_signed_join_union_keeps_every_original_occurrence() {
    let (artifact, catalog, layout, windows) = signed_fixture(JOIN_UNION, true, true);
    let expected = windows
        .iter()
        .flat_map(|arm| arm.sources())
        .map(|input| input.occurrence)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(expected.len(), 4);
    let target = state_target(&catalog);
    let snapshot = SqlPlannerTableSnapshot::new(&catalog);
    let mut analyzed = super::super::super::analyze_private_aggregate_producer(
        artifact.physical,
        PrivateAggregateComputation::UnionIncremental {
            layout,
            windows,
            target: target.clone(),
        },
        context(&snapshot),
    )
    .unwrap();
    let plan = analyzed.logical_plan_mut_for_mv_partition_sources();
    assert!(matches!(&plan.kind, LogicalPlanKind::Union(union) if union.all));
    let outputs = crate::planner::plan_output_columns(plan).unwrap();
    assert!(ImvActionColumn::declared(&outputs).unwrap().is_some());
    let mut nodes = vec![&*plan];
    let mut signed = Vec::new();
    let mut historical = Vec::new();
    while let Some(node) = nodes.pop() {
        if let LogicalPlanKind::Scan(scan) = &node.kind {
            let ScanSource::Sql(source) = &scan.table.source;
            if let Some(occurrence) = source.mv_occurrence {
                match source.kind {
                    SqlScanKind::Delta {
                        from_snapshot_id: 42,
                        to_snapshot_id: 43,
                    } => signed.push(occurrence),
                    SqlScanKind::FrozenInputSet { .. } => historical.push(occurrence),
                    _ => panic!("unexpected source selection: {:?}", source.kind),
                }
            }
        }
        nodes.extend(&node.children);
    }
    assert_eq!(signed.len(), 4);
    assert_eq!(historical.len(), 4);
    assert_eq!(
        signed
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        expected
    );
    assert_eq!(
        historical
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        expected
    );
    let analyzed = analyzed
        .into_mv_content_change_stream(&target, &SqlCompileControl::unbounded())
        .unwrap();
    let optimized = optimize(analyzed);
    crate::planner::optimizer_bridge::to_physical_plan(
        &optimized.optimized_tree,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
}
