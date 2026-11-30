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

const BRANCH_UNION: &str = "SELECT region, count(*) AS n, sum(value) AS total
    FROM ice.db.fact GROUP BY region
    UNION ALL
    SELECT region, count(*) AS n, sum(value) AS total
    FROM ice.db.fact GROUP BY region";
const JOIN_UNION: &str = "SELECT r.region, count(*) AS n, sum(l.value) AS total
    FROM ice.db.fact l JOIN ice.db.fact r ON l.k = r.k GROUP BY r.region
    UNION ALL
    SELECT r.region, count(*) AS n, sum(r.value) AS total
    FROM ice.db.fact l JOIN ice.db.fact r ON l.k = r.k GROUP BY r.region";
const MIXED_UNION: &str = "SELECT region, count(*) AS n, sum(value) AS total
    FROM ice.db.fact GROUP BY region
    UNION ALL
    SELECT r.region, count(*) AS n, sum(l.value) AS total
    FROM ice.db.fact l JOIN ice.db.fact r ON l.k = r.k GROUP BY r.region";

#[test]
fn private_aggregate_union_build_hashes_a_typed_branch_before_the_original_keys() {
    for sql in [BRANCH_UNION, JOIN_UNION, MIXED_UNION] {
        let (query, catalog, layout) = fixture_with_sql(sql);
        assert_eq!(
            private_aggregate_plan_availability(&query, &layout),
            SqlMvPrivateAggregatePlanAvailability::Complete,
        );
        let catalog = SqlPlannerTableSnapshot::new(&catalog);
        let artifact = prepare_private_aggregate_state_build(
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
        crate::planner::optimizer_bridge::to_physical_plan(&optimized.optimized_tree).unwrap();
    }
}

#[test]
fn private_aggregate_union_reads_one_exact_state_bag_and_hides_branch_identity() {
    let (query, catalog, layout) = fixture_with_sql(JOIN_UNION);
    let table = TableIdentity::new("ice", "db", "state");
    assert!(prepare_private_aggregate_result_window(&query, &table, 700, 701, &layout).is_err());
    let artifact =
        prepare_private_aggregate_result_projection(&query, &table, 701, &layout).unwrap();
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
    optimize(analyzed);
}

#[test]
fn private_aggregate_union_requires_the_bound_discriminator_and_common_visible_ordinals() {
    let (query, _, mut layout) = fixture_with_sql(BRANCH_UNION);
    let branch = layout.relations[0].group_keys[0].column;
    layout.state_columns[branch].value_type = FunctionValueType::new(DataType::Int64, false);
    assert_eq!(
        private_aggregate_plan_availability(&query, &layout),
        SqlMvPrivateAggregatePlanAvailability::Unsupported
    );

    let (query, _, layout) = fixture_with_sql(
        "SELECT k, value, count(*) AS n FROM ice.db.fact GROUP BY k, value
         UNION ALL
         SELECT value, k, count(*) AS n FROM ice.db.fact GROUP BY k, value",
    );
    assert_eq!(
        private_aggregate_plan_availability(&query, &layout),
        SqlMvPrivateAggregatePlanAvailability::Unsupported
    );
}
