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

mod append_extrema;
mod branch_union;
mod independent_operands;
mod scoped_average_repair;
mod scoped_distinct_repair;
mod scoped_extrema_repair;
mod scoped_sketch_repair;
mod signed_fan_in;
use crate::{
    analyze_error::AnalyzeError,
    catalog::{PlannerTableProvider, ResolvedAnalyzerTable},
    compiler::{
        OptimizerWorkerCount, SqlCompileControl, SqlCompiler, SqlOptimizeRequest,
        SqlPlannerTableSnapshot, SqlPlanningEnvironment,
    },
    planner::table::{SqlScanSource, SqlTableIdentity, TableDef},
    planning::mv::SqlResolvedMvRefreshInput,
};
use novarocks_catalog_types::schema::ColumnDef;

struct Catalog {
    state: Vec<ColumnDef>,
}

impl Catalog {
    fn build(&self, table: &str, version: SqlTableVersionSelector) -> ResolvedAnalyzerTable {
        let columns = match table {
            "fact" | "fact_east" | "fact_west" => vec![
                field("k", DataType::Int64, true),
                field("integer_key", DataType::Int32, true),
                field("required_key", DataType::Int64, false),
                field("value", DataType::Int64, true),
                field("flag", DataType::Boolean, true),
                field("precise", DataType::Decimal128(10, 2), false),
                field("amount", DataType::Decimal128(18, 2), true),
                field("fee", DataType::Decimal128(18, 2), true),
                field("floating_key", DataType::Float64, true),
                field("region", DataType::Utf8View, true),
            ],
            "state" => self.state.clone(),
            _ => panic!("unexpected relation in private aggregate artifact: {table}"),
        };
        let plan = TableDef {
            name: table.to_owned(),
            columns,
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: ScanSource::Sql(SqlScanSource::new(
                crate::compiler::mv_rewrite::test_target_binding(),
                SqlTableIdentity {
                    catalog: "ice".into(),
                    namespace: "db".into(),
                    table: table.to_owned(),
                },
                SqlScanKind::Data { version },
            )),
        };
        ResolvedAnalyzerTable::from_planner(Some("ice"), "db", plan)
    }
}

impl PlannerTableProvider for Catalog {
    fn resolve_table_for_analysis(
        &self,
        _: Option<&str>,
        _: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        assert!(
            matches!(table, "fact" | "fact_east" | "fact_west"),
            "a state result must use the exact T snapshot"
        );
        Ok(self.build(table, SqlTableVersionSelector::Current))
    }

    fn resolve_table_version_for_analysis(
        &self,
        _: Option<&str>,
        _: &str,
        table: &str,
        _: &ast::QueryPeriod,
    ) -> Result<ResolvedAnalyzerTable, AnalyzeError> {
        assert_eq!(
            table, "state",
            "a cold T projection cannot recapture the base"
        );
        Ok(self.build(table, SqlTableVersionSelector::Snapshot(701)))
    }
}

fn field(name: &str, data_type: DataType, nullable: bool) -> ColumnDef {
    ColumnDef {
        name: name.to_owned(),
        data_type,
        nullable,
        logical_type: None,
        write_default: None,
    }
}

fn context<'a>(
    catalog: &'a SqlPlannerTableSnapshot<'a>,
) -> super::super::SqlMvPrivateAggregateWindowAnalyzeContext<'a> {
    let installation = installation![Numeric, Text, Collection, Value, Mv, Aggregate];

    super::super::SqlMvPrivateAggregateWindowAnalyzeContext {
        current_catalog: Some("ice".into()),
        current_database: "db".into(),
        optimizer_settings: Default::default(),
        environment: SqlPlanningEnvironment::Distributed,
        catalog,
        functions: installation.metadata(),
        sealed_functions: installation.clone(),
        constant_policy: crate::constant::test_constant_policy(),
        control: SqlCompileControl::unbounded(),
    }
}

fn fixture() -> (ast::Query, Catalog, SqlMvAggregateStateTableLayout) {
    fixture_with_sql(
        "SELECT count(*) AS size, sum(value) AS total, sum(value) AS repeated FROM ice.db.fact GROUP BY k",
    )
}

fn with_t_layout(mut catalog: Catalog, layout: &SqlMvAggregateStateTableLayout) -> Catalog {
    catalog.state = layout
        .state_columns
        .iter()
        .map(|decl| {
            field(
                &decl.ddl.name,
                decl.value_type.data_type().clone(),
                decl.value_type.nullable(),
            )
        })
        .collect();
    catalog
}

fn resolved_sketch_fixture(sql: &str) -> (ast::Query, Catalog, SqlMvAggregateStateTableLayout) {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let catalog = Catalog { state: Vec::new() };
    let layout = resolved_sketch_layout(&query, &catalog, &SqlCompileControl::unbounded()).unwrap();
    (query, with_t_layout(catalog, &layout), layout)
}

fn fixture_with_sql(sql: &str) -> (ast::Query, Catalog, SqlMvAggregateStateTableLayout) {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let catalog = Catalog { state: Vec::new() };
    let (resolved, _, _) = crate::analyzer::analyze(
        sql_catalog![Numeric, Collection, Value, Mv, Aggregate],
        &query,
        &catalog,
        "db",
    )
    .unwrap();
    let layout = SqlResolvedMvRefreshInput::checked_for_test(resolved)
        .unwrap()
        .aggregate_state_table_layout(crate::sql_mode::SqlMode::default().decimal_overflow_policy())
        .unwrap()
        .unwrap();
    (query, with_t_layout(catalog, &layout), layout)
}

#[test]
fn private_aggregate_build_uses_complete_witness_and_previous_result_roles() {
    let (query, catalog, layout) = fixture_with_sql(
        "SELECT min(value) AS low, count(DISTINCT value) AS cardinality FROM ice.db.fact",
    );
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
    let analyzed = super::super::analyze_private_aggregate_producer(
        artifact.physical,
        artifact.private_aggregate.unwrap(),
        context(&catalog),
    )
    .unwrap();
    optimize(analyzed);
}

#[test]
fn private_aggregate_fan_in_build_is_complete_over_both_original_inputs() {
    let (query, catalog, layout) = fixture_with_sql(
        "SELECT region, count(*) AS n, sum(value) AS total FROM (SELECT region, value FROM ice.db.fact_east UNION ALL SELECT region, value FROM ice.db.fact_west) u GROUP BY region",
    );
    assert_eq!(
        private_aggregate_plan_availability(
            sql_catalog![Collection, Mv, Aggregate],
            &query,
            &layout
        ),
        SqlMvPrivateAggregatePlanAvailability::Complete,
    );
    assert_eq!(layout.relations[0].group_keys.len(), 1);
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let pin = SqlMvSnapshotPin::from_entries_for_tests(&[
        (0, "ice.db.fact_east", 41, "east-incarnation"),
        (1, "ice.db.fact_west", 61, "west-incarnation"),
    ]);
    let pinned = prepare_private_aggregate_state_build(
        sql_catalog![Collection, Mv, Aggregate],
        &query,
        &pin,
        &layout,
        Some("ice"),
        "db",
    )
    .unwrap();
    let ast::SetExpr::Select(pinned_select) = pinned.physical.query.body.as_ref() else {
        panic!("the top-level aggregate remains a SELECT");
    };
    let expected = novarocks_sql_parser::parser::parse_query(
        "SELECT region FROM (SELECT region, value FROM ice.db.fact_east FOR VERSION AS OF 41 UNION ALL SELECT region, value FROM ice.db.fact_west FOR VERSION AS OF 61) u",
    )
    .unwrap();
    let ast::SetExpr::Select(expected) = expected.body.as_ref() else {
        panic!("expected a SELECT");
    };
    use ast::SyntaxEq;
    assert!(
        pinned_select
            .from
            .as_ref()
            .unwrap()
            .syntax_eq(expected.from.as_ref().unwrap())
    );

    let artifact = prepare_private_aggregate_state_build(
        sql_catalog![Collection, Mv, Aggregate],
        &query,
        &pin.with_captured_sources(),
        &layout,
        Some("ice"),
        "db",
    )
    .unwrap();
    let mut analyzed = super::super::analyze_private_aggregate_producer(
        artifact.physical,
        artifact.private_aggregate.unwrap(),
        context(&catalog),
    )
    .unwrap();
    fn collect_sources<'a>(node: &'a LogicalPlanNode, names: &mut Vec<&'a str>) {
        if let LogicalPlanKind::Scan(scan) = &node.kind {
            let ScanSource::Sql(source) = &scan.table.source;
            names.push(source.table.table.as_str());
        }
        for child in &node.children {
            collect_sources(child, names);
        }
    }
    let mut sources = Vec::new();
    collect_sources(
        analyzed.logical_plan_mut_for_mv_partition_sources(),
        &mut sources,
    );
    assert_eq!(sources, ["fact_east", "fact_west"]);
    let optimized = optimize(analyzed);
    crate::planner::optimizer_bridge::to_physical_plan(
        &optimized.optimized_tree,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
}

#[test]
fn private_aggregate_complete_boolean_and_bounded_decimal_average_keep_original_types() {
    let (query, catalog, layout) = fixture_with_sql(
        "SELECT bool_and(flag) AS all_flags, bool_or(flag) AS any_flag, avg(precise) AS mean FROM ice.db.fact GROUP BY k",
    );
    assert_eq!(
        private_aggregate_plan_availability(
            sql_catalog![Collection, Mv, Aggregate],
            &query,
            &layout
        ),
        SqlMvPrivateAggregatePlanAvailability::CompleteAndIncremental,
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
    let analyzed = super::super::analyze_private_aggregate_producer(
        artifact.physical,
        artifact.private_aggregate.unwrap(),
        context(&catalog),
    )
    .unwrap();
    optimize(analyzed);
}

#[test]
fn private_aggregate_bigint_average_keeps_ordinary_call_with_runtime_proof() {
    let (query, catalog, layout) =
        fixture_with_sql("SELECT avg(value) AS mean FROM ice.db.fact GROUP BY k");
    assert_eq!(
        private_aggregate_plan_availability(sql_catalog![Numeric, Mv, Aggregate], &query, &layout),
        SqlMvPrivateAggregatePlanAvailability::Complete,
    );
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let artifact = prepare_private_aggregate_state_build(
        sql_catalog![Numeric, Mv, Aggregate],
        &query,
        &SqlMvSnapshotPin::default().with_captured_sources(),
        &layout,
        Some("ice"),
        "db",
    )
    .unwrap();
    let mut analyzed = super::super::analyze_private_aggregate_producer(
        artifact.physical,
        artifact.private_aggregate.unwrap(),
        context(&catalog),
    )
    .unwrap();
    let plan = analyzed.logical_plan_mut_for_mv_partition_sources();
    let LogicalPlanKind::Aggregate(group) = &plan.child(0).child(0).kind else {
        panic!("expected grouped proof reductions");
    };
    let names = group
        .aggregates
        .iter()
        .map(|call| call.source.binding().resolved().function_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            "builtin.aggregate/avg/v1",
            "builtin.aggregate/count/v1",
            "builtin.aggregate/count/v1",
            "builtin.aggregate/sum/v1",
        ],
    );
    optimize(analyzed);
}

#[test]
fn private_aggregate_grouping_refuses_unproven_visible_float_representatives() {
    let (visible, _, layout) = fixture_with_sql(
        "SELECT floating_key, count(*) AS n FROM ice.db.fact GROUP BY floating_key",
    );
    assert_eq!(
        private_aggregate_plan_availability(sql_catalog![Aggregate], &visible, &layout),
        SqlMvPrivateAggregatePlanAvailability::Unsupported,
    );
    let (hidden, _, layout) =
        fixture_with_sql("SELECT count(*) AS n FROM ice.db.fact GROUP BY floating_key");
    assert!(
        private_aggregate_plan_availability(sql_catalog![Aggregate], &hidden, &layout)
            .can_apply_incremental(),
    );
}

fn optimize(analyzed: crate::compiler::SqlAnalyzedQuery) -> crate::compiler::SqlOptimizedOutput {
    use crate::planning::dml::{DmlStatisticsEvidence, DmlStatisticsSnapshot};
    let statistics = DmlStatisticsSnapshot::from_evidence([DmlStatisticsEvidence::Missing {
        binding: crate::compiler::mv_rewrite::test_target_binding(),
        label: "ice.db.private_aggregate_fixture".to_string(),
        reason: "the bound fixture does not publish statistics".to_string(),
    }]);
    SqlCompiler::optimize(SqlOptimizeRequest::new(
        analyzed,
        &statistics,
        OptimizerWorkerCount::UNKNOWN,
        SqlCompileControl::unbounded(),
    ))
    .unwrap()
    .into_optimized_output()
    .unwrap()
}

#[test]
fn private_aggregate_build_emits_all_state_lanes_for_repeated_calls() {
    let (query, catalog, layout) = fixture();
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
    let mut analyzed = super::super::analyze_private_aggregate_producer(
        artifact.physical,
        artifact.private_aggregate.unwrap(),
        context(&catalog),
    )
    .unwrap();
    let plan = analyzed.logical_plan_mut_for_mv_partition_sources();
    assert!(matches!(
        plan.child(0).kind,
        LogicalPlanKind::PersistentGroupingHash(_)
    ));
    let outputs = crate::planner::plan_output_columns(plan).unwrap();
    assert_eq!(outputs.len(), layout.state_columns.len());
    for (actual, expected) in outputs.iter().zip(&layout.state_columns) {
        assert_eq!(actual.name, expected.ddl.name);
        assert_eq!(actual.value_type, expected.value_type);
    }
    let optimized = optimize(analyzed);
    crate::planner::optimizer_bridge::to_physical_plan(
        &optimized.optimized_tree,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
}

#[test]
fn private_aggregate_result_window_projects_through_one_exact_signed_state_scan() {
    let (query, catalog, layout) = fixture();
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let artifact = prepare_private_aggregate_result_window(
        sql_catalog![Mv, Aggregate],
        &query,
        &TableIdentity::new("ice", "db", "state"),
        700,
        701,
        &layout,
    )
    .unwrap();
    let mut analyzed =
        super::super::analyze_private_aggregate_result_window(artifact, context(&catalog)).unwrap();
    let root = analyzed.logical_plan_mut_for_mv_partition_sources();
    let outputs = crate::planner::plan_output_columns(root).unwrap();
    assert_eq!(
        outputs
            .iter()
            .filter(|column| !column.is_internal)
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["size", "total", "repeated"]
    );
    assert!(ImvActionColumn::declared(&outputs).unwrap().is_some());
    let mut scan = &*root;
    while let [child] = scan.children.as_slice() {
        scan = child;
    }
    let LogicalPlanKind::Scan(scan) = &scan.kind else {
        panic!("expected one exact state scan");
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
    optimize(analyzed);
}

#[test]
fn required_key_writes_nullable_private_state_on_build_and_change() {
    let sql = "SELECT required_key, count(*) AS n FROM ice.db.fact GROUP BY required_key";
    let (query, catalog, layout) = fixture_with_sql(sql);
    let key = layout.relations[0].group_keys[0].column;
    assert!(layout.state_columns[key].value_type.nullable());
    let artifact = prepare_private_aggregate_state_build(
        sql_catalog![Collection, Mv, Aggregate],
        &query,
        &SqlMvSnapshotPin::default().with_captured_sources(),
        &layout,
        Some("ice"),
        "db",
    )
    .unwrap();
    let analyzed = super::super::analyze_private_aggregate_producer(
        artifact.physical,
        artifact.private_aggregate.unwrap(),
        context(&SqlPlannerTableSnapshot::new(&catalog)),
    )
    .unwrap();
    optimize(analyzed);
    check_incremental_state_plan((query, catalog, layout));
}

#[test]
fn private_aggregate_incremental_preserves_a_signed_t_candidate() {
    let (query, _, layout) = fixture();
    assert_eq!(
        private_aggregate_plan_availability(
            sql_catalog![Collection, Value, Mv, Aggregate],
            &query,
            &layout,
        ),
        SqlMvPrivateAggregatePlanAvailability::Complete
    );
    for input in [
        fixture_with_sql(
            "SELECT count(*) AS size, sum(amount) AS total, sum(amount) AS repeated FROM ice.db.fact GROUP BY k",
        ),
        fixture_with_sql(
            "SELECT sum(precise) AS total, avg(precise) AS mean FROM ice.db.fact GROUP BY k",
        ),
        fixture_with_sql(
            "SELECT bool_and(flag) AS every_flag, bool_or(flag) AS any_flag FROM ice.db.fact GROUP BY k",
        ),
    ] {
        check_incremental_state_plan(input);
    }
}

fn check_incremental_state_plan(
    (query, catalog, layout): (ast::Query, Catalog, SqlMvAggregateStateTableLayout),
) {
    assert!(
        private_aggregate_plan_availability(
            sql_catalog![Collection, Value, Mv, Aggregate],
            &query,
            &layout
        )
        .can_apply_incremental()
    );
    let artifact = prepare_private_aggregate_state_build(
        sql_catalog![Collection, Value, Mv, Aggregate],
        &query,
        &SqlMvSnapshotPin::default().with_captured_sources(),
        &layout,
        Some("ice"),
        "db",
    )
    .unwrap();
    let target = state_target(&catalog);
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let private = PrivateAggregateComputation::Incremental {
        layout: layout.clone(),
        source: StateWindow {
            table: TableIdentity::new("ice", "db", "fact"),
            from: 42,
            to: 43,
        },
        target,
    };
    assert_signed_state_output(artifact, private, &layout, &catalog);
}

fn state_target(catalog: &Catalog) -> SqlMvContentApplyTarget {
    let table = TableIdentity::new("ice", "db", "state");
    let state_fields = catalog
        .state
        .iter()
        .cloned()
        .map(|field| (field.name.clone(), field))
        .collect();
    let partition = arrow::datatypes::Field::new("k", DataType::Int64, true);
    SqlMvContentApplyTarget::try_new(
        table,
        crate::compiler::mv_rewrite::test_target_binding(),
        "abi-fixture".into(),
        701,
        state_fields,
        [
            field("_spec_id", DataType::Int32, false),
            field("_partition", DataType::Struct(vec![partition].into()), true),
        ],
        vec![1],
    )
    .unwrap()
}

fn assert_signed_state_output(
    artifact: SqlMvFirstRefreshArtifact,
    private: PrivateAggregateComputation,
    layout: &SqlMvAggregateStateTableLayout,
    catalog: &SqlPlannerTableSnapshot<'_>,
) {
    let mut analyzed = super::super::analyze_private_aggregate_producer(
        artifact.physical,
        private,
        context(catalog),
    )
    .unwrap();
    let plan = analyzed.logical_plan_mut_for_mv_partition_sources();
    let outputs = crate::planner::plan_output_columns(plan).unwrap();
    assert!(ImvActionColumn::declared(&outputs).unwrap().is_some());
    let state = outputs
        .iter()
        .filter(|column| !column.is_internal)
        .collect::<Vec<_>>();
    assert_eq!(state.len(), layout.state_columns.len());
    for (actual, expected) in state.into_iter().zip(&layout.state_columns) {
        assert_eq!(actual.name, expected.ddl.name);
        assert_eq!(actual.value_type, expected.value_type);
    }
    optimize(analyzed);
}

#[test]
fn private_aggregate_partition_rebuild_signs_only_the_proved_identity_scope() {
    use novarocks_connector_types::{
        ConnectorChangePartitionTransform, ConnectorChangePartitionValue,
        ConnectorExactSourcePartitionField, ConnectorExactSourcePartitionSlice,
    };
    use std::sync::Arc;

    let (query, catalog, layout) =
        fixture_with_sql("SELECT k, count(*) AS n FROM ice.db.fact GROUP BY region, k");
    let artifact = prepare_private_aggregate_state_build(
        sql_catalog![Aggregate],
        &query,
        &SqlMvSnapshotPin::default().with_captured_sources(),
        &layout,
        Some("ice"),
        "db",
    )
    .unwrap();
    let field = ConnectorExactSourcePartitionField {
        source_field_id: bytes::Bytes::from_static(&[0, 0, 0, 2]),
        transform: ConnectorChangePartitionTransform::Identity,
    };
    let affected = ConnectorExactSourcePartitionSlice::try_new(
        vec![field],
        Arc::from(vec![vec![ConnectorChangePartitionValue::String(
            Arc::from("west"),
        )]]),
    )
    .unwrap();
    let source = super::super::SqlMvPartitionSourceBinding::new(
        crate::compiler::SqlMvRelationOccurrenceId::new(9),
        TableIdentity::new("ice", "db", "fact"),
        "fact".into(),
        43,
        crate::compiler::mv_rewrite::test_target_binding(),
    );
    let scope = partition_replace::PartitionReplacement {
        sources: vec![source],
        target: state_target(&catalog),
        group_key_ordinals: vec![0],
        affected,
    };
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let private = PrivateAggregateComputation::PartitionReplace {
        layout: layout.clone(),
        scope,
    };
    assert_signed_state_output(artifact, private, &layout, &catalog);
}

#[test]
fn private_aggregate_join_delta_keeps_occurrences_and_skips_a_net_zero_branch() {
    for sql in [
        "SELECT count(*) AS n, sum(l.amount) AS total FROM ice.db.fact AS l JOIN ice.db.fact AS r ON l.k = r.k GROUP BY l.k",
        "SELECT count(*) AS n, sum(l.amount) AS total FROM ice.db.fact AS l CROSS JOIN ice.db.fact AS r GROUP BY l.k",
    ] {
        check_join_delta_windows(sql);
    }
}

fn check_join_delta_windows(sql: &str) {
    use join_delta_source::{
        SqlMvPrivateAggregateSourceWindow, private_aggregate_join_incremental_available,
    };

    fn collect(plan: &LogicalPlanNode, out: &mut Vec<(u32, SqlScanKind)>) {
        if let LogicalPlanKind::Scan(scan) = &plan.kind {
            let ScanSource::Sql(source) = &scan.table.source;
            if let Some(occurrence) = source.mv_occurrence {
                out.push((occurrence.get(), source.kind.clone()));
            }
        }
        for child in &plan.children {
            collect(child, out);
        }
    }

    let (query, catalog, layout) = fixture_with_sql(sql);
    assert!(private_aggregate_join_incremental_available(
        sql_catalog![Collection, Value, Mv, Aggregate],
        &query,
        &layout
    ));
    assert!(
        private_aggregate_plan_availability(
            sql_catalog![Collection, Value, Mv, Aggregate],
            &query,
            &layout
        )
        .can_build_complete()
    );
    let compiler_catalog = SqlPlannerTableSnapshot::new(&catalog);
    let table = TableIdentity::new("ice", "db", "fact");
    let left = SqlMvPrivateAggregateSourceWindow {
        occurrence: crate::compiler::SqlMvRelationOccurrenceId::new(9),
        table: table.clone(),
        qualifier: "l".to_owned(),
        from_snapshot: 40,
        to_snapshot: 41,
        has_delta: true,
        equivalent_context_from: None,
    };
    for right_changed in [true, false] {
        let right = SqlMvPrivateAggregateSourceWindow {
            occurrence: crate::compiler::SqlMvRelationOccurrenceId::new(7),
            table: table.clone(),
            qualifier: "r".to_owned(),
            from_snapshot: 42,
            to_snapshot: 43,
            has_delta: right_changed,
            equivalent_context_from: (!right_changed).then_some(42),
        };
        let artifact = prepare_private_aggregate_state_build(
            sql_catalog![Collection, Value, Mv, Aggregate],
            &query,
            &SqlMvSnapshotPin::default().with_captured_sources(),
            &layout,
            Some("ice"),
            "db",
        )
        .unwrap();
        let private = PrivateAggregateComputation::JoinIncremental {
            layout: layout.clone(),
            windows: vec![left.clone(), right],
            target: state_target(&catalog),
        };
        let mut analyzed = super::super::analyze_private_aggregate_producer(
            artifact.physical,
            private,
            context(&compiler_catalog),
        )
        .unwrap();
        let mut scans = Vec::new();
        collect(
            analyzed.logical_plan_mut_for_mv_partition_sources(),
            &mut scans,
        );
        let mut expected = vec![
            (
                9,
                SqlScanKind::Delta {
                    from_snapshot_id: 40,
                    to_snapshot_id: 41,
                },
            ),
            (
                7,
                SqlScanKind::FrozenInputSet {
                    version: SqlTableVersionSelector::Snapshot(if right_changed { 42 } else { 43 }),
                },
            ),
        ];
        if right_changed {
            expected.extend([
                (
                    9,
                    SqlScanKind::FrozenInputSet {
                        version: SqlTableVersionSelector::Snapshot(41),
                    },
                ),
                (
                    7,
                    SqlScanKind::Delta {
                        from_snapshot_id: 42,
                        to_snapshot_id: 43,
                    },
                ),
            ]);
        }
        assert_eq!(scans, expected);
        optimize(analyzed);
    }
}

#[test]
fn private_append_sketch_checks_one_exact_window_and_keeps_original_hidden_routes() {
    check_private_append_sketch(
        "SELECT k, approx_distinct(value) AS n FROM ice.db.fact GROUP BY k",
    );
    check_private_append_sketch(
        "SELECT integer_key, approx_distinct(value, DOUBLE '0.01') AS n FROM ice.db.fact GROUP BY integer_key",
    );
}

fn check_private_append_sketch(sql: &str) {
    use super::super::{
        SqlMvPrivateAggregateSourceWindow, analyze_private_aggregate_state_append_only_sketch,
    };
    use novarocks_connector_api::connector::{
        ConnectorChangeWindowFacts, ConnectorChangeWindowNegativeWeight,
        ConnectorChangeWindowPartitionImpact, ConnectorChangeWindowVolume,
    };
    let (query, catalog, layout) = resolved_sketch_fixture(sql);
    assert!(private_aggregate_append_only_sketch_available(
        sql_catalog![Value, Mv, Aggregate],
        &query,
        &layout
    ));
    assert!(
        !private_aggregate_plan_availability(sql_catalog![Value, Mv, Aggregate], &query, &layout)
            .can_apply_incremental()
    );
    let (other, _, other_layout) = fixture_with_sql(
        "SELECT floating_key, approx_distinct(value) AS n FROM ice.db.fact GROUP BY floating_key",
    );
    assert!(!private_aggregate_append_only_sketch_available(
        sql_catalog![Value, Mv, Aggregate],
        &other,
        &other_layout
    ));
    let (other, _, other_layout) = fixture_with_sql(
        "SELECT k, approx_distinct(value) AS n, count(*) AS size FROM ice.db.fact GROUP BY k",
    );
    assert!(!private_aggregate_append_only_sketch_available(
        sql_catalog![Value, Mv, Aggregate],
        &other,
        &other_layout
    ));

    let make_artifact = || {
        prepare_private_aggregate_state_build(
            sql_catalog![Value, Mv, Aggregate],
            &query,
            &SqlMvSnapshotPin::default().with_captured_sources(),
            &layout,
            Some("ice"),
            "db",
        )
        .unwrap()
    };
    let target = state_target(&catalog);
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let source = SqlMvPrivateAggregateSourceWindow {
        occurrence: crate::compiler::SqlMvRelationOccurrenceId::new(9),
        table: TableIdentity::new("ice", "db", "fact"),
        qualifier: "fact".into(),
        from_snapshot: 42,
        to_snapshot: 43,
        has_delta: true,
        equivalent_context_from: None,
    };
    let unknown_negative = ConnectorChangeWindowFacts::Difference {
        negative_weight: ConnectorChangeWindowNegativeWeight::Possible,
        partition_impact: ConnectorChangeWindowPartitionImpact::Unavailable,
        volume: ConnectorChangeWindowVolume {
            source_event_rows_upper_bound: 10,
            source_data_file_bytes: 100,
        },
    };
    assert!(matches!(
        analyze_private_aggregate_state_append_only_sketch(
            make_artifact(),
            &source,
            &unknown_negative,
            &target,
            Vec::new(),
            context(&catalog),
        ),
        Err(SqlCompileError::InvalidRequest(_)),
    ));
    let private = PrivateAggregateComputation::AppendOnlySketch {
        layout: layout.clone(),
        source: StateWindow {
            table: source.table,
            from: 42,
            to: 43,
        },
        occurrence: source.occurrence,
        target,
    };
    let mut analyzed = super::super::analyze_private_aggregate_producer(
        make_artifact().physical,
        private,
        context(&catalog),
    )
    .unwrap();
    let plan = analyzed.logical_plan_mut_for_mv_partition_sources();
    let mut checked_signs = 0;
    let mut merged = 0;
    let mut delta = 0;
    let mut windows = Vec::new();
    let mut nodes = vec![&*plan];
    while let Some(node) = nodes.pop() {
        match &node.kind {
            LogicalPlanKind::Scan(scan) => {
                let ScanSource::Sql(bound) = &scan.table.source;
                if let SqlScanKind::Delta {
                    from_snapshot_id,
                    to_snapshot_id,
                } = bound.kind
                {
                    windows.push((bound.mv_occurrence, from_snapshot_id, to_snapshot_id));
                }
            }
            LogicalPlanKind::Aggregate(aggregate) => {
                for call in aggregate
                    .aggregates
                    .iter()
                    .filter(|call| call.name == "__mv_trino_hll_delta")
                {
                    let (args, _, _) = call.source.logical_parts().unwrap();
                    check_frozen_sketch_accuracy(&layout, args.get(1).filter(|_| args.len() == 3));
                    delta += 1;
                }
            }
            LogicalPlanKind::Project(project) => {
                for item in &project.items {
                    if let ExprKind::FunctionCall { binding, args, .. } = &item.expr.kind {
                        match (item.output_name.as_str(), binding.function_id.as_str()) {
                            ("_mv_delta_sign", "builtin.scalar/__mv_group_count_apply/v1") => {
                                checked_signs += 1;
                            }
                            (_, "builtin.scalar/__mv_trino_hll_append_apply/v1") => {
                                check_frozen_sketch_accuracy(&layout, args.get(5));
                                merged += 1;
                            }
                            _ => {}
                        }
                    }
                }
            }
            _ => {}
        }
        nodes.extend(&node.children);
    }
    assert_eq!(windows, [(Some(source.occurrence), 42, 43)]);
    assert_eq!((checked_signs, delta, merged), (1, 1, 1));
    optimize(analyzed);
}

fn check_frozen_sketch_accuracy(
    layout: &SqlMvAggregateStateTableLayout,
    argument: Option<&TypedExpr>,
) {
    let expected = layout.relations[0].calls[0]
        .sketch_accuracy
        .as_ref()
        .map(|accuracy| accuracy.value.try_f64_bits().unwrap().unwrap());
    let actual = argument.map(|argument| match &argument.kind {
        ExprKind::Constant(value) => value.try_f64_bits().unwrap().unwrap(),
        _ => panic!("private HLL accuracy did not remain a typed constant"),
    });
    assert_eq!(actual, expected);
}

fn resolved_sketch_input(
    query: &ast::Query,
    catalog: &Catalog,
    control: &SqlCompileControl,
) -> Result<SqlResolvedMvRefreshInput, SqlCompileError> {
    let admitted = crate::analyzer::analyze_mv_definition(
        query,
        catalog,
        "db",
        crate::compiler::CheckSubject::Statement,
        sql_catalog![Collection, Value, Mv, Aggregate],
        crate::constant::test_constant_policy(),
        control,
    )?;
    SqlResolvedMvRefreshInput::from_admitted_definition(
        sql_catalog![Collection, Value, Mv, Aggregate],
        admitted,
        query,
    )
}

fn resolved_sketch_layout(
    query: &ast::Query,
    catalog: &Catalog,
    control: &SqlCompileControl,
) -> Result<SqlMvAggregateStateTableLayout, SqlCompileError> {
    resolved_sketch_input(query, catalog, control)?
        .aggregate_state_table_layout(
            crate::sql_mode::SqlMode::default().decimal_overflow_policy(),
        )?
        .ok_or_else(|| invalid("expected the test's original sketch layout"))
}

#[test]
fn public_trino_sketch_admits_only_the_exact_grouped_shape_and_selected_overload() {
    let control = SqlCompileControl::unbounded();
    let catalog = Catalog { state: Vec::new() };
    for arguments in ["value", "value, DOUBLE '0.023'", "value, DOUBLE '0.01'"] {
        let sql = format!(
            "SELECT integer_key, approx_distinct({arguments}) AS n FROM ice.db.fact GROUP BY integer_key"
        );
        let syntax = novarocks_sql_parser::parser::parse_query(&sql).unwrap();
        let input = resolved_sketch_input(&syntax, &catalog, &control).unwrap();
        assert!(input.refresh_property(&control).is_ok(), "{sql}");
    }
    for sql in [
        "SELECT integer_key, approx_distinct(integer_key) AS n FROM ice.db.fact GROUP BY integer_key",
        "SELECT integer_key, approx_distinct(value, CAST(value AS DOUBLE)) AS n FROM ice.db.fact GROUP BY integer_key",
        "SELECT integer_key, approx_distinct(value, CAST(NULL AS DOUBLE)) AS n FROM ice.db.fact GROUP BY integer_key",
        "SELECT integer_key, approx_distinct(value, DOUBLE '0.001') AS n FROM ice.db.fact GROUP BY integer_key",
        "SELECT integer_key, approx_distinct(value) AS n FROM ice.db.fact WHERE integer_key > 0 GROUP BY integer_key",
        "SELECT floating_key, approx_distinct(value) AS n FROM ice.db.fact GROUP BY floating_key",
        "SELECT integer_key, approx_distinct(value) AS n, count(*) AS size FROM ice.db.fact GROUP BY integer_key",
        "SELECT approx_distinct(value) AS n FROM ice.db.fact",
        "SELECT integer_key, approx_distinct(value) AS n FROM ice.db.fact GROUP BY integer_key UNION ALL SELECT integer_key, approx_distinct(value) AS n FROM ice.db.fact GROUP BY integer_key",
    ] {
        let syntax = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let input = resolved_sketch_input(&syntax, &catalog, &control).unwrap();
        let error = input.refresh_contract(&control).unwrap_err().to_string();
        assert!(
            error.contains("Iceberg IMV requires an installed persistent state author"),
            "{sql}: {error}"
        );
    }
}

#[test]
fn explicit_trino_sketch_replays_the_exact_original_double_literal() {
    use crate::analysis::QueryBody;
    use novarocks_functions::AggregateMaintenanceEncoding;
    let query = novarocks_sql_parser::parser::parse_query(
        "SELECT k, approx_distinct(value, DOUBLE '0.023') AS n FROM ice.db.fact GROUP BY k",
    )
    .unwrap();
    let mut catalog = Catalog { state: Vec::new() };
    let control = SqlCompileControl::unbounded();
    let (ordinary, _, _) =
        crate::analyzer::analyze(sql_catalog![Mv, Aggregate], &query, &catalog, "db").unwrap();
    let QueryBody::Select(select) = &ordinary.body else {
        unreachable!();
    };
    let ExprKind::AggregateCall { args, .. } = &select.projection[1].expr.kind else {
        unreachable!();
    };
    assert!(matches!(args[1].kind, ExprKind::Cast { .. }));

    let layout = resolved_sketch_layout(&query, &catalog, &control).unwrap();
    let rebound = resolved_sketch_layout(&query, &catalog, &control).unwrap();
    assert_eq!(layout, rebound);
    let call = &layout.relations[0].calls[0];
    let exact = call.sketch_accuracy.as_ref().unwrap();
    assert_eq!(
        exact.value.try_f64_bits().unwrap(),
        Some(0.023_f64.to_bits())
    );
    assert!(!exact.value_type.nullable());
    assert!(call.contract.input().unwrap().nullable());
    assert!(matches!(
        call.contract.components()[0].encoding,
        AggregateMaintenanceEncoding::Sketch {
            precision: 11,
            hash_identity: "trino-xxhash64-type-recipe-v2",
        }
    ));
    let [state] = call.columns.as_slice() else {
        unreachable!()
    };
    assert_eq!(
        layout.state_columns[*state].value_type,
        FunctionValueType::new(DataType::BinaryView, false)
    );
    assert_eq!(
        layout.state_columns[*state].ddl.data_type,
        novarocks_catalog_types::schema::SqlType::Binary
    );
    let other = novarocks_sql_parser::parser::parse_query(
        "SELECT k, approx_distinct(value, DOUBLE '0.024') AS n FROM ice.db.fact GROUP BY k",
    )
    .unwrap();
    let other_layout = resolved_sketch_layout(&other, &catalog, &control).unwrap();
    assert_eq!(call.contract, other_layout.relations[0].calls[0].contract);
    assert_ne!(
        call.sketch_accuracy,
        other_layout.relations[0].calls[0].sketch_accuracy
    );

    catalog.state = layout
        .state_columns
        .iter()
        .map(|decl| {
            field(
                &decl.ddl.name,
                decl.value_type.data_type().clone(),
                decl.value_type.nullable(),
            )
        })
        .collect();
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let prepare = |query| {
        let artifact = prepare_private_aggregate_state_build(
            sql_catalog![Mv, Aggregate],
            query,
            &SqlMvSnapshotPin::default().with_captured_sources(),
            &layout,
            Some("ice"),
            "db",
        )
        .unwrap();
        super::super::analyze_private_aggregate_producer(
            artifact.physical,
            artifact.private_aggregate.unwrap(),
            context(&catalog),
        )
    };
    optimize(prepare(&query).unwrap());
    let error = prepare(&other).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("private sketch accuracy differs from its rebound definition")
    );

    let cold = prepare_private_aggregate_result_projection(
        sql_catalog![Mv, Aggregate],
        &query,
        &TableIdentity::new("ice", "db", "state"),
        701,
        &rebound,
    )
    .unwrap();
    optimize(
        super::super::analyze_private_aggregate_producer(
            cold.physical,
            cold.private_aggregate.unwrap(),
            context(&catalog),
        )
        .unwrap(),
    );
}

#[test]
fn explicit_trino_sketch_refuses_dynamic_null_bad_cast_and_illegal_error_layouts() {
    let catalog = Catalog { state: Vec::new() };
    let control = SqlCompileControl::unbounded();
    for accuracy in [
        "CAST(k AS DOUBLE)",
        "CAST(NULL AS DOUBLE)",
        "DOUBLE 'invalid'",
        "DOUBLE '0.5'",
        "DOUBLE 'NaN'",
    ] {
        let query = novarocks_sql_parser::parser::parse_query(&format!(
            "SELECT k, approx_distinct(value, {accuracy}) AS n FROM ice.db.fact GROUP BY k"
        ))
        .unwrap();
        // All five remain analyzable ordinary row expressions, but none can
        // freeze the exact private sketch precision.
        assert!(resolved_sketch_layout(&query, &catalog, &control).is_err());
    }
}

#[test]
fn default_and_explicit_trino_sketch_keep_separate_ordinary_identities() {
    use novarocks_functions::AggregateMaintenanceEncoding;
    let catalog = Catalog { state: Vec::new() };
    let control = SqlCompileControl::unbounded();
    for (args, expected_overload, bits, precision) in [
        ("value", "(any)->i64", None, 11),
        (
            "value, 2.3E-2",
            "(any,f64)->i64",
            Some(0.023_f64.to_bits()),
            11,
        ),
        (
            "value, DOUBLE '0.01'",
            "(any,f64)->i64",
            Some(0.01_f64.to_bits()),
            14,
        ),
    ] {
        let query = novarocks_sql_parser::parser::parse_query(&format!(
            "SELECT k, approx_distinct({args}) AS n FROM ice.db.fact GROUP BY k"
        ))
        .unwrap();
        let layout = resolved_sketch_layout(&query, &catalog, &control).unwrap();
        let call = &layout.relations[0].calls[0];
        assert_eq!(
            call.ordinary.overload.as_str(),
            format!("builtin.aggregate/approx_distinct/{expected_overload}"),
        );
        assert_eq!(
            call.sketch_accuracy
                .as_ref()
                .and_then(|accuracy| accuracy.value.try_f64_bits().unwrap()),
            bits,
        );
        assert!(matches!(call.contract.components()[0].encoding,
            AggregateMaintenanceEncoding::Sketch { precision: observed, .. } if observed == precision
        ));
    }
}
