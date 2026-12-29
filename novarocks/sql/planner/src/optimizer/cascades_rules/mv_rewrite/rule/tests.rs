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

//! Observe the alternatives admitted to the memo before costing can discard them.

use super::*;
use crate::analysis::{BinOp, ExprKind, LiteralValue, OutputColumn, TypedExpr};
use crate::binding::{SqlTableBindingId, SqlTableBindingScopeId};
use crate::column_id::ColumnId;
use crate::optimizer::cascades_rules::mv_rewrite::descriptor::{EquiEdge, JoinInput, JoinShape};
use crate::optimizer::memo::{GroupId, Memo};
use crate::optimizer::scalar::ScalarArena;

fn test_memo() -> Memo {
    let mut memo = Memo::new();
    memo.function_catalog = Some(sql_catalog![Value, Aggregate].snapshot());
    memo
}
use crate::planner::logical::{
    LogicalAggregateNode, LogicalJoinNode, LogicalPlanKind, LogicalPlanNode,
};
use crate::planner::optimizer_bridge::scalar::materialize;
use crate::planner::payload::{AggregateCall, PlanFilterNode, PlanScanNode};
use crate::planner::table::{
    ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
};
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;
use std::num::{NonZeroU32, NonZeroU64};

// --- fixture helpers --------------------------------------------------

fn logical_plan_to_memo_for_test(plan: &LogicalPlanNode, memo: &mut Memo) -> GroupId {
    let opt_expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        plan,
        &mut memo.scalars,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("logical plan to opt expr");
    crate::optimizer::memo_copy::opt_expr_to_memo(
        &opt_expr,
        memo,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
}

fn spjg_descriptor_for_test(plan: &LogicalPlanNode) -> (SpjgDescriptor, ScalarArena) {
    let mut arena = ScalarArena::new();
    let opt_expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        plan,
        &mut arena,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("logical plan to opt expr");
    let descriptor = SpjgDescriptor::from_opt_expr(
        &opt_expr,
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("mv spjg");
    (descriptor, arena)
}

// Positive rollup fixtures use exact decimal subtotals. BIGINT SUM must
// retain its original input steps and is covered in aggregate_rollup/tests.
fn fixture_type(name: &str) -> DataType {
    match name {
        "real_amount" => DataType::Float32,
        "amount" | "s" | "first_sum" | "second_sum" => DataType::Decimal128(38, 2),
        _ => DataType::Int64,
    }
}
fn col(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(fixture_type(name), true),

        is_internal: false,
    }
}

fn col_ref(c: &OutputColumn) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: c.column_id,
            qualifier: None,
            column: c.name.clone(),
        },
        value_type: c.value_type.clone(),
    }
}

fn int_lit(v: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn ge(left: TypedExpr, v: i64) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Ge,
        left,
        int_lit(v),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn eq(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn gt(left: TypedExpr, v: i64) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Gt,
        left,
        int_lit(v),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn lt(left: TypedExpr, v: i64) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Lt,
        left,
        int_lit(v),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn or(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(left),
            op: crate::common::BooleanOp::Or,
            right: novarocks_sql_parser::ast::AstBox::new(right),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    }
}

fn test_binding() -> SqlTableBindingId {
    SqlTableBindingId::new(
        SqlTableBindingScopeId::new(NonZeroU64::new(1).expect("non-zero test scope")),
        NonZeroU32::new(1).expect("non-zero test binding"),
    )
}

/// A `TableDef` over SQL-owned scan facts with the given identity and
/// column names. `same_iceberg_table` keys only on the
/// `(catalog, namespace, table)` triple, so the base table and the MV
/// target table differ ONLY in the `table` component.
fn iceberg_table(catalog: &str, ns: &str, tbl: &str, columns: &[&str]) -> TableDef {
    TableDef {
        name: tbl.to_string(),
        columns: columns
            .iter()
            .map(|n| ColumnDef {
                name: n.to_string(),
                data_type: fixture_type(n),
                nullable: true,
                write_default: None,
                logical_type: None,
            })
            .collect(),
        iceberg_row_lineage_metadata_columns: vec![],
        source: ScanSource::Sql(SqlScanSource::new(
            test_binding(),
            SqlTableIdentity {
                catalog: catalog.to_string(),
                namespace: ns.to_string(),
                table: tbl.to_string(),
            },
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Current,
            },
        )),
    }
}

/// `Scan` over the base table identity `cat.ns.t` exposing `columns`.
fn base_scan(columns: &[OutputColumn]) -> LogicalPlanNode {
    let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "ns".to_string(),
            table: iceberg_table("cat", "ns", "t", &names),
            alias: None,
            columns: columns.to_vec(),
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    )
}

fn join_plan(
    kind: crate::common::expr::JoinKind,
    left: LogicalPlanNode,
    right: LogicalPlanNode,
    on: Option<TypedExpr>,
) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: kind,
            condition: on,
        }),
        vec![left, right],
        None,
    )
}

fn sum_call(arg: &OutputColumn, out: &OutputColumn) -> AggregateCall {
    AggregateCall {
        name: "sum".to_string(),
        distinct: false,
        result_type: arg.value_type.clone(),
        output_column_id: out.column_id,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![col_ref(arg)],
            vec![],
            crate::functions::test_resolved_aggregate(
                "sum",
                &[arg.value_type.data_type().clone()],
                false,
            ),
        ),
    }
}

fn count_star(out: &OutputColumn) -> AggregateCall {
    AggregateCall {
        name: "count".to_string(),
        distinct: false,
        result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        output_column_id: out.column_id,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[], false),
        ),
    }
}

/// Advance `memo.factory` past id `up_to` so that freshly minted MV-scan
/// column ids never collide with the test's hardcoded query/MV ids. This
/// mirrors production, where the factory is shared and already advanced
/// past every analyzer-minted id by the time MvRewrite runs.
fn advance_factory(memo: &mut Memo, up_to: u32) {
    while memo
        .factory
        .create(
            None,
            "pad".to_string(),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        )
        .0
        <= up_to
    {}
}

/// MV defining plan `SELECT a, b, sum(v) AS s FROM t WHERE a >= mv_low
/// GROUP BY a, b`, over the SAME base identity but a DISTINCT id range
/// (100..=110). Returned as a built `SpjgDescriptor` via the already-tested
/// `from_opt_expr`.
fn mv_descriptor(mv_low: i64) -> (SpjgDescriptor, ScalarArena) {
    let a = col(100, "a");
    let b = col(101, "b");
    let v = col(102, "amount");
    let s = col(110, "s");
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a), col_ref(&b)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), b.clone(), s.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), mv_low),
            }),
            vec![base_scan(&[a.clone(), b.clone(), v.clone()])],
            None,
        )],
        None,
    );
    spjg_descriptor_for_test(&plan)
}

/// Candidate over MV `agg_mv(a, b, s)` materializing `mv_descriptor`.
fn agg_candidate(mv_low: i64) -> MvRewriteCandidate {
    let (mv, mv_scalars) = mv_descriptor(mv_low);
    MvRewriteCandidate {
        mv_name: "agg_mv".to_string(),
        output_targets: (0..mv.outputs.len()).collect(),
        mv,
        mv_scalars,
        target_database: "ns".to_string(),
        target_table: iceberg_table("cat", "ns", "agg_mv", &["a", "b", "s"]),
        target_stats_ref: stats_ref_for_test(700),
        selection: Some(selection_facts()),
    }
}

fn direct_agg_candidate(mv_low: i64) -> MvRewriteCandidate {
    let a = col(100, "a");
    let v = col(102, "amount");
    let s = col(110, "s");
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), s.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), mv_low),
            }),
            vec![base_scan(&[a.clone(), v.clone()])],
            None,
        )],
        None,
    );
    let (mv, mv_scalars) = spjg_descriptor_for_test(&plan);
    MvRewriteCandidate {
        mv_name: "direct_agg_mv".to_string(),
        output_targets: (0..mv.outputs.len()).collect(),
        mv,
        mv_scalars,
        target_database: "ns".to_string(),
        target_table: iceberg_table("cat", "ns", "direct_agg_mv", &["a", "s"]),
        target_stats_ref: stats_ref_for_test(703),
        selection: Some(selection_facts()),
    }
}

fn stats_ref_for_test(value: u32) -> crate::optimizer::stats_input::StatsRef {
    crate::optimizer::stats_input::StatsRef::new(value)
}

fn selection_facts() -> crate::compiler::SqlMvRewriteSelectionFacts {
    crate::compiler::SqlMvRewriteSelectionFacts::try_new(
        [7; 16],
        [9; 32],
        vec!["cat.ns.t".to_string()],
    )
    .expect("valid MV publication selection")
}

fn prune_root_aggregate_outputs(memo: &mut Memo, root: GroupId, output_columns: Vec<OutputColumn>) {
    let Operator::LogicalAggregate(aggregate) = &mut memo.groups[root].logical_exprs[0].op else {
        panic!("expected root aggregate");
    };
    aggregate.output_columns = output_columns;
}

/// Walk a child-group chain from `gid`, following first logical expr, and
/// return the first `LogicalScan` op reached (panics if none).
fn find_scan(memo: &Memo, gid: usize) -> &ScanOp {
    let expr = &memo.groups[gid].logical_exprs[0];
    match &expr.op {
        Operator::LogicalScan(s) => s,
        Operator::LogicalFilter(_)
        | Operator::LogicalProject(_)
        | Operator::LogicalAggregate(_) => find_scan(memo, expr.children[0]),
        other => panic!("unexpected op while walking to scan: {other:?}"),
    }
}

/// True if the chain from `gid` contains a `LogicalFilter`.
fn has_filter(memo: &Memo, gid: usize) -> bool {
    let expr = &memo.groups[gid].logical_exprs[0];
    match &expr.op {
        Operator::LogicalFilter(_) => true,
        Operator::LogicalScan(_) => false,
        _ => has_filter(memo, expr.children[0]),
    }
}

// --- tests ------------------------------------------------------------

struct RefusingMvBindingControl(novarocks_scalar_types::CompileControlError);
impl novarocks_scalar_types::PureCompileControl for RefusingMvBindingControl {
    fn checkpoint(
        &self,
        phase: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        if phase == novarocks_scalar_types::CompilePhase::FunctionSpecialization {
            Err(self.0.clone())
        } else {
            Ok(())
        }
    }
}

#[test]
fn rollup_binding_control_is_fatal_instead_of_an_optional_candidate_miss() {
    use novarocks_scalar_types::CompileControlError;
    let a = col(1, "a");
    let v = col(2, "amount");
    let s = col(3, "s");
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), s],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), 10),
            }),
            vec![base_scan(&[a, v])],
            None,
        )],
        None,
    );
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let mut memo = test_memo();
        let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
        advance_factory(&mut memo, 200);
        let root_expr = memo.groups[root].logical_exprs[0].clone();
        let rule = MvRewriteRule::new(vec![agg_candidate(0)]);
        let result = rule.apply(
            &root_expr,
            &mut memo,
            &RefusingMvBindingControl(error.clone()),
        );
        assert!(
            matches!(result, Err(ref actual) if actual == &crate::compiler::SqlCompileError::from(error.clone())),
            "the actual selected rollup owner must preserve {error}"
        );
    }
}

#[test]
fn rollup_candidate_miss_stops_before_a_later_binding_control_failure() {
    use novarocks_functions::{EngineFunctionCatalogBuilder, FunctionKind};
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct AfterMissingOwnerControl {
        checkpoints: AtomicUsize,
        error: CompileControlError,
    }
    impl PureCompileControl for AfterMissingOwnerControl {
        fn checkpoint(&self, phase: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            if phase == CompilePhase::FunctionSpecialization
                && self.checkpoints.fetch_add(1, Ordering::SeqCst) >= 1
            {
                return Err(self.error.clone());
            }
            Ok(())
        }
    }

    let a = col(1, "a");
    let v = col(2, "amount");
    let first = col(3, "first_sum");
    let second = col(4, "second_sum");
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &first), sum_call(&v, &second)],
            output_columns: vec![a.clone(), first, second],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![base_scan(&[a, v])],
        None,
    );
    // Both query channels can use the same actual materialized SUM output.
    // This fixture isolates aggregate-owner lookup. Predicate syntax
    // admission has its own specialization checkpoints and coverage.
    let candidate = || {
        let mut candidate = agg_candidate(0);
        candidate.mv.predicates.clear();
        candidate
    };
    let make_memo = || {
        let mut memo = test_memo();
        let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
        advance_factory(&mut memo, 200);
        (memo, root)
    };
    let (mut admitted, root) = make_memo();
    let expression = admitted.groups[root].logical_exprs[0].clone();
    assert_eq!(
        MvRewriteRule::new(vec![candidate()])
            .apply(
                &expression,
                &mut admitted,
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .unwrap()
            .len(),
        1,
    );

    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in test_metadata![Value, Aggregate].definitions() {
        if definition.canonical_name() != "sum" || definition.kind() != FunctionKind::Aggregate {
            builder.register(definition.clone()).unwrap();
        }
    }
    let missing_sum = Arc::new(builder.seal().unwrap());
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let (mut memo, root) = make_memo();
        memo.function_catalog = Some(missing_sum.clone());
        let expression = memo.groups[root].logical_exprs[0].clone();
        let control = AfterMissingOwnerControl {
            checkpoints: AtomicUsize::new(0),
            error,
        };
        let alternatives = MvRewriteRule::new(vec![candidate()])
            .apply(&expression, &mut memo, &control)
            .expect("the first ordinary owner miss ends this candidate before the next binding");
        assert!(alternatives.is_empty());
        // Only the entry callback precedes the original missing-owner
        // result. An armed second callback must never replace that miss
        // or start the next query channel.
        assert_eq!(control.checkpoints.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn injects_rollup_alternative() {
    // Query: SELECT a, sum(amount) FROM t WHERE a >= 10 GROUP BY a.
    // MV:    SELECT a, b, sum(amount) s FROM t WHERE a >= 0 GROUP BY a, b.
    // Query group-by {a} ⊂ MV {a, b}  -> Rollup; a>=10 ⊃ a>=0 compensation.
    let a = col(1, "a");
    let v = col(2, "amount");
    let s = col(3, "s"); // original aggregate sum output id
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), s.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), 10),
            }),
            vec![base_scan(&[a.clone(), v.clone()])],
            None,
        )],
        None,
    );

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();

    let rule = MvRewriteRule::new(vec![agg_candidate(0)]);
    let alts = rule
        .apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(alts.len(), 1, "exactly one rollup alternative");

    // Top must be a LogicalAggregate reusing the ORIGINAL output ids.
    let Operator::LogicalAggregate(agg) = &alts[0].op else {
        panic!("expected rollup aggregate, got {:?}", alts[0].op);
    };
    assert_eq!(agg.output_columns[0].column_id, a.column_id);
    assert_eq!(agg.output_columns[1].column_id, s.column_id);
    // The rollup aggregate re-aggregates with SUM over the MV's `s` column.
    assert_eq!(agg.aggregates.len(), 1);
    assert_eq!(agg.aggregates[0].name, "sum");

    // Child chain: a compensation Filter (a >= 10) over Scan(agg_mv).
    let child = alts[0].children[0];
    assert!(has_filter(&memo, child), "compensation filter expected");
    let scan = find_scan(&memo, child);
    assert_eq!(scan.table.name, "agg_mv");
    assert_eq!(scan.stats_ref, Some(stats_ref_for_test(700)));
    assert_eq!(scan.mv_rewritten_from.as_deref(), Some("agg_mv"));

    // Idempotency: a second apply on the same expr injects nothing.
    assert!(
        rule.apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_empty(),
        "second apply must be a no-op"
    );
}

#[test]
fn direct_and_rollup_preserve_guard_before_fallible_key_compensation() {
    let a = col(1, "a");
    let v = col(2, "amount");
    let s = col(3, "s");
    let narrowed = TypedExpr {
        kind: ExprKind::Cast {
            cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Explicit),
            expr: novarocks_sql_parser::ast::AstBox::new(col_ref(&a)),
            target: DataType::Int8,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int8, true),
    };
    let effectful = TypedExpr {
        kind: ExprKind::IsNull {
            expr: novarocks_sql_parser::ast::AstBox::new(narrowed),
            negated: true,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    };
    let predicate = crate::common::binary_operator::test_operator(
        crate::common::BooleanOp::And,
        ge(col_ref(&a), 10),
        effectful,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), s],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode { predicate }),
            vec![base_scan(&[a, v])],
            None,
        )],
        None,
    );

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();
    let control = crate::optimizer::test_optimizer_control();
    let candidate = agg_candidate(0);
    let (query, _) = SpjgDescriptor::from_memo(&root_expr, &mut memo, control)
        .unwrap()
        .unwrap();
    assert_eq!(query.predicates.len(), 2);
    let effects = memo.scalars.effects(query.predicates[1]);
    assert!(effects.is_deterministic() && effects.may_fail());
    let containment = check_ordered_containment(
        &query.predicates,
        &memo.scalars,
        &candidate.mv.predicates,
        &candidate.mv_scalars,
        &query.base_name_of(),
        &candidate.mv.base_name_of(),
        control,
    )
    .unwrap()
    .unwrap();
    assert_eq!(containment.compensation, query.predicates);
    let alternatives = MvRewriteRule::new(vec![candidate, direct_agg_candidate(0)])
        .apply(&root_expr, &mut memo, control)
        .unwrap();
    assert_eq!(alternatives.len(), 2);
    for alt in alternatives {
        let Operator::LogicalFilter(filter) = &memo.groups[alt.children[0]].logical_exprs[0].op
        else {
            panic!("expected compensation above MV scan");
        };
        let mut parts = Vec::new();
        scalar_expr::split_conjuncts(&memo.scalars, filter.predicate, &mut parts);
        assert_eq!(parts.len(), 2);
        assert!(!memo.scalars.effects(parts[0]).may_fail());
        assert!(matches!(
            memo.scalars.node(parts[1]),
            ScalarNode::IsNull { .. }
        ));
        assert!(memo.scalars.effects(parts[1]).may_fail());
    }
}

#[test]
fn stored_text_of_a_floating_group_key_cannot_hide_its_original_dependency() {
    use crate::analysis::ProjectItem;
    use crate::planner::payload::PlanProjectNode;
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, TrinoCastMode};

    let control = crate::optimizer::test_optimizer_control();
    let a = col(1, "a");
    let b = OutputColumn {
        value_type: FunctionValueType::new(DataType::Float64, true),
        ..col(2, "b")
    };
    let v = col(3, "amount");
    let sum = col(4, "s");
    let mut scan = base_scan(&[a.clone(), b.clone(), v.clone()]);
    let LogicalPlanKind::Scan(node) = &mut scan.kind else {
        unreachable!()
    };
    node.table.columns[1].data_type = DataType::Float64;
    let as_text = TypedExpr {
        kind: ExprKind::Cast {
            expr: novarocks_sql_parser::ast::AstBox::new(col_ref(&b)),
            target: DataType::Utf8,
            cast_mode: Some(TrinoCastMode::Explicit),
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        },
        value_type: FunctionValueType::new(DataType::Utf8, true),
    };
    let aggregate = |input, keys: &[OutputColumn]| {
        LogicalPlanNode::new(
            LogicalPlanKind::Aggregate(LogicalAggregateNode {
                group_by: keys.iter().map(col_ref).collect(),
                aggregates: vec![sum_call(&v, &sum)],
                output_columns: keys.iter().chain([&sum]).cloned().collect(),
                already_pushed: false,
                empty_groups: vec![],
                determined_keys: vec![],
            }),
            vec![input],
            None,
        )
    };
    let project = |expr, id, name: &str| ProjectItem {
        expr,
        output_name: name.into(),
        output_column_id: ColumnId(id),
    };
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![
                project(col_ref(&a), 11, "a"),
                project(as_text.clone(), 12, "text_b"),
                project(col_ref(&sum), 13, "s"),
            ],
            output_qualifier: None,
        }),
        vec![aggregate(scan.clone(), &[a.clone(), b])],
        None,
    );
    let (mv, mv_scalars) = spjg_descriptor_for_test(&plan);
    let SpjgOutputExpr::Dimension(stored) = &mv.outputs[1].expr else {
        panic!("expected stored cast")
    };
    assert!(matches!(mv_scalars.node(*stored), ScalarNode::Cast { .. }));
    let mut target_table = iceberg_table("cat", "ns", "text_mv", &["a", "text_b", "s"]);
    target_table.columns[1].data_type = DataType::Utf8;
    let candidate = MvRewriteCandidate {
        mv_name: "text_mv".into(),
        output_targets: vec![0, 1, 2].into(),
        mv,
        mv_scalars,
        target_database: "ns".into(),
        target_table,
        target_stats_ref: stats_ref_for_test(705),
        selection: Some(selection_facts()),
    };
    // This can distinguish signed zeros that belong to a single group.
    let signed_zero = eq(
        as_text,
        TypedExpr {
            kind: ExprKind::Literal(LiteralValue::String("-0.0".into())),
            value_type: FunctionValueType::new(DataType::Utf8, false),
        },
    );
    for (predicate, eligible) in [(ge(col_ref(&a), 10), true), (signed_zero, false)] {
        let filter = LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode { predicate }),
            vec![scan.clone()],
            None,
        );
        let query_plan = aggregate(filter, std::slice::from_ref(&a));
        let mut memo = test_memo();
        let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
        advance_factory(&mut memo, 200);
        let root_expr = memo.groups[root].logical_exprs[0].clone();
        let (query, shape) = SpjgDescriptor::from_memo(&root_expr, &mut memo, control)
            .unwrap()
            .unwrap();
        let containment = check_ordered_containment(
            &query.predicates,
            &memo.scalars,
            &candidate.mv.predicates,
            &candidate.mv_scalars,
            &query.base_name_of(),
            &candidate.mv.base_name_of(),
            control,
        )
        .unwrap()
        .unwrap();
        assert_eq!(containment.compensation.len(), 1);
        assert_eq!(
            can_compensate_groups(
                &containment.compensation,
                &memo.scalars,
                &query.base_name_of(),
                candidate.mv.aggregate.as_ref().unwrap(),
                &candidate.mv_scalars,
                &candidate.mv.base_name_of(),
                control,
            )
            .unwrap(),
            eligible
        );
        let groups = memo.groups.len();
        let alt = try_rewrite(&query, &shape, &candidate, &mut memo, control).unwrap();
        assert_eq!(alt.is_some(), eligible);
        if !eligible {
            assert_eq!(memo.groups.len(), groups);
        }
    }
}

#[test]
fn candidate_without_publication_proof_never_reaches_the_rewrite_rule() {
    let a = col(1, "a");
    let v = col(2, "amount");
    let s = col(3, "s");
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), s],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), 10),
            }),
            vec![base_scan(&[a, v])],
            None,
        )],
        None,
    );
    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();
    let mut candidate = agg_candidate(0);
    candidate.selection = None;

    let rule = MvRewriteRule::new(vec![candidate]);

    assert!(
        rule.apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn direct_rewrite_uses_layout_when_group_key_output_pruned() {
    // Query: SELECT sum(amount) FROM t WHERE a >= 0 GROUP BY a.
    // The optimizer has pruned public aggregate outputs down to [sum],
    // but the internal aggregate layout still contains group key [a].
    let a = col(1, "a");
    let v = col(2, "amount");
    let s = col(3, "s");
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), s.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), 0),
            }),
            vec![base_scan(&[a.clone(), v.clone()])],
            None,
        )],
        None,
    );

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    prune_root_aggregate_outputs(&mut memo, root, vec![s.clone()]);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();

    let rule = MvRewriteRule::new(vec![direct_agg_candidate(0)]);
    let alts = rule
        .apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(alts.len(), 1);

    let Operator::LogicalProject(project) = &alts[0].op else {
        panic!("expected direct rewrite project, got {:?}", alts[0].op);
    };
    assert_eq!(project.items.len(), 1);
    assert_eq!(project.items[0].output_column_id, s.column_id);
    let expr = materialize(
        &memo.scalars,
        project.items[0].expr,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let ExprKind::ColumnRef { column, .. } = &expr.kind else {
        panic!("expected aggregate output column ref, got {:?}", expr.kind);
    };
    assert_eq!(
        column, "s",
        "direct rewrite must bind visible aggregate output to MV aggregate column"
    );
}

#[test]
fn rollup_rewrite_uses_layout_when_group_key_output_pruned() {
    // Query: SELECT sum(amount) FROM t WHERE a >= 10 GROUP BY a.
    // MV:    SELECT a, b, sum(amount) s FROM t WHERE a >= 0 GROUP BY a, b.
    // The query's public aggregate outputs have been pruned to [sum].
    let a = col(1, "a");
    let v = col(2, "amount");
    let s = col(3, "s");
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), s.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), 10),
            }),
            vec![base_scan(&[a.clone(), v.clone()])],
            None,
        )],
        None,
    );

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    prune_root_aggregate_outputs(&mut memo, root, vec![s.clone()]);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();

    let rule = MvRewriteRule::new(vec![agg_candidate(0)]);
    let alts = rule
        .apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(alts.len(), 1);

    let Operator::LogicalAggregate(aggregate) = &alts[0].op else {
        panic!("expected rollup aggregate, got {:?}", alts[0].op);
    };
    assert_eq!(
        aggregate
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>(),
        vec![s.column_id],
        "rollup visible outputs should preserve the pruned public contract"
    );
    assert_eq!(
        aggregate.output_layout.group_key_columns[0].column_id,
        a.column_id
    );
    assert_eq!(
        aggregate.output_layout.aggregate_columns[0].column_id,
        s.column_id
    );
    assert_eq!(aggregate.aggregates[0].output_column_id, s.column_id);
}

#[test]
fn rejects_multitable_mv_descriptor_candidate() {
    // Until memo-side multi-table descriptor matching exists, a candidate
    // that carries MV-side join shape must fail closed.
    let a = col(1, "a");
    let v = col(2, "amount");
    let s = col(3, "s");
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), s.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), 10),
            }),
            vec![base_scan(&[a.clone(), v.clone()])],
            None,
        )],
        None,
    );

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();

    let mut candidate = agg_candidate(0);
    candidate.mv.joins = Some(JoinShape {
        inputs: vec![JoinInput {
            table: iceberg_table("cat", "ns", "t2", &["c"]),
            scan_columns: vec![col(300, "c")],
        }],
        equi_edges: vec![EquiEdge {
            left: ColumnId(1),
            right: ColumnId(300),
        }],
    });

    let rule = MvRewriteRule::new(vec![candidate]);
    assert!(
        rule.apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_empty(),
        "multi-table MV descriptor must not rewrite before join matching exists"
    );
}

#[test]
fn multi_table_query_descriptor_does_not_rewrite_against_single_table_candidate() {
    use crate::common::expr::JoinKind;

    // Aggregate(Filter(Join(...))) is important: MvRewriteRule::matches
    // accepts Aggregate, not a bare LogicalJoin root.
    let a = col(1, "a");
    let v = col(2, "amount");
    let c = col(3, "c");
    let s = col(4, "s");
    let join = join_plan(
        JoinKind::Inner,
        base_scan(&[a.clone(), v.clone()]),
        LogicalPlanNode::new(
            LogicalPlanKind::scan(PlanScanNode {
                database: "ns".to_string(),
                table: iceberg_table("cat", "ns", "t2", &["c"]),
                alias: None,
                columns: vec![c.clone()],
                predicates: vec![],
                required_columns: None,
                mv_rewritten_from: None,
            }),
            vec![],
            None,
        ),
        Some(eq(col_ref(&a), col_ref(&c))),
    );
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), s.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), 10),
            }),
            vec![join],
            None,
        )],
        None,
    );

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();

    let rule = MvRewriteRule::new(vec![agg_candidate(0)]);
    assert!(
        rule.matches(&root_expr.op),
        "test must exercise a production rule entry op"
    );
    let (query, _) = SpjgDescriptor::from_memo(
        &root_expr,
        &mut memo,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("query descriptor");
    assert!(
        query.joins.is_some(),
        "test must exercise the query-side join descriptor path"
    );
    assert!(
        rule.apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_empty(),
        "multi-table query descriptor must not rewrite against a single-table candidate yet"
    );
}

#[test]
fn no_injection_when_predicate_not_contained() {
    // MV WHERE a >= 100; query WHERE a >= 10 reads rows the MV dropped.
    let a = col(1, "a");
    let v = col(2, "amount");
    let s = col(3, "s");
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![sum_call(&v, &s)],
            output_columns: vec![a.clone(), s.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), 10),
            }),
            vec![base_scan(&[a.clone(), v.clone()])],
            None,
        )],
        None,
    );

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();

    let rule = MvRewriteRule::new(vec![agg_candidate(100)]);
    assert!(
        rule.apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_empty(),
        "predicate not contained -> no alternative"
    );
}

#[test]
fn publication_rewrite_requires_the_original_current_scan_binding() {
    use crate::compiler::SqlMvRewriteSelectionFacts;
    use crate::planner::table::SqlMvReadSelection;

    let (mut query, _) = spjg_descriptor_for_test(&base_scan(&[col(1, "a")]));
    let ScanSource::Sql(source) = &query.table.source;
    let original = source.binding;
    let publication = SqlMvRewriteSelectionFacts::try_new_for_target(
        [7; 16],
        [9; 32],
        vec!["cat.ns.t".to_string()],
        "cat.ns.spj_mv".to_string(),
    )
    .unwrap();
    let selection = SqlMvRewriteSelectionFacts::try_new_with_publication(
        publication.publication_id(),
        publication.definition_fingerprint(),
        publication.definition_revision(),
        publication.interpretation_revision(),
        std::sync::Arc::from(publication.publication_provenance()),
        vec![
            publication.publication_inputs()[0]
                .clone()
                .with_original_binding(original),
        ],
        publication.publication_target().clone(),
    )
    .unwrap();
    assert!(selected_candidate_marker("spj_mv", &query, &selection).is_some());

    let ScanSource::Sql(source) = &mut query.table.source;
    source.set_mv_read_selection(
        SqlMvReadSelection::Snapshot,
        crate::planning::catalog::SqlTimeTravelSelection::SnapshotId(7),
    );
    assert!(selected_candidate_marker("spj_mv", &query, &selection).is_none());

    let ScanSource::Sql(source) = &mut query.table.source;
    *source = crate::planner::table::SqlScanSource::new(
        source.binding,
        source.table.clone(),
        source.kind.clone(),
    );
    source.binding = crate::binding::SqlTableBindingId::new_for_test(991);
    assert!(selected_candidate_marker("spj_mv", &query, &selection).is_none());
}

#[test]
fn spj_query_on_spj_mv_injects_project_only_if_compensation_preserves_obligations() {
    use novarocks_connector_types::ConnectorCanonicalReadPoint;

    // SPJ MV: SELECT a, b, v FROM t WHERE a >= 0  (no aggregate).
    let mv_a = col(100, "a");
    let mv_b = col(101, "b");
    let mv_v = col(102, "v");
    let mv_plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: ge(col_ref(&mv_a), 0),
        }),
        vec![base_scan(&[mv_a.clone(), mv_b.clone(), mv_v.clone()])],
        None,
    );
    let (mv, mv_scalars) = spjg_descriptor_for_test(&mv_plan);
    let target_binding = crate::binding::SqlTableBindingId::new_for_test(88);
    let mut target_table = iceberg_table("cat", "ns", "spj_mv", &["a", "b", "v"]);
    let ScanSource::Sql(target_scan) = &mut target_table.source;
    target_scan.binding = target_binding;
    target_scan.kind = SqlScanKind::FrozenInputSet {
        version: SqlTableVersionSelector::Snapshot(201),
    };
    let candidate = MvRewriteCandidate {
        mv_name: "spj_mv".to_string(),
        output_targets: (0..mv.outputs.len()).collect(),
        mv,
        mv_scalars,
        target_database: "ns".to_string(),
        target_table,
        target_stats_ref: stats_ref_for_test(701),
        selection: Some(
            crate::compiler::SqlMvRewriteSelectionFacts::try_new_for_target(
                [7; 16],
                [9; 32],
                vec!["cat.ns.t".to_string()],
                "cat.ns.spj_mv".to_string(),
            )
            .unwrap(),
        ),
    };

    // SPJ query: SELECT a, b FROM t WHERE a >= 10. (top = Filter(Scan))
    let a = col(1, "a");
    let b = col(2, "b");
    let v = col(3, "v");
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: ge(col_ref(&a), 10),
        }),
        vec![base_scan(&[a.clone(), b.clone(), v.clone()])],
        None,
    );

    let functions = test_metadata![Value, System];
    let mut memo = Memo::with_scalar_arena(ScalarArena::with_test_catalog(functions));
    memo.function_catalog = Some(crate::compiler::SqlFunctionCatalog::snapshot(functions));
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    advance_factory(&mut memo, 200);
    let mut root_expr = memo.groups[root].logical_exprs[0].clone();

    let rule = MvRewriteRule::new(vec![candidate.clone()]);
    let alts = rule
        .apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(alts.len(), 1);

    // Top must be a LogicalProject binding the ORIGINAL scan output ids.
    let Operator::LogicalProject(p) = &alts[0].op else {
        panic!("expected project, got {:?}", alts[0].op);
    };
    let ids: Vec<ColumnId> = p.items.iter().map(|i| i.output_column_id).collect();
    assert_eq!(ids, vec![a.column_id, b.column_id, v.column_id]);

    // Child chain: compensation Filter (a >= 10) over Scan(spj_mv).
    let child = alts[0].children[0];
    assert!(has_filter(&memo, child));
    let scan = find_scan(&memo, child);
    assert_eq!(scan.table.name, "spj_mv");
    assert_eq!(scan.stats_ref, Some(stats_ref_for_test(701)));
    assert_eq!(scan.mv_rewritten_from.as_deref(), Some("spj_mv"));
    let selection = scan.mv_rewritten_from.as_ref().unwrap();
    assert_eq!(selection.publication_id(), Some([7; 16]));
    assert_eq!(selection.definition_fingerprint(), Some([9; 32]));
    let ScanSource::Sql(selected_scan) = &scan.table.source;
    assert_eq!(selected_scan.binding, target_binding);
    let SqlScanKind::FrozenInputSet {
        version: SqlTableVersionSelector::Snapshot(selected_snapshot),
    } = selected_scan.kind
    else {
        panic!("rewrite lost its exact target version");
    };
    let target = selection.publication_target().unwrap();
    assert_eq!(target.table_fqn(), "cat.ns.spj_mv");
    assert_eq!(
        target.revision().object_identity().value().as_ref(),
        b"test-target"
    );
    assert_eq!(
        target.revision().canonical_read_point(),
        Some(ConnectorCanonicalReadPoint::Snapshot(Some(
            selected_snapshot
        ))),
    );
    assert_eq!(selection.input_mapping().len(), 1);
    assert_eq!(selection.input_mapping()[0].binding(), test_binding());
    assert_eq!(
        selection.input_mapping()[0]
            .definition_occurrence_id()
            .get(),
        0
    );

    let Operator::LogicalFilter(filter) = &mut root_expr.op else {
        panic!("expected the query's original Filter");
    };
    let control = crate::optimizer::test_optimizer_control();
    let guard = filter.predicate;
    let argument =
        crate::optimizer::scalar::function_argument(&memo.scalars, guard, control).unwrap();
    let selected = crate::functions::bind_assert_true(functions, &[argument], control).unwrap();
    let assertion = memo.scalars.intern(
        ScalarNode::FunctionCall {
            name: "assert_true".into(),
            args: vec![guard],
            distinct: false,
            binding: crate::binding::SqlFunctionBinding::from_test(
                selected,
                novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
            ),
            volatility: crate::functions::FunctionVolatility::Immutable,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    );
    assert!(memo.scalars.effects(assertion).has_internal_assertion);
    filter.predicate =
        scalar_expr::combine_conjuncts(&mut memo.scalars, vec![guard, assertion], control)
            .unwrap()
            .unwrap();
    assert!(
        MvRewriteRule::new(vec![candidate])
            .apply(&root_expr, &mut memo, control)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn spj_query_on_wider_spj_mv_prunes_injected_scan_columns() {
    // SPJ MV: SELECT a, b, v FROM t WHERE a >= 0.
    let mv_a = col(100, "a");
    let mv_b = col(101, "b");
    let mv_v = col(102, "v");
    let mv_plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: ge(col_ref(&mv_a), 0),
        }),
        vec![base_scan(&[mv_a.clone(), mv_b.clone(), mv_v.clone()])],
        None,
    );
    let (mv, mv_scalars) = spjg_descriptor_for_test(&mv_plan);
    let candidate = MvRewriteCandidate {
        mv_name: "wide_spj_mv".to_string(),
        output_targets: (0..mv.outputs.len()).collect(),
        mv,
        mv_scalars,
        target_database: "ns".to_string(),
        target_table: iceberg_table("cat", "ns", "wide_spj_mv", &["a", "b", "v"]),
        target_stats_ref: stats_ref_for_test(704),
        selection: Some(selection_facts()),
    };

    // Query only needs a,b; the injected MV scan must not cost/read v.
    let a = col(1, "a");
    let b = col(2, "b");
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: ge(col_ref(&a), 0),
        }),
        vec![base_scan(&[a.clone(), b.clone()])],
        None,
    );

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();

    let rule = MvRewriteRule::new(vec![candidate]);
    let alts = rule
        .apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(alts.len(), 1);

    let scan = find_scan(&memo, alts[0].children[0]);
    assert_eq!(
        scan.required_columns.as_deref(),
        Some(&[scan.columns[0].column_id, scan.columns[1].column_id][..])
    );
}

#[test]
fn spj_query_on_exact_or_spj_mv_injects_alternative() {
    // SPJ MV: SELECT a, b, v FROM t WHERE a > 10 OR b < 3.
    let mv_a = col(100, "a");
    let mv_b = col(101, "b");
    let mv_v = col(102, "v");
    let mv_predicate = or(gt(col_ref(&mv_a), 10), lt(col_ref(&mv_b), 3));
    let mv_plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: mv_predicate,
        }),
        vec![base_scan(&[mv_a.clone(), mv_b.clone(), mv_v.clone()])],
        None,
    );
    let (mv, mv_scalars) = spjg_descriptor_for_test(&mv_plan);
    let candidate = MvRewriteCandidate {
        mv_name: "or_mv".to_string(),
        output_targets: (0..mv.outputs.len()).collect(),
        mv,
        mv_scalars,
        target_database: "ns".to_string(),
        target_table: iceberg_table("cat", "ns", "or_mv", &["a", "b", "v"]),
        target_stats_ref: stats_ref_for_test(705),
        selection: Some(selection_facts()),
    };

    // Query uses the same OR arms in the opposite order; normalization must
    // still match and require no compensation filter.
    let a = col(1, "a");
    let b = col(2, "b");
    let query_predicate = or(lt(col_ref(&b), 3), gt(col_ref(&a), 10));
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: query_predicate,
        }),
        vec![base_scan(&[a.clone(), b.clone()])],
        None,
    );

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();

    let rule = MvRewriteRule::new(vec![candidate]);
    let alts = rule
        .apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(alts.len(), 1);
    assert!(
        !has_filter(&memo, alts[0].children[0]),
        "exact OR predicate should be fully implied by the MV"
    );
    let scan = find_scan(&memo, alts[0].children[0]);
    assert_eq!(scan.table.name, "or_mv");
    assert_eq!(scan.mv_rewritten_from.as_deref(), Some("or_mv"));
    assert_eq!(
        scan.required_columns.as_deref(),
        Some(&[scan.columns[0].column_id, scan.columns[1].column_id][..])
    );
}

#[test]
fn spj_scan_root_with_pushed_or_predicate_injects_alternative() {
    // Production query rewrite has already pushed the OR into the scan and
    // pruned the required scan output list before Cascades MV rewrite runs.
    let mv_a = col(100, "a");
    let mv_b = col(101, "b");
    let mv_v = col(102, "v");
    let mv_plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: or(gt(col_ref(&mv_a), 10), lt(col_ref(&mv_b), 3)),
        }),
        vec![base_scan(&[mv_a.clone(), mv_b.clone(), mv_v.clone()])],
        None,
    );
    let (mv, mv_scalars) = spjg_descriptor_for_test(&mv_plan);
    let candidate = MvRewriteCandidate {
        mv_name: "or_mv".to_string(),
        output_targets: (0..mv.outputs.len()).collect(),
        mv,
        mv_scalars,
        target_database: "ns".to_string(),
        target_table: iceberg_table("cat", "ns", "or_mv", &["a", "b", "v"]),
        target_stats_ref: stats_ref_for_test(706),
        selection: Some(selection_facts()),
    };

    let a = col(1, "a");
    let b = col(2, "b");
    let v = col(3, "v");
    let query_scan = LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "ns".to_string(),
            table: iceberg_table("cat", "ns", "t", &["a", "b", "v"]),
            alias: None,
            columns: vec![a.clone(), b.clone(), v],
            predicates: vec![or(lt(col_ref(&b), 3), gt(col_ref(&a), 10))],
            required_columns: Some(vec![a.column_id, b.column_id]),
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    );

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_scan, &mut memo);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();

    let rule = MvRewriteRule::new(vec![candidate]);
    let alts = rule
        .apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(alts.len(), 1);
    let scan = find_scan(&memo, alts[0].children[0]);
    assert_eq!(scan.table.name, "or_mv");
    assert_eq!(
        scan.required_columns.as_deref(),
        Some(&[scan.columns[0].column_id, scan.columns[1].column_id][..])
    );
}

#[test]
fn global_count_direct_accepts_exact_input_and_rejects_even_constant_compensation() {
    use crate::common::binary_operator::test_predicate;
    use novarocks_scalar_types::{FunctionValueType, OperatorFunction};
    let control = crate::optimizer::test_optimizer_control();
    let mut count = col(110, "c");
    count.value_type = match &count_star(&count).source.binding().selected.result_type {
        novarocks_functions::FunctionResultType::Scalar(ty) => ty.clone(),
        _ => panic!("COUNT must select a scalar result"),
    };
    let global_count = |input, output: &OutputColumn| {
        LogicalPlanNode::new(
            LogicalPlanKind::Aggregate(LogicalAggregateNode {
                group_by: vec![],
                aggregates: vec![count_star(output)],
                output_columns: vec![output.clone()],
                already_pushed: false,
                empty_groups: vec![],
                determined_keys: vec![],
            }),
            vec![input],
            None,
        )
    };
    let (mv, mv_scalars) =
        spjg_descriptor_for_test(&global_count(base_scan(&[col(100, "a")]), &count));
    assert!(mv.aggregate.as_ref().unwrap().group_by.is_empty());
    assert_eq!(mv.outputs.len(), 1);
    assert!(matches!(mv.outputs[0].expr, SpjgOutputExpr::Aggregate(_)));
    let mut target_table = iceberg_table("cat", "ns", "count_mv", &["c"]);
    target_table.columns[0].nullable = count.value_type.nullable();
    let candidate = MvRewriteCandidate {
        mv_name: "count_mv".into(),
        output_targets: vec![0].into(),
        mv,
        mv_scalars,
        target_database: "ns".into(),
        target_table,
        target_stats_ref: stats_ref_for_test(704),
        selection: Some(selection_facts()),
    };
    count.column_id = ColumnId(3);
    let reject_all = TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Bool(false)),
        value_type: FunctionValueType::new(DataType::Boolean, false),
    };
    let divide = test_predicate(OperatorFunction::Divide, vec![int_lit(1), int_lit(0)]);
    for predicate in [None, Some(reject_all), Some(gt(divide, 0))] {
        let mut input = base_scan(&[col(1, "a")]);
        let filtered = predicate.is_some();
        if let Some(predicate) = predicate {
            input = LogicalPlanNode::new(
                LogicalPlanKind::Filter(PlanFilterNode { predicate }),
                vec![input],
                None,
            );
        }
        let mut memo = test_memo();
        let root = logical_plan_to_memo_for_test(&global_count(input, &count), &mut memo);
        advance_factory(&mut memo, 200);
        let root_expr = memo.groups[root].logical_exprs[0].clone();
        let (query, shape) = SpjgDescriptor::from_memo(&root_expr, &mut memo, control)
            .unwrap()
            .unwrap();
        let containment = check_ordered_containment(
            &query.predicates,
            &memo.scalars,
            &candidate.mv.predicates,
            &candidate.mv_scalars,
            &query.base_name_of(),
            &candidate.mv.base_name_of(),
            control,
        )
        .unwrap()
        .unwrap();
        assert_eq!(containment.compensation.len(), usize::from(filtered));
        let groups = memo.groups.len();
        let alternative = try_rewrite(&query, &shape, &candidate, &mut memo, control).unwrap();
        if filtered {
            assert!(alternative.is_none());
            assert_eq!(memo.groups.len(), groups);
        } else {
            let direct = alternative.expect("the unfiltered global COUNT matches directly");
            assert!(matches!(direct.op, Operator::LogicalProject(_)));
            assert!(!has_filter(&memo, direct.children[0]));
        }
    }
}

#[test]
fn scalar_count_rollup_and_coalesce_keep_original_decimal_policy() {
    // MV:    SELECT a, count(*) c FROM t WHERE a >= 0 GROUP BY a.
    // Query: SELECT count(*) FROM t WHERE a >= 10  (scalar, no group-by).
    // {} ⊂ {a} -> Rollup; count -> SUM over MV `c`; scalar count over an
    // empty MV result is NULL where COUNT must be 0 -> COALESCE(sum, 0).
    let mv_a = col(100, "a");
    let mut mv_c = col(110, "c");
    let count_type = match &count_star(&mv_c).source.binding().selected.result_type {
        novarocks_functions::FunctionResultType::Scalar(ty) => ty.clone(),
        _ => panic!("COUNT must select a scalar result"),
    };
    mv_c.value_type = count_type.clone();
    let mut mv_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&mv_a)],
            aggregates: vec![count_star(&mv_c)],
            output_columns: vec![mv_a.clone(), mv_c.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&mv_a), 0),
            }),
            vec![base_scan(std::slice::from_ref(&mv_a))],
            None,
        )],
        None,
    );
    // Freeze the negative descriptor from the actual OutputNull call
    // before authoring the matching ReportError candidate.
    let candidate_for = |plan: &LogicalPlanNode| {
        let (mv, mv_scalars) = spjg_descriptor_for_test(plan);
        let mut target_table = iceberg_table("cat", "ns", "cnt_mv", &["a", "c"]);
        target_table.columns[1].nullable = count_type.nullable();
        MvRewriteCandidate {
            mv_name: "cnt_mv".to_string(),
            output_targets: (0..mv.outputs.len()).collect(),
            mv,
            mv_scalars,
            target_database: "ns".to_string(),
            target_table,
            target_stats_ref: stats_ref_for_test(702),
            selection: Some(selection_facts()),
        }
    };
    let cross_policy_candidate = candidate_for(&mv_plan);
    let LogicalPlanKind::Aggregate(mv_aggregate) = &mut mv_plan.kind else {
        panic!("expected MV aggregate");
    };
    let mv_count = &mut mv_aggregate.aggregates[0];
    mv_count.source = crate::binding::AggregateArgumentSource::uncertified(
        mv_count.source.arguments().to_vec(),
        mv_count.source.order_by().to_vec(),
        crate::binding::SqlFunctionBinding::from_plan(
            crate::binding::PlanBindingAuthority::Optimizer(crate::optimizer::BindingAuthority(())),
            mv_count.source.binding().resolved().clone(),
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
        ),
    );
    let candidate = candidate_for(&mv_plan);

    let a = col(1, "a");
    let mut cnt = col(3, "cnt"); // original scalar count output id
    cnt.value_type = count_type;
    let mut count = count_star(&cnt);
    count.source = crate::binding::AggregateArgumentSource::uncertified(
        count.source.arguments().to_vec(),
        count.source.order_by().to_vec(),
        crate::binding::SqlFunctionBinding::from_plan(
            crate::binding::PlanBindingAuthority::Optimizer(crate::optimizer::BindingAuthority(())),
            count.source.binding().resolved().clone(),
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
        ),
    );
    let query_plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![],
            aggregates: vec![count],
            output_columns: vec![cnt.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: ge(col_ref(&a), 10),
            }),
            vec![base_scan(std::slice::from_ref(&a))],
            None,
        )],
        None,
    );

    // Whole-rule matching must refuse the same COUNT shape when the MV
    // call retains OutputNull and the query call requires ReportError.
    let mut cross_policy_memo = test_memo();
    let cross_policy_root = logical_plan_to_memo_for_test(&query_plan, &mut cross_policy_memo);
    advance_factory(&mut cross_policy_memo, 200);
    let cross_policy_expr = cross_policy_memo.groups[cross_policy_root].logical_exprs[0].clone();
    let cross_policy_alts = MvRewriteRule::new(vec![cross_policy_candidate])
        .apply(
            &cross_policy_expr,
            &mut cross_policy_memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert!(cross_policy_alts.is_empty());

    let mut memo = test_memo();
    let root = logical_plan_to_memo_for_test(&query_plan, &mut memo);
    advance_factory(&mut memo, 200);
    let root_expr = memo.groups[root].logical_exprs[0].clone();

    let rule = MvRewriteRule::new(vec![candidate]);
    let alts = rule
        .apply(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(alts.len(), 1);
    assert!(has_filter(&memo, alts[0].children[0]));

    // Top must be a LogicalProject whose sole item is COALESCE(_, 0) bound
    // to the ORIGINAL count output id.
    let Operator::LogicalProject(p) = &alts[0].op else {
        panic!("expected coalesce project, got {:?}", alts[0].op);
    };
    assert_eq!(p.items.len(), 1);
    assert_eq!(p.items[0].output_column_id, cnt.column_id);
    let project_expr = materialize(
        &memo.scalars,
        p.items[0].expr,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let ExprKind::FunctionCall {
        name,
        args,
        binding,
        ..
    } = &project_expr.kind
    else {
        panic!("expected coalesce call, got {:?}", project_expr.kind);
    };
    assert_eq!(name, "coalesce");
    assert_eq!(
        binding.decimal_overflow_policy(),
        novarocks_scalar_types::DecimalOverflowPolicy::ReportError
    );
    assert_eq!(args.len(), 2);
    // arg0 references the inner aggregate output (a freshly-minted id, NOT
    // the original cnt id — the original id is reused only at the project).
    let ExprKind::ColumnRef { column_id, .. } = &args[0].kind else {
        panic!("coalesce arg0 must be a column ref to the inner sum");
    };
    assert_ne!(*column_id, cnt.column_id);
    // arg1 is the literal 0.
    assert!(matches!(
        &args[1].kind,
        ExprKind::Literal(LiteralValue::Int(0))
    ));

    // The child group is the inner rollup aggregate: SUM over MV `c`.
    let agg_group = alts[0].children[0];
    let Operator::LogicalAggregate(inner) = &memo.groups[agg_group].logical_exprs[0].op else {
        panic!("expected inner rollup aggregate");
    };
    assert!(inner.group_by.is_empty());
    assert_eq!(inner.aggregates.len(), 1);
    assert_eq!(inner.aggregates[0].name, "sum");
    assert_eq!(
        inner.aggregates[0]
            .source
            .binding()
            .decimal_overflow_policy(),
        novarocks_scalar_types::DecimalOverflowPolicy::ReportError
    );
    // The inner aggregate's output id is the freshly-minted one used by the
    // coalesce arg, confirming the original id is not duplicated mid-tree.
    assert_eq!(inner.output_columns[0].column_id, *column_id);

    // Scan(cnt_mv) below the compensation filter and rollup.
    let scan = find_scan(&memo, agg_group);
    assert_eq!(scan.table.name, "cnt_mv");
    assert_eq!(scan.mv_rewritten_from.as_deref(), Some("cnt_mv"));
}

// These tests share the real logical-plan and catalogue fixture authors.
mod output_type;

#[test]
fn aggregate_mv_column_mapping_renews_actual_revision_and_keeps_original_binding() {
    let control = crate::optimizer::test_optimizer_control();
    let mut arena = ScalarArena::new();
    let column = col(91, "original_input");
    let input = crate::planner::optimizer_bridge::scalar::intern_exprs(
        &mut arena,
        &[col_ref(&column)],
        control,
    )
    .unwrap()[0];
    let names = std::collections::HashMap::from([(column.column_id, column.name.clone())]);
    let key = normalize(&arena, input, &names, control).unwrap().unwrap();
    let mv_column = col(901, "actual_mv_input");
    let map = MvColumnMap::try_new(vec![(key, mv_column.clone())], control)
        .unwrap()
        .unwrap();
    for certified in [true, false] {
        let binding = crate::functions::test_resolved_aggregate("count", &[DataType::Int64], false);
        let source = if certified {
            crate::binding::AggregateArgumentSource::logical_update(vec![input], vec![], binding)
        } else {
            crate::binding::AggregateArgumentSource::uncertified(vec![input], vec![], binding)
        };
        let call = ScalarAggregateSpec {
            name: "count".into(),
            output_column_id: ColumnId(92),
            distinct: false,
            source,
        };
        let before = call.source.clone();
        let rewritten = rewrite_aggregate_to_mv(&mut arena, &call, &map, &names, control)
            .unwrap()
            .unwrap();
        assert!(
            matches!(arena.node(rewritten.source.arguments()[0]), ScalarNode::ColumnRef(id) if *id == mv_column.column_id)
        );
        assert_eq!(
            arena.value_type(rewritten.source.arguments()[0]),
            &mv_column.value_type
        );
        assert_eq!(call.source.arguments(), &[input]);
        assert_eq!(rewritten.output_column_id, call.output_column_id);
        assert!(std::ptr::eq(
            before.binding().resolved(),
            rewritten.source.binding().resolved()
        ));
        match (
            before.logical_identity(),
            rewritten.source.logical_identity(),
        ) {
            (Some(old), Some(new)) => {
                assert!(old.same_revision(call.source.logical_identity().unwrap()));
                assert!(old.same_lineage(new));
                assert!(!old.same_revision(new));
            }
            (None, None) => assert!(rewritten.source.logical_parts().is_none()),
            _ => panic!("MV mapping cannot upgrade source certification"),
        }
    }
}

#[test]
fn aggregate_mv_column_mapping_refusal_preserves_original_revision_and_first_control_cause() {
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Refuse {
        cause: CompileControlError,
        calls: AtomicUsize,
    }
    impl PureCompileControl for Refuse {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            assert_eq!(
                self.calls.fetch_add(1, Ordering::SeqCst),
                0,
                "callback after first cause"
            );
            Err(self.cause.clone())
        }
    }
    let control = crate::optimizer::test_optimizer_control();
    let mut arena = ScalarArena::new();
    let column = col(101, "original_input");
    let input = crate::planner::optimizer_bridge::scalar::intern_exprs(
        &mut arena,
        &[col_ref(&column)],
        control,
    )
    .unwrap()[0];
    let names = std::collections::HashMap::from([(column.column_id, column.name.clone())]);
    let map = MvColumnMap::try_new(vec![], control).unwrap().unwrap();
    let call = ScalarAggregateSpec {
        name: "count".into(),
        output_column_id: ColumnId(102),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::logical_update(
            vec![input],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[DataType::Int64], false),
        ),
    };
    let before = call.source.clone();
    assert!(
        rewrite_aggregate_to_mv(&mut arena, &call, &map, &names, control)
            .unwrap()
            .is_none()
    );
    assert!(
        before
            .logical_identity()
            .unwrap()
            .same_revision(call.source.logical_identity().unwrap())
    );
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let refusal = Refuse {
            cause: cause.clone(),
            calls: AtomicUsize::new(0),
        };
        assert_eq!(
            rewrite_aggregate_to_mv(&mut arena, &call, &map, &names, &refusal).unwrap_err(),
            crate::compiler::SqlCompileError::from(cause)
        );
        assert_eq!(refusal.calls.load(Ordering::SeqCst), 1);
        assert!(
            before
                .logical_identity()
                .unwrap()
                .same_revision(call.source.logical_identity().unwrap())
        );
        assert_eq!(call.source.arguments(), &[input]);
        assert!(std::ptr::eq(
            before.binding().resolved(),
            call.source.binding().resolved()
        ));
    }
}
