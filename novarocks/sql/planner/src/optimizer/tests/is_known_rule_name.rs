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

use super::super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::optimizer::memo::{MExpr, Memo};
use crate::optimizer::operator::{
    AggMode, AggregateOutputLayout, LimitOp, LogicalAggregateOp, Operator, ValuesOp,
};
use crate::optimizer::rule::{NewExpr, Rule, RuleType};

#[test]
fn optimize_accepts_migrated_query_rewrite_pipeline() {
    use std::collections::HashMap;

    use crate::column_id::ColumnRefFactory;
    use crate::planner::logical::{LogicalPlanKind, LogicalPlanNode};
    use crate::planner::payload::PlanValuesNode;

    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Values(PlanValuesNode {
            rows: vec![],
            columns: vec![],
        }),
        vec![],
        None,
    );
    let factory = ColumnRefFactory::new();
    let optimized_tree =
        optimize_logical(plan, &HashMap::new(), factory, Vec::new()).expect("optimize values");
    let optimized_tree_debug = format!("{optimized_tree:?}");
    assert!(optimized_tree_debug.contains("PhysicalValues"));
}

struct AllocatingLimitRule {
    apply_count: AtomicUsize,
}

impl Rule for AllocatingLimitRule {
    fn name(&self) -> &str {
        "AllocatingLimitRule"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalLimit(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let previous_count = self.apply_count.fetch_add(1, Ordering::SeqCst);
        assert_eq!(
            previous_count, 0,
            "same logical expression should not be implemented twice by one rule"
        );
        let Operator::LogicalLimit(limit) = &expr.op else {
            return Ok(vec![]);
        };
        let child_group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            children: vec![],
        });
        Ok(vec![NewExpr {
            op: Operator::PhysicalLimit(LimitOp {
                requires_order: false,
                limit: limit.limit,
                offset: limit.offset,
                with_ties: false,
            }),
            children: vec![child_group],
        }])
    }
}

struct LimitToPhysicalWithOriginalChildren;

impl Rule for LimitToPhysicalWithOriginalChildren {
    fn name(&self) -> &str {
        "LimitToPhysicalWithOriginalChildren"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalLimit(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalLimit(limit) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalLimit(LimitOp {
                requires_order: false,
                limit: limit.limit,
                offset: limit.offset,
                with_ties: false,
            }),
            children: expr.children.clone(),
        }])
    }
}

fn logical_values_group(memo: &mut Memo) -> usize {
    memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    })
}

fn logical_limit(child: usize) -> MExpr {
    MExpr {
        id: 0,
        op: Operator::LogicalLimit(LimitOp {
            requires_order: false,
            limit: Some(1),
            offset: Some(0),
            with_ties: false,
        }),
        children: vec![child],
    }
}

fn pure_group_dedup_aggregate(memo: &mut Memo, child: usize) -> MExpr {
    let key_id = crate::column_id::ColumnId::new_for_test(9001);
    let key = memo.scalars.intern(
        crate::optimizer::scalar::ScalarNode::ColumnRef(key_id),
        novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Int32, false),
    );
    let output = crate::analysis::OutputColumn {
        column_id: key_id,
        name: "k".to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int32,
            false,
        ),

        is_internal: false,
    };
    MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(LogicalAggregateOp::single(
            vec![key],
            vec![],
            AggregateOutputLayout::new(vec![output.clone()], vec![]),
            vec![output],
        )),
        children: vec![child],
    }
}

fn hash_aggregate_modes(memo: &Memo, group_id: usize) -> Vec<AggMode> {
    memo.groups[group_id]
        .physical_exprs
        .iter()
        .filter_map(|expr| match &expr.op {
            Operator::PhysicalHashAggregate(op) => Some(op.mode),
            _ => None,
        })
        .collect()
}

#[test]
fn implement_applies_allocating_rule_once_per_logical_expression() {
    let mut memo = Memo::new();
    let child = logical_values_group(&mut memo);
    let root = memo.new_group(logical_limit(child));
    let rule: Box<dyn Rule> = Box::new(AllocatingLimitRule {
        apply_count: AtomicUsize::new(0),
    });
    let options = options::OptimizerOptions::default_settings();

    implement(
        &mut memo,
        &[rule],
        &options,
        test_optimizer_control(),
        &RuleRecorder::default(),
    )
    .unwrap();

    assert_eq!(memo.groups[root].physical_exprs.len(), 1);
    assert_eq!(memo.groups.len(), 3);
}

/// Rule name and the children of the expression it was applied to.
type Application = (&'static str, Vec<usize>);

/// Records the child of every limit it is applied to, and allocates a group
/// each time so that a repeated application would keep `implement` running.
struct RecordingLimitRule {
    name: &'static str,
    applied: Arc<std::sync::Mutex<Vec<Application>>>,
}

impl Rule for RecordingLimitRule {
    fn name(&self) -> &str {
        self.name
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalLimit(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        self.applied
            .lock()
            .unwrap()
            .push((self.name, expr.children.clone()));
        let Operator::LogicalLimit(limit) = &expr.op else {
            unreachable!("matched a limit")
        };
        let limit = limit.clone();
        let child = logical_values_group(memo);
        Ok(vec![NewExpr {
            op: Operator::PhysicalLimit(limit),
            children: vec![child],
        }])
    }
}

#[test]
fn implement_applies_every_rule_to_every_expression_once() {
    let mut memo = Memo::new();
    let child_a = logical_values_group(&mut memo);
    let child_b = logical_values_group(&mut memo);
    let root = memo.new_group(logical_limit(child_a));
    memo.push_alternative(root, logical_limit(child_b));
    let applied = Arc::default();
    let rules = ["first", "second"].map(|name| {
        Box::new(RecordingLimitRule {
            name,
            applied: Arc::clone(&applied),
        }) as Box<dyn Rule>
    });
    let options = options::OptimizerOptions::default_settings();

    implement(
        &mut memo,
        &rules,
        &options,
        test_optimizer_control(),
        &RuleRecorder::default(),
    )
    .unwrap();

    assert_eq!(
        *applied.lock().unwrap(),
        vec![
            ("first", vec![child_a]),
            ("second", vec![child_a]),
            ("first", vec![child_b]),
            ("second", vec![child_b]),
        ]
    );
}

/// Gives a single-input union group an equivalent limit member.
struct UnionToLimit;

impl Rule for UnionToLimit {
    fn name(&self) -> &str {
        "UnionToLimit"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalUnion(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        Ok(vec![NewExpr {
            op: logical_limit(expr.children[0]).op,
            children: expr.children.clone(),
        }])
    }
}

/// Fires only on a limit whose child group holds another limit.
struct MergeNestedLimit;

impl Rule for MergeNestedLimit {
    fn name(&self) -> &str {
        "MergeNestedLimit"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalLimit(limit) if limit.limit == Some(1))
    }

    fn pattern(&self) -> crate::optimizer::pattern::Pattern {
        use crate::optimizer::pattern::{OpKind, Pattern};
        Pattern::Op {
            kind: OpKind::Limit,
            children: vec![Pattern::Op {
                kind: OpKind::Limit,
                children: vec![Pattern::Leaf],
            }],
        }
    }

    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        Ok(vec![NewExpr {
            op: Operator::LogicalLimit(LimitOp {
                requires_order: false,
                limit: Some(7),
                offset: None,
                with_ties: false,
            }),
            children: expr.children.clone(),
        }])
    }
}

/// The parent is visited before its child here, so the child gains the
/// matching member only after the parent's first unsuccessful match.
#[test]
fn explore_rematches_a_parent_after_its_child_group_gains_an_expression() {
    let mut memo = Memo::new();
    let leaf = logical_values_group(&mut memo);
    let child = 2;
    let parent = memo.new_group(logical_limit(child));
    let union = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalUnion(crate::optimizer::operator::UnionOp {
            all: true,
            output_columns: vec![],
            child_output_columns: vec![vec![]],
        }),
        children: vec![leaf],
    });
    assert_eq!(union, child);
    let rules: [Box<dyn Rule>; 2] = [Box::new(MergeNestedLimit), Box::new(UnionToLimit)];
    let options = options::OptimizerOptions::default_settings();

    explore(
        &mut memo,
        &rules,
        &options,
        test_optimizer_control(),
        &RuleRecorder::default(),
    )
    .unwrap();

    assert_eq!(memo.groups[child].logical_exprs.len(), 2);
    let limits: Vec<_> = memo.groups[parent]
        .logical_exprs
        .iter()
        .map(|expr| match &expr.op {
            Operator::LogicalLimit(limit) => limit.limit,
            other => panic!("unexpected parent member {other:?}"),
        })
        .collect();
    assert_eq!(limits, vec![Some(1), Some(7)]);
}

#[test]
fn implement_preserves_child_distinct_physical_alternatives() {
    let mut memo = Memo::new();
    let child_a = logical_values_group(&mut memo);
    let child_b = logical_values_group(&mut memo);
    let root = memo.new_group(logical_limit(child_a));
    memo.push_alternative(root, logical_limit(child_b));
    let rule: Box<dyn Rule> = Box::new(LimitToPhysicalWithOriginalChildren);
    let options = options::OptimizerOptions::default_settings();

    implement(
        &mut memo,
        &[rule],
        &options,
        test_optimizer_control(),
        &RuleRecorder::default(),
    )
    .unwrap();

    let physical_children: Vec<_> = memo.groups[root]
        .physical_exprs
        .iter()
        .filter_map(|expr| match expr.op {
            Operator::PhysicalLimit(_) => Some(expr.children.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(physical_children.len(), 2);
    assert!(physical_children.contains(&vec![child_a]));
    assert!(physical_children.contains(&vec![child_b]));
}

#[test]
fn implement_skips_single_pure_dedup_only_when_split_alternative_exists() {
    let mut memo = Memo::new();
    let child = logical_values_group(&mut memo);
    let aggregate = pure_group_dedup_aggregate(&mut memo, child);
    let root = memo.new_group(aggregate);
    let options = options::OptimizerOptions::default_settings();

    explore(
        &mut memo,
        &[Box::new(
            cascades_rules::split_aggregate::SplitAggregateRule,
        )],
        &options,
        test_optimizer_control(),
        &RuleRecorder::default(),
    )
    .expect("split aggregate exploration");
    assert!(
        memo.groups[root]
            .logical_exprs
            .iter()
            .any(|expr| is_split_global_aggregate(&expr.op)),
        "split aggregate rule should add a global split alternative"
    );

    implement(
        &mut memo,
        &[Box::new(cascades_rules::implement::AggToHashAgg)],
        &options,
        test_optimizer_control(),
        &RuleRecorder::default(),
    )
    .unwrap();

    let modes = hash_aggregate_modes(&memo, root);
    assert!(
        !modes.contains(&AggMode::Single),
        "single pure dedup should be suppressed when split is available"
    );
    assert!(
        modes.contains(&AggMode::Global),
        "split global aggregate should remain implementable"
    );
}

#[test]
fn implement_keeps_single_pure_dedup_when_split_rule_disabled() {
    let mut memo = Memo::new();
    let child = logical_values_group(&mut memo);
    let aggregate = pure_group_dedup_aggregate(&mut memo, child);
    let root = memo.new_group(aggregate);
    let mut options = options::OptimizerOptions::default_settings();
    options.disable("SplitAggregateRule");

    explore(
        &mut memo,
        &[Box::new(
            cascades_rules::split_aggregate::SplitAggregateRule,
        )],
        &options,
        test_optimizer_control(),
        &RuleRecorder::default(),
    )
    .expect("disabled split aggregate exploration");
    assert!(
        !memo.groups[root]
            .logical_exprs
            .iter()
            .any(|expr| is_split_global_aggregate(&expr.op)),
        "disabled SplitAggregateRule must not add a split alternative"
    );

    implement(
        &mut memo,
        &[Box::new(cascades_rules::implement::AggToHashAgg)],
        &options,
        test_optimizer_control(),
        &RuleRecorder::default(),
    )
    .unwrap();

    let modes = hash_aggregate_modes(&memo, root);
    assert!(
        modes.contains(&AggMode::Single),
        "single pure dedup remains the fallback when split is disabled"
    );
}

#[test]
fn is_known_rule_name_recognizes_real_rule() {
    // JoinCommutativity is a transformation rule that has been stable
    // for a while; if this assertion fails because the rule was renamed,
    // pick another known rule name from src/sql/optimizer/cascades_rules/.
    assert!(is_known_rule_name("JoinCommutativity"));
}

#[test]
fn is_known_rule_name_recognizes_split_aggregate_rule() {
    assert!(is_known_rule_name("SplitAggregateRule"));
}

#[test]
fn is_known_rule_name_recognizes_push_topn_through_join_rule() {
    assert!(is_known_rule_name("PushTopNThroughJoin"));
}

#[test]
fn is_known_rule_name_recognizes_push_topn_to_preagg_rule() {
    assert!(is_known_rule_name("PushDownTopNToPreAgg"));
}

#[test]
fn is_known_rule_name_recognizes_mv_rewrite() {
    assert!(is_known_rule_name("MvRewrite"));
}

#[test]
fn is_known_rule_name_does_not_recognize_removed_push_topn_through_aggregate_rule() {
    assert!(!is_known_rule_name("PushTopNThroughAggregate"));
}

#[test]
fn is_known_rule_name_recognizes_the_build_side_choice() {
    assert!(is_known_rule_name("ChooseHashJoinBuildSide"));
}

#[test]
fn is_known_rule_name_rejects_typos() {
    assert!(!is_known_rule_name("TotallyNotARealRule"));
    assert!(!is_known_rule_name(""));
}

#[test]
fn is_known_rule_name_recognizes_runtime_filter() {
    assert!(is_known_rule_name("RuntimeFilterPushDown"));
}

#[test]
fn is_known_rule_name_recognizes_cse_rule() {
    assert!(is_known_rule_name("CommonSubexpressionReuse"));
}

use arrow::datatypes::DataType;

use crate::analysis::OutputColumn;
use crate::binding::{SqlTableBindingId, SqlTableBindingScopeId};
use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::planner::table::{
    ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
};
use novarocks_catalog_types::schema::ColumnDef;
use std::num::{NonZeroU32, NonZeroU64};

use crate::optimizer::scalar::{HashableLiteral, ScalarArena, ScalarNode};
use crate::optimizer::stats_input::{
    BaseColumnStatistics, BaseTableStatistics, QueryStatsSnapshot, StatValue, StatsRef, StatsSource,
};
use crate::planner::logical::LogicalPlanNode;
use crate::planner::optimizer_bridge::logical::try_to_optimizer_expr;

fn optimize_logical(
    plan: LogicalPlanNode,
    table_stats: &HashMap<String, TableStatistics>,
    factory: ColumnRefFactory,
    mv_candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
) -> Result<OptimizedOperatorNode, String> {
    optimize_logical_with_settings(
        plan,
        table_stats,
        factory,
        mv_candidates,
        &crate::optimizer::options::SessionOptimizerSettings::default(),
    )
}

fn optimize_logical_with_settings(
    plan: LogicalPlanNode,
    table_stats: &HashMap<String, TableStatistics>,
    factory: ColumnRefFactory,
    mv_candidates: Vec<cascades_rules::mv_rewrite::MvRewriteCandidate>,
    settings: &crate::optimizer::options::SessionOptimizerSettings,
) -> Result<OptimizedOperatorNode, String> {
    let mut scalar_arena = ScalarArena::new();
    let plan_expr = try_to_optimizer_expr(
        &plan,
        &mut scalar_arena,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    optimize_with_test_table_statistics(
        plan_expr,
        scalar_arena,
        table_stats,
        factory,
        mv_candidates,
        settings,
    )
}

fn optimize_logical_with_root_distribution(
    plan: LogicalPlanNode,
    table_stats: &HashMap<String, TableStatistics>,
    factory: ColumnRefFactory,
    root_distribution: DistributionSpec,
) -> Result<OptimizedOperatorNode, String> {
    let mut scalar_arena = ScalarArena::new();
    let plan_expr = try_to_optimizer_expr(
        &plan,
        &mut scalar_arena,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    optimize_with_root_distribution_and_test_table_statistics(
        plan_expr,
        scalar_arena,
        table_stats,
        factory,
        root_distribution,
        &crate::optimizer::options::SessionOptimizerSettings::default(),
    )
}

fn test_binding() -> SqlTableBindingId {
    SqlTableBindingId::new(
        SqlTableBindingScopeId::new(NonZeroU64::new(1).expect("non-zero test scope")),
        NonZeroU32::new(1).expect("non-zero test binding"),
    )
}

fn iceberg_table(catalog: &str, ns: &str, tbl: &str, columns: &[&str]) -> TableDef {
    TableDef {
        name: tbl.to_string(),
        columns: columns
            .iter()
            .map(|name| ColumnDef {
                name: name.to_string(),
                data_type: DataType::Int64,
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

#[test]
fn sqlx2_planner_vocabulary_optimizer_uses_tokenized_scan_facts() {
    let table = iceberg_table("cat", "ns", "t", &["value"]);
    let ScanSource::Sql(source) = table.source;
    assert_eq!(source.table.catalog, "cat");
    assert_eq!(source.table.namespace, "ns");
    assert_eq!(source.table.table, "t");
    assert_eq!(
        source.kind,
        SqlScanKind::Data {
            version: SqlTableVersionSelector::Current,
        }
    );
}

fn int_col(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        is_internal: false,
    }
}

fn scalar_col(
    arena: &mut ScalarArena,
    column: &OutputColumn,
) -> crate::optimizer::scalar::ScalarId {
    arena.remember_source_column_display(column.column_id, None, column.name.clone());
    arena.intern(
        ScalarNode::ColumnRef(column.column_id),
        column.value_type.clone(),
    )
}

fn scalar_int(arena: &mut ScalarArena, value: i64) -> crate::optimizer::scalar::ScalarId {
    arena.intern(
        ScalarNode::Literal(HashableLiteral(crate::common::LiteralValue::Int(value))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    )
}

fn scalar_cmp(
    arena: &mut ScalarArena,
    left: crate::optimizer::scalar::ScalarId,
    op: crate::common::BinOp,
    value: i64,
) -> crate::optimizer::scalar::ScalarId {
    let right = scalar_int(arena, value);
    arena.test_intern_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn scalar_cast_int64(
    arena: &mut ScalarArena,
    child: crate::optimizer::scalar::ScalarId,
) -> crate::optimizer::scalar::ScalarId {
    arena.intern(
        ScalarNode::Cast {
            cast_mode: None,
            child,
            target: DataType::Int64,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    )
}

fn scalar_or(
    arena: &mut ScalarArena,
    left: crate::optimizer::scalar::ScalarId,
    right: crate::optimizer::scalar::ScalarId,
) -> crate::optimizer::scalar::ScalarId {
    arena.intern(
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::Or,
            right,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    )
}

fn narrow_base_stats(row_count: u64, columns: &[&str]) -> BaseTableStatistics {
    BaseTableStatistics {
        row_count: StatValue::known(
            row_count,
            crate::optimizer::statistics::Confidence::Exact,
            StatsSource::TestFixture,
        ),
        columns: columns
            .iter()
            .map(|column| {
                (
                    column.to_string(),
                    BaseColumnStatistics {
                        nulls_fraction: StatValue::known(
                            0.0,
                            crate::optimizer::statistics::Confidence::Exact,
                            StatsSource::TestFixture,
                        ),
                        average_row_size: StatValue::known(
                            1.0,
                            crate::optimizer::statistics::Confidence::Exact,
                            StatsSource::TestFixture,
                        ),
                        min_value: StatValue::known(
                            0.0,
                            crate::optimizer::statistics::Confidence::Exact,
                            StatsSource::TestFixture,
                        ),
                        max_value: StatValue::known(
                            100.0,
                            crate::optimizer::statistics::Confidence::Exact,
                            StatsSource::TestFixture,
                        ),
                        ndv: StatValue::missing(
                            crate::optimizer::stats_input::StatsMissingReason::ColumnNotReported(
                                column.to_string(),
                            ),
                        ),
                    },
                )
            })
            .collect(),
        source: StatsSource::TestFixture,
    }
}

fn plan_contains_mv_scan(node: &OptimizedOperatorNode, mv_name: &str) -> bool {
    match &node.op {
        Operator::PhysicalScan(scan) if scan.mv_rewritten_from.as_deref() == Some(mv_name) => true,
        _ => node
            .children
            .iter()
            .any(|child| plan_contains_mv_scan(child, mv_name)),
    }
}

#[test]
fn optimizer_selects_cheaper_exact_or_mv_candidate() {
    let installation = installation![Value];

    let base_a = int_col(1, "a");
    let base_b = int_col(2, "b");
    let base_v = int_col(3, "v");
    let base_table = iceberg_table("cat", "ns", "t", &["a", "b", "v"]);

    let mut query_scalars = ScalarArena::new();
    let query_a = scalar_col(&mut query_scalars, &base_a);
    let query_b = scalar_col(&mut query_scalars, &base_b);
    let query_predicate = {
        let query_a = scalar_cast_int64(&mut query_scalars, query_a);
        let query_b = scalar_cast_int64(&mut query_scalars, query_b);
        let left = scalar_cmp(&mut query_scalars, query_a, crate::common::BinOp::Gt, 10);
        let right = scalar_cmp(&mut query_scalars, query_b, crate::common::BinOp::Lt, 3);
        scalar_or(&mut query_scalars, left, right)
    };
    let scan = OptExpr::leaf(Operator::LogicalScan(crate::optimizer::operator::ScanOp {
        database: "ns".to_string(),
        table: base_table.clone(),
        alias: None,
        stats_ref: Some(StatsRef::new(0)),
        columns: vec![base_a.clone(), base_b.clone(), base_v.clone()],
        predicates: vec![query_predicate],
        required_columns: Some(vec![base_a.column_id, base_b.column_id]),
        mv_rewritten_from: None,
    }));
    let project_items = [base_a.clone(), base_b.clone()]
        .into_iter()
        .map(|column| crate::optimizer::operator::ScalarProjectItem {
            expr: scalar_col(&mut query_scalars, &column),
            output_name: column.name.clone(),
            output_column_id: column.column_id,
            expr_display: None,
        })
        .collect();
    let query = OptExpr::new(
        Operator::LogicalProject(crate::optimizer::operator::ProjectOp {
            items: project_items,
            output_qualifier: None,
        }),
        vec![scan],
    );

    let mv_a = int_col(100, "a");
    let mv_b = int_col(101, "b");
    let mv_v = int_col(102, "v");
    let mut mv_scalars = ScalarArena::new();
    let mv_a_ref = scalar_col(&mut mv_scalars, &mv_a);
    let mv_b_ref = scalar_col(&mut mv_scalars, &mv_b);
    let mv_predicate = {
        let mv_a_ref = scalar_cast_int64(&mut mv_scalars, mv_a_ref);
        let mv_b_ref = scalar_cast_int64(&mut mv_scalars, mv_b_ref);
        let left = scalar_cmp(&mut mv_scalars, mv_a_ref, crate::common::BinOp::Gt, 10);
        let right = scalar_cmp(&mut mv_scalars, mv_b_ref, crate::common::BinOp::Lt, 3);
        scalar_or(&mut mv_scalars, left, right)
    };
    let mv_scan = OptExpr::leaf(Operator::LogicalScan(crate::optimizer::operator::ScanOp {
        database: "ns".to_string(),
        table: iceberg_table("cat", "ns", "t", &["a", "b", "v"]),
        alias: None,
        stats_ref: None,
        columns: vec![mv_a.clone(), mv_b.clone(), mv_v.clone()],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }));
    let mv_expr = OptExpr::new(
        Operator::LogicalFilter(crate::optimizer::operator::FilterOp {
            predicate: mv_predicate,
        }),
        vec![mv_scan],
    );
    let mv_desc = cascades_rules::mv_rewrite::descriptor::SpjgDescriptor::from_opt_expr(
        &mv_expr,
        &mut mv_scalars,
        test_optimizer_control(),
    )
    .expect("mv descriptor");
    let candidate = cascades_rules::mv_rewrite::MvRewriteCandidate {
        mv_name: "or_mv".to_string(),
        output_targets: (0..mv_desc.outputs.len()).collect(),
        mv: mv_desc,
        mv_scalars,
        target_database: "ns".to_string(),
        target_table: iceberg_table("cat", "ns", "or_mv", &["a", "b", "v"]),
        target_stats_ref: StatsRef::new(1),
        selection: Some(
            crate::compiler::SqlMvRewriteSelectionFacts::try_new(
                [7; 16],
                [9; 32],
                vec!["cat.ns.t".to_string()],
            )
            .expect("valid MV publication selection"),
        ),
    };

    let mut stats = QueryStatsSnapshot::empty();
    stats.insert(
        StatsRef::new(0),
        "cat.ns.t",
        narrow_base_stats(2_400, &["a", "b", "v"]),
    );
    stats.insert(
        StatsRef::new(1),
        "cat.ns.or_mv",
        narrow_base_stats(1_680, &["a", "b", "v"]),
    );

    let optimized_tree = optimize(
        query,
        query_scalars,
        &stats,
        ColumnRefFactory::new(),
        vec![candidate],
        OptimizerEnvironment::new(
            &without_constant_folding(
                crate::optimizer::options::SessionOptimizerSettings::default(),
            ),
            crate::optimizer::options::OptimizerWorkerCount::UNKNOWN,
            std::sync::Arc::new(installation.metadata().clone()),
            installation.clone(),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            test_optimizer_control(),
        ),
    )
    .expect("optimize");

    assert!(
        plan_contains_mv_scan(&optimized_tree, "or_mv"),
        "optimizer should select the cheaper exact OR MV alternative, got {optimized_tree:#?}"
    );
}

#[test]
fn optimize_implements_assert_one_row() {
    use std::collections::HashMap;

    use crate::column_id::ColumnRefFactory;
    use crate::planner::logical::{LogicalPlanKind, LogicalPlanNode};
    use crate::planner::payload::{PlanAssertOneRowNode, PlanValuesNode};

    let plan = LogicalPlanNode::new(
        LogicalPlanKind::AssertOneRow(PlanAssertOneRowNode::global_at_most_one("select 1")),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Values(PlanValuesNode {
                rows: vec![],
                columns: vec![],
            }),
            vec![],
            None,
        )],
        None,
    );
    let factory = ColumnRefFactory::new();
    let optimized_tree = optimize_logical(plan, &HashMap::new(), factory, Vec::new())
        .expect("optimize assert one row");
    let optimized_tree_debug = format!("{optimized_tree:?}");
    assert!(optimized_tree_debug.contains("PhysicalAssertOneRow"));
}

#[test]
fn optimize_preserves_recursion_probe_depth_through_both_bridges() {
    use crate::planner::logical::LogicalPlanKind;
    use crate::planner::payload::{PlanAssertOneRowNode, PlanValuesNode};

    let depth = NonZeroU32::new(2).unwrap();
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::AssertOneRow(PlanAssertOneRowNode::recursion_probe(depth)),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Values(PlanValuesNode {
                rows: vec![],
                columns: vec![],
            }),
            vec![],
            None,
        )],
        None,
    );
    let optimized =
        optimize_logical(plan, &HashMap::new(), ColumnRefFactory::new(), Vec::new()).unwrap();
    assert!(
        matches!(&optimized.op, Operator::PhysicalAssertOneRow(assertion)
            if assertion.0.recursion_probe_depth == Some(depth))
    );
}

#[test]
fn optimize_rejects_residual_apply_when_rule_disabled() {
    use std::collections::{HashMap, HashSet};

    use arrow::datatypes::DataType;

    use crate::analysis::{ExprKind, OutputColumn, TypedExpr};
    use crate::column_id::{ColumnId, ColumnRefFactory};
    use crate::common::ApplyKind;
    use crate::planner::logical::{LogicalApplyNode, LogicalPlanKind, LogicalPlanNode};
    use crate::planner::payload::PlanValuesNode;

    let values = || {
        LogicalPlanNode::new(
            LogicalPlanKind::Values(PlanValuesNode {
                rows: vec![],
                columns: vec![],
            }),
            vec![],
            None,
        )
    };
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Scalar,
            subquery_expr: TypedExpr {
                kind: ExprKind::ColumnRef {
                    column_id: ColumnId(5),
                    qualifier: None,
                    column: "sq".to_string(),
                },
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
            },
            output_column: OutputColumn {
                column_id: ColumnId(5),
                name: "sq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: true,
            },
            inner_output_column_id: ColumnId(5),
            correlation_column_ids: vec![],
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![values(), values()],
        None,
    );

    // Disable ALL rules that could eliminate the Apply: ApplyException
    // (the SubqueryRewrite guard) AND the M1b decorrelation rules
    // (ScalarApplyToJoin, PushDownApplyAggFilter, PushDownApplyFilter).
    // With all three disabled, the Apply survives the SubqueryRewrite stage
    // and the non-disableable optimize() backstop (find_residual_apply) fires.
    let settings = crate::optimizer::options::SessionOptimizerSettings {
        disabled_rules: vec![
            "ApplyException".to_string(),
            "ScalarApplyToJoin".to_string(),
            "PushDownApplyAggFilter".to_string(),
            "PushDownApplyFilter".to_string(),
        ],
        ..Default::default()
    };
    let err = optimize_logical_with_settings(
        plan,
        &HashMap::new(),
        ColumnRefFactory::new(),
        Vec::new(),
        &settings,
    )
    .expect_err("backstop must reject the residual apply");
    assert!(
        err.contains("subquery decorrelation failed"),
        "unexpected error: {err}"
    );
}

#[test]
fn optimize_with_root_distribution_overrides_default_gather_root() {
    use crate::analysis::ExprKind;
    use crate::catalog::PlannerTableProvider;
    use crate::column_id::ColumnRefFactory;
    use crate::optimizer::property::DistributionSpec;
    use crate::planner::logical::LogicalPlanKind;
    use crate::planner::table::TableDef;
    use novarocks_catalog_types::schema::ColumnDef;

    struct MinimalCatalog;
    impl MinimalCatalog {
        fn get_table(&self, _db: &str, table: &str) -> Result<TableDef, String> {
            match table {
                "t1" => Ok(TableDef {
                    name: table.to_string(),
                    columns: vec![ColumnDef {
                        name: "k1".to_string(),
                        data_type: arrow::datatypes::DataType::Int64,
                        nullable: true,
                        write_default: None,
                        logical_type: None,
                    }],
                    iceberg_row_lineage_metadata_columns: vec![],
                    source: crate::compiler::mv_rewrite::test_scan_source(
                        crate::planner::table::SqlScanKind::ConnectorRead,
                    ),
                }),
                other => Err(format!("table not found: {other}")),
            }
        }
    }
    impl PlannerTableProvider for MinimalCatalog {
        fn resolve_table_for_analysis(
            &self,
            catalog: Option<&str>,
            database: &str,
            table: &str,
        ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
            let planner = self.get_table(database, table)?;
            Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
                catalog, database, planner,
            ))
        }
    }

    let sql = "SELECT k1 FROM t1";
    let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse query");
    let (resolved, cte_registry, mut factory) =
        crate::analyzer::analyze(sql_catalog![Identity], query, &MinimalCatalog, "default")
            .expect("analyze");
    let logical = crate::planner::plan_query(
        resolved,
        cte_registry,
        &Default::default(),
        &mut factory,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .expect("plan query");
    let hash_col = match &logical.kind {
        LogicalPlanKind::Project(project) => match &project.items[0].expr.kind {
            ExprKind::ColumnRef { column_id, .. } => *column_id,
            other => panic!("expected column projection, got {other:?}"),
        },
        other => panic!("expected project root, got {other:?}"),
    };

    let default_optimized_tree = optimize_logical(
        logical.clone(),
        &HashMap::new(),
        ColumnRefFactory::new(),
        Vec::new(),
    )
    .expect("default optimize");
    assert_root_distribution(&default_optimized_tree, &DistributionSpec::Gather);

    let root_distribution = DistributionSpec::shuffle_agg([hash_col]);
    let optimized_tree = optimize_logical_with_root_distribution(
        logical,
        &HashMap::new(),
        ColumnRefFactory::new(),
        root_distribution.clone(),
    )
    .expect("optimize with root distribution");
    assert_root_distribution(&optimized_tree, &root_distribution);
}

fn assert_root_distribution(
    optimized_tree: &crate::optimizer::optimized_tree::OptimizedOperatorNode,
    expected: &crate::optimizer::property::DistributionSpec,
) {
    match &optimized_tree.op {
        crate::optimizer::operator::Operator::PhysicalDistribution(op) => {
            assert_eq!(&op.spec, expected);
        }
        other => panic!("expected root PhysicalDistribution, got {other:?}"),
    }
}

#[test]
fn optimize_preserves_ranking_window_partition_topn_sort() {
    use crate::catalog::PlannerTableProvider;
    use crate::common::SqlTopNType;
    use crate::optimizer::operator::Operator;
    use crate::optimizer::optimized_tree::OptimizedOperatorNode;
    use crate::planner::table::TableDef;
    use novarocks_catalog_types::schema::ColumnDef;

    struct RankingCatalog;
    impl RankingCatalog {
        fn get_table(&self, _db: &str, table: &str) -> Result<TableDef, String> {
            match table {
                "rw_sales" => Ok(TableDef {
                    name: table.to_string(),
                    columns: vec![
                        ColumnDef {
                            name: "region".to_string(),
                            data_type: arrow::datatypes::DataType::Utf8,
                            nullable: true,
                            write_default: None,
                            logical_type: None,
                        },
                        ColumnDef {
                            name: "amount".to_string(),
                            data_type: arrow::datatypes::DataType::Int32,
                            nullable: true,
                            write_default: None,
                            logical_type: None,
                        },
                    ],
                    iceberg_row_lineage_metadata_columns: vec![],
                    source: crate::compiler::mv_rewrite::test_scan_source(
                        crate::planner::table::SqlScanKind::ConnectorRead,
                    ),
                }),
                other => Err(format!("table not found: {other}")),
            }
        }
    }
    impl PlannerTableProvider for RankingCatalog {
        fn resolve_table_for_analysis(
            &self,
            catalog: Option<&str>,
            database: &str,
            table: &str,
        ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
            let planner = self.get_table(database, table)?;
            Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
                catalog, database, planner,
            ))
        }
    }

    fn has_rank_partition_topn_sort(plan: &OptimizedOperatorNode) -> bool {
        if let Operator::PhysicalSort(sort) = &plan.op
            && sort.partition_limit == Some(2)
            && sort.topn_type == Some(SqlTopNType::Rank)
        {
            return true;
        }
        plan.children.iter().any(has_rank_partition_topn_sort)
    }

    fn logical_has_rank_partition_topn_sort(
        plan: &crate::planner::logical::LogicalPlanNode,
    ) -> bool {
        if let crate::planner::logical::LogicalPlanKind::Sort(sort) = &plan.kind
            && sort.partition_limit == Some(2)
            && sort.topn_type == Some(SqlTopNType::Rank)
        {
            return true;
        }
        plan.children
            .iter()
            .any(logical_has_rank_partition_topn_sort)
    }

    let sql = "
            SELECT *
            FROM (
                SELECT region, amount,
                       rank() OVER (PARTITION BY region ORDER BY amount DESC) AS rk
                FROM rw_sales
            ) t
            WHERE rk <= 2
            ORDER BY region, amount DESC
        ";
    let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse query");
    let (resolved, cte_registry, mut factory) = crate::analyzer::analyze(
        sql_catalog![Window, Value],
        query,
        &RankingCatalog,
        "default",
    )
    .expect("analyze");
    let logical = crate::planner::plan_query(
        resolved,
        cte_registry,
        &Default::default(),
        &mut factory,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .expect("plan query");
    let mut scalars =
        crate::optimizer::scalar::ScalarArena::with_test_catalog(sql_catalog![Value, Window]);
    let opt_plan = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        &logical,
        &mut scalars,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("logical to opt expr");
    let mut rewrite_ctx = crate::optimizer::rewrite::context::RewriteContext::for_query([
        "FoldConstant".into(),
        "RewriteCalendarPreimage".into(),
    ]);
    rewrite_ctx.set_query_stats_input(
        crate::optimizer::stats_input::OptimizerStatsInput::from_test_table_statistics(
            &HashMap::new(),
        ),
    );
    let arena = std::rc::Rc::new(std::cell::RefCell::new(scalars));
    rewrite_ctx.set_scalar_arena(std::rc::Rc::clone(&arena));
    let rewritten_expr = crate::optimizer::rewrite::registry::query_rewrite_pipeline()
        .rewrite(opt_plan, &mut rewrite_ctx)
        .expect("rewrite pipeline");
    let rewritten_logical = crate::planner::optimizer_bridge::logical::to_logical_plan(
        rewritten_expr,
        &arena.borrow(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    assert!(
        logical_has_rank_partition_topn_sort(&rewritten_logical),
        "expected query rewrite pipeline to set ranking partition-topn, trace: {:#?}, got: {rewritten_logical:#?}",
        rewrite_ctx.trace().events()
    );
    let optimized_tree = optimize_logical(logical, &HashMap::new(), factory, Vec::new())
        .expect("optimize ranking window");

    assert!(
        has_rank_partition_topn_sort(&optimized_tree),
        "expected RankingWindowPredicatePushdown to survive into the physical plan, got: {optimized_tree:#?}"
    );
}

/// End-to-end proof: the full analyze → plan_query → optimize chain in
/// the Apply framework turns a scalar subquery into a `LogicalPlanKind::Apply`, which
/// M1b's `SubqueryRewrite` decorrelation rules (PushDownApplyAggFilter +
/// ScalarApplyToJoin) rewrite into a LEFT OUTER JOIN over a vector
/// aggregate. The optimized physical plan contains a HashJoin (or NestLoop)
/// and no residual Apply node or "subquery decorrelation failed" error.
#[test]
fn scalar_subquery_decorrelates_to_join() {
    use crate::catalog::PlannerTableProvider;
    use crate::column_id::ColumnRefFactory;
    use crate::planner::table::TableDef;
    use novarocks_catalog_types::schema::ColumnDef;

    // Minimal catalog providing t1(k1, k2) and t2(k1, k2) — the same
    // shape the planner and analyzer test modules use.
    struct MinimalCatalog;
    impl MinimalCatalog {
        fn get_table(&self, _db: &str, table: &str) -> Result<TableDef, String> {
            match table {
                "t1" | "t2" => Ok(TableDef {
                    name: table.to_string(),
                    columns: vec![
                        ColumnDef {
                            name: "k1".to_string(),
                            data_type: arrow::datatypes::DataType::Int64,
                            nullable: true,
                            write_default: None,
                            logical_type: None,
                        },
                        ColumnDef {
                            name: "k2".to_string(),
                            data_type: arrow::datatypes::DataType::Int64,
                            nullable: true,
                            write_default: None,
                            logical_type: None,
                        },
                    ],
                    iceberg_row_lineage_metadata_columns: vec![],
                    source: crate::compiler::mv_rewrite::test_scan_source(
                        crate::planner::table::SqlScanKind::ConnectorRead,
                    ),
                }),
                other => Err(format!("table not found: {other}")),
            }
        }
    }
    impl PlannerTableProvider for MinimalCatalog {
        fn resolve_table_for_analysis(
            &self,
            catalog: Option<&str>,
            database: &str,
            table: &str,
        ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
            let planner = self.get_table(database, table)?;
            Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
                catalog, database, planner,
            ))
        }
    }

    // A correlated WHERE-clause scalar subquery: aggregate inner with an
    // outer-column equality predicate. M1b decorrelates this shape into a
    // LEFT OUTER JOIN over a vector aggregate.
    let sql = "SELECT k1 FROM t1 WHERE k1 = (SELECT max(k2) FROM t2 WHERE t2.k1 = t1.k1)";

    // parse → analyze
    let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse must succeed");
    let (resolved, cte_registry, mut factory) = crate::analyzer::analyze(
        sql_catalog![Aggregate, Value],
        query,
        &MinimalCatalog,
        "default",
    )
    .expect("analyze with apply framework must succeed");

    // plan_query: turns the ApplyScalarSpec into LogicalPlanKind::Apply.
    let plan = crate::planner::plan_query(
        resolved,
        cte_registry,
        &Default::default(),
        &mut factory,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .expect("plan_query with apply framework must succeed");

    // optimize: M1b's decorrelation rules must rewrite the Apply to a
    // join; no ApplyException error, no residual Apply.
    let optimized_tree =
        optimize_logical(plan, &HashMap::new(), ColumnRefFactory::new(), Vec::new())
            .expect("optimize must succeed: M1b decorrelates correlated aggregate scalar subquery");

    let physical_debug = format!("{optimized_tree:?}");
    // The correlated aggregate scalar path becomes a LEFT OUTER JOIN (HashJoin or NestLoop).
    assert!(
        physical_debug.contains("HashJoin") || physical_debug.contains("NestLoop"),
        "expected a join in the decorrelated plan; got: {physical_debug}"
    );
    // No residual Apply must survive.
    assert!(
        !physical_debug.contains("Apply"),
        "residual Apply must not appear in the decorrelated plan; got: {physical_debug}"
    );
}
