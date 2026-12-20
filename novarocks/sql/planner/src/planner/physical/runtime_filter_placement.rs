//! Planner-side runtime-filter placement pass (RFP-1).
//!
//! Runs on the single `PhysicalPlanNode` tree produced by the optimizer->planner
//! bridge, BEFORE `distributed::build::build_distributed_plan` fragments it.
//! Annotates hash joins with build-side `RuntimeFilterBuildIntent`s and pushes
//! matching probe-side `RuntimeFilterProbeIntent`s. Placement policy retains
//! the RF baseline / producer contract. Join-side eligibility consumes the
//! exact physical build side and preservation semantics: a preserved outer
//! probe cannot be filtered by missing build membership. New placement policy
//! belongs in the RF baseline / producer arcs.

use crate::analysis::scalar_effects::ScalarEffectQuery;
use crate::analysis::{ExprKind, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::compiler::SqlCompileError;
use crate::optimizer::options::SessionOptimizerSettings;
use crate::planner::physical::runtime_filter::{
    RuntimeFilterBuildIntent, RuntimeFilterProbeIntent,
};
use crate::planner::physical::topn_runtime_filter_placement::{
    AggregateTopNPlacementPolicy, place_aggregate_topn_runtime_filters_with_policy,
};
use crate::planner::physical::{
    JoinDistribution, JoinExecutionMode, PhysicalHashJoinBuildSide, PhysicalHashJoinEqCondition,
    PhysicalHashJoinNode, PhysicalPlanKind, PhysicalPlanNode, PhysicalPlanStats, PlanSetOpKind,
    RedistributeMode,
};
use crate::planner::runtime_filter::contract::NullSemantics;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
use std::collections::{HashMap, HashSet};

/// Rule name recognized by `SET disable_optimizer_rules='RuntimeFilterPushDown'`.
/// Kept identical to the retired optimizer constant so the session knob is
/// unchanged. `optimizer::is_known_rule_name` references this (Task 7).
pub(crate) const RUNTIME_FILTER_RULE: &str = "RuntimeFilterPushDown";

/// RF placement config derived from the immutable settings captured at request
/// admission and carried through optimizer-to-physical conversion.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RuntimeFilterPlacementConfig {
    pub enabled: bool,
    pub build_max_bytes: u64,
    pub build_min_bytes: u64,
    pub probe_min_bytes: u64,
    pub probe_min_selectivity: f64,
    pub max_count: usize,
    pub allow_cross_exchange: bool,
}

impl RuntimeFilterPlacementConfig {
    pub(crate) fn from_session(s: &SessionOptimizerSettings) -> Self {
        Self {
            enabled: s.global_runtime_filter_enabled()
                && !s.disabled_rules.iter().any(|r| r == RUNTIME_FILTER_RULE),
            build_max_bytes: s.rf_build_max_bytes.unwrap_or(64 * 1024 * 1024),
            build_min_bytes: s.rf_build_min_bytes.unwrap_or(128 * 1024),
            probe_min_bytes: s.rf_probe_min_bytes.unwrap_or(100 * 1024),
            probe_min_selectivity: s.rf_probe_min_selectivity.unwrap_or(0.5),
            max_count: 1024,
            allow_cross_exchange: s.allow_cross_exchange_rf.unwrap_or(true),
        }
    }
}

const MAX_FINITE_SIZE: f64 = 1.0e300;

fn avg_row_size(stats: &PhysicalPlanStats) -> f64 {
    if stats.column_statistics.is_empty() {
        8.0
    } else {
        stats
            .column_statistics
            .values()
            .map(|c| c.average_row_size)
            .sum()
    }
}

fn stats_compute_size(stats: &PhysicalPlanStats) -> f64 {
    stats.output_row_count * avg_row_size(stats)
}

fn safe_output_row_count(stats: &PhysicalPlanStats) -> f64 {
    if stats.output_row_count.is_finite() && stats.output_row_count > 0.0 {
        stats.output_row_count
    } else if stats.output_row_count.is_infinite() && stats.output_row_count.is_sign_positive() {
        MAX_FINITE_SIZE
    } else {
        1.0
    }
}

fn add_safe_width(total: f64, width: Option<f64>) -> f64 {
    let contribution = match width {
        Some(width) if width.is_finite() && width > 0.0 => width,
        Some(width) if width.is_infinite() && width.is_sign_positive() => return MAX_FINITE_SIZE,
        _ => 8.0,
    };
    let total = total + contribution;
    if total.is_finite() && total >= 0.0 {
        total.min(MAX_FINITE_SIZE)
    } else {
        MAX_FINITE_SIZE
    }
}

fn safe_width_for_all_columns(stats: &PhysicalPlanStats) -> f64 {
    if stats.column_statistics.is_empty() {
        return 8.0;
    }
    let mut row_width = 0.0;
    for column in stats.column_statistics.values() {
        row_width = add_safe_width(row_width, Some(column.average_row_size));
        if row_width >= MAX_FINITE_SIZE {
            return MAX_FINITE_SIZE;
        }
    }
    row_width
}

fn safe_size(stats: &PhysicalPlanStats, row_width: f64) -> f64 {
    if row_width >= MAX_FINITE_SIZE {
        return MAX_FINITE_SIZE;
    }
    let row_count = safe_output_row_count(stats);
    if row_count >= MAX_FINITE_SIZE {
        return MAX_FINITE_SIZE;
    }
    let size = row_count * row_width;
    if size.is_finite() && size >= 0.0 {
        size.min(MAX_FINITE_SIZE)
    } else {
        MAX_FINITE_SIZE
    }
}

fn stats_compute_size_for_columns(stats: &PhysicalPlanStats, columns: &[ColumnId]) -> f64 {
    let row_width = if columns.is_empty() {
        safe_width_for_all_columns(stats)
    } else {
        let mut row_width = 0.0;
        for id in columns {
            row_width = add_safe_width(
                row_width,
                stats.column_statistics.get(id).map(|c| c.average_row_size),
            );
            if row_width >= MAX_FINITE_SIZE {
                return MAX_FINITE_SIZE;
            }
        }
        row_width
    };
    safe_size(stats, row_width)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct JoinRfSides {
    pub(crate) probe_child: usize,
    pub(crate) build_child: usize,
}

pub(crate) fn rf_sides_for_join(
    kind: JoinKind,
    build_side: PhysicalHashJoinBuildSide,
) -> Option<JoinRfSides> {
    use PhysicalHashJoinBuildSide::{Left, Right};
    // Membership may filter the probe only when a miss cannot be an output
    // row. In particular, an outer join's preserved probe must remain intact.
    match (kind, build_side) {
        (JoinKind::Inner | JoinKind::RightOuter | JoinKind::LeftSemi, Right) => Some(JoinRfSides {
            probe_child: 0,
            build_child: 1,
        }),
        (JoinKind::Inner | JoinKind::RightSemi, Left) => Some(JoinRfSides {
            probe_child: 1,
            build_child: 0,
        }),
        _ => None,
    }
}

fn collect_typed_expr_column_ids(expr: &TypedExpr, out: &mut Vec<ColumnId>) {
    match &expr.kind {
        ExprKind::ColumnRef { column_id, .. } => {
            if *column_id != ColumnId::UNSET {
                out.push(*column_id);
            }
        }
        ExprKind::BooleanConnective { left, right, .. }
        | ExprKind::Let {
            initializer: left,
            body: right,
            ..
        } => {
            collect_typed_expr_column_ids(left, out);
            collect_typed_expr_column_ids(right, out);
        }
        ExprKind::Cast { expr, .. } | ExprKind::IsNull { expr, .. } | ExprKind::Nested(expr) => {
            collect_typed_expr_column_ids(expr, out)
        }
        ExprKind::FunctionCall { args, .. } => {
            for arg in args {
                collect_typed_expr_column_ids(arg, out);
            }
        }
        ExprKind::LambdaFunction { body, .. } => collect_typed_expr_column_ids(body, out),
        ExprKind::AggregateCall { args, order_by, .. } => {
            for arg in args {
                collect_typed_expr_column_ids(arg, out);
            }
            for item in order_by {
                collect_typed_expr_column_ids(&item.expr, out);
            }
        }
        ExprKind::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(op) = operand {
                collect_typed_expr_column_ids(op, out);
            }
            for (when, then) in when_then {
                collect_typed_expr_column_ids(when, out);
                collect_typed_expr_column_ids(then, out);
            }
            if let Some(el) = else_expr {
                collect_typed_expr_column_ids(el, out);
            }
        }
        ExprKind::WindowCall {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                collect_typed_expr_column_ids(arg, out);
            }
            for item in partition_by {
                collect_typed_expr_column_ids(item, out);
            }
            for item in order_by {
                collect_typed_expr_column_ids(&item.expr, out);
            }
        }
        ExprKind::Lambda { body, .. } => collect_typed_expr_column_ids(body, out),
        ExprKind::Literal(_)
        | ExprKind::Constant(_)
        | ExprKind::StaticMark
        | ExprKind::LocalValue(_)
        | ExprKind::LambdaParamRef { .. }
        | ExprKind::SubqueryPlaceholder { .. } => {}
    }
}

fn column_id_vec(expr: &TypedExpr) -> Vec<ColumnId> {
    let mut ids = Vec::new();
    collect_typed_expr_column_ids(expr, &mut ids);
    ids.sort();
    ids.dedup();
    ids
}

fn child_column_set(node: &PhysicalPlanNode) -> HashSet<ColumnId> {
    node.output_columns.iter().map(|c| c.column_id).collect()
}

fn could_bound(node: &PhysicalPlanNode, probe_expr: &TypedExpr) -> bool {
    let needed = column_id_vec(probe_expr);
    if needed.is_empty() {
        return false;
    }
    let have = child_column_set(node);
    needed.iter().all(|id| have.contains(id))
}

fn expr_bound_child(node: &PhysicalPlanNode, expr: &TypedExpr) -> Option<usize> {
    let ids = column_id_vec(expr);
    if ids.is_empty() {
        return None;
    }

    let mut bound = None;
    for (idx, child) in node.children.iter().enumerate() {
        let cols = child_column_set(child);
        if ids.iter().all(|id| cols.contains(id)) {
            if bound.is_some() {
                return None;
            }
            bound = Some(idx);
        }
    }
    bound
}

fn rf_key_eligible(eq: &PhysicalHashJoinEqCondition) -> bool {
    use crate::compiler::selected_scalar_call::{comparison_target, comparison_type};

    if !eq.facts.runtime_filter_eligible
        || !rf_key_types_match(eq)
        || direct_column_id(&eq.left).is_none()
        || direct_column_id(&eq.right).is_none()
    {
        return false;
    }
    // RF witnesses identify input values, not the comparison conversion
    // inserted during hash-key lowering. The same Arrow carrier can still
    // require a different SQL declaration (e.g. bounded VARCHAR).
    let left = &eq.left.value_type;
    let right = &eq.right.value_type;
    eq.match_relation == novarocks_scalar_types::JoinKeyMatch::JsonCanonical
        || comparison_type(left, right).is_ok_and(|common| {
            comparison_target(&common, left) == *left && comparison_target(&common, right) == *right
        })
}

fn rf_key_types_match(eq: &PhysicalHashJoinEqCondition) -> bool {
    // A valid join may widen NULL at an outer input. One filter needs
    // the same declaration on both sides before any probe is placed.
    novarocks_local_program::is_semantic_filter_key_type(&eq.left.value_type)
        && eq.left.value_type == eq.right.value_type
}

#[derive(Clone, Debug)]
struct OrientedRfKey {
    build_expr: TypedExpr,
    probe_expr: TypedExpr,
    expr_order: usize,
}

fn resolve_join_distribution(join: &PhysicalHashJoinNode) -> JoinDistribution {
    match join.execution_mode {
        Some(JoinExecutionMode::Broadcast) => JoinDistribution::Broadcast,
        Some(JoinExecutionMode::Partitioned) => JoinDistribution::Shuffle,
        Some(JoinExecutionMode::Colocate) => JoinDistribution::Colocate,
        Some(JoinExecutionMode::Singleton) => JoinDistribution::Singleton,
        None => join.distribution.clone(),
    }
}

fn execution_mode_for(distribution: &JoinDistribution) -> JoinExecutionMode {
    match distribution {
        JoinDistribution::Broadcast => JoinExecutionMode::Broadcast,
        JoinDistribution::Shuffle => JoinExecutionMode::Partitioned,
        JoinDistribution::Colocate => JoinExecutionMode::Colocate,
        JoinDistribution::Singleton => JoinExecutionMode::Singleton,
        JoinDistribution::Unknown => unreachable!("Unknown distribution returns early"),
    }
}

fn orient_rf_key(
    node: &PhysicalPlanNode,
    sides: JoinRfSides,
    expr_order: usize,
    eq: &PhysicalHashJoinEqCondition,
) -> Option<OrientedRfKey> {
    if !rf_key_eligible(eq) {
        return None;
    }
    let left_child = expr_bound_child(node, &eq.left)?;
    let right_child = expr_bound_child(node, &eq.right)?;

    if left_child == sides.probe_child && right_child == sides.build_child {
        Some(OrientedRfKey {
            build_expr: eq.right.clone(),
            probe_expr: eq.left.clone(),
            expr_order,
        })
    } else if left_child == sides.build_child && right_child == sides.probe_child {
        Some(OrientedRfKey {
            build_expr: eq.left.clone(),
            probe_expr: eq.right.clone(),
            expr_order,
        })
    } else {
        None
    }
}

/// Callers pass bindable members with non-empty column ids; choose a stable
/// representative for deterministic placement and EXPLAIN output.
fn best_member(members: &[TypedExpr]) -> Option<TypedExpr> {
    members
        .iter()
        .cloned()
        .min_by(|a, b| column_id_vec(a).cmp(&column_id_vec(b)))
}

fn bindable_members(node: &PhysicalPlanNode, members: &[TypedExpr]) -> Vec<TypedExpr> {
    members
        .iter()
        .filter(|member| {
            direct_column_id(member).is_some_and(|id| {
                node.output_columns
                    .iter()
                    .any(|column| column.column_id == id && column.value_type == member.value_type)
            })
        })
        .cloned()
        .collect()
}

fn bind_expression_to_columns(
    expression: &TypedExpr,
    columns: &[OutputColumn],
) -> Option<TypedExpr> {
    // Runtime-filter bindings are applied at NodeInput, so every ColumnRef leaf
    // must carry the exact type and nullability of that direct-input schema.
    // Keep the logical display name intact: distributed boundary rewrites own
    // the final DirectInput expression and its execution-facing column names.
    let mut columns_by_id = HashMap::with_capacity(columns.len());
    for column in columns {
        if columns_by_id.insert(column.column_id, column).is_some() {
            return None;
        }
    }

    fn bind(
        expression: &TypedExpr,
        columns_by_id: &HashMap<ColumnId, &OutputColumn>,
    ) -> Option<TypedExpr> {
        let mut bound = expression.clone();
        match &mut bound.kind {
            ExprKind::ColumnRef { column_id, .. } => {
                let input = columns_by_id.get(column_id)?;
                if expression.value_type.data_type() != input.value_type.data_type()
                    || !expression.value_type.same_value_domain(&input.value_type)
                {
                    return None;
                }
                bound.value_type = bound
                    .value_type
                    .with_nullable(input.value_type.nullable())
                    .expect("validated root NULL contract");
            }
            ExprKind::BooleanConnective { left, right, .. }
            | ExprKind::Let {
                initializer: left,
                body: right,
                ..
            } => {
                **left = bind(left, columns_by_id)?;
                **right = bind(right, columns_by_id)?;
            }
            ExprKind::Cast { expr, .. }
            | ExprKind::IsNull { expr, .. }
            | ExprKind::Nested(expr) => **expr = bind(expr, columns_by_id)?,
            ExprKind::FunctionCall { args, .. } => {
                for argument in args {
                    *argument = bind(argument, columns_by_id)?;
                }
            }
            ExprKind::LambdaFunction { body, .. } | ExprKind::Lambda { body, .. } => {
                **body = bind(body, columns_by_id)?;
            }
            ExprKind::AggregateCall { args, order_by, .. } => {
                for argument in args {
                    *argument = bind(argument, columns_by_id)?;
                }
                for item in order_by {
                    item.expr = bind(&item.expr, columns_by_id)?;
                }
            }
            ExprKind::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                if let Some(operand) = operand {
                    **operand = bind(operand, columns_by_id)?;
                }
                for (when, then) in when_then {
                    *when = bind(when, columns_by_id)?;
                    *then = bind(then, columns_by_id)?;
                }
                if let Some(else_expr) = else_expr {
                    **else_expr = bind(else_expr, columns_by_id)?;
                }
            }
            ExprKind::WindowCall {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for argument in args {
                    *argument = bind(argument, columns_by_id)?;
                }
                for partition in partition_by {
                    *partition = bind(partition, columns_by_id)?;
                }
                for item in order_by {
                    item.expr = bind(&item.expr, columns_by_id)?;
                }
            }
            ExprKind::Literal(_)
            | ExprKind::Constant(_)
            | ExprKind::StaticMark
            | ExprKind::LocalValue(_)
            | ExprKind::LambdaParamRef { .. }
            | ExprKind::SubqueryPlaceholder { .. } => {}
        }
        Some(bound)
    }

    bind(expression, &columns_by_id)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CrossExchangeMode {
    Disabled,
    Unconditional,
    KeyAligned,
}

impl From<&JoinDistribution> for CrossExchangeMode {
    fn from(d: &JoinDistribution) -> Self {
        match d {
            JoinDistribution::Broadcast => CrossExchangeMode::Unconditional,
            JoinDistribution::Shuffle | JoinDistribution::Colocate => CrossExchangeMode::KeyAligned,
            JoinDistribution::Singleton => CrossExchangeMode::Disabled,
            JoinDistribution::Unknown => CrossExchangeMode::Disabled,
        }
    }
}

fn join_is_outer_or_anti_boundary(kind: JoinKind) -> bool {
    matches!(
        kind,
        JoinKind::LeftMark { .. }
            | JoinKind::LeftOuter
            | JoinKind::RightOuter
            | JoinKind::FullOuter
            | JoinKind::LeftAnti
            | JoinKind::RightAnti
            | JoinKind::NullAwareLeftAnti
    )
}

fn is_exchange(node: &PhysicalPlanNode) -> bool {
    matches!(node.kind, PhysicalPlanKind::Redistribute(_))
}

fn distribution_is_crossable(node: &PhysicalPlanNode) -> bool {
    matches!(
        &node.kind,
        PhysicalPlanKind::Redistribute(redistribute)
            if matches!(redistribute.mode, RedistributeMode::Hash { .. })
    )
}

fn hash_partition_carries_probe_key(node: &PhysicalPlanNode, probe_expr: &TypedExpr) -> bool {
    let PhysicalPlanKind::Redistribute(redistribute) = &node.kind else {
        return false;
    };
    let RedistributeMode::Hash { cols, .. } = &redistribute.mode else {
        return false;
    };
    let needed = column_id_vec(probe_expr);
    if needed.is_empty() {
        return false;
    }
    needed.iter().all(|id| cols.contains(id))
}

fn is_probe_semantic_boundary(node: &PhysicalPlanNode) -> bool {
    matches!(
        &node.kind,
        PhysicalPlanKind::HashJoin(join) if join_is_outer_or_anti_boundary(join.join_type)
    )
}

fn distributed_builder_rewrites_probe_output(node: &PhysicalPlanNode) -> bool {
    match &node.kind {
        PhysicalPlanKind::Project(_) | PhysicalPlanKind::HashAggregate(_) => true,
        PhysicalPlanKind::SetOp(set_op) => matches!(set_op.kind, PlanSetOpKind::UnionAll),
        _ => false,
    }
}

fn bind_probe_member(member: &TypedExpr, columns: &[OutputColumn]) -> Option<TypedExpr> {
    let bound = bind_expression_to_columns(member, columns)?;
    // Rebinding a direct input may reveal a wider NULL domain. Decline
    // this location before publishing an intent for a different type.
    (bound.value_type == member.value_type).then_some(bound)
}

fn place_probe(node: &mut PhysicalPlanNode, filter_id: i32, members: &[TypedExpr]) -> bool {
    let bindable: Vec<TypedExpr> = if node.children.is_empty() {
        members
            .iter()
            .filter_map(|member| bind_probe_member(member, &node.output_columns))
            .collect()
    } else {
        members
            .iter()
            .filter_map(|member| {
                if let Some(child) = expr_bound_child(node, member) {
                    bind_probe_member(member, &node.children[child].output_columns)
                } else if distributed_builder_rewrites_probe_output(node)
                    && could_bound(node, member)
                {
                    Some(member.clone())
                } else {
                    None
                }
            })
            .collect()
    };
    let Some(expr) = best_member(&bindable) else {
        return false;
    };
    node.probe_runtime_filters.push(RuntimeFilterProbeIntent {
        filter_id,
        probe_expr: expr,
    });
    true
}

fn direct_column_id(expr: &TypedExpr) -> Option<ColumnId> {
    match &expr.kind {
        ExprKind::ColumnRef { column_id, .. } => Some(*column_id),
        ExprKind::Nested(inner) if inner.value_type == expr.value_type => direct_column_id(inner),
        _ => None,
    }
}

fn expand_probe_set_across_join(
    join: &PhysicalPlanNode,
    eq_conditions: &[PhysicalHashJoinEqCondition],
    members: &[TypedExpr],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<TypedExpr>, SqlCompileError> {
    let mut expanded = members.to_vec();
    let mut seen: HashSet<ColumnId> = members.iter().filter_map(direct_column_id).collect();
    let output_cols = child_column_set(join);

    for eq in eq_conditions {
        work.step()?;
        // A lower equality on a computed key does not relate the input
        // columns it references. Propagate only one unchanged RF domain.
        if !rf_key_eligible(eq)
            || eq.null_safe
            || !matches!(
                (
                    expr_bound_child(join, &eq.left),
                    expr_bound_child(join, &eq.right)
                ),
                (Some(0), Some(1)) | (Some(1), Some(0))
            )
        {
            continue;
        }
        let (Some(left_col), Some(right_col)) =
            (direct_column_id(&eq.left), direct_column_id(&eq.right))
        else {
            continue;
        };
        for member in members {
            work.step()?;
            if member.value_type != eq.left.value_type {
                continue;
            }
            let target = match direct_column_id(member) {
                Some(id) if id == left_col => (right_col, &eq.right),
                Some(id) if id == right_col => (left_col, &eq.left),
                _ => continue,
            };
            if output_cols.contains(&target.0) && seen.insert(target.0) {
                expanded.push(target.1.clone());
            }
        }
    }

    Ok(expanded)
}

fn build_gate_passes(distribution: &JoinDistribution, build_size: f64, build_max: f64) -> bool {
    match distribution {
        JoinDistribution::Shuffle => !(build_size <= 0.0 || build_size > build_max),
        _ => true,
    }
}

fn probe_gate_passes(
    local: bool,
    build_size: f64,
    probe_size: f64,
    build_min: f64,
    probe_min: f64,
    min_sel: f64,
) -> bool {
    if local {
        return true;
    }
    if build_size <= build_min {
        return true;
    }
    if probe_size < probe_min {
        return false;
    }
    (build_size / probe_size.max(1.0)) <= 1.0 - min_sel
}

#[derive(Clone, Copy)]
struct ProbePushPolicy<'a> {
    allow_cross_exchange: bool,
    cross_exchange: CrossExchangeMode,
    effects: &'a ScalarEffectQuery<'a>,
}

/// Unrelated work can be skipped for a rejected row. Row selection,
/// aggregation and shared or correlated inputs keep their original domains.
fn can_prune_before(
    node: &PhysicalPlanNode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    Ok(match &node.kind {
        PhysicalPlanKind::Filter(_)
        | PhysicalPlanKind::Scan(_)
        | PhysicalPlanKind::Project(_)
        | PhysicalPlanKind::Values(_)
        | PhysicalPlanKind::SystemTable(_)
        | PhysicalPlanKind::GenerateSeries(_) => true,
        // Moving a filter below an expression sort can hide errors from
        // evaluating a sort key, even when the probe is a different column.
        PhysicalPlanKind::Sort(sort) => {
            if sort.partition_limit.is_some() || sort.offset.is_some() {
                return Ok(false);
            }
            for item in &sort.items {
                work.step()?;
                if direct_column_id(&item.expr).is_none() {
                    return Ok(false);
                }
            }
            true
        }
        PhysicalPlanKind::HashJoin(join) => !join_is_outer_or_anti_boundary(join.join_type),
        _ => false,
    })
}

/// A correlated scalar result and its cardinality check are siblings.
/// Only unchanged outer values of the original left join are independent
/// of the check. A result alias cannot establish that independence.
fn independent_project_probes(
    node: &PhysicalPlanNode,
    members: &mut Vec<TypedExpr>,
    effects: &ScalarEffectQuery<'_>,
) -> Result<(), SqlCompileError> {
    let PhysicalPlanKind::Project(project) = &node.kind else {
        return Ok(());
    };
    for item in &project.items {
        if !effects.typed(&item.expr)?.has_internal_assertion {
            continue;
        }
        let [input] = node.children.as_slice() else {
            members.clear();
            break;
        };
        let [outer, inner] = input.children.as_slice() else {
            members.clear();
            break;
        };
        let left_outer = match &input.kind {
            PhysicalPlanKind::HashJoin(join) => join.join_type == JoinKind::LeftOuter,
            PhysicalPlanKind::NestLoopJoin(join) => join.join_type == JoinKind::LeftOuter,
            _ => false,
        };
        let outer_ids = child_column_set(outer);
        let inner_ids = child_column_set(inner);
        members.retain(|probe| {
            left_outer && column_id_vec(probe).iter().all(|id| {
                outer_ids.contains(id) && !inner_ids.contains(id)
                    && project.items.iter().any(|item| {
                        item.output_column_id == *id
                            && matches!(&item.expr.kind, ExprKind::ColumnRef { column_id, .. } if column_id == id)
                    })
            })
        });
        break;
    }
    Ok(())
}

fn push_probe_down(
    node: &mut PhysicalPlanNode,
    filter_id: i32,
    members: &[TypedExpr],
    policy: ProbePushPolicy<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    work.step()?;
    // Redistribute carries the same columns on both ports. Check the
    // receiving port here and the sending port on entry to the only child.
    let mut bindable = bindable_members(node, members);
    if bindable.is_empty() {
        return Ok(false);
    }
    if is_exchange(node) {
        if !policy.allow_cross_exchange || !distribution_is_crossable(node) {
            return Ok(false);
        }
        match policy.cross_exchange {
            CrossExchangeMode::Unconditional => {}
            CrossExchangeMode::KeyAligned => {
                bindable.retain(|m| hash_partition_carries_probe_key(node, m));
            }
            CrossExchangeMode::Disabled => return Ok(false),
        }
        let [child] = node.children.as_mut_slice() else {
            return Ok(false);
        };
        return push_probe_down(child, filter_id, &bindable, policy, work);
    }

    if matches!(&node.kind, PhysicalPlanKind::Project(_)) {
        work.flush()?;
        independent_project_probes(node, &mut bindable, policy.effects)?;
    }
    if bindable.is_empty() {
        return Ok(false);
    }
    if is_probe_semantic_boundary(node) {
        return Ok(place_probe(node, filter_id, &bindable));
    }
    if !can_prune_before(node, work)? {
        return Ok(false);
    }

    let descend_set = match &node.kind {
        PhysicalPlanKind::HashJoin(join) => {
            let eq_conditions = join.condition.keys();
            expand_probe_set_across_join(node, eq_conditions, &bindable, work)?
        }
        PhysicalPlanKind::Project(project) => bindable
            .iter()
            .filter(|member| {
                direct_column_id(member).is_some_and(|id| {
                    project.items.iter().any(|item| {
                        item.output_column_id == id
                            && direct_column_id(&item.expr) == Some(id)
                            && item.expr.value_type == member.value_type
                    })
                })
            })
            .cloned()
            .collect(),
        _ => bindable.clone(),
    };

    let mut placed_in_child = false;
    for child in &mut node.children {
        if push_probe_down(child, filter_id, &descend_set, policy, work)? {
            placed_in_child = true;
        }
    }
    if placed_in_child {
        return Ok(true);
    }

    Ok(place_probe(node, filter_id, &bindable))
}

#[cfg(test)]
fn test_effect_query() -> ScalarEffectQuery<'static> {
    ScalarEffectQuery {
        functions: Some(sql_catalog![Numeric, Temporal, Value, System]),
        control: crate::optimizer::test_optimizer_control(),
    }
}

#[cfg(test)]
pub(crate) fn place_runtime_filters(
    root: &mut PhysicalPlanNode,
    settings: &SessionOptimizerSettings,
) {
    place_runtime_filters_with_policy(
        root,
        settings,
        AggregateTopNPlacementPolicy::GlobalGroups,
        &test_effect_query(),
    )
    .unwrap()
}

#[cfg(test)]
pub(crate) fn place_runtime_filters_for_compiled_test(
    root: &mut PhysicalPlanNode,
    settings: &SessionOptimizerSettings,
) {
    place_runtime_filters_for_compiled(root, settings, &test_effect_query()).unwrap()
}

/// Place filters for the sole compiled execution path, including direct UTF-8 Partial groups.
pub(crate) fn place_runtime_filters_for_compiled(
    root: &mut PhysicalPlanNode,
    settings: &SessionOptimizerSettings,
    effects: &ScalarEffectQuery<'_>,
) -> Result<(), SqlCompileError> {
    place_runtime_filters_with_policy(
        root,
        settings,
        AggregateTopNPlacementPolicy::GlobalAndDirectPartialUtf8,
        effects,
    )
}

fn place_runtime_filters_with_policy(
    root: &mut PhysicalPlanNode,
    settings: &SessionOptimizerSettings,
    policy: AggregateTopNPlacementPolicy,
    effects: &ScalarEffectQuery<'_>,
) -> Result<(), SqlCompileError> {
    let config = RuntimeFilterPlacementConfig::from_session(settings);
    // Debug builds check planner ownership even when placement is disabled.
    if !config.enabled && !cfg!(debug_assertions) {
        return Ok(());
    }
    let mut work = CompileCheckpoints::try_new(effects.control, CompilePhase::Validate)?;
    let mut next_filter_id: i32 = 0;
    place_node_with_effects(root, &config, &mut next_filter_id, effects, &mut work)?;
    if config.enabled {
        place_aggregate_topn_runtime_filters_with_policy(
            root,
            &mut next_filter_id,
            config.max_count,
            policy,
            &mut work,
        )?;
    }
    work.finish()?;
    Ok(())
}

fn node_has_no_runtime_filters(node: &PhysicalPlanNode) -> bool {
    if !node.probe_runtime_filters.is_empty() {
        return false;
    }
    if let PhysicalPlanKind::HashJoin(join) = &node.kind
        && !join.build_runtime_filters.is_empty()
    {
        return false;
    }
    if let PhysicalPlanKind::HashAggregate(aggregate) = &node.kind
        && !aggregate.topn_runtime_filter_builds.is_empty()
    {
        return false;
    }
    true
}

#[cfg(test)]
fn place_node(
    node: &mut PhysicalPlanNode,
    config: &RuntimeFilterPlacementConfig,
    next_filter_id: &mut i32,
) {
    let effects = test_effect_query();
    let mut work = CompileCheckpoints::try_new(effects.control, CompilePhase::Validate).unwrap();
    place_node_with_effects(node, config, next_filter_id, &effects, &mut work).unwrap();
    work.finish().unwrap();
}

fn place_node_with_effects(
    node: &mut PhysicalPlanNode,
    config: &RuntimeFilterPlacementConfig,
    next_filter_id: &mut i32,
    effects: &ScalarEffectQuery<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), SqlCompileError> {
    walk_plan_mut(node, &mut |node| {
        work.step()?;
        debug_assert!(
            node_has_no_runtime_filters(node),
            "optimizer output must not carry runtime filters; RF placement is a planner-only pass (RFP-1)"
        );
        place_current_node(node, config, next_filter_id, effects, work)
    })
}

fn walk_plan_mut(
    node: &mut PhysicalPlanNode,
    visit: &mut impl FnMut(&mut PhysicalPlanNode) -> Result<(), SqlCompileError>,
) -> Result<(), SqlCompileError> {
    for child in &mut node.children {
        walk_plan_mut(child, visit)?;
    }
    visit(node)
}

fn place_current_node(
    node: &mut PhysicalPlanNode,
    config: &RuntimeFilterPlacementConfig,
    next_filter_id: &mut i32,
    effects: &ScalarEffectQuery<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), SqlCompileError> {
    if !config.enabled {
        return Ok(());
    }

    let (sides, eq_conditions, distribution) = {
        let PhysicalPlanKind::HashJoin(join) = &node.kind else {
            return Ok(());
        };
        let Some(sides) = rf_sides_for_join(join.join_type, join.build_side) else {
            return Ok(());
        };
        let max_child = sides.probe_child.max(sides.build_child);
        if node.children.len() <= max_child {
            return Ok(());
        }
        let distribution = resolve_join_distribution(join);
        if matches!(distribution, JoinDistribution::Unknown) {
            return Ok(());
        }
        (sides, join.condition.keys(), distribution)
    };

    let build_size = stats_compute_size(&node.children[sides.build_child].stats);
    let probe_size = stats_compute_size(&node.children[sides.probe_child].stats);

    let mut build_key_columns = HashSet::new();
    for (expr_order, eq) in eq_conditions.iter().enumerate() {
        work.step()?;
        if let Some(oriented) = orient_rf_key(node, sides, expr_order, eq) {
            build_key_columns.extend(column_id_vec(&oriented.build_expr));
        }
    }
    let mut build_key_column_ids: Vec<ColumnId> = build_key_columns.into_iter().collect();
    build_key_column_ids.sort();
    let build_key_size = stats_compute_size_for_columns(
        &node.children[sides.build_child].stats,
        &build_key_column_ids,
    );

    let build_max = config.build_max_bytes as f64;
    let build_min = config.build_min_bytes as f64;
    let probe_min = config.probe_min_bytes as f64;
    let min_sel = config.probe_min_selectivity;

    if !build_gate_passes(&distribution, build_key_size, build_max) {
        return Ok(());
    }

    let local = !matches!(distribution, JoinDistribution::Shuffle);
    let execution_mode = execution_mode_for(&distribution);
    let mut descs = Vec::new();

    for (expr_order, eq) in eq_conditions.iter().enumerate() {
        work.step()?;
        if !probe_gate_passes(local, build_size, probe_size, build_min, probe_min, min_sel) {
            continue;
        }
        let Some(oriented) = orient_rf_key(node, sides, expr_order, eq) else {
            continue;
        };
        if (*next_filter_id as usize) >= config.max_count {
            continue;
        }
        let filter_id = *next_filter_id;
        *next_filter_id += 1;
        descs.push(RuntimeFilterBuildIntent {
            filter_id,
            build_expr: oriented.build_expr,
            probe_expr: oriented.probe_expr,
            expr_order: oriented.expr_order,
            execution_mode,
            null_semantics: if eq.null_safe {
                NullSemantics::NullSafeEqual
            } else {
                NullSemantics::NeverMatches
            },
        });
    }

    let policy = ProbePushPolicy {
        allow_cross_exchange: config.allow_cross_exchange,
        cross_exchange: CrossExchangeMode::from(&distribution),
        effects,
    };
    let mut placed_descs = Vec::with_capacity(descs.len());
    for desc in descs {
        let pushed = push_probe_down(
            &mut node.children[sides.probe_child],
            desc.filter_id,
            std::slice::from_ref(&desc.probe_expr),
            policy,
            work,
        )?;
        if !pushed {
            let Some(probe_expr) = bind_probe_member(
                &desc.probe_expr,
                &node.children[sides.probe_child].output_columns,
            ) else {
                continue;
            };
            node.probe_runtime_filters.push(RuntimeFilterProbeIntent {
                filter_id: desc.filter_id,
                probe_expr,
            });
        }
        placed_descs.push(desc);
    }

    if let PhysicalPlanKind::HashJoin(join) = &mut node.kind {
        join.build_runtime_filters = placed_descs;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
