//! Planner-side runtime-filter placement pass (RFP-1).
//!
//! Runs on the single `PhysicalPlanNode` tree produced by the optimizer->planner
//! bridge, BEFORE `distributed::build::build_distributed_plan` fragments it.
//! Annotates hash joins with build-side `RuntimeFilterBuildIntent`s and pushes
//! matching probe-side `RuntimeFilterProbeIntent`s down to scans. Only a scan
//! consumes a join filter, so a key that reaches none authors no producer and
//! uses no filter number. Join-side eligibility consumes the
//! exact physical build side and preservation semantics: a preserved outer
//! probe cannot be filtered by missing build membership. New placement policy
//! belongs in the RF baseline / producer arcs.

use crate::analysis::scalar_effects::ScalarEffectQuery;
use crate::analysis::walk::{Visit, walk_expression};
use crate::analysis::{ExprKind, TypedExpr};
use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::compiler::rule_statistics::RuleRecorder;
use crate::compiler::{SqlCompileControl, SqlCompileError};
use crate::optimizer::options::SessionOptimizerSettings;
use crate::planner::physical::runtime_filter::{
    RuntimeFilterBuildIntent, RuntimeFilterProbeIntent,
};
use crate::planner::physical::topn_runtime_filter_placement::{
    AggregateTopNPlacementPolicy, place_aggregate_topn_runtime_filters_with_policy,
};
use crate::planner::physical::{
    JoinDistribution, JoinExecutionMode, PhysicalHashJoinBuildSide, PhysicalHashJoinEqCondition,
    PhysicalHashJoinNode, PhysicalPlanKind, PhysicalPlanNode, PhysicalPlanStats, RedistributeMode,
};
use crate::planner::runtime_filter::contract::NullSemantics;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
use std::collections::HashSet;
use std::sync::Arc;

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
    pub(crate) fn may_place_for_join(
        &self,
        kind: JoinKind,
        build_side: PhysicalHashJoinBuildSide,
    ) -> bool {
        self.enabled && rf_sides_for_join(kind, build_side).is_some()
    }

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

fn stats_compute_size(stats: &PhysicalPlanStats) -> f64 {
    stats.output_row_count * safe_width_for_all_columns(stats)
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
    if stats.row_layout.is_empty() {
        return 8.0;
    }
    let mut row_width = 0.0;
    for id in &stats.row_layout {
        row_width = add_safe_width(
            row_width,
            stats.column_statistics.get(id).map(|c| c.average_row_size),
        );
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
    // Membership may filter the probe only when a miss cannot be an output
    // row. In particular, an outer join's preserved probe must remain intact.
    let build = build_side.physical();
    let probe = build.opposite();
    kind.physical()
        .key_filter_reaches_side(probe)
        .then(|| JoinRfSides {
            probe_child: probe.input_ordinal() as usize,
            build_child: build.input_ordinal() as usize,
        })
}

fn collect_typed_expr_column_ids(expr: &TypedExpr, out: &mut Vec<ColumnId>) {
    walk_expression(expr, &mut |expr| {
        if let ExprKind::ColumnRef { column_id, .. } = &expr.kind
            && *column_id != ColumnId::UNSET
        {
            out.push(*column_id);
        }
        Visit::Continue
    });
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
fn best_member(members: Vec<TypedExpr>) -> Option<TypedExpr> {
    members.into_iter().min_by_key(column_id_vec)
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

#[recursive::recursive]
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
    // The parent binds a visible key. Below an inner join its strict
    // equal is also a valid probe on its own input, even if pruned above.
    let inner =
        matches!(&join.kind, PhysicalPlanKind::HashJoin(hash) if hash.join_type == JoinKind::Inner);
    let output_cols = (!inner).then(|| child_column_set(join));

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
            if output_cols
                .as_ref()
                .is_none_or(|cols| cols.contains(&target.0))
                && seen.insert(target.0)
            {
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
/// aggregation, null-extending joins and shared or correlated inputs keep
/// their original domains.
fn can_prune_before(
    node: &PhysicalPlanNode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    Ok(match &node.kind {
        PhysicalPlanKind::Filter(_) | PhysicalPlanKind::Project(_) => true,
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

/// A correlated scalar result and its cardinality check are siblings over
/// one join that keeps every outer row. No filter may cross that check.
fn checks_cardinality(
    node: &PhysicalPlanNode,
    effects: &ScalarEffectQuery<'_>,
) -> Result<bool, SqlCompileError> {
    let PhysicalPlanKind::Project(project) = &node.kind else {
        return Ok(false);
    };
    for item in &project.items {
        if effects.typed(&item.expr)?.has_internal_assertion {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Bind the filter at every scan its key legally reaches, and report whether
/// there is one. A refusal leaves the subtree without any probe intent.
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
        if checks_cardinality(node, policy.effects)? {
            return Ok(false);
        }
    }
    if matches!(&node.kind, PhysicalPlanKind::Scan(_)) {
        let Some(probe_expr) = best_member(bindable) else {
            return Ok(false);
        };
        node.probe_runtime_filters.push(RuntimeFilterProbeIntent {
            filter_id,
            probe_expr,
        });
        return Ok(true);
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
        _ => bindable,
    };

    // One blocked branch does not cost its siblings their own scans.
    let mut placed = false;
    for child in &mut node.children {
        placed |= push_probe_down(child, filter_id, &descend_set, policy, work)?;
    }
    Ok(placed)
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
    place_runtime_filters_with_policy(
        root,
        settings,
        AggregateTopNPlacementPolicy::GlobalAndDirectPartialUtf8,
        &test_effect_query(),
    )
    .unwrap()
}

/// Place filters for the sole compiled execution path, including direct UTF-8
/// Partial groups, and hand the record of this step to the statement.
pub(crate) fn place_runtime_filters_for_compiled(
    root: &mut PhysicalPlanNode,
    settings: &SessionOptimizerSettings,
    effects: &ScalarEffectQuery<'_>,
    control: &SqlCompileControl,
) -> Result<(), SqlCompileError> {
    let recorder = RuleRecorder::default();
    let placed = recorder.step(
        RUNTIME_FILTER_RULE,
        RuntimeFilterPlacementConfig::from_session(settings).enabled,
        || {
            place_runtime_filters_with_policy(
                root,
                settings,
                AggregateTopNPlacementPolicy::GlobalAndDirectPartialUtf8,
                effects,
            )
        },
    );
    recorder.hand_over(control.rule_statistics_observer().map(Arc::as_ref));
    placed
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
    if !probe_gate_passes(local, build_size, probe_size, build_min, probe_min, min_sel) {
        return Ok(());
    }
    let mut candidates = Vec::new();
    for (expr_order, eq) in eq_conditions.iter().enumerate() {
        work.step()?;
        let Some(oriented) = orient_rf_key(node, sides, expr_order, eq) else {
            continue;
        };
        let null_semantics = if eq.null_safe {
            NullSemantics::NullSafeEqual
        } else {
            NullSemantics::NeverMatches
        };
        candidates.push((oriented, null_semantics));
    }

    let policy = ProbePushPolicy {
        allow_cross_exchange: config.allow_cross_exchange,
        cross_exchange: CrossExchangeMode::from(&distribution),
        effects,
    };
    let mut placed = Vec::new();
    for (key, null_semantics) in candidates {
        if (*next_filter_id as usize) >= config.max_count {
            break;
        }
        // A key takes this number only after a scan has consumed it.
        let filter_id = *next_filter_id;
        if !push_probe_down(
            &mut node.children[sides.probe_child],
            filter_id,
            std::slice::from_ref(&key.probe_expr),
            policy,
            work,
        )? {
            continue;
        }
        *next_filter_id += 1;
        placed.push(RuntimeFilterBuildIntent {
            filter_id,
            build_expr: key.build_expr,
            probe_expr: key.probe_expr,
            expr_order: key.expr_order,
            null_semantics,
        });
    }

    if let PhysicalPlanKind::HashJoin(join) = &mut node.kind {
        join.build_runtime_filters = placed;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
