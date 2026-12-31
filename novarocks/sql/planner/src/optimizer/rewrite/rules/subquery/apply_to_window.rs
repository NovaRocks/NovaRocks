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

//! Replace a keyed scalar aggregate and its left join with an analytic
//! aggregate when every partition has exactly the same input rows.

use crate::compiler::SqlCompileError;
use std::collections::{HashMap, HashSet};

use super::scalar_utils;
use super::win_magic_util::{
    TableIdentity, collect_scan_column_map, collect_table_ids, expr_phys_eq,
};
use crate::column_id::ColumnId;
use crate::common::{JoinKind, OutputColumn};
use crate::optimizer::hash_join_key::safe_key_operand;
use crate::optimizer::operator::{
    LogicalAggregateOp, Operator, ScalarAggregateSpec, SortOp, WindowOp,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::{ScalarArena, ScalarId};

/// Aggregates that do not change when every input row is repeated equally often.
/// The extra outer table may match a correlation key several times, and each
/// match repeats the whole partition. Sums and counts would grow with it.
const WHITELIST: &[&str] = &["avg", "min", "max"];

pub(crate) struct ApplyToWindow;

/// Everything the window transform needs, validated by `check_preconditions`.
#[allow(dead_code)]
pub(super) struct WinMagicMatch {
    /// All conjuncts of the matched WHERE Filter (already AND-split).
    pub outer_conjuncts: Vec<ScalarId>,
    /// The single outer conjunct that references `the scalar result`.
    pub subquery_conjunct: ScalarId,
    /// Whether any original conjunct after the subquery conjunct moves before it.
    pub moves_suffix: bool,
    /// Outer-side ColumnRef of each correlation conjunct — the window PARTITION BY keys.
    pub partition_by: Vec<ScalarId>,
    /// The inner single aggregate call (name in WHITELIST, non-distinct).
    pub inner_agg: ScalarAggregateSpec,
    /// Output column for the inner aggregate call.
    pub inner_agg_output: OutputColumn,
}

impl LogicalRewriteRule for ApplyToWindow {
    fn name(&self) -> &'static str {
        "ApplyToWindow"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Filter,
            children: vec![Pattern::Op {
                kind: OpKind::Project,
                children: vec![Pattern::MultiLeaf],
            }],
        }
    }

    fn matches(&self, expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        keyed_join(expr.unary_input()).is_some()
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        match apply_plan_inner(expr, ctx, &mut arena)? {
            Some(new_expr) => Ok(RewriteResult::Changed(new_expr)),
            None => Ok(RewriteResult::Unchanged),
        }
    }
}

fn keyed_join(mut input: &OptExpr) -> Option<&OptExpr> {
    while let Operator::LogicalProject(_) = &input.op {
        input = input.unary_input();
    }
    let Operator::LogicalJoin(join) = &input.op else {
        return None;
    };
    if join.join_type != JoinKind::LeftOuter || join.condition.is_none() {
        return None;
    }
    let Operator::LogicalAggregate(aggregate) = &input.right().op else {
        return None;
    };
    (!aggregate.group_by.is_empty()).then_some(input)
}

fn apply_plan_inner(
    plan: OptExpr,
    ctx: &mut RewriteContext,
    arena: &mut ScalarArena,
) -> Result<Option<OptExpr>, SqlCompileError> {
    let Operator::LogicalFilter(filter) = &plan.op else {
        return Ok(None);
    };
    let input = plan.unary_input();
    let Some(joined) = keyed_join(input) else {
        return Ok(None);
    };
    let Operator::LogicalJoin(join) = &joined.op else {
        return Ok(None);
    };
    let outer_subtree = joined.left().clone();
    let apply_right = joined.right().clone();
    let Operator::LogicalAggregate(group) = &apply_right.op else {
        return Ok(None);
    };
    let Operator::LogicalProject(keys) = &apply_right.unary_input().op else {
        return Ok(None);
    };
    let outer_ids = super::super::utils::collect_output_ids_opt(&outer_subtree);
    let mut correlation = scalar_utils::split_and(arena, join.condition.expect("keyed join"));
    if correlation.len() != group.group_by.len() {
        return Ok(None);
    }
    let mut remaining = group.group_by.clone();
    for equality in &mut correlation {
        let Some((_, inner)) = scalar_utils::orient_eq(arena, *equality, &outer_ids) else {
            return Ok(None);
        };
        let Some(id) = scalar_utils::is_column_ref(arena, inner) else {
            return Ok(None);
        };
        let Some(index) = remaining
            .iter()
            .position(|k| scalar_utils::is_column_ref(arena, *k) == Some(id))
        else {
            return Ok(None);
        };
        remaining.swap_remove(index);
        let Some(definition) = keys.items.iter().find(|item| item.output_column_id == id) else {
            return Ok(None);
        };
        if scalar_utils::is_column_ref(arena, definition.expr).is_none() {
            return Ok(None);
        }
        *equality = scalar_utils::replace_column_ref(
            arena,
            *equality,
            id,
            definition.expr,
            &ctx.control_view(),
        )?;
    }
    // Every outer symbol must still be a pass-through. Compose the single
    // computed output back to its aggregate input, including arithmetic.
    let Operator::LogicalProject(top) = &input.op else {
        return Ok(None);
    };
    let mut outputs = top
        .items
        .iter()
        .filter(|item| !outer_ids.contains(&item.output_column_id));
    let Some(output) = outputs.next() else {
        return Ok(None);
    };
    if outputs.next().is_some() {
        return Ok(None);
    }
    let output_id = output.output_column_id;
    let mut value = output.expr;
    let mut current = input;
    while let Operator::LogicalProject(project) = &current.op {
        if project.items.iter().any(|item| {
            outer_ids.contains(&item.output_column_id)
                && scalar_utils::is_column_ref(arena, item.expr) != Some(item.output_column_id)
        }) {
            return Ok(None);
        }
        if !std::ptr::eq(current, input) {
            let Some(mapped) = scalar_utils::remap_column_refs(
                arena,
                value,
                &mut |_, id| {
                    Ok(project
                        .items
                        .iter()
                        .find(|item| item.output_column_id == id)
                        .map(|item| Some(item.expr)))
                },
                &ctx.control_view(),
            )?
            else {
                return Ok(None);
            };
            value = mapped;
        }
        current = current.unary_input();
    }
    let Some(m) = check_preconditions_opt(
        filter.predicate,
        output_id,
        &correlation,
        &outer_subtree,
        &apply_right,
        arena,
    ) else {
        return Ok(None);
    };
    if scalar_utils::collect_column_ids(arena, value)
        != HashSet::from([m.inner_agg_output.column_id])
    {
        return Ok(None);
    }

    // --- 1. Remap the inner aggregate's args to the outer instance of the same physical column. ---
    let outer_map = collect_scan_column_map(&outer_subtree);
    let inner_map = collect_scan_column_map(&apply_right);
    // Collect the set of inner-scan ColumnIds upfront; used by the value-expression guard.
    let inner_ids: HashSet<ColumnId> = inner_map.keys().copied().collect();
    let outer_cols = scalar_utils::opt_output_columns(&outer_subtree, arena)
        .map_err(SqlCompileError::Compilation)?;
    let mut phys_to_outer: HashMap<(TableIdentity, String), OutputColumn> = HashMap::new();
    for oc in &outer_cols {
        if let Some((tab, name)) = outer_map.get(&oc.column_id) {
            phys_to_outer.insert((tab.clone(), name.clone()), oc.clone());
        }
    }
    let mut agg_args = m.inner_agg.source.arguments().to_vec();
    for arg in &mut agg_args {
        let Some(remapped) =
            remap_inner_to_outer(arena, *arg, &inner_map, &phys_to_outer, &ctx.control_view())?
        else {
            // Required column unavailable on outer side → fall back to join form.
            return Ok(None);
        };
        *arg = remapped;
    }
    // Guard 1: the window reads the outer rows. An argument may also read a
    // column the subquery computes, which has no twin and disappears with it.
    let available: HashSet<ColumnId> = outer_cols.iter().map(|column| column.column_id).collect();
    for arg in &agg_args {
        if !scalar_utils::collect_column_ids(arena, *arg).is_subset(&available) {
            return Ok(None);
        }
    }

    // --- 2. Mint the window output column; build the WindowExpr. ---
    let factory = ctx.column_ref_factory().ok_or_else(|| {
        SqlCompileError::Compilation("ApplyToWindow requires ColumnRefFactory".to_string())
    })?;
    let win_id = factory.borrow_mut().create(
        None,
        format!("{}_window", m.inner_agg.name),
        (m.inner_agg_output.value_type.clone())
            .with_nullable(true)
            .expect("valid value root nullability transform"),
    );
    let win_expr = crate::optimizer::operator::ScalarWindowSpec {
        output_column_id: win_id,
        name: m.inner_agg.name.clone(),
        args: agg_args,
        distinct: m.inner_agg.distinct,
        binding: m.inner_agg.source.binding().clone(),
        function_order_by: m.inner_agg.source.order_by().to_vec(),
        aggregate_binding: Some(m.inner_agg.source.binding().clone()),
        partition_by: m.partition_by.clone(),
        order_by: vec![],
        window_frame: None,
        ignore_nulls: false,
    };
    let win_output = OutputColumn {
        column_id: win_id,
        name: format!("{}_window", m.inner_agg.name),
        value_type: (m.inner_agg_output.value_type.clone())
            .with_nullable(true)
            .expect("valid value root nullability transform"),

        is_internal: true,
    };

    // --- 3. before-window Filter = all outer conjuncts except the subquery one. ---
    let before: Vec<ScalarId> = m
        .outer_conjuncts
        .iter()
        .filter(|oc| **oc != m.subquery_conjunct)
        .copied()
        .collect();
    let before_filtered = if before.is_empty() {
        outer_subtree
    } else {
        let Some(predicate) = scalar_utils::combine_and(arena, before, &ctx.control_view())? else {
            return Ok(None);
        };
        scalar_utils::filter(outer_subtree, predicate)
    };

    // --- 4. Sort(partition keys) under the Window. ---
    let sort_items = m
        .partition_by
        .iter()
        .copied()
        .map(scalar_utils::sort_key)
        .collect();
    let sorted = OptExpr::new(
        Operator::LogicalSort(SortOp {
            items: sort_items,
            analytic_partition_exprs: m.partition_by.clone(),
            partition_limit: None,
            topn_type: None,
        }),
        vec![before_filtered],
    );

    // --- 5. Window node: output = base outer columns + the window column. ---
    let mut window_output =
        scalar_utils::opt_output_columns(&sorted, arena).map_err(SqlCompileError::Compilation)?;
    window_output.push(win_output.clone());
    let window = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: true,
            window_exprs: vec![win_expr],
            output_columns: window_output,
        }),
        vec![sorted],
    );

    // --- 6. after-window Filter = subquery comparison with the scalar result replaced by the value expr. ---
    let win_ref = scalar_utils::column_ref(arena, &win_output, &ctx.control_view())?;
    let value_expr = scalar_utils::replace_column_ref(
        arena,
        value,
        m.inner_agg_output.column_id,
        win_ref,
        &ctx.control_view(),
    )?;
    // Guard 2: value_expr must not reference the inner agg output or any inner-scan column.
    {
        let vrefs = scalar_utils::collect_column_ids(arena, value_expr);
        if vrefs.contains(&m.inner_agg_output.column_id) || !vrefs.is_disjoint(&inner_ids) {
            return Ok(None); // value expr still references a disappearing inner column
        }
    }
    let after_pred = scalar_utils::replace_column_ref(
        arena,
        m.subquery_conjunct,
        output_id,
        value_expr,
        &ctx.control_view(),
    )?;
    // Guard 3: the scalar result must be gone from after_pred — it has been fully replaced.
    if scalar_utils::collect_column_ids(arena, after_pred).contains(&output_id) {
        return Ok(None); // the scalar result survived (comparison used an unhandled node)
    }
    // A moved suffix can otherwise suppress an error in the original predicate
    // or in its scalar projection, which is visible only after replacement.
    if m.moves_suffix && !safe_key_operand(arena, after_pred) {
        return Ok(None);
    }
    let after = scalar_utils::filter(window, after_pred);

    Ok(Some(after))
}

/// Recursively remap each `ColumnRef` in `expr` from an inner-scan column id to
/// the corresponding outer-scan column id, using physical (table, column-name)
/// identity.
///
/// Returns `true` if all ColumnRefs that appear in `inner_map` were successfully
/// remapped to an outer twin. Returns `false` if a ColumnRef IS in `inner_map`
/// but has NO outer twin in `phys_to_outer` (the column is not present on the
/// outer side → caller should fall back to the join form).
///
/// ColumnRefs whose ids are NOT in `inner_map` (e.g. already-outer refs or
/// literal-derived ids) are left unchanged and contribute `true`.
fn remap_inner_to_outer(
    arena: &mut ScalarArena,
    expr: ScalarId,
    inner_map: &HashMap<ColumnId, (TableIdentity, String)>,
    phys_to_outer: &HashMap<(TableIdentity, String), OutputColumn>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, SqlCompileError> {
    scalar_utils::remap_column_refs(
        arena,
        expr,
        &mut |arena, column_id| {
            let Some((tab, name)) = inner_map.get(&column_id) else {
                return Ok(Some(None));
            };
            let Some(outer_col) = phys_to_outer.get(&(tab.clone(), name.clone())) else {
                return Ok(None);
            };
            Ok(Some(Some(scalar_utils::column_ref(
                arena, outer_col, control,
            )?)))
        },
        control,
    )
}

fn check_preconditions_opt(
    where_pred: ScalarId,
    output_id: ColumnId,
    correlation: &[ScalarId],
    apply_left: &OptExpr,
    apply_right: &OptExpr,
    arena: &ScalarArena,
) -> Option<WinMagicMatch> {
    // (0) Inner: peel optional leading Project, require a vector Aggregate with a
    // single non-DISTINCT whitelisted aggregate.
    let agg = peel_to_aggregate(apply_right)?;
    if agg.aggregates.len() != 1 {
        return None;
    }
    let inner_agg = agg.aggregates[0].clone();
    if inner_agg.distinct || inner_agg.source.has_projected_inputs() {
        return None;
    }
    if !WHITELIST.contains(&inner_agg.name.as_str()) {
        return None;
    }
    let inner_agg_output = agg.output_layout.aggregate_columns.first()?.clone();

    // (1) No LIMIT and only whitelisted operators in either subtree.
    if !operator_whitelist_ok(apply_left, false) {
        return None;
    }
    if !operator_whitelist_ok(apply_right, true) {
        return None;
    }

    // (2) Table-set identity: outerTables == subqueryTables + exactly 1 extra;
    // no duplicate physical table on either side (rejects self-joins).
    let outer_tabs = collect_table_ids(apply_left);
    let sub_tabs = collect_table_ids(apply_right);
    let outer_set: HashSet<TableIdentity> = outer_tabs.iter().cloned().collect();
    let sub_set: HashSet<TableIdentity> = sub_tabs.iter().cloned().collect();
    if outer_tabs.len() != outer_set.len() || sub_tabs.len() != sub_set.len() {
        return None;
    }
    if outer_set.len() != sub_set.len() + 1 {
        return None;
    }
    if !sub_set.is_subset(&outer_set) {
        return None;
    }
    let extra: Vec<&TableIdentity> = outer_set.difference(&sub_set).collect();
    if extra.len() != 1 {
        return None;
    }
    let correlated_outer_table = extra[0].clone();

    // (3) Partition-by keys = outer side of each correlation conjunct. Verify each
    // outer side is a ColumnRef of `correlated_outer_table`.
    let corr_ids: HashSet<ColumnId> = super::super::utils::collect_output_ids_opt(apply_left);
    let col_map = collect_scan_column_map(apply_left);
    let mut partition_by = Vec::new();
    for conj in correlation {
        let (outer_side, inner_side) = scalar_utils::orient_eq(arena, *conj, &corr_ids)?;
        // Correlated equality and PARTITION BY must identify the same rows.
        // Ordinary floating equality and grouping disagree on NaN.
        if ![outer_side, inner_side].into_iter().all(|operand| {
            crate::common::binary_operator::permits_equality_substitution(arena.value_type(operand))
        }) {
            return None;
        }
        let column_id = scalar_utils::is_column_ref(arena, outer_side)?;
        match col_map.get(&column_id) {
            Some((tab, _)) if *tab == correlated_outer_table => {}
            _ => return None,
        }
        partition_by.push(outer_side);
    }

    // (4) Predicate identity (StarRocks checkPredicate, 4 steps). Use a phys map
    // spanning BOTH subtrees so inner/outer instances unify.
    let full_map = {
        let mut m = collect_scan_column_map(apply_left);
        m.extend(collect_scan_column_map(apply_right));
        m
    };
    let original_conjuncts = scalar_utils::split_and(arena, where_pred);
    // A derived table keeps its own filter below the join. The window sees only
    // the rows that pass it, so it takes part in the comparison as well.
    let mut outer_conjuncts = original_conjuncts.clone();
    collect_filter_conjuncts(apply_left, arena, &mut outer_conjuncts);

    // 4a. Each correlation conjunct must have a phys-identical twin among outer conjuncts.
    let mut unmatched_corr = correlation.to_vec();
    unmatched_corr.retain(|cc| {
        if let Some(pos) = outer_conjuncts
            .iter()
            .position(|oc| expr_phys_eq(arena, *cc, *oc, &full_map))
        {
            outer_conjuncts.remove(pos);
            false
        } else {
            true
        }
    });
    if !unmatched_corr.is_empty() {
        return None;
    }

    // 4b. Exactly the subquery-comparison conjunct references the scalar result; remove it.
    let apply_out = output_id;
    let sub_pos = outer_conjuncts
        .iter()
        .position(|oc| scalar_utils::collect_column_ids(arena, *oc).contains(&apply_out))?;
    let subquery_conjunct = outer_conjuncts.remove(sub_pos);
    if outer_conjuncts
        .iter()
        .any(|oc| scalar_utils::collect_column_ids(arena, *oc).contains(&apply_out))
    {
        return None;
    }

    // Splitting an AND across filters changes which rows demand its conjuncts.
    // A pending prefix error may have been cleared by the subquery conjunct,
    // and a suffix error may become visible before it would have been demanded.
    let original_sub_pos = original_conjuncts
        .iter()
        .position(|&conjunct| conjunct == subquery_conjunct)?;
    let (prefix, subquery_and_suffix) = original_conjuncts.split_at(original_sub_pos);
    let suffix = &subquery_and_suffix[1..];
    if prefix
        .iter()
        .chain(suffix)
        .any(|&conjunct| !safe_key_operand(arena, conjunct))
    {
        return None;
    }
    let moves_suffix = !suffix.is_empty();

    // 4c. Drop outer conjuncts that reference ONLY `correlated_outer_table`.
    outer_conjuncts.retain(|oc| {
        let refs = scalar_utils::collect_column_ids(arena, *oc);
        let only_extra = !refs.is_empty()
            && refs
                .iter()
                .all(|id| matches!(col_map.get(id), Some((t, _)) if *t == correlated_outer_table));
        !only_extra
    });

    // 4d. Remaining outer conjuncts must 1:1 phys-match every Filter conjunct of
    // the subquery, because the whole subquery subtree is discarded.
    let mut sub_residual = Vec::new();
    collect_filter_conjuncts(apply_right, arena, &mut sub_residual);
    if outer_conjuncts.len() != sub_residual.len() {
        return None;
    }
    for oc in &outer_conjuncts {
        let pos = sub_residual
            .iter()
            .position(|sc| expr_phys_eq(arena, *oc, *sc, &full_map))?;
        sub_residual.remove(pos);
    }

    Some(WinMagicMatch {
        outer_conjuncts: original_conjuncts,
        subquery_conjunct,
        moves_suffix,
        partition_by,
        inner_agg,
        inner_agg_output,
    })
}

/// Peel optional leading Project and return the underlying aggregate payload, if any.
fn peel_to_aggregate(plan: &OptExpr) -> Option<&LogicalAggregateOp> {
    match &plan.op {
        Operator::LogicalAggregate(agg) => Some(agg),
        Operator::LogicalProject(_) => peel_to_aggregate(plan.unary_input()),
        _ => None,
    }
}

/// Walk `plan` and confirm it contains only whitelisted operators.
///
/// For `is_subquery = false` (outer subtree): allow Scan, Cross-only Join,
/// Filter, Project.
/// For `is_subquery = true` (inner/subquery subtree): additionally allow the one
/// Aggregate that becomes the window. Another one below it changes which rows
/// that aggregate reads, and nothing on the outer side repeats it.
///
/// Any other node (Limit, Sort, Window, Union, …) returns `false`.
fn operator_whitelist_ok(plan: &OptExpr, is_subquery: bool) -> bool {
    match &plan.op {
        Operator::LogicalScan(_) => true,
        Operator::LogicalFilter(_) | Operator::LogicalProject(_) => {
            operator_whitelist_ok(plan.unary_input(), is_subquery)
        }
        Operator::LogicalJoin(j) => {
            if j.join_type != JoinKind::Cross {
                return false;
            }
            operator_whitelist_ok(plan.left(), is_subquery)
                && operator_whitelist_ok(plan.right(), is_subquery)
        }
        Operator::LogicalAggregate(_) if is_subquery => {
            operator_whitelist_ok(plan.unary_input(), false)
        }
        _ => false,
    }
}

/// Conjuncts of every Filter in a whitelisted subtree. Only projections and
/// products lie between those filters, so together they decide its rows.
fn collect_filter_conjuncts(plan: &OptExpr, arena: &ScalarArena, conjuncts: &mut Vec<ScalarId>) {
    if let Operator::LogicalFilter(filter) = &plan.op {
        conjuncts.extend(scalar_utils::split_and(arena, filter.predicate));
    }
    for child in &plan.children {
        collect_filter_conjuncts(child, arena, conjuncts);
    }
}

#[cfg(test)]
mod tests;
