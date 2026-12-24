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

//! Row and column estimates for inner and outer joins.
//!
//! Every join operator and the join enumerator use this entry, so the same
//! inputs and conditions always receive the same numbers.

use super::filter::{Lane, converted_facts, least, shared_bounds, write_cost};
use super::*;
use crate::optimizer::estimate::arith::MAX_ROW_COUNT;
use crate::optimizer::estimate::join_keys::{
    KeyInput, KeySide, join_key_selectivity, key_match, keys_selectivity,
};
use crate::optimizer::logical_props::substitutable_columns;
use crate::optimizer::property::EquivalenceClasses;
use crate::optimizer::scalar_expr::collect_column_ids_strict;

#[derive(Clone, Copy)]
pub(crate) struct JoinInput<'a> {
    pub stats: &'a Statistics,
    pub classes: &'a EquivalenceClasses,
}

impl JoinInput<'_> {
    fn binds(&self, arena: &ScalarArena, expr: ScalarId) -> bool {
        collect_column_ids_strict(arena, expr).is_some_and(|ids| {
            !ids.is_empty()
                && ids
                    .iter()
                    .all(|id| self.stats.column_statistics.contains_key(id))
        })
    }

    fn representative(&self, column: ColumnId) -> ColumnId {
        self.classes
            .class_containing(column)
            .and_then(|class| class.min_column())
            .unwrap_or(column)
    }
}

/// One side of an equality key with the facts of both estimates.
struct Operand {
    expr: ScalarId,
    /// The column behind the expression, looking through casts.
    column: Option<ColumnId>,
    /// The expression keeps the column's values, so its facts are the column's.
    direct: bool,
    base_rows: f64,
    cost: GroundedColumn,
    grounded: GroundedColumn,
}

impl Operand {
    fn new(arena: &ScalarArena, expr: ScalarId, stats: &Statistics) -> Self {
        let column = extract_column_id_scalar(arena, expr);
        let stat = column.and_then(|id| stats.column_statistics.get(&id));
        let direct = grounded_column_id(arena, expr).is_some();
        let mut cost = stat
            .map(|stat| converted_facts(arena, expr, Lane::Cost.facts(stat)))
            .unwrap_or_default();
        let mut grounded = stat
            .filter(|_| direct)
            .map(|stat| stat.grounded)
            .unwrap_or_default();
        if !arena.value_type(expr).nullable() {
            cost.nulls = Some(0.);
            grounded.nulls = Some(0.);
        }
        Self {
            expr,
            column,
            direct,
            base_rows: expression_base_rows(arena, expr, stats)
                .unwrap_or(stats.output_row_count)
                .max(1.),
            cost,
            grounded,
        }
    }

    fn facts(&self, lane: Lane) -> GroundedColumn {
        match lane {
            Lane::Cost => self.cost,
            Lane::Grounded => self.grounded,
        }
    }

    fn side(&self, lane: Lane) -> KeySide {
        let facts = self.facts(lane);
        KeySide {
            ndv: facts.ndv,
            nulls: facts.nulls,
        }
    }
}

struct JoinKey {
    left: Operand,
    right: Operand,
    null_safe: bool,
    /// Both columns when their values may replace each other.
    columns: Option<(ColumnId, ColumnId)>,
}

impl JoinKey {
    fn input(&self, lane: Lane) -> KeyInput {
        KeyInput {
            left: self.left.side(lane),
            right: self.right.side(lane),
            null_safe: self.null_safe,
        }
    }

    /// Without NULL on one side `IS NOT DISTINCT FROM` matches like `=`.
    fn rejects_nulls(&self, lane: Lane) -> bool {
        self.input(lane).rejects_nulls()
    }

    fn grounded_usable(&self) -> bool {
        self.left.direct
            && self.right.direct
            && self.left.grounded.ndv.is_some()
            && self.right.grounded.ndv.is_some()
            && self.rejects_nulls(Lane::Grounded)
    }
}

/// Rows of the relation behind an expression before any filter. A computed
/// key uses the largest of its columns.
pub(super) fn expression_base_rows(
    arena: &ScalarArena,
    expr: ScalarId,
    stats: &Statistics,
) -> Option<f64> {
    collect_column_ids_strict(arena, expr)?
        .iter()
        .filter_map(|id| stats.column_statistics.get(id)?.base_rows)
        .reduce(f64::max)
}

fn join_key(
    arena: &ScalarArena,
    expr: ScalarId,
    left: JoinInput<'_>,
    right: JoinInput<'_>,
) -> Option<JoinKey> {
    let (op @ (BinOp::Eq | BinOp::EqForNull), [a, b]) =
        crate::common::binary_operator::scalar_comparison(arena, expr)?
    else {
        return None;
    };
    let null_safe = op == BinOp::EqForNull;
    if left.binds(arena, a) && right.binds(arena, b) {
        Some(oriented_key(arena, a, b, null_safe, left, right))
    } else if left.binds(arena, b) && right.binds(arena, a) {
        Some(oriented_key(arena, b, a, null_safe, left, right))
    } else {
        None
    }
}

fn oriented_key(
    arena: &ScalarArena,
    a: ScalarId,
    b: ScalarId,
    null_safe: bool,
    left: JoinInput<'_>,
    right: JoinInput<'_>,
) -> JoinKey {
    JoinKey {
        left: Operand::new(arena, a, left.stats),
        right: Operand::new(arena, b, right.stats),
        null_safe,
        columns: substitutable_columns(arena, a, b),
    }
}

/// Estimate one inner or outer join. Semi and anti joins keep their own formula.
pub(crate) fn estimate_join(
    arena: &ScalarArena,
    kind: JoinKind,
    left: JoinInput<'_>,
    right: JoinInput<'_>,
    conjuncts: &[ScalarId],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Statistics, SqlCompileError> {
    let mut keys = Vec::new();
    let mut residual = Vec::new();
    for &expr in conjuncts {
        match join_key(arena, expr, left, right) {
            Some(key) => keys.push(key),
            None => residual.push(expr),
        }
        work.step()?;
    }
    estimate_with_keys(arena, kind, left, right, keys, &residual, work)
}

/// The hash join holds its keys apart from the residual. An equality left in
/// the residual is still a key for the estimate.
pub(super) fn estimate_hash_join(
    arena: &ScalarArena,
    join: &crate::optimizer::operator::PhysicalHashJoinOp,
    left: JoinInput<'_>,
    right: JoinInput<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Statistics, SqlCompileError> {
    let mut keys = Vec::new();
    for key in join.condition.keys() {
        let (a, b) = if left.binds(arena, key.left) || !left.binds(arena, key.right) {
            (key.left, key.right)
        } else {
            (key.right, key.left)
        };
        keys.push(oriented_key(arena, a, b, key.null_safe, left, right));
        work.step()?;
    }
    let mut conjuncts = Vec::new();
    if let Some(expr) = *join.condition.residual() {
        flatten_and_scalar(arena, expr, &mut conjuncts, work)?;
    }
    let mut residual = Vec::new();
    for expr in conjuncts {
        match join_key(arena, expr, left, right) {
            Some(key) => keys.push(key),
            None => residual.push(expr),
        }
        work.step()?;
    }
    estimate_with_keys(arena, join.join_type, left, right, keys, &residual, work)
}

fn estimate_with_keys(
    arena: &ScalarArena,
    kind: JoinKind,
    left: JoinInput<'_>,
    right: JoinInput<'_>,
    keys: Vec<JoinKey>,
    residual: &[ScalarId],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Statistics, SqlCompileError> {
    let (l, r) = (left.stats, right.stats);
    let mut cost_residual = Vec::new();
    let mut grounded_residual = Vec::new();
    if !residual.is_empty() {
        let columns = combined_column_statistics(&l.column_statistics, &r.column_statistics);
        for &expr in residual {
            let sel = estimate_join_residual_selectivity_scalar(
                arena,
                expr,
                &columns,
                &l.column_statistics,
                work,
            )?;
            cost_residual.push(sel.cost);
            grounded_residual.extend(sel.grounded);
        }
    }
    let cost_residual = observed_damped_conjunction(&cost_residual, work)?;
    let grounded_residual = observed_damped_conjunction(&grounded_residual, work)?;

    let mut classes: HashMap<_, Vec<&JoinKey>> = HashMap::new();
    for key in &keys {
        // Equalities the inputs already guarantee make later comparisons of
        // the same two classes redundant.
        let class = match key.columns {
            Some((a, b)) => Ok((left.representative(a), right.representative(b))),
            None => Err((key.left.expr, key.right.expr, key.null_safe)),
        };
        classes.entry(class).or_default().push(key);
        work.step()?;
    }

    let cost = keys_selectivity(classes.values().map(|class| {
        class
            .iter()
            .map(|key| {
                join_key_selectivity(
                    &key.input(Lane::Cost),
                    key.left.base_rows.min(key.right.base_rows),
                )
            })
            .collect::<Vec<_>>()
    }));
    let selectivity = cost.value * cost_residual;
    let (output_row_count, saturated) =
        joined_rows(kind, l.output_row_count, r.output_row_count, selectivity);
    let row_count_confidence = Confidence::derive(
        &[l.row_count_confidence, r.row_count_confidence],
        cost.assumed || saturated,
    );

    let grounded_rows = grounded_join_rows(
        kind,
        l.grounded_rows,
        r.grounded_rows,
        !keys.is_empty(),
        classes.values().filter_map(|class| {
            class
                .iter()
                .filter(|key| key.grounded_usable())
                .map(|key| key_match(&key.input(Lane::Grounded), 1.).0)
                .reduce(f64::min)
        }),
        grounded_residual,
    );

    let mut stats = Statistics {
        row_layout: l.row_layout.iter().chain(&r.row_layout).copied().collect(),
        output_row_count,
        grounded_rows,
        row_count_confidence,
        column_statistics: combined_column_statistics(&l.column_statistics, &r.column_statistics),
        filter: None,
    };
    for lane in [Lane::Cost, Lane::Grounded] {
        publish_keys(&mut stats, lane, kind, left, right, &keys, work)?;
    }
    for (id, stat) in &mut stats.column_statistics {
        let padded = match kind {
            JoinKind::LeftOuter => r.column_statistics.contains_key(id),
            JoinKind::RightOuter => l.column_statistics.contains_key(id),
            JoinKind::FullOuter => true,
            _ => false,
        };
        if padded {
            stat.clear_nullable_distribution();
            stat.grounded.nulls = None;
        }
        cap_trusted_ndv(stat, output_row_count);
    }
    stats.cap_grounded_ndvs();
    work.flush()?;
    Ok(stats)
}

fn joined_rows(kind: JoinKind, left: f64, right: f64, selectivity: f64) -> (f64, bool) {
    let normalized = |rows: f64| {
        if rows.is_nan() {
            (1., true)
        } else {
            (rows.clamp(1., MAX_ROW_COUNT), rows >= MAX_ROW_COUNT)
        }
    };
    let ((left, left_saturated), (right, right_saturated)) = (normalized(left), normalized(right));
    // Multiply before clamping. A large product with a selective key is not
    // a saturated result.
    let product = left * right * selectivity;
    let inner = if selectivity == 0. {
        0.
    } else {
        product.clamp(1., MAX_ROW_COUNT)
    };
    let rows = match kind {
        JoinKind::LeftOuter => inner.max(left),
        JoinKind::RightOuter => inner.max(right),
        JoinKind::FullOuter => inner.max(left).max(right),
        _ => inner,
    };
    (
        rows,
        left_saturated || right_saturated || rows >= MAX_ROW_COUNT,
    )
}

fn grounded_join_rows(
    kind: JoinKind,
    left: GroundedRows,
    right: GroundedRows,
    has_keys: bool,
    keys: impl Iterator<Item = f64>,
    residual: f64,
) -> GroundedRows {
    let mut keys: Vec<_> = keys.collect();
    let product = !has_keys && matches!(kind, JoinKind::Inner | JoinKind::Cross);
    if keys.is_empty() && !product {
        return if [left, right].contains(&GroundedRows::MissingBase) {
            GroundedRows::MissingBase
        } else {
            GroundedRows::Unbounded
        };
    }
    let selectivity = crate::optimizer::estimate::join_keys::combine_keys(&mut keys) * residual;
    left.combine(right, |l, r| {
        let (rows, saturated) = joined_rows(kind, l, r, selectivity);
        if saturated { f64::INFINITY } else { rows }
    })
}

fn cap_trusted_ndv(stat: &mut ColumnStatistic, rows: f64) {
    if let Some(ndv) = stat.trusted_ndv_value() {
        let capped = cap_ndv_at_rows(ndv, rows);
        if capped != ndv {
            let source = stat.ndv_source().unwrap_or(StatsSource::Derived);
            stat.set_known_ndv(capped, Confidence::Estimated, source);
        }
    } else {
        cap_stat_ndv_at_rows(stat, rows);
    }
}

/// The part of a column's distinct values that falls inside the shared bounds.
fn retained_ndv(facts: GroundedColumn, shared: Option<(f64, f64)>) -> Option<f64> {
    let ndv = facts.ndv?;
    let (Some((min, max)), Some((low, high))) = (facts.bounds, shared) else {
        return Some(ndv);
    };
    if low == high && min < max {
        return Some(1.);
    }
    Some((ndv * filter::covered_fraction((min, max), (low, high), Some(ndv))).max(1.))
}

fn merged(left: GroundedColumn, right: GroundedColumn, nulls: Option<f64>) -> GroundedColumn {
    let bounds = shared_bounds(left.bounds, right.bounds);
    GroundedColumn {
        ndv: least(retained_ndv(left, bounds), retained_ndv(right, bounds)),
        bounds,
        nulls,
    }
}

/// Columns that hold one value in every matched row.
#[derive(Default)]
struct Matched {
    left: Vec<ColumnId>,
    right: Vec<ColumnId>,
    /// Cast sources: their distinct count shrinks, their bounds stay their own.
    left_cast: Vec<ColumnId>,
    right_cast: Vec<ColumnId>,
    left_facts: Option<(GroundedColumn, f64)>,
    right_facts: Option<(GroundedColumn, f64)>,
}

fn observe(slot: &mut Option<(GroundedColumn, f64)>, facts: GroundedColumn, base: f64) {
    *slot = Some(match *slot {
        None => (facts, base),
        Some((seen, rows)) => (
            GroundedColumn {
                ndv: least(seen.ndv, facts.ndv),
                bounds: shared_bounds(seen.bounds, facts.bounds),
                nulls: None,
            },
            rows.min(base),
        ),
    });
}

fn publish_keys(
    stats: &mut Statistics,
    lane: Lane,
    kind: JoinKind,
    left: JoinInput<'_>,
    right: JoinInput<'_>,
    keys: &[JoinKey],
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), SqlCompileError> {
    // An outer join keeps every row of its preserved side, so only the padded
    // side loses values.
    let (write_left, write_right) = match kind {
        JoinKind::Inner | JoinKind::Cross => (true, true),
        JoinKind::LeftOuter => (false, true),
        JoinKind::RightOuter => (true, false),
        _ => return Ok(()),
    };
    let usable = |key: &&JoinKey| lane == Lane::Cost || (key.left.direct && key.right.direct);

    let mut links = filter::Links::default();
    for key in keys.iter().filter(usable).filter(|k| k.rejects_nulls(lane)) {
        if let (Some(a), Some(b)) = (key.left.column, key.right.column) {
            links.link(a, b);
            if key.columns.is_some() {
                for (input, id) in [(left, a), (right, b)] {
                    for member in input
                        .classes
                        .class_containing(id)
                        .into_iter()
                        .flat_map(|c| c.iter())
                    {
                        links.link(id, member);
                    }
                }
            }
        }
        work.step()?;
    }
    let mut groups: HashMap<ColumnId, Matched> = HashMap::new();
    let mut updates = Vec::new();
    for key in keys.iter().filter(usable) {
        work.step()?;
        let (l, r) = (key.left.facts(lane), key.right.facts(lane));
        if !key.rejects_nulls(lane) {
            // Matching NULLs survive, so only the two columns themselves change.
            let base = key.left.base_rows.min(key.right.base_rows);
            let nulls = l.nulls.zip(r.nulls).and_then(|(a, b)| {
                let (selectivity, _) = join_key_selectivity(&key.input(lane), base).parts();
                (lane == Lane::Cost || (l.ndv.is_some() && r.ndv.is_some()))
                    .then(|| (a * b / selectivity).min(1.))
            });
            let facts = merged(l, r, nulls);
            for (operand, write) in [(&key.left, write_left), (&key.right, write_right)] {
                if let Some(id) = operand.column.filter(|_| write && operand.direct) {
                    updates.push((id, facts, Some(base), true));
                }
            }
            continue;
        }
        // A key with an expression on one side still limits the other side.
        let root = match (key.left.column, key.right.column) {
            (Some(a), Some(_)) => links.root(a),
            (Some(id), None) | (None, Some(id)) => links.root(id),
            (None, None) => continue,
        };
        let group = groups.entry(root).or_default();
        for (operand, input, columns, casts, facts) in [
            (
                &key.left,
                left,
                &mut group.left,
                &mut group.left_cast,
                &mut group.left_facts,
            ),
            (
                &key.right,
                right,
                &mut group.right,
                &mut group.right_cast,
                &mut group.right_facts,
            ),
        ] {
            observe(facts, operand.facts(lane), operand.base_rows);
            let Some(id) = operand.column else { continue };
            if !operand.direct {
                casts.push(id);
                continue;
            }
            columns.push(id);
            if key.columns.is_some() {
                for member in input
                    .classes
                    .class_containing(id)
                    .into_iter()
                    .flat_map(|c| c.iter())
                {
                    if member != id
                        && let Some(stat) = input.stats.column_statistics.get(&member)
                    {
                        columns.push(member);
                        observe(
                            facts,
                            lane.facts(stat),
                            stat.base_rows.unwrap_or(operand.base_rows),
                        );
                    }
                }
            }
        }
    }
    for group in groups.into_values() {
        let (Some((l, left_base)), Some((r, right_base))) = (group.left_facts, group.right_facts)
        else {
            continue;
        };
        let facts = merged(l, r, Some(0.));
        let base = Some(left_base.min(right_base));
        for (columns, casts, write) in [
            (group.left, group.left_cast, write_left),
            (group.right, group.right_cast, write_right),
        ] {
            if write {
                updates.extend(columns.into_iter().map(|id| (id, facts, base, true)));
                updates.extend(casts.into_iter().map(|id| (id, facts, base, false)));
            }
        }
    }
    // NULL-safe pairs come first, so a plain equality on the same column wins.
    for (id, facts, base, direct) in updates {
        let Some(stat) = stats.column_statistics.get_mut(&id) else {
            continue;
        };
        if lane == Lane::Grounded {
            stat.grounded = facts;
            continue;
        }
        if direct {
            write_cost(stat, facts);
        } else {
            let own = Lane::Cost.facts(stat);
            write_cost(
                stat,
                GroundedColumn {
                    ndv: own.ndv.map(|ndv| ndv.min(facts.ndv.unwrap_or(ndv))),
                    bounds: own.bounds,
                    nulls: Some(0.),
                },
            );
        }
        if matches!(kind, JoinKind::Inner | JoinKind::Cross) {
            stat.base_rows = base;
        }
    }
    Ok(())
}
