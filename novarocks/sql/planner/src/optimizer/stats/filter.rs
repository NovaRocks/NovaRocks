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
use crate::common::BooleanOp;
use endpoint::{Endpoint, Key, Point};
use novarocks_sql_parser::ast::{AstBox, AstVec};
use std::collections::BTreeMap;

mod endpoint;
mod group;
#[cfg(test)]
mod tests;

type Members = BTreeMap<Key, Option<f64>>;
#[derive(Clone, Debug)]
struct Bound {
    point: Point,
    inclusive: bool,
}

#[derive(Clone, Debug, Default)]
struct Range {
    low: Option<Bound>,
    high: Option<Bound>,
}

impl Range {
    fn tighten(&mut self, other: Self) {
        if let Some(b) = other.low
            && self.low.as_ref().is_none_or(|a| {
                b.point.key > a.point.key || (b.point.key == a.point.key && !b.inclusive)
            })
        {
            self.low = Some(b);
        }
        if let Some(b) = other.high
            && self.high.as_ref().is_none_or(|a| {
                b.point.key < a.point.key || (b.point.key == a.point.key && !b.inclusive)
            })
        {
            self.high = Some(b);
        }
    }

    fn empty(&self) -> bool {
        self.low
            .as_ref()
            .zip(self.high.as_ref())
            .is_some_and(|(a, b)| {
                a.point.key > b.point.key
                    || (a.point.key == b.point.key && !(a.inclusive && b.inclusive))
            })
    }

    fn contains(&self, k: &Key) -> bool {
        self.low
            .as_ref()
            .is_none_or(|b| k > &b.point.key || (k == &b.point.key && b.inclusive))
            && self
                .high
                .as_ref()
                .is_none_or(|b| k < &b.point.key || (k == &b.point.key && b.inclusive))
    }
}

#[derive(Clone, Debug)]
enum Rule {
    Set(Members),
    Interval(Range),
    Null(bool),
    Exclude {
        values: Members,
        list: bool,
        has_null: bool,
    },
}

#[derive(Clone, Copy, Debug)]
struct Target {
    column: ColumnId,
    expr: ScalarId,
    direct: bool,
}

impl Target {
    fn new(arena: &ScalarArena, mut expr: ScalarId) -> Option<Self> {
        while let ScalarNode::Nested(child) = arena.node(expr) {
            expr = *child;
        }
        let column = extract_column_id_scalar(arena, expr)?;
        let direct = grounded_column_id(arena, expr).is_some();
        Some(Self {
            column,
            expr,
            direct,
        })
    }
    fn key(self) -> (ColumnId, Option<ScalarId>) {
        (self.column, (!self.direct).then_some(self.expr))
    }
    fn same(self, other: Self) -> bool {
        self.expr == other.expr || (self.direct && other.direct && self.column == other.column)
    }
}

#[derive(Debug)]
enum Term {
    Column(Target, Rule),
    /// Two columns of one input compared with each other.
    Equal(Target, Target),
    And(AstVec<Term>),
    Or(AstBox<Term>, AstBox<Term>),
    Not(AstBox<Term>),
    Empty,
    Unknown(f64),
}

fn comparison(target: Target, op: BinOp, point: Point, negated: bool) -> Term {
    let rule = match op {
        BinOp::Eq | BinOp::EqForNull | BinOp::Ne => {
            let values = Members::from([(point.key, point.coordinate)]);
            if (op == BinOp::Ne) ^ negated {
                Rule::Exclude {
                    values,
                    list: false,
                    has_null: false,
                }
            } else {
                Rule::Set(values)
            }
        }
        BinOp::Gt | BinOp::Ge | BinOp::Lt | BinOp::Le => {
            let b = Bound {
                point,
                inclusive: matches!(op, BinOp::Ge | BinOp::Le),
            };
            let mut range = Range::default();
            if matches!(op, BinOp::Gt | BinOp::Ge) {
                range.low = Some(b)
            } else {
                range.high = Some(b)
            }
            Rule::Interval(range)
        }
        _ => return Term::Unknown(PREDICATE_UNKNOWN_FILTER),
    };
    Term::Column(target, rule)
}

#[recursive::recursive]
fn parse(
    arena: &ScalarArena,
    id: ScalarId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Term, SqlCompileError> {
    work.step()?;
    let operand = crate::common::negation::scalar_boolean_operand(arena, id);
    let negated = operand.is_some();
    let id = operand.unwrap_or(id);
    if let Some((probe, list)) = crate::common::binary_operator::scalar_in_list(arena, id)
        && let Some(t) = Target::new(arena, probe)
    {
        let mut values = Members::new();
        let mut has_null = false;
        for &arg in list {
            match endpoint::read(arena, arg, work)? {
                Endpoint::Null => has_null = true,
                Endpoint::Value(p) => {
                    values.insert(p.key, p.coordinate);
                }
                Endpoint::Unsupported => return Ok(Term::Unknown(IN_PREDICATE_DEFAULT_FILTER)),
            }
        }
        return Ok(Term::Column(
            t,
            if negated {
                Rule::Exclude {
                    values,
                    list: true,
                    has_null,
                }
            } else {
                Rule::Set(values)
            },
        ));
    }
    if let Some((op, [l, r])) = crate::common::binary_operator::scalar_comparison(arena, id) {
        let pair = if let Some(t) = Target::new(arena, l) {
            Some((t, r, op))
        } else {
            Target::new(arena, r).map(|t| {
                (
                    t,
                    l,
                    match op {
                        BinOp::Lt => BinOp::Gt,
                        BinOp::Le => BinOp::Ge,
                        BinOp::Gt => BinOp::Lt,
                        BinOp::Ge => BinOp::Le,
                        _ => op,
                    },
                )
            })
        };
        if op == BinOp::Eq
            && !negated
            && let Some((l, r)) = Target::new(arena, l).zip(Target::new(arena, r))
        {
            return Ok(if l.same(r) {
                Term::Column(l, Rule::Null(false))
            } else {
                Term::Equal(l, r)
            });
        }
        if let Some((t, lit, op)) = pair {
            match endpoint::read(arena, lit, work)? {
                Endpoint::Value(p) if !negated || op == BinOp::Eq => {
                    return Ok(comparison(t, op, p, negated));
                }
                Endpoint::Null if op == BinOp::EqForNull => {
                    return Ok(Term::Column(t, Rule::Null(!negated)));
                }
                Endpoint::Null => return Ok(Term::Empty),
                _ => {}
            }
        }
    }
    if let ScalarNode::IsNull {
        child,
        negated: inner,
    } = arena.node(id)
        && let Some(t) = Target::new(arena, *child)
    {
        return Ok(Term::Column(t, Rule::Null(!(*inner ^ negated))));
    }
    if negated {
        return Ok(Term::Not(AstBox::new(parse(arena, id, work)?)));
    }
    match arena.node(id) {
        ScalarNode::Nested(child) => parse(arena, *child, work),
        ScalarNode::BooleanConnective {
            op: BooleanOp::Or,
            left,
            right,
        } => {
            let a = parse(arena, *left, work)?;
            let b = parse(arena, *right, work)?;
            match (a, b) {
                (Term::Column(t, Rule::Set(mut a)), Term::Column(u, Rule::Set(mut b)))
                    if t.same(u) =>
                {
                    if a.len() < b.len() {
                        std::mem::swap(&mut a, &mut b);
                    }
                    for (k, v) in b {
                        work.step()?;
                        a.insert(k, v);
                    }
                    Ok(Term::Column(t, Rule::Set(a)))
                }
                (a, b) => Ok(Term::Or(AstBox::new(a), AstBox::new(b))),
            }
        }
        ScalarNode::BooleanConnective { .. } => {
            let mut ids = Vec::new();
            flatten_and_scalar(arena, id, &mut ids, work)?;
            normalize(arena, &ids, work)
        }
        _ => Ok(Term::Unknown(PREDICATE_UNKNOWN_FILTER)),
    }
}

fn normalize(
    arena: &ScalarArena,
    ids: &[ScalarId],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Term, SqlCompileError> {
    let mut terms = Vec::new();
    let mut indices = HashMap::new();
    let mut equal = group::Links::default();
    for &id in ids {
        let term = parse(arena, id, work)?;
        // `x = y`, `y = z` already imply `x = z` and `y = x`.
        if let Term::Equal(l, r) = &term
            && !equal.link(l.key(), r.key())
        {
            continue;
        }
        let Term::Column(target, rule) = term else {
            terms.push(term);
            continue;
        };
        let key = target.key();
        if matches!(rule, Rule::Exclude { .. }) {
            terms.push(Term::Column(target, rule));
            continue;
        }
        if let Some(&index) = indices.get(&key) {
            let slot = &mut terms[index];
            if let Term::Column(_, prev) = slot {
                match (prev, rule) {
                    (Rule::Set(a), Rule::Set(mut b)) => {
                        if a.len() > b.len() {
                            std::mem::swap(a, &mut b);
                        }
                        let mut intersection = Members::new();
                        for (k, v) in std::mem::take(a) {
                            work.step()?;
                            if b.contains_key(&k) {
                                intersection.insert(k, v);
                            }
                        }
                        *a = intersection;
                    }
                    (Rule::Interval(a), Rule::Interval(b)) => a.tighten(b),
                    (Rule::Set(a), Rule::Interval(b)) => *a = group::intersection(a, &b, work)?,
                    (Rule::Interval(a), Rule::Set(b)) => {
                        *slot = Term::Column(target, Rule::Set(group::intersection(&b, a, work)?))
                    }
                    (Rule::Null(true), Rule::Null(true)) => {}
                    (Rule::Null(true), _) | (_, Rule::Null(true)) => *slot = Term::Empty,
                    (_, Rule::Null(false)) => {}
                    (Rule::Null(false), rule) => *slot = Term::Column(target, rule),
                    (Rule::Exclude { .. }, _) | (_, Rule::Exclude { .. }) => unreachable!(),
                }
            }
        } else {
            indices.insert(key, terms.len());
            terms.push(Term::Column(target, rule));
        }
    }
    if terms.len() == 1 {
        Ok(terms.remove(0))
    } else {
        Ok(Term::And(terms.into()))
    }
}

mod estimate;
use estimate::Estimate;
pub(super) use estimate::{Lane, covered_fraction};
pub(super) use group::Links;

pub(super) fn converted_facts(
    arena: &ScalarArena,
    expr: ScalarId,
    base: GroundedColumn,
) -> GroundedColumn {
    use novarocks_scalar_types::TrinoCastMode;
    let (child, try_cast) = match arena.node(expr) {
        ScalarNode::Nested(inner) => return converted_facts(arena, *inner, base),
        ScalarNode::Cast {
            child, cast_mode, ..
        } => (*child, *cast_mode == Some(TrinoCastMode::Try)),
        _ => return base,
    };
    let mut c = converted_facts(arena, child, base);
    let src = arena.data_type(child);
    let dst = arena.data_type(expr);
    if try_cast {
        c.nulls = None;
    }
    if arena.value_type(expr).value_type().temporal()
        != arena.value_type(child).value_type().temporal()
        || arena.value_type(expr).logical_type() != arena.value_type(child).logical_type()
        || (src != dst && !(src.is_numeric() && dst.is_numeric()))
    {
        c.bounds = None;
    } else if dst.is_integer()
        && let Some((lo, hi)) = c.bounds
    {
        let (lo, hi) = (lo.round(), hi.round());
        c.bounds = Some((lo, hi));
        c.ndv = c.ndv.map(|n| n.min(hi - lo + 1.));
    }
    c
}

pub(super) fn write_cost(stat: &mut ColumnStatistic, c: GroundedColumn) {
    (stat.min_value, stat.max_value) = c.bounds.unwrap_or((f64::NEG_INFINITY, f64::INFINITY));
    stat.nulls_fraction = c.nulls.unwrap_or(0.);
    stat.nulls_estimated = c.nulls.is_some();
    if let Some(n) = c.ndv {
        if stat.trusted_ndv_value() != Some(n) {
            stat.set_known_ndv(n, Confidence::Estimated, StatsSource::Derived);
        }
    } else if stat.trusted_ndv_value().is_some() {
        stat.ndv = ColumnStatistic::unknown().ndv;
    }
}

/// Bounds shared by two equal columns. Disjoint inputs leave none.
pub(super) fn shared_bounds(a: Option<(f64, f64)>, b: Option<(f64, f64)>) -> Option<(f64, f64)> {
    match (a, b) {
        (Some((a, b)), Some((c, d))) => Some((a.max(c), b.min(d))).filter(|(lo, hi)| lo <= hi),
        (one, None) | (None, one) => one,
    }
}

/// The smaller known value. Equality makes one side's count bound the other.
pub(super) fn least(a: Option<f64>, b: Option<f64>) -> Option<f64> {
    a.into_iter().chain(b).reduce(f64::min)
}

pub(super) fn projected(arena: &ScalarArena, expr: ScalarId, stat: &mut ColumnStatistic) {
    let facts = converted_facts(arena, expr, Lane::Cost.facts(stat));
    write_cost(stat, facts);
    stat.grounded = Default::default();
}

/// Comparing columns of different join inputs is not a filter on either.
#[recursive::recursive]
fn drop_cross_input(term: &mut Term, left: &HashMap<ColumnId, ColumnStatistic>) {
    match term {
        Term::Equal(l, r) if left.contains_key(&l.column) != left.contains_key(&r.column) => {
            *term = Term::Unknown(PREDICATE_UNKNOWN_FILTER);
        }
        Term::And(terms) => terms.iter_mut().for_each(|t| drop_cross_input(t, left)),
        Term::Or(a, b) => {
            drop_cross_input(a, left);
            drop_cross_input(b, left);
        }
        Term::Not(child) => drop_cross_input(child, left),
        Term::Equal(..) | Term::Column(..) | Term::Empty | Term::Unknown(_) => {}
    }
}

/// `left` names the left input's columns when the terms belong to a join.
pub(super) fn evaluate(
    arena: &ScalarArena,
    columns: &HashMap<ColumnId, ColumnStatistic>,
    left: Option<&HashMap<ColumnId, ColumnStatistic>>,
    ids: &[ScalarId],
    work: &mut CompileCheckpoints<'_>,
) -> Result<(Estimate, Estimate), SqlCompileError> {
    let mut term = normalize(arena, ids, work)?;
    if let Some(left) = left {
        drop_cross_input(&mut term, left);
    }
    let run = |lane, work: &mut CompileCheckpoints<'_>| {
        group::Input {
            arena,
            lane,
            columns,
        }
        .evaluate(&term, &HashMap::new(), work)
    };
    Ok((run(Lane::Cost, work)?, run(Lane::Grounded, work)?))
}

pub(super) fn publish(stats: &mut Statistics, cost: Estimate, grounded: Estimate) {
    (stats.output_row_count, stats.row_count_confidence) = apply_filter(
        stats.output_row_count,
        stats.row_count_confidence,
        cost.ratio,
    );
    stats.grounded_rows = stats.grounded_rows.map(|n| (n * grounded.ratio).max(1.));
    for (id, c) in cost.columns {
        if let Some(stat) = stats.column_statistics.get_mut(&id) {
            write_cost(stat, c);
        }
    }
    for (id, c) in grounded.columns {
        if let Some(stat) = stats.column_statistics.get_mut(&id) {
            stat.grounded = c;
        }
    }
    cap_column_ndvs(&mut stats.column_statistics, stats.output_row_count);
    stats.cap_grounded_ndvs();
}

pub(super) fn timestamps(
    arena: &ScalarArena,
    rows: &[Vec<ScalarId>],
    idx: usize,
    out: &OutputColumn,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<ColumnStatistic>, SqlCompileError> {
    let mut keys = std::collections::HashSet::new();
    let mut low = f64::INFINITY;
    let mut high = f64::NEG_INFINITY;
    let mut complete = true;
    let mut nulls = 0;
    for row in rows {
        work.step()?;
        let Some(&expr) = row.get(idx) else {
            return Ok(None);
        };
        match endpoint::read(arena, expr, work)? {
            Endpoint::Null => nulls += 1,
            Endpoint::Value(Point {
                key: Key::Temporal(key),
                coordinate,
            }) => {
                keys.insert(key);
                if let Some(x) = coordinate {
                    low = low.min(x);
                    high = high.max(x)
                } else {
                    complete = false;
                }
            }
            _ => return Ok(None),
        }
    }
    let bounds = (complete && !keys.is_empty()).then_some((low, high));
    let ndv = keys.len().max(1) as f64;
    let nulls = nulls as f64 / rows.len() as f64;
    let mut stat = ColumnStatistic::for_type(out.value_type.data_type()).with_known_ndv(
        ndv,
        Confidence::Exact,
        StatsSource::Derived,
    );
    stat.grounded = GroundedColumn {
        ndv: Some(ndv),
        bounds,
        nulls: Some(nulls),
    };
    let facts = stat.grounded;
    write_cost(&mut stat, facts);
    Ok(Some(stat))
}
