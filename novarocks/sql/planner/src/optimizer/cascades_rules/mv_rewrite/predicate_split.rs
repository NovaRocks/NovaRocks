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

//! Predicate classification (equality/range vs residual), per-column
//! interval containment, and compensation computation.
//! StarRocks counterpart: PredicateSplit / RangePredicate.

use std::collections::{HashMap, HashSet};

use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::common::{BinOp, LiteralValue};
use crate::compiler::SqlCompileError;
use crate::optimizer::scalar::{HashableLiteral, ScalarArena, ScalarId, ScalarNode};
use novarocks_scalar_types::{
    CharacterKind, CompileCheckpoints, CompilePhase, PureCompileControl, ValueKind,
};

use super::column_mapping::{NormExpr, norm_contains, normalize};

/// Inclusive/exclusive bound on one column.
#[derive(Clone, Debug, PartialEq)]
struct Bound {
    value: LiteralValue,
    inclusive: bool,
}

/// Conjunct-merged interval for one base column.
#[derive(Clone, Debug, Default, PartialEq)]
struct ColumnRange {
    low: Option<Bound>,
    high: Option<Bound>,
}

#[derive(Debug)]
pub(crate) struct ContainmentResult {
    /// Query conjuncts the MV does not already guarantee; to be re-applied
    /// as a Filter above the MV scan. These ids belong to the query arena;
    /// the caller rewrites them to MV output columns before injecting a Filter.
    pub compensation: Vec<ScalarId>,
}

struct Classified {
    /// base column name -> (merged range, original conjuncts on the column)
    ranges: HashMap<String, (ColumnRange, Vec<ScalarId>)>,
    /// normalized residual -> original conjunct
    residuals: Vec<NormExpr>,
    residual_ids: Vec<ScalarId>,
}

/// Classify conjuncts. Returns None when any conjunct cannot be classified
/// safely (e.g. un-normalizable residual) — fail closed.
fn classify(
    arena: &ScalarArena,
    conjuncts: &[ScalarId],
    base_names: &HashMap<ColumnId, String>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Classified>, SqlCompileError> {
    let mut ranges: HashMap<String, (ColumnRange, Vec<ScalarId>)> = HashMap::new();
    let mut residuals = Vec::new();
    let mut residual_ids = Vec::new();
    for c in conjuncts {
        // Observe the range model's opaque string and map operations at the
        // same scope boundary as residual normalization.
        work.flush()?;
        let range = as_range_conjunct(arena, *c, base_names, work)?;
        work.step()?;
        work.flush()?;
        match range {
            Some((col, low, high)) => {
                let entry = ranges.entry(col).or_default();
                let low_ok = low.is_none_or(|b| tighten_low(&mut entry.0, b).is_some());
                let high_ok =
                    low_ok && high.is_none_or(|b| tighten_high(&mut entry.0, b).is_some());
                if high_ok {
                    entry.1.push(*c);
                }
                work.step()?;
                work.flush()?;
                if !high_ok {
                    return Ok(None);
                }
            }
            None => {
                let Some(n) = normalize(arena, *c, base_names, work.control())? else {
                    return Ok(None);
                };
                residuals.push(n);
                residual_ids.push(*c);
                work.step()?;
            }
        }
    }
    Ok(Some(Classified {
        ranges,
        residuals,
        residual_ids,
    }))
}

/// Read the selected VARCHAR value across a declaration-only cast to
/// unbounded VARCHAR. Keep the expression and its casts for compensation.
fn varchar_bound(
    arena: &ScalarArena,
    mut expr: ScalarId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<LiteralValue>, SqlCompileError> {
    loop {
        work.step()?;
        let ty = arena.value_type(expr);
        let kind = ty.value_type().kind();
        if !matches!(ty.data_type(), DataType::Utf8 | DataType::Utf8View)
            || !matches!(kind, ValueKind::String)
                && !matches!(kind, ValueKind::BoundedCharacter(c) if c.kind() == CharacterKind::Varchar)
        {
            return Ok(None);
        }
        match arena.node(expr) {
            ScalarNode::Literal(HashableLiteral(value @ LiteralValue::String(_))) => {
                return Ok(Some(value.clone()));
            }
            ScalarNode::Constant(value) if value.value_type() == ty => {
                work.flush()?;
                return Ok(value
                    .utf8_observed(CompilePhase::LowerProgram, work.control())?
                    .map(|text| LiteralValue::String(text.to_owned())));
            }
            ScalarNode::Cast { child, target, .. }
                if matches!(kind, ValueKind::String)
                    && target == ty.data_type()
                    && arena.data_type(*child) == target =>
            {
                expr = *child;
            }
            // CHAR, narrowing VARCHAR and other value-changing casts are
            // outside this lexical range observation.
            _ => return Ok(None),
        }
    }
}

fn range_literal(
    arena: &ScalarArena,
    expr: ScalarId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<LiteralValue>, SqlCompileError> {
    if let ScalarNode::Literal(HashableLiteral(value)) = arena.node(expr)
        && !matches!(value, LiteralValue::String(_))
    {
        return Ok(Some(value.clone()));
    }
    if let Some(value) = crate::optimizer::scalar_expr::signed_integer_literal(arena, expr) {
        return Ok(Some(LiteralValue::Int(value)));
    }
    varchar_bound(arena, expr, work)
}

type RangeConjunct = (String, Option<Bound>, Option<Bound>);

/// `col op literal` / `literal op col` / BETWEEN -> (column, low?, high?).
/// op ∈ {<, <=, >, >=, =}. `!=`, IS NULL, IN, LIKE etc. are residuals.
fn as_range_conjunct(
    arena: &ScalarArena,
    expr: ScalarId,
    base_names: &HashMap<ColumnId, String>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<RangeConjunct>, SqlCompileError> {
    let col_of = |x: ScalarId| -> Option<String> {
        let ScalarNode::ColumnRef(column_id) = arena.node(x) else {
            return None;
        };
        base_names.get(column_id).cloned()
    };
    if let Some((op, [left, right])) =
        crate::common::binary_operator::scalar_comparison(arena, expr)
        && [left, right].into_iter().all(|operand| {
            crate::common::binary_operator::permits_equality_substitution(arena.value_type(operand))
        })
    {
        let (col, operand, op) = match (col_of(left), col_of(right)) {
            (Some(col), None) => (col, right, op),
            (None, Some(col)) => {
                let flipped = match op {
                    BinOp::Lt => BinOp::Gt,
                    BinOp::Le => BinOp::Ge,
                    BinOp::Gt => BinOp::Lt,
                    BinOp::Ge => BinOp::Le,
                    BinOp::Eq => BinOp::Eq,
                    _ => return Ok(None),
                };
                (col, left, flipped)
            }
            _ => return Ok(None),
        };
        let Some(value) = range_literal(arena, operand, work)? else {
            return Ok(None);
        };
        let bound = Bound {
            value,
            inclusive: matches!(op, BinOp::Eq | BinOp::Ge | BinOp::Le),
        };
        return Ok(match op {
            BinOp::Eq => Some((col, Some(bound.clone()), Some(bound))),
            BinOp::Ge | BinOp::Gt => Some((col, Some(bound), None)),
            BinOp::Le | BinOp::Lt => Some((col, None, Some(bound))),
            _ => None,
        });
    }
    let Some((probe, lower, upper)) =
        crate::common::binary_operator::scalar_inclusive_range(arena, expr)
    else {
        return Ok(None);
    };
    let Some(col) = col_of(probe).filter(|_| {
        crate::common::binary_operator::permits_equality_substitution(arena.value_type(probe))
    }) else {
        return Ok(None);
    };
    let (Some(lo), Some(hi)) = (
        range_literal(arena, lower, work)?,
        range_literal(arena, upper, work)?,
    ) else {
        return Ok(None);
    };
    Ok(Some((
        col,
        Some(Bound {
            value: lo,
            inclusive: true,
        }),
        Some(Bound {
            value: hi,
            inclusive: true,
        }),
    )))
}

/// Compare two literals of compatible kinds. None = incomparable (fail closed).
fn cmp_literal(a: &LiteralValue, b: &LiteralValue) -> Option<std::cmp::Ordering> {
    use LiteralValue::*;
    match (a, b) {
        (Int(x), Int(y)) => Some(x.cmp(y)),
        (LargeInt(x), LargeInt(y)) => Some(x.cmp(y)),
        (Int(x), LargeInt(y)) => Some(i128::from(*x).cmp(y)),
        (LargeInt(x), Int(y)) => Some(x.cmp(&i128::from(*y))),
        (Float(x), Float(y)) => x.partial_cmp(y),
        (String(x), String(y)) => Some(x.cmp(y)),
        (Bool(x), Bool(y)) => Some(x.cmp(y)),
        // Decimal / Null / mixed kinds: refuse to compare (fail closed).
        // Note Int<->Float is deliberately NOT bridged: `x as f64` loses
        // precision above 2^53 and could flip an ordering, so a mixed
        // Int/Float bound pair on one column fails closed rather than risk a
        // wrong containment decision. In practice the analyzer types literals
        // to the column, so both sides share a kind and this never triggers.
        _ => None,
    }
}

fn tighten_low(r: &mut ColumnRange, b: Bound) -> Option<()> {
    match &r.low {
        None => r.low = Some(b),
        Some(cur) => match cmp_literal(&b.value, &cur.value)? {
            std::cmp::Ordering::Greater => r.low = Some(b),
            std::cmp::Ordering::Equal if !b.inclusive => r.low = Some(b),
            _ => {}
        },
    }
    Some(())
}

fn tighten_high(r: &mut ColumnRange, b: Bound) -> Option<()> {
    match &r.high {
        None => r.high = Some(b),
        Some(cur) => match cmp_literal(&b.value, &cur.value)? {
            std::cmp::Ordering::Less => r.high = Some(b),
            std::cmp::Ordering::Equal if !b.inclusive => r.high = Some(b),
            _ => {}
        },
    }
    Some(())
}

/// query_low >= mv_low (with inclusivity)?  i.e. query interval starts inside MV's.
fn low_contained(query: &Option<Bound>, mv: &Option<Bound>) -> Option<bool> {
    match (query, mv) {
        (_, None) => Some(true),
        (None, Some(_)) => Some(false),
        (Some(q), Some(m)) => Some(match cmp_literal(&q.value, &m.value)? {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Equal => m.inclusive || !q.inclusive,
        }),
    }
}

fn high_contained(query: &Option<Bound>, mv: &Option<Bound>) -> Option<bool> {
    match (query, mv) {
        (_, None) => Some(true),
        (None, Some(_)) => Some(false),
        (Some(q), Some(m)) => Some(match cmp_literal(&q.value, &m.value)? {
            std::cmp::Ordering::Less => true,
            std::cmp::Ordering::Greater => false,
            std::cmp::Ordering::Equal => m.inclusive || !q.inclusive,
        }),
    }
}

/// All conjuncts may prove containment. A matched predicate was evaluated at
/// refresh, and the remaining predicates run on the materialized rows. Neither
/// case can replace a volatile invocation or discharge an internal assertion.
pub(crate) fn check_ordered_containment(
    query_conjuncts: &[ScalarId],
    query_arena: &ScalarArena,
    mv_conjuncts: &[ScalarId],
    mv_arena: &ScalarArena,
    query_base_names: &HashMap<ColumnId, String>,
    mv_base_names: &HashMap<ColumnId, String>,
    control: &dyn PureCompileControl,
) -> Result<Option<ContainmentResult>, SqlCompileError> {
    let Some(result) = check_containment(
        query_conjuncts,
        query_arena,
        mv_conjuncts,
        mv_arena,
        query_base_names,
        mv_base_names,
        control,
    )?
    else {
        return Ok(None);
    };
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    for (conjuncts, arena) in [(query_conjuncts, query_arena), (mv_conjuncts, mv_arena)] {
        for &conjunct in conjuncts {
            work.step()?;
            let effects = arena.effects(conjunct);
            if !effects.is_deterministic() || effects.has_internal_assertion {
                work.finish()?;
                return Ok(None);
            }
        }
    }
    work.finish()?;
    Ok(Some(result))
}

/// Value-domain check: MV data ⊇ the supplied conjuncts. The caller must
/// establish which original query uses are eligible to justify earlier pruning.
pub(crate) fn check_containment(
    query_conjuncts: &[ScalarId],
    query_arena: &ScalarArena,
    mv_conjuncts: &[ScalarId],
    mv_arena: &ScalarArena,
    query_base_names: &HashMap<ColumnId, String>,
    mv_base_names: &HashMap<ColumnId, String>,
    control: &dyn PureCompileControl,
) -> Result<Option<ContainmentResult>, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let result = (|| {
        let Some(q) = classify(query_arena, query_conjuncts, query_base_names, &mut work)? else {
            return Ok(None);
        };
        let Some(m) = classify(mv_arena, mv_conjuncts, mv_base_names, &mut work)? else {
            return Ok(None);
        };
        let mut owed = HashSet::new();
        for (col, (mv_range, _)) in &m.ranges {
            work.flush()?;
            let contained = q.ranges.get(col).and_then(|(q_range, _)| {
                Some(
                    low_contained(&q_range.low, &mv_range.low)?
                        && high_contained(&q_range.high, &mv_range.high)?,
                )
            });
            work.step()?;
            work.flush()?;
            if contained != Some(true) {
                return Ok(None);
            }
        }
        for (col, (q_range, originals)) in &q.ranges {
            work.flush()?;
            let equal = m
                .ranges
                .get(col)
                .is_some_and(|(mv_range, _)| mv_range == q_range);
            work.step()?;
            work.flush()?;
            if !equal {
                for original in originals {
                    owed.insert(*original);
                    work.step()?;
                }
            }
        }
        // Residuals keep exact selected-value/type identity. Use the
        // original expressions when a proven range requires compensation.
        for mn in &m.residuals {
            work.flush()?;
            if !norm_contains(&q.residuals, mn, control)? {
                return Ok(None);
            }
            work.step()?;
        }
        for (qn, original) in q.residuals.iter().zip(&q.residual_ids) {
            work.flush()?;
            if !norm_contains(&m.residuals, qn, control)? {
                owed.insert(*original);
            }
            work.step()?;
        }
        let mut compensation = Vec::new();
        for &original in query_conjuncts {
            work.step()?;
            if owed.contains(&original) {
                compensation.push(original);
            }
        }
        Ok(Some(ContainmentResult { compensation }))
    })();
    if matches!(
        &result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    work.finish()?;
    result
}

#[cfg(test)]
mod tests;
