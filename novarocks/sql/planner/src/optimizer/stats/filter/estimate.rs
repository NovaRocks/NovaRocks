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

// Each pass starts from the same input. A missing metric in one pass cannot
// be supplied by a value derived in the other.
#[derive(Copy, Clone, PartialEq, Eq)]
pub(in crate::optimizer::stats) enum Lane {
    Cost,
    Grounded,
}

impl Lane {
    pub fn facts(self, c: &ColumnStatistic) -> GroundedColumn {
        match self {
            Self::Grounded => c.grounded,
            Self::Cost => GroundedColumn {
                nulls: c.estimated_null_fraction(),
                bounds: (c.min_value.is_finite()
                    && c.max_value.is_finite()
                    && c.min_value <= c.max_value)
                    .then_some((c.min_value, c.max_value)),
                ndv: c.trusted_ndv_value(),
            },
        }
    }
}

#[derive(Debug)]
pub(in crate::optimizer::stats) struct Estimate {
    pub ratio: f64,
    pub complete: bool,
    pub default_eq: bool,
    pub columns: HashMap<ColumnId, GroundedColumn>,
    pub refs: Vec<ColumnId>,
}

impl Estimate {
    pub fn known(ratio: f64) -> Self {
        Self {
            ratio: ratio.clamp(0., 1.),
            complete: true,
            default_eq: false,
            columns: HashMap::new(),
            refs: Vec::new(),
        }
    }
    pub(super) fn fallback(lane: Lane, ratio: f64) -> Self {
        Self {
            complete: false,
            ..Self::known(if lane == Lane::Cost { ratio } else { 1. })
        }
    }
    fn output(mut self, t: Target, c: GroundedColumn) -> Self {
        if self.complete {
            self.refs.push(t.column);
        }
        if t.direct && self.ratio > 0. {
            self.columns.insert(t.column, c);
        }
        self
    }
}

fn positive(
    t: Target,
    lane: Lane,
    orig: GroundedColumn,
    mut after: GroundedColumn,
    fraction: Option<f64>,
    default: f64,
    eq: bool,
) -> Estimate {
    let not_null = 1. - orig.nulls.unwrap_or(0.);
    after.nulls = Some(0.);
    let result = if not_null == 0. {
        Estimate::known(0.)
    } else if let Some(f) = fraction {
        Estimate::known(f * not_null)
    } else {
        let mut out = Estimate::fallback(lane, default);
        out.default_eq = eq;
        if lane == Lane::Grounded && orig.nulls.is_some() {
            out.ratio = not_null;
            out.refs.push(t.column);
        }
        out
    };
    result.output(t, after)
}

fn singleton(c: GroundedColumn, lane: Lane, discrete: bool) -> Option<f64> {
    if let Some(d) = c.ndv {
        return Some(1. / d.max(1.));
    }
    if discrete
        && lane == Lane::Cost
        && let Some((l, h)) = c.bounds
    {
        return Some(1. / (h.floor() - l.ceil() + 1.).max(1.));
    }
    None
}

fn members(
    values: &Members,
    c: GroundedColumn,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(usize, Option<(f64, f64)>), SqlCompileError> {
    let mut count = 0;
    let mut lo = f64::INFINITY;
    let mut hi = f64::NEG_INFINITY;
    let mut all_coordinates = true;
    for &x in values.values() {
        work.step()?;
        if let Some(x) = x {
            if c.bounds.is_some_and(|(a, b)| x < a || x > b) {
                continue;
            }
            lo = lo.min(x);
            hi = hi.max(x);
        } else {
            all_coordinates = false;
        }
        count += 1;
    }
    Ok((count, (count > 0 && all_coordinates).then_some((lo, hi))))
}

fn set_estimate(
    lane: Lane,
    t: Target,
    c: GroundedColumn,
    m: usize,
    bounds: Option<(f64, f64)>,
    discrete: bool,
) -> Estimate {
    if m == 0 {
        return Estimate::known(0.);
    }
    let one = m == 1;
    let next = GroundedColumn {
        bounds,
        ndv: if one {
            Some(1.)
        } else {
            c.ndv.map(|n| n.min(m as f64))
        },
        nulls: Some(0.),
    };
    let fraction = if one {
        singleton(c, lane, discrete)
    } else {
        c.ndv.map(|n| (m as f64 / n.max(1.)).min(1.))
    };
    positive(
        t,
        lane,
        c,
        next,
        fraction,
        if one {
            PREDICATE_UNKNOWN_FILTER
        } else {
            IN_PREDICATE_DEFAULT_FILTER
        },
        one,
    )
}

/// Share of a column's distinct values inside part of its bounds. Values far
/// apart say nothing about how many of them the part holds.
pub(in crate::optimizer::stats) fn covered_fraction(
    (min, max): (f64, f64),
    (low, high): (f64, f64),
    ndv: Option<f64>,
) -> f64 {
    let width = max - min;
    if width == 0. || ndv.is_some_and(|d| d / width < 0.001) {
        1.
    } else {
        (high - low) / width
    }
}

fn interval(lane: Lane, t: Target, c: GroundedColumn, r: &Range, discrete: bool) -> Estimate {
    if r.empty() {
        return Estimate::known(0.);
    }
    let default = if r.low.is_some() && r.high.is_some() {
        0.25
    } else {
        0.5
    };
    let lo = r.low.as_ref().and_then(|x| x.point.coordinate);
    let hi = r.high.as_ref().and_then(|x| x.point.coordinate);
    let Some((min, max)) = c
        .bounds
        .filter(|_| lo.is_some() == r.low.is_some() && hi.is_some() == r.high.is_some())
    else {
        return positive(
            t,
            lane,
            c,
            GroundedColumn { bounds: None, ..c },
            None,
            default,
            false,
        );
    };
    let low = lo.unwrap_or(min).max(min);
    let high = hi.unwrap_or(max).min(max);
    let open_low = r.low.as_ref().is_some_and(|x| !x.inclusive);
    let open_high = r.high.as_ref().is_some_and(|x| !x.inclusive);
    let temporal = r
        .low
        .as_ref()
        .or(r.high.as_ref())
        .is_some_and(|b| matches!(b.point.key, Key::Temporal(_)));
    if low > high
        || (!temporal && ((open_low && lo == Some(max)) || (open_high && hi == Some(min))))
    {
        return Estimate::known(0.);
    }
    let full =
        low == min && high == max && !(open_low && lo == Some(min) || open_high && hi == Some(max));
    if low == high && (!full || (temporal && c.ndv != Some(1.))) {
        return set_estimate(lane, t, c, 1, Some((low, high)), discrete);
    }
    let f = if full {
        1.
    } else {
        covered_fraction((min, max), (low, high), c.ndv)
    };
    let next = GroundedColumn {
        ndv: c.ndv.map(|n| (n * f).max(1.)),
        bounds: Some((low, high)),
        nulls: Some(0.),
    };
    positive(t, lane, c, next, Some(f), default, false)
}

/// Trino's equality estimate for two columns of the same rows. Both keep the
/// smaller distinct count, so a chain of equalities divides by every count
/// except the smallest one in whichever order its terms are applied.
pub(super) fn equal(
    lane: Lane,
    (l, left): (Target, GroundedColumn),
    (r, right): (Target, GroundedColumn),
) -> Estimate {
    if lane == Lane::Grounded && !(l.direct && r.direct) {
        return Estimate::fallback(lane, 1.);
    }
    let after = GroundedColumn {
        ndv: least(left.ndv, right.ndv),
        bounds: shared_bounds(left.bounds, right.bounds),
        nulls: Some(0.),
    };
    match left.ndv.zip(right.ndv) {
        Some((a, b)) => Estimate::known(
            (1. - left.nulls.unwrap_or(0.)) * (1. - right.nulls.unwrap_or(0.)) / a.max(b).max(1.),
        ),
        None => Estimate::fallback(lane, PREDICATE_UNKNOWN_FILTER),
    }
    .output(l, after)
    .output(r, after)
}

pub(super) fn column(
    arena: &ScalarArena,
    lane: Lane,
    t: Target,
    rule: &Rule,
    c: GroundedColumn,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Estimate, SqlCompileError> {
    if !t.direct && lane == Lane::Grounded {
        return Ok(Estimate::fallback(lane, 1.));
    }
    let discrete = is_discrete_numeric_domain(arena.data_type(t.expr));
    Ok(match rule {
        Rule::Set(values) => {
            let (count, bounds) = members(values, c, work)?;
            set_estimate(lane, t, c, count, bounds, discrete)
        }
        Rule::Interval(r) => interval(lane, t, c, r, discrete),
        Rule::Null(is_null) => {
            let keep = |z| if *is_null { z } else { 1. - z };
            let next = if *is_null {
                GroundedColumn {
                    nulls: Some(1.),
                    ..Default::default()
                }
            } else {
                GroundedColumn {
                    nulls: Some(0.),
                    ..c
                }
            };
            let result = match c.nulls {
                Some(z) => Estimate::known(keep(z)),
                None => Estimate::fallback(lane, keep(IS_NULL_FILTER)),
            };
            result.output(t, next)
        }
        Rule::Exclude {
            values,
            list,
            has_null,
        } => {
            let non_null = 1. - c.nulls.unwrap_or(0.);
            let mut next = GroundedColumn {
                nulls: Some(0.),
                ..c
            };
            if lane == Lane::Grounded {
                if *list || c.nulls.is_none() {
                    return Ok(Estimate::fallback(lane, 1.));
                }
                let mut result = Estimate::known(non_null).output(t, next);
                result.complete = false;
                return Ok(result);
            }
            if *has_null {
                return Ok(Estimate::known(0.));
            }
            let (count, bounds) = members(values, c, work)?;
            let included = set_estimate(lane, t, c, count, bounds, discrete);
            next.ndv = c.ndv.map(|n| (n - count as f64).max(1.));
            let mut result = Estimate::known(non_null - included.ratio);
            result.complete = included.complete;
            result.output(t, next)
        }
    })
}
