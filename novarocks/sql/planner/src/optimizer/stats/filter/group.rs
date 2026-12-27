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

pub(super) fn intersection(
    values: &Members,
    range: &Range,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Members, SqlCompileError> {
    let mut result = Members::new();
    for (k, v) in values {
        work.step()?;
        if range.contains(k) {
            result.insert(k.clone(), *v);
        }
    }
    Ok(result)
}

use super::estimate::{Estimate, Lane};
type Facts = HashMap<ColumnId, GroundedColumn>;

pub(super) struct Input<'a> {
    pub arena: &'a ScalarArena,
    pub lane: Lane,
    pub columns: &'a HashMap<ColumnId, ColumnStatistic>,
}

impl Input<'_> {
    fn facts(&self, t: Target, current: &Facts) -> GroundedColumn {
        let base = self.columns.get(&t.column);
        let c = current
            .get(&t.column)
            .copied()
            .or_else(|| base.map(|s| self.lane.facts(s)))
            .unwrap_or_default();
        if t.direct {
            return c;
        }
        converted_facts(self.arena, t.expr, c)
    }

    #[recursive::recursive]
    pub fn evaluate(
        &self,
        term: &Term,
        current: &Facts,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Estimate, SqlCompileError> {
        work.step()?;
        match term {
            Term::Unknown(f) => Ok(Estimate::fallback(self.lane, *f)),
            Term::Empty => Ok(Estimate::known(0.)),
            Term::Column(t, rule) => estimate::column(
                self.arena,
                self.lane,
                *t,
                rule,
                self.facts(*t, current),
                work,
            ),
            Term::Equal(l, r) => Ok(estimate::equal(
                self.lane,
                (*l, self.facts(*l, current)),
                (*r, self.facts(*r, current)),
            )),
            Term::Not(child) => {
                if self.lane == Lane::Grounded {
                    return Ok(Estimate::fallback(self.lane, 1.));
                }
                let a = self.evaluate(child, current, work)?;
                Ok(Estimate {
                    complete: a.complete,
                    refs: a.refs,
                    ..Estimate::known(1. - a.ratio)
                })
            }
            Term::Or(left, right) => self.union(left, right, current, work),
            Term::And(terms) => self.conjunction(terms, current, work),
        }
    }

    fn union(
        &self,
        left: &Term,
        right: &Term,
        current: &Facts,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Estimate, SqlCompileError> {
        let a = self.evaluate(left, current, work)?;
        let b = self.evaluate(right, current, work)?;
        let complete = a.complete && b.complete;
        if !complete && self.lane == Lane::Grounded {
            return Ok(Estimate::fallback(self.lane, 1.));
        }
        // A set's extrema cannot tell us how many of its members fall inside
        // an interval. Intersect the original keys before estimating either order.
        let common = match (left, right) {
            (Term::Column(t, Rule::Set(s)), Term::Column(u, Rule::Interval(r)))
            | (Term::Column(u, Rule::Interval(r)), Term::Column(t, Rule::Set(s)))
                if t.same(*u) =>
            {
                let both = Term::Column(*t, Rule::Set(intersection(s, r, work)?));
                self.evaluate(&both, current, work)?
            }
            _ => {
                let mut next = current.clone();
                next.extend(&a.columns);
                let mut both = self.evaluate(right, &next, work)?;
                both.ratio *= a.ratio;
                both
            }
        };
        if a.ratio == 0. {
            return Ok(b);
        }
        if b.ratio == 0. {
            return Ok(a);
        }
        let mut out = Estimate::known(a.ratio + b.ratio - common.ratio);
        out.complete = complete;
        if complete {
            out.refs = a.refs;
            out.refs.extend(b.refs);
        }
        if a.columns.len() == 1
            && b.columns.len() == 1
            && let Some((&id, l)) = a.columns.iter().next()
            && let Some(r) = b.columns.get(&id)
        {
            let original = current
                .get(&id)
                .copied()
                .or_else(|| self.columns.get(&id).map(|s| self.lane.facts(s)))
                .unwrap_or_default();
            let ndv = l.ndv.zip(r.ndv).and_then(|(l, r)| {
                let overlap = if common.ratio == 0. {
                    0.
                } else {
                    common.columns.get(&id)?.ndv?
                };
                Some(
                    (l + r - overlap)
                        .max(1.)
                        .min(original.ndv.unwrap_or(f64::INFINITY)),
                )
            });
            let bounds = l
                .bounds
                .zip(r.bounds)
                .map(|((a, b), (c, d))| (a.min(c), b.max(d)));
            let nulls = l.nulls.zip(r.nulls).map(|(x, y)| {
                if x == 0. && y == 0. {
                    0.
                } else {
                    (x * a.ratio + y * b.ratio) / out.ratio
                }
            });
            out.columns
                .insert(id, GroundedColumn { ndv, bounds, nulls });
        }
        Ok(out)
    }

    fn conjunction(
        &self,
        terms: &[Term],
        current: &Facts,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Estimate, SqlCompileError> {
        let mut out = Estimate::known(1.);
        let mut next = current.clone();
        let mut groups = Groups::default();
        let mut factors = Vec::new();
        // Apply normalized column constraints before dependent expressions.
        let priority = |t: &Term| {
            matches!(
                t,
                Term::Column(_, Rule::Set(_) | Rule::Interval(_) | Rule::Null(_))
            )
        };
        for term in terms
            .iter()
            .filter(|t| priority(t))
            .chain(terms.iter().filter(|t| !priority(t)))
        {
            let value = self.evaluate(term, &next, work)?;
            out.complete &= value.complete;
            if let Some((&first, others)) = value.refs.split_first() {
                for &id in others {
                    work.step()?;
                    groups.links.link(first, id);
                }
                groups.products.push((first, value.ratio));
                out.refs.extend(value.refs);
            } else if value.ratio != 1. {
                factors.push(value.ratio);
            }
            next.extend(&value.columns);
            out.columns.extend(value.columns);
        }
        groups.finish(&mut factors, work)?;
        out.ratio = observed_damped_conjunction(&factors, work)?;
        Ok(out)
    }
}

/// Disjoint sets of linked keys.
pub(in crate::optimizer::stats) struct Links<K> {
    parent: HashMap<K, K>,
}
impl<K> Default for Links<K> {
    fn default() -> Self {
        Self {
            parent: HashMap::new(),
        }
    }
}
impl<K: Copy + Eq + std::hash::Hash> Links<K> {
    pub fn root(&mut self, mut id: K) -> K {
        while let Some(&p) = self.parent.get(&id) {
            if let Some(&grandparent) = self.parent.get(&p) {
                self.parent.insert(id, grandparent);
            }
            id = p;
        }
        id
    }
    /// Returns false when the keys were already linked.
    pub fn link(&mut self, a: K, b: K) -> bool {
        let a = self.root(a);
        let b = self.root(b);
        if a != b {
            self.parent.insert(b, a);
        }
        a != b
    }
}

// Only references with usable estimates in this pass are vertices. A default
// predicate mentioning two columns must never turn two independent groups into one.
#[derive(Default)]
struct Groups {
    links: Links<ColumnId>,
    products: Vec<(ColumnId, f64)>,
}
impl Groups {
    fn finish(
        mut self,
        factors: &mut Vec<f64>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), SqlCompileError> {
        let mut products = HashMap::new();
        for (id, ratio) in std::mem::take(&mut self.products) {
            work.step()?;
            *products.entry(self.links.root(id)).or_insert(1.) *= ratio;
        }
        factors.extend(products.into_values());
        Ok(())
    }
}
