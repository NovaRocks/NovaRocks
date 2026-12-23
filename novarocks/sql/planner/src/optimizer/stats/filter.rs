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
    fn same(self, other: Self) -> bool {
        self.expr == other.expr || (self.direct && other.direct && self.column == other.column)
    }
}

#[derive(Debug)]
enum Term {
    Column(Target, Rule),
    And(Vec<Term>),
    Or(Box<Term>, Box<Term>),
    Not(Box<Term>),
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
        return Ok(Term::Not(Box::new(parse(arena, id, work)?)));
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
                (a, b) => Ok(Term::Or(Box::new(a), Box::new(b))),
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
    for &id in ids {
        let term = parse(arena, id, work)?;
        let Term::Column(target, rule) = term else {
            terms.push(term);
            continue;
        };
        let key = (target.column, (!target.direct).then_some(target.expr));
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
        Ok(Term::And(terms))
    }
}
