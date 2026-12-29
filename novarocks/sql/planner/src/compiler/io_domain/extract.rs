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

//! An absent map denotes NONE. An empty map permits every tuple.
//! De Morgan propagation keeps negation at exact atoms and allows an
//! independent conjunct to survive an opaque or volatile residual.

use super::{
    Result, SqlCompileError,
    endpoints::{self, Endpoint},
    ranges::{Domain, Interval},
};
use crate::{
    analysis::{
        BinOp, ExprKind, LiteralValue, OutputColumn, TypedExpr, scalar_effects::ScalarEffectQuery,
    },
    column_id::ColumnId,
    common::{
        BooleanOp,
        binary_operator::{typed_comparison, typed_in_list},
        negation::typed_boolean_operand,
        preimage::{self, Predicate},
    },
    compiler::{
        SqlFunctionCatalog,
        completion_predicate::{
            reverse_comparison,
            translation::{Binding, Environment, resolve},
        },
    },
};
use novarocks_connector_types::{
    Bound::{self, Exclusive, Inclusive, Unbounded},
    ConnectorValue as V, ConnectorValueType as T, connector_type_for_value_type,
};
use novarocks_scalar_types::{CompileCheckpoints, ValueKind};
use std::collections::BTreeMap;

type Tuple = Option<BTreeMap<usize, Domain>>;

fn all() -> Tuple {
    Some(BTreeMap::new())
}

fn single(column: usize, domain: Domain) -> Tuple {
    if domain.is_none() {
        None
    } else if domain.is_all() {
        all()
    } else {
        Some(BTreeMap::from([(column, domain)]))
    }
}

fn intersect(a: Tuple, b: Tuple, work: &mut CompileCheckpoints<'_>) -> Result<Tuple> {
    let (Some(mut a), Some(b)) = (a, b) else {
        return Ok(None);
    };
    for (id, mut domain) in b {
        work.step()?;
        if let Some(other) = a.get(&id) {
            domain = domain.intersect(other, work)?;
            if domain.is_none() {
                return Ok(None);
            }
        }
        a.insert(id, domain);
    }
    Ok(Some(a))
}

fn union(a: Tuple, b: Tuple, work: &mut CompileCheckpoints<'_>) -> Result<Tuple> {
    let Some(a) = a else { return Ok(b) };
    let Some(mut b) = b else { return Ok(Some(a)) };
    let mut common = BTreeMap::new();
    for (id, domain) in a {
        work.step()?;
        if let Some(other) = b.remove(&id) {
            let joined = domain.union(other, work)?;
            if !joined.is_all() {
                common.insert(id, joined);
            }
        }
    }
    Ok(Some(common))
}

struct Inputs<'a> {
    columns: &'a [OutputColumn],
    ids: BTreeMap<ColumnId, usize>,
    functions: Option<&'a dyn SqlFunctionCatalog>,
}

pub(super) fn conjunction<'a>(
    columns: &[OutputColumn],
    filters: impl Iterator<Item = &'a TypedExpr>,
    effects: &ScalarEffectQuery<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Tuple> {
    let mut ids = BTreeMap::new();
    for (index, column) in columns.iter().enumerate() {
        work.step()?;
        ids.insert(column.column_id, index);
    }
    let filters: Vec<_> = filters.collect();
    // Only explicit equalities in the supplied conjunction grant an
    // independent proof on the other side of an inner join. The reader
    // pass never sees policy predicates or optimizer-derived equalities.
    let mut edges = BTreeMap::<ColumnId, Vec<ColumnId>>::new();
    let mut pending = filters.clone();
    while let Some(expression) = pending.pop() {
        work.step()?;
        match &expression.kind {
            ExprKind::Nested(expr) => pending.push(expr),
            ExprKind::BooleanConnective { left, op, right } if *op != BooleanOp::Or => {
                pending.push(left);
                pending.push(right);
            }
            _ => {
                if let Some((BinOp::Eq, [l, r])) = typed_comparison(expression)
                    && let (
                        ExprKind::ColumnRef { column_id: a, .. },
                        ExprKind::ColumnRef { column_id: b, .. },
                    ) = (&l.kind, &r.kind)
                    && l.value_type
                        .same_physical_binding_ignoring_root_nullability_observed(
                            &r.value_type,
                            || work.step(),
                        )?
                {
                    edges.entry(*a).or_default().push(*b);
                    edges.entry(*b).or_default().push(*a);
                }
            }
        }
    }
    if !edges.is_empty() {
        let mut queue: Vec<_> = ids.iter().map(|(&id, &i)| (id, i)).collect();
        while let Some((id, ordinal)) = queue.pop() {
            for &other in edges.get(&id).into_iter().flatten() {
                work.step()?;
                if let std::collections::btree_map::Entry::Vacant(entry) = ids.entry(other) {
                    entry.insert(ordinal);
                    queue.push((other, ordinal));
                }
            }
        }
    }
    let inputs = Inputs {
        columns,
        ids,
        functions: effects.functions,
    };
    let mut result = all();
    for expr in filters {
        result = intersect(result, inputs.extract(expr, None, false, work)?, work)?;
        if result.is_none() {
            break;
        }
    }
    Ok(result)
}

impl Inputs<'_> {
    fn column(&self, expr: &TypedExpr, env: Environment<'_>) -> Option<usize> {
        let (mut expr, mut env) = resolve(expr, env)?;
        while let ExprKind::Cast { expr: inner, .. } = &expr.kind {
            let from = inner.value_type.value_type().kind();
            let to = expr.value_type.value_type().kind();
            if !matches!(from, ValueKind::BoundedCharacter(_))
                || !novarocks_scalar_types::trino_can_coerce_scalar(from, to)
            {
                return None;
            }
            (expr, env) = resolve(inner, env)?;
        }
        let ExprKind::ColumnRef { column_id, .. } = &expr.kind else {
            return None;
        };
        self.ids.get(column_id).copied()
    }

    #[recursive::recursive]
    fn extract(
        &self,
        predicate: &TypedExpr,
        env: Environment<'_>,
        negated: bool,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Tuple> {
        work.step()?;
        let Some((expr, env)) = resolve(predicate, env) else {
            return Ok(all());
        };
        if let Some(operand) = typed_boolean_operand(expr) {
            return self.extract(operand, env, !negated, work);
        }
        match &expr.kind {
            ExprKind::Let {
                binding,
                initializer,
                body,
            } => {
                let scope = Binding {
                    id: *binding,
                    initializer,
                    defining: env,
                };
                self.extract(body, Some(&scope), negated, work)
            }
            ExprKind::BooleanConnective { left, op, right } => {
                let a = self.extract(left, env, negated, work)?;
                let b = self.extract(right, env, negated, work)?;
                if (*op == BooleanOp::Or) != negated {
                    union(a, b, work)
                } else {
                    intersect(a, b, work)
                }
            }
            ExprKind::IsNull {
                expr: source,
                negated: not,
            } => {
                let Some(id) = self.column(source, env) else {
                    return self.function(expr, env, negated, work);
                };
                Ok(single(id, null_domain(*not != negated)))
            }
            ExprKind::Literal(LiteralValue::Null) => Ok(None),
            ExprKind::Literal(LiteralValue::Bool(value)) => {
                Ok(if *value != negated { all() } else { None })
            }
            ExprKind::Constant(v) => Ok(if v.try_boolean()? == Some(!negated) {
                all()
            } else {
                None
            }),
            ExprKind::ColumnRef { .. } => {
                let Some(id) = self.column(expr, env) else {
                    return Ok(all());
                };
                Ok(single(
                    id,
                    Domain {
                        ranges: vec![Interval::point(V::Boolean(!negated))],
                        nulls: false,
                    },
                ))
            }
            _ => self.atom(expr, env, negated, work),
        }
    }

    fn atom(
        &self,
        expr: &TypedExpr,
        env: Environment<'_>,
        negated: bool,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Tuple> {
        if let Some((op, [left, right])) = typed_comparison(expr) {
            let (id, op, literal) = if let Some(id) = self.column(left, env) {
                (id, op, right)
            } else if let Some(id) = self.column(right, env) {
                (id, reverse_comparison(op), left)
            } else {
                return self.function(expr, env, negated, work);
            };
            let Some(ty) = connector_type_for_value_type(&self.columns[id].value_type) else {
                return Ok(all());
            };
            let Some(value) = endpoints::read(literal, ty, env, work)? else {
                return Ok(all());
            };
            let Endpoint::Value(value) = value else {
                return Ok(if op == BinOp::EqForNull {
                    single(id, null_domain(negated))
                } else {
                    None
                });
            };
            let opposite = (op == BinOp::Ne) != negated;
            if is_nan(&value) {
                return Ok(if op == BinOp::EqForNull {
                    all()
                } else if opposite {
                    single(id, Domain::not_null())
                } else {
                    None
                });
            }
            if opposite && matches!(ty, T::Double | T::Real) {
                return Ok(all());
            }
            let mut domain = match op {
                BinOp::Eq | BinOp::EqForNull | BinOp::Ne => {
                    Domain::range(Inclusive(value.clone()), Inclusive(value))
                }
                BinOp::Lt => Domain::range(Unbounded, Exclusive(value)),
                BinOp::Le => Domain::range(Unbounded, Inclusive(value)),
                BinOp::Gt => Domain::range(Exclusive(value), Unbounded),
                BinOp::Ge => Domain::range(Inclusive(value), Unbounded),
                _ => return Ok(all()),
            };
            if opposite {
                domain = domain.complement(work)?;
                domain.nulls = op == BinOp::EqForNull;
            }
            return Ok(single(id, domain));
        }
        if let Some((probe, candidates)) = typed_in_list(expr) {
            let Some(id) = self.column(probe, env) else {
                return self.function(expr, env, negated, work);
            };
            let Some(ty) = connector_type_for_value_type(&self.columns[id].value_type) else {
                return Ok(all());
            };
            let mut ranges = Vec::with_capacity(candidates.len());
            for candidate in candidates {
                work.step()?;
                match endpoints::read(candidate, ty, env, work)? {
                    Some(Endpoint::Null) if negated => return Ok(None),
                    Some(Endpoint::Value(v)) if !is_nan(&v) => ranges.push(Interval::point(v)),
                    Some(_) => (),
                    None => return Ok(all()),
                }
            }
            let mut domain = Domain::normalized(ranges, false, work)?;
            if negated {
                if matches!(ty, T::Double | T::Real) {
                    return Ok(all());
                }
                domain = domain.complement(work)?;
            }
            return Ok(single(id, domain));
        }
        Ok(all())
    }

    fn function(
        &self,
        expr: &TypedExpr,
        env: Environment<'_>,
        negated: bool,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Tuple> {
        let Some(functions) = self.functions else {
            return Ok(all());
        };
        let Some(analysis) = preimage::typed(
            expr,
            env,
            resolve,
            |input| self.column(input, None),
            functions,
            work,
        )?
        else {
            return Ok(all());
        };
        if negated && !analysis.exact {
            return Ok(all());
        }
        let id = analysis.leaf;
        let ty = connector_type_for_value_type(&self.columns[id].value_type);
        let value = |value| {
            use novarocks_functions::preimage::Value;
            Ok(match (ty, value) {
                (Some(T::Date), Value::Date(days)) => V::Date(days),
                (Some(T::BigInt), Value::BigInt(n)) => V::BigInt(n),
                (Some(T::Temporal(data_type)), Value::Temporal(value)) => {
                    V::Temporal { data_type, value }
                }
                _ => {
                    return Err(SqlCompileError::Compilation(
                        "IO preimage differs from its bound column type".into(),
                    ));
                }
            })
        };
        let bound = |b| -> Result<Bound> {
            Ok(match b {
                std::ops::Bound::Unbounded => Unbounded,
                std::ops::Bound::Included(v) => Inclusive(value(v)?),
                std::ops::Bound::Excluded(v) => Exclusive(value(v)?),
            })
        };
        let mut ranges = Vec::new();
        match analysis.predicate {
            Predicate::Null { negated: not } => return Ok(single(id, null_domain(negated != not))),
            Predicate::Values(values) => {
                for r in values.ranges() {
                    work.step()?;
                    ranges.push(Interval {
                        low: bound(r.low)?,
                        high: bound(r.high)?,
                    });
                }
            }
            Predicate::Points(values) => {
                for v in values {
                    work.step()?;
                    ranges.push(Interval::point(value(v)?));
                }
            }
        }
        let domain = Domain::normalized(ranges, false, work)?;
        Ok(single(
            id,
            if negated {
                domain.complement(work)?
            } else {
                domain
            },
        ))
    }
}

fn is_nan(v: &V) -> bool {
    matches!(v, V::Double(n) if n.is_nan()) || matches!(v, V::Real(n) if n.is_nan())
}

fn null_domain(not: bool) -> Domain {
    if not {
        Domain::not_null()
    } else {
        Domain::only_null()
    }
}
