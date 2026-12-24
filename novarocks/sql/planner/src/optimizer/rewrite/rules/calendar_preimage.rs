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

//! Render exact preimages in the declared domain of the innermost input.

use std::collections::HashMap;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Arc;

use arrow::datatypes::Field;
use novarocks_functions::preimage::{Range, Scale, Value};
use novarocks_functions::{ConstantValue, FunctionBindingError};
use novarocks_scalar_types::{
    ArgumentControl, CompileCheckpoints, CompilePhase, OperatorFunction as Op,
};

use super::fold_constant::{operator_has_scalars, rewrite_children, rewrite_operator_scalars};
use crate::common::{
    LiteralValue,
    preimage::{self, Predicate},
};
use crate::compiler::SqlCompileError;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::{
    context::RewriteContext, phase::RewritePhase, result::RewriteResult, rule::LogicalRewriteRule,
};
use crate::optimizer::scalar::{
    HashableLiteral, ScalarArena, ScalarId, ScalarNode, intern_scalar_operator,
};
use crate::optimizer::scalar_expr::{combine_conjuncts, combine_disjuncts};

type Result<T> = std::result::Result<T, SqlCompileError>;
type Memo = HashMap<(ScalarId, bool), ScalarId>;

pub(super) struct RewriteCalendarPreimage;

impl LogicalRewriteRule for RewriteCalendarPreimage {
    fn name(&self) -> &'static str {
        "RewriteCalendarPreimage"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::LogicalNormalize
    }

    fn matches(&self, expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        operator_has_scalars(&expr.op)
    }

    fn apply(&self, expr: OptExpr, ctx: &mut RewriteContext) -> Result<RewriteResult> {
        let mut memo = Memo::new();
        rewrite_operator_scalars(expr, ctx, |arena, id, work| {
            rewrite(arena, id, false, ctx, &mut memo, work)
        })
    }
}

#[recursive::recursive]
fn rewrite(
    arena: &mut ScalarArena,
    id: ScalarId,
    caught: bool,
    ctx: &RewriteContext<'_>,
    memo: &mut Memo,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarId> {
    work.step()?;
    if let Some(&result) = memo.get(&(id, caught)) {
        return Ok(result);
    }
    // TRY_CAST only handles a failure of the conversion itself. Its source
    // expression inherits the surrounding scope, just like an ordinary cast.
    let child_caught =
        caught || arena.call_argument_control(id, work.control())? == Some(ArgumentControl::Try);
    let mut node = arena.node(id).clone();
    let mut changed = false;
    let mut visit = |child, memo: &mut Memo| {
        let result = rewrite(arena, child, child_caught, ctx, memo, work)?;
        changed |= child != result;
        Ok(result)
    };
    // Local references have meaning only within the matching lexical scope.
    match &mut node {
        ScalarNode::Let {
            initializer, body, ..
        } => {
            *initializer = visit(*initializer, memo)?;
            *body = visit(*body, &mut Memo::new())?;
        }
        ScalarNode::LambdaFunction { body, .. } | ScalarNode::Lambda { body, .. } => {
            *body = visit(*body, &mut Memo::new())?;
        }
        _ => rewrite_children(&mut node, |child| visit(child, memo))?,
    }
    let rebuilt = if changed {
        arena.intern_observed(node, arena.value_type(id).clone(), work.control())?
    } else {
        id
    };
    let result = if matches!(arena.node(rebuilt), ScalarNode::FunctionCall { .. })
        && let Some(analysis) = preimage::scalar(arena, rebuilt, ctx.function_catalog(), work)?
        && (!caught || analysis.total)
        && !matches!(analysis.predicate, Predicate::Null { .. })
    {
        render(arena, rebuilt, analysis.leaf, analysis.predicate, ctx, work)?
    } else {
        rebuilt
    };
    memo.insert((id, caught), result);
    Ok(result)
}

fn render(
    arena: &mut ScalarArena,
    original: ScalarId,
    leaf: ScalarId,
    predicate: Predicate,
    ctx: &RewriteContext<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarId> {
    // A nullable folded argument can contain a real value. Keep the declared
    // nullability of the replaced predicate for its enclosing bound calls.
    let ty = arena
        .value_type(leaf)
        .with_nullable(arena.nullable(original) && !arena.nullable(leaf))
        .map_err(FunctionBindingError::ValueType)?;
    let bounds = Bounds {
        ctx,
        field: Arc::new(Field::new("literal", ty.data_type().clone(), ty.nullable())),
        ty,
    };
    let ranges = match &predicate {
        Predicate::Null { .. } => unreachable!("IS NULL is not a comparison"),
        Predicate::Points(points) if !points.is_empty() => {
            let op = if points.len() == 1 {
                Op::Equal
            } else {
                Op::InList
            };
            return bounds.compare(arena, leaf, op, points, work);
        }
        Predicate::Points(_) => &[][..],
        Predicate::Values(ranges) => ranges.ranges(),
    };
    let repeated = match ranges {
        [one] if one.single_value().is_some() => false,
        [one] => (one.low == Unbounded) == (one.high == Unbounded),
        _ => true,
    };
    let (probe, binding) = if repeated
        && !matches!(
            arena.node(leaf),
            ScalarNode::ColumnRef(_) | ScalarNode::LocalValue(_)
        ) {
        let factory = ctx.column_ref_factory().ok_or_else(|| {
            SqlCompileError::InvalidRequest(
                "Calendar preimage requires the query column factory".into(),
            )
        })?;
        let binding = factory
            .borrow_mut()
            .create_local_binding()
            .ok_or(SqlCompileError::ResourceExhausted)?;
        let local = arena.intern_observed(
            ScalarNode::LocalValue(binding),
            arena.value_type(leaf).clone(),
            work.control(),
        )?;
        (local, Some(binding))
    } else {
        (leaf, None)
    };
    let body = if ranges.is_empty()
        || matches!(
            ranges,
            [Range {
                low: Unbounded,
                high: Unbounded
            }]
        ) {
        // A contradiction or tautology with a typed cut preserves NULL, and
        // remains visible to the ordinary comparison domain extractor.
        let cut = Scale::new(arena.value_type(probe))?
            .value(0)
            .ok_or_else(|| {
                SqlCompileError::Compilation("Calendar domain has no zero cut".into())
            })?;
        let lower = bounds.compare(arena, probe, Op::LessThan, &[cut], work)?;
        let upper = bounds.compare(arena, probe, Op::GreaterThanOrEqual, &[cut], work)?;
        let combine = if ranges.is_empty() {
            combine_conjuncts
        } else {
            combine_disjuncts
        };
        combine(arena, vec![lower, upper], work.control())?.expect("two comparisons")
    } else {
        let mut alternatives = Vec::with_capacity(ranges.len());
        for range in ranges {
            work.step()?;
            if let Some(value) = range.single_value() {
                alternatives.push(bounds.compare(arena, probe, Op::Equal, &[value], work)?);
                continue;
            }
            let mut terms = Vec::new();
            for (bound, closed, open) in [
                (range.low, Op::GreaterThanOrEqual, Op::GreaterThan),
                (range.high, Op::LessThanOrEqual, Op::LessThan),
            ] {
                let (op, value) = match bound {
                    Included(value) => (closed, value),
                    Excluded(value) => (open, value),
                    Unbounded => continue,
                };
                terms.push(bounds.compare(arena, probe, op, &[value], work)?);
            }
            alternatives
                .push(combine_conjuncts(arena, terms, work.control())?.expect("bounded range"));
        }
        combine_disjuncts(arena, alternatives, work.control())?.expect("non-empty ranges")
    };
    if let Some(binding) = binding {
        arena.intern_observed(
            ScalarNode::Let {
                binding,
                initializer: leaf,
                body,
            },
            arena.value_type(body).clone(),
            work.control(),
        )
    } else {
        Ok(body)
    }
}

struct Bounds<'a, 'ctx> {
    ctx: &'a RewriteContext<'ctx>,
    field: Arc<Field>,
    ty: novarocks_scalar_types::FunctionValueType,
}

impl Bounds<'_, '_> {
    fn compare(
        &self,
        arena: &mut ScalarArena,
        probe: ScalarId,
        op: Op,
        values: &[Value],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<ScalarId> {
        let mut args = Vec::with_capacity(1 + values.len());
        args.push(probe);
        for &value in values {
            work.step()?;
            let policy = arena.constant_policy();
            let constant = match value {
                Value::Date(day) => ScalarNode::Constant(ConstantValue::from_date32(
                    Arc::clone(&self.field),
                    self.ty.clone(),
                    day,
                    policy,
                    CompilePhase::Validate,
                    work.control(),
                )?),
                Value::Temporal(value) => ScalarNode::Constant(ConstantValue::from_temporal(
                    Arc::clone(&self.field),
                    self.ty.clone(),
                    value,
                    policy,
                    CompilePhase::Validate,
                    work.control(),
                )?),
                Value::BigInt(value) => {
                    ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value)))
                }
            };
            args.push(arena.intern_observed(constant, self.ty.clone(), work.control())?);
        }
        intern_scalar_operator(
            self.ctx.function_catalog(),
            arena,
            op,
            args,
            self.ctx.decimal_overflow_policy(),
            work.control(),
        )
    }
}

#[cfg(test)]
mod tests;
