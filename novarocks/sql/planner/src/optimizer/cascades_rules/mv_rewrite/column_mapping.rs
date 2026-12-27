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

//! Expression normalization (ColumnId-independent comparable form) and
//! query-expression rewriting onto MV output columns.
//! StarRocks counterpart: EquationRewriter / ColumnRewriter (single-table cut).

use std::collections::HashMap;

use crate::column_id::ColumnId;
use crate::common::OutputColumn;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

pub(crate) use super::semantic_norm::{
    NormArgumentOrder, NormExpr, NormIndex, NormSortKey, norm_contains, normalize,
};
/// Rewrite table: normalized MV dimension expr -> MV-scan column.
pub(crate) struct MvColumnMap {
    by_norm: NormIndex<OutputColumn>,
}

macro_rules! mapped {
    ($value:expr) => {
        match $value? {
            Some(value) => value,
            None => return Ok(None),
        }
    };
}

impl MvColumnMap {
    /// `dims`: (normalized MV dimension expr, the MV-scan output column that
    /// materializes it). Built by the rule from candidate outputs + the new
    /// MV-scan column ids.
    pub(crate) fn try_new(
        dims: Vec<(NormExpr, OutputColumn)>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Option<Self>, crate::compiler::SqlCompileError> {
        let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            novarocks_scalar_types::CompilePhase::LowerProgram,
        )?;
        let mut by_norm = NormIndex::new();
        for (expr, col) in dims {
            work.step()?;
            if !expr
                .value_type()
                .exactly_equals_observed::<novarocks_functions::ConstantError>(
                    &col.value_type,
                    || work.step().map_err(Into::into),
                )?
            {
                work.finish()?;
                return Ok(None);
            }
            work.flush()?;
            by_norm.insert(expr, col, control)?;
        }
        work.finish()?;
        Ok(Some(Self { by_norm }))
    }

    /// A deterministic stored value can replace even a fallible conversion.
    /// Check the actual mapped dimensions as well as the original dependencies
    /// checked by can_compensate_groups before substitution.
    pub(crate) fn rewrite_compensation(
        &self,
        arena: &mut ScalarArena,
        expr: ScalarId,
        query_base_names: &HashMap<ColumnId, String>,
        grouped: bool,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError> {
        let mapped = mapped!(self.rewrite(arena, expr, query_base_names, control));
        if grouped
            && !crate::optimizer::scalar_expr::all_column_refs_match(arena, mapped, |_, ty| {
                super::aggregate_rollup::stable_group_type(ty)
            })
        {
            return Ok(None);
        }
        Ok(Some(mapped))
    }

    /// Rewrite a query-side expression so that every subtree matching an MV
    /// dimension becomes a ColumnRef to the MV scan column. Returns None if
    /// any base-table leaf remains unmapped.
    #[recursive::recursive]
    pub(crate) fn rewrite(
        &self,
        arena: &mut ScalarArena,
        expr: ScalarId,
        query_base_names: &HashMap<ColumnId, String>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError> {
        let effects = arena.effects(expr);
        if effects.is_deterministic()
            && !effects.has_internal_assertion
            && let Some(n) = normalize(arena, expr, query_base_names, control)?
            && let Some(col) = self.by_norm.get(&n, control)?
        {
            let mapped = arena.intern_observed(
                ScalarNode::ColumnRef(col.column_id),
                col.value_type.clone(),
                control,
            )?;
            arena.remember_project_output_display(col.column_id, None, col.name.clone());
            return Ok(Some(mapped));
        }
        // Not a whole-tree match: recurse; a remaining bare base ColumnRef
        // means the MV does not materialize this column -> fail.
        match arena.node(expr).clone() {
            ScalarNode::ColumnRef(_) => Ok(None),
            ScalarNode::Literal(_) | ScalarNode::Constant(_) => Ok(Some(expr)),
            node => rewrite_children(
                arena,
                expr,
                node,
                |arena, child| self.rewrite(arena, child, query_base_names, control),
                control,
            ),
        }
    }
}

fn rewrite_children(
    arena: &mut ScalarArena,
    original: ScalarId,
    node: ScalarNode,
    mut rewrite: impl FnMut(
        &mut ScalarArena,
        ScalarId,
    ) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError> {
    let rewritten = match node {
        ScalarNode::StaticMark | ScalarNode::LocalValue(_) => return Ok(Some(original)),
        ScalarNode::Let {
            binding,
            initializer,
            body,
        } => ScalarNode::Let {
            binding,
            initializer: mapped!(rewrite(arena, initializer)),
            body: mapped!(rewrite(arena, body)),
        },
        ScalarNode::BooleanConnective { op, left, right } => ScalarNode::BooleanConnective {
            op,
            left: mapped!(rewrite(arena, left)),
            right: mapped!(rewrite(arena, right)),
        },
        ScalarNode::FunctionCall {
            name,
            args,
            distinct,
            binding,
            volatility,
        } => ScalarNode::FunctionCall {
            name,
            args: mapped!(
                args.into_iter()
                    .map(|arg| rewrite(arena, arg))
                    .map(Result::transpose)
                    .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
                    .transpose()
            ),
            distinct,
            binding,
            volatility,
        },
        ScalarNode::AggregateCall {
            occurrence,
            filter,
            name,
            args,
            distinct,
            order_by,
            resolved,
        } => {
            if filter.is_some() {
                return Ok(None);
            }
            let args = mapped!(
                args.into_iter()
                    .map(|arg| rewrite(arena, arg))
                    .map(Result::transpose)
                    .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
                    .transpose()
            );
            let mut mapped_order_by = Vec::with_capacity(order_by.len());
            for mut key in order_by {
                key.expr = mapped!(rewrite(arena, key.expr));
                key.display = match arena.node(key.expr) {
                    ScalarNode::ColumnRef(column) => arena.column_display(*column).cloned(),
                    _ => None,
                };
                mapped_order_by.push(key);
            }
            ScalarNode::AggregateCall {
                occurrence,
                filter,
                name,
                args,
                distinct,
                order_by: mapped_order_by,
                resolved,
            }
        }
        ScalarNode::Cast {
            cast_mode,
            child,
            target,
            decimal_overflow_policy,
        } => ScalarNode::Cast {
            cast_mode,
            child: mapped!(rewrite(arena, child)),
            target,
            decimal_overflow_policy,
        },
        ScalarNode::IsNull { child, negated } => ScalarNode::IsNull {
            child: mapped!(rewrite(arena, child)),
            negated,
        },
        ScalarNode::Case {
            ieee_float_equality,
            operand,
            when_then,
            else_expr,
        } => {
            let operand = match operand {
                Some(operand) => Some(mapped!(rewrite(arena, operand))),
                None => None,
            };
            let mut mapped_when_then = Vec::with_capacity(when_then.len());
            for (when, then) in when_then {
                mapped_when_then
                    .push((mapped!(rewrite(arena, when)), mapped!(rewrite(arena, then))));
            }
            let else_expr = match else_expr {
                Some(else_expr) => Some(mapped!(rewrite(arena, else_expr))),
                None => None,
            };
            ScalarNode::Case {
                ieee_float_equality,
                operand,
                when_then: mapped_when_then,
                else_expr,
            }
        }
        ScalarNode::Nested(inner) => ScalarNode::Nested(mapped!(rewrite(arena, inner))),
        ScalarNode::ColumnRef(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_)
        | ScalarNode::WindowCall { .. }
        | ScalarNode::LambdaFunction { .. }
        | ScalarNode::Lambda { .. } => return Ok(None),
    };
    Ok(Some(arena.intern_observed(
        rewritten,
        arena.value_type(original).clone(),
        control,
    )?))
}

#[cfg(test)]
mod tests;
