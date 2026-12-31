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

//! Physical expressions use the same fragment symbols as their output ports.
//! Only the bound SQL function name and checked literal are presentation data.

use super::{Context, Result};
use crate::{
    compiler::SqlCompileError,
    explain::{completed::RenderDiagnostic, sql_type},
};
use novarocks_expression_types::{BoundExprSet, ExprId, ExprKind, RootOrdinal, ValueAddress};
use novarocks_physical_plan::FunctionId;
use novarocks_scalar_types::{OperatorFunction, TrinoCastMode};

pub(in crate::explain::distributed_json) fn function_name(id: &FunctionId) -> Result<&str> {
    id.as_str()
        .split('/')
        .nth(1)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| {
            crate::analyze_error::AnalyzeError::unsupported_query_shape(
                "EXPLAIN cannot display this function",
                novarocks_sql_parser::SYNTHETIC,
            )
            .into()
        })
}

fn missing_expression() -> SqlCompileError {
    SqlCompileError::Compilation("Unbound expression in distributed EXPLAIN".into())
}

impl Context<'_> {
    pub(super) fn expression(&self, root: RootOrdinal) -> Result<String> {
        let unit = self
            .fragment
            .unit(self.node.id)
            .ok_or_else(missing_expression)?;
        let id = unit.root(root).ok_or_else(missing_expression)?.definition;
        self.render(unit, id)
    }

    pub(super) fn expressions(&self, roots: &[RootOrdinal], separator: &str) -> Result<String> {
        Ok(roots
            .iter()
            .map(|&root| self.expression(root))
            .collect::<Result<Vec<_>>>()?
            .join(separator))
    }

    #[recursive::recursive]
    fn render(&self, unit: &BoundExprSet, id: ExprId) -> Result<String> {
        self.control.check()?;
        let node = unit.definition(id).ok_or_else(missing_expression)?;
        let child = |id: &ExprId| self.render(unit, *id);
        let join = |args: &[ExprId], separator: &str| -> Result<String> {
            Ok(args
                .iter()
                .map(child)
                .collect::<Result<Vec<_>>>()?
                .join(separator))
        };
        Ok(match &node.kind {
            ExprKind::Value(ValueAddress::Input(value)) => self.symbol(*value)?.to_owned(),
            ExprKind::Value(ValueAddress::Local(binder)) => format!("local{}", binder.get()),
            ExprKind::Let { value, body } => {
                format!(
                    "let(local{} = {}, {})",
                    id.get(),
                    child(value)?,
                    child(body)?
                )
            }
            ExprKind::Constant(reference) => {
                let diagnostic = RenderDiagnostic::new(self.control);
                let mut text = String::new();
                diagnostic
                    .plan_constant(self.symbols.plan, *reference, &node.ty, &mut text)
                    .map_err(|_| diagnostic.take_error().unwrap_or_else(missing_expression))?;
                text
            }
            ExprKind::LambdaParameter { lambda, ordinal } => {
                format!("arg{}_{ordinal}", lambda.get())
            }
            ExprKind::Lambda {
                parameter_types,
                body,
            } => {
                let args = (0..parameter_types.len())
                    .map(|index| format!("arg{}_{index}", id.get()))
                    .collect::<Vec<_>>();
                format!("({}) -> {}", args.join(", "), child(body)?)
            }
            ExprKind::Conjunction { args } => format!("({})", join(args, " AND ")?),
            ExprKind::Disjunction { args } => format!("({})", join(args, " OR ")?),
            ExprKind::IsNull { expr, negated } => {
                let op = if *negated { "IS NOT NULL" } else { "IS NULL" };
                format!("({} {op})", child(expr)?)
            }
            ExprKind::Cast {
                expr, cast_mode, ..
            } => {
                let cast = if *cast_mode == TrinoCastMode::Try {
                    "TRY_CAST"
                } else {
                    "CAST"
                };
                format!(
                    "{cast}({} AS {})",
                    child(expr)?,
                    sql_type::render(&node.ty)?
                )
            }
            ExprKind::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                let mut text = String::from("CASE");
                if let Some(operand) = operand {
                    text.push(' ');
                    text.push_str(&child(operand)?);
                }
                for (when, then) in when_then {
                    text.push_str(" WHEN ");
                    text.push_str(&child(when)?);
                    text.push_str(" THEN ");
                    text.push_str(&child(then)?);
                }
                if let Some(otherwise) = else_expr {
                    text.push_str(" ELSE ");
                    text.push_str(&child(otherwise)?);
                }
                text.push_str(" END");
                text
            }
            ExprKind::FunctionCall { function, args } => {
                use OperatorFunction as Op;
                let id = &function.function_id;
                match (Op::from_function_id(id), args.as_ref()) {
                    (Some(Op::Negation), [arg]) => format!("-({})", child(arg)?),
                    (Some(Op::BooleanNot), [arg]) => format!("NOT ({})", child(arg)?),
                    (Some(Op::InList), [probe, rest @ ..]) => {
                        format!("({} IN ({}))", child(probe)?, join(rest, ", ")?)
                    }
                    (Some(Op::Like), [value, pattern, escape]) => {
                        format!(
                            "({} LIKE {} ESCAPE {})",
                            child(value)?,
                            child(pattern)?,
                            child(escape)?
                        )
                    }
                    (Some(Op::ArraySubscript | Op::VariantSubscript), [value, index]) => {
                        format!("{}[{}]", child(value)?, child(index)?)
                    }
                    (Some(op), [left, right]) if op.is_infix() => {
                        format!("({} {} {})", child(left)?, op.sql(), child(right)?)
                    }
                    (Some(_), _) => return Err(missing_expression()),
                    (None, _) => format!("{}({})", function_name(id)?, join(args, ", ")?),
                }
            }
        })
    }
}
