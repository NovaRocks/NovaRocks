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

//! Window arguments, including a pruned ordering, read post-grouping rows.
use super::AnalyzerContext;
use crate::analysis::{ExprKind, TypedExpr};
use crate::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql_parser::Span;

/// The current execution frame supports only constant offsets. Keep the
/// original typed dependencies until the SELECT's grouping keys are resolved.
pub(super) struct DeferredOffset {
    pub expr: TypedExpr,
    pub expr_span: Span,
    pub bound_span: Span,
}

pub(super) fn unsupported_offset(span: Span) -> AnalyzeError {
    AnalyzeError::invalid_argument("window frame offset must be a constant integer", span)
}

impl AnalyzerContext<'_> {
    /// Follow the selected inputs, stopping at ordinary aggregates and at
    /// subqueries. A complete grouping expression can itself be an input.
    #[recursive::recursive]
    pub(super) fn check_grouped_window_inputs(
        &self,
        expr: &TypedExpr,
        keys: &[TypedExpr],
        span: Span,
        in_window: bool,
    ) -> Result<(), AnalyzeError> {
        self.check_control()?;
        if in_window {
            for key in keys {
                self.check_control()?;
                let equal = match (&expr.kind, &key.kind) {
                    (
                        ExprKind::ColumnRef {
                            column_id: left, ..
                        },
                        ExprKind::ColumnRef {
                            column_id: right, ..
                        },
                    ) => left == right,
                    _ => crate::analysis::expr_identity::typed_expr_semantically_eq(
                        expr,
                        key,
                        self.control,
                    )
                    .map_err(crate::analysis::scalar_effects::as_analyze_error)?,
                };
                if equal {
                    return Ok(());
                }
            }
        }
        let check = |child| self.check_grouped_window_inputs(child, keys, span, in_window);
        match &expr.kind {
            ExprKind::WindowCall {
                args,
                function_order_by,
                partition_by,
                order_by,
                ..
            } => {
                for input in crate::analysis::window_group_inputs(
                    args,
                    function_order_by,
                    partition_by,
                    order_by,
                ) {
                    self.check_grouped_window_inputs(input, keys, span, true)?;
                }
            }
            ExprKind::ColumnRef {
                column_id, column, ..
            } if in_window => {
                // ROLLUP and GROUPING SETS produce a mask for each GROUPING
                // call. Only this SELECT's allocated masks are post-grouping
                // inputs. validate_grouping_calls checks their arguments.
                if let Some(state) = self.grouping_scope.borrow().as_ref() {
                    for call in state.calls.borrow().iter() {
                        self.check_control()?;
                        if call.column_id == Some(*column_id) {
                            return Ok(());
                        }
                    }
                }
                return Err(not_grouped(column, span));
            }
            ExprKind::BooleanConnective { left, right, .. }
            | ExprKind::Let {
                initializer: left,
                body: right,
                ..
            } => {
                check(left)?;
                check(right)?;
            }
            ExprKind::Cast { expr, .. }
            | ExprKind::IsNull { expr, .. }
            | ExprKind::Nested(expr)
            | ExprKind::LambdaFunction { body: expr, .. }
            | ExprKind::Lambda { body: expr, .. } => check(expr)?,
            ExprKind::FunctionCall { args, .. } => {
                for arg in args {
                    check(arg)?;
                }
            }
            ExprKind::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                if let Some(value) = operand {
                    check(value)?;
                }
                for (when, then) in when_then {
                    check(when)?;
                    check(then)?;
                }
                if let Some(value) = else_expr {
                    check(value)?;
                }
            }
            ExprKind::AggregateCall { .. }
            | ExprKind::SubqueryPlaceholder { .. }
            | ExprKind::ColumnRef { .. }
            | ExprKind::LocalValue(_)
            | ExprKind::LambdaParamRef { .. }
            | ExprKind::StaticMark
            | ExprKind::Literal(_)
            | ExprKind::Constant(_) => {}
        }
        Ok(())
    }

    pub(super) fn check_frame_offsets(
        &self,
        offsets: &[DeferredOffset],
        keys: &[TypedExpr],
        grouped: bool,
    ) -> Result<(), AnalyzeError> {
        let Some(first) = offsets.first() else {
            return Ok(());
        };
        if grouped {
            for offset in offsets {
                self.check_grouped_window_inputs(&offset.expr, keys, offset.expr_span, true)?;
            }
        }
        Err(unsupported_offset(first.bound_span))
    }
}

fn not_grouped(column: &str, span: Span) -> AnalyzeError {
    AnalyzeError::at(
        AnalyzeErrorKind::ExpressionNotAggregate,
        format!("'{column}' must be an aggregate expression or appear in GROUP BY clause"),
        span,
    )
}
